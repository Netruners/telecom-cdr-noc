"""
Sink interface for writing aggregated CDR metrics.
Implementations: ClickHouse, Parquet, Console.
"""

import os
import logging
import time
from abc import ABC, abstractmethod
from datetime import datetime
from typing import List, Dict, Any, Optional

from pyspark.sql import DataFrame
from pyspark.sql.functions import col, lit

from schema import WINDOW_AGG_SCHEMA, PIPELINE_STATS_SCHEMA

logger = logging.getLogger(__name__)


class Sink(ABC):
    """Abstract sink interface."""

    @abstractmethod
    def write_metrics(self, df: DataFrame, batch_id: int) -> None:
        """Write windowed aggregation results."""
        pass

    @abstractmethod
    def write_pipeline_stats(self, stats: Dict[str, Any]) -> None:
        """Write pipeline statistics."""
        pass

    @abstractmethod
    def close(self) -> None:
        """Close connections."""
        pass


class ClickHouseSink(Sink):
    """ClickHouse sink using clickhouse-connect with retry backoff."""

    def __init__(self):
        import clickhouse_connect

        host = os.getenv('CLICKHOUSE_HOST', 'clickhouse')
        port = int(os.getenv('CLICKHOUSE_PORT', '8123'))
        user = os.getenv('CLICKHOUSE_USER', 'default')
        password = os.getenv('CLICKHOUSE_PASSWORD', '')
        database = os.getenv('CLICKHOUSE_DATABASE', 'default')

        self.client = clickhouse_connect.get_client(
            host=host,
            port=port,
            username=user,
            password=password,
            database=database,
            connect_timeout=10,
            send_receive_timeout=30,
        )
        logger.info("ClickHouse sink initialized: %s:%d/%s", host, port, database)

    def write_metrics(self, df: DataFrame, batch_id: int) -> None:
        """Insert metrics using ReplacingMergeTree overwrite semantics."""
        if df.isEmpty():
            logger.debug("Batch %d: empty DataFrame, skipping write", batch_id)
            return

        # Convert to pandas for insertion (small batches)
        pdf = df.toPandas()
        if pdf.empty:
            return

        # Ensure correct types
        pdf['start_window'] = pdf['start_window'].dt.strftime('%Y-%m-%d %H:%M:%S')
        pdf['version'] = int(time.time() * 1000) * 1000 + batch_id  # monotonic with tiebreaker

        # Prepare data for insertion
        data = pdf[[
            'cell_id', 'start_window', 'region_id',
            'completed', 'dropped', 'failed', 'version'
        ]].values.tolist()

        # Retry with exponential backoff
        max_retries = 5
        base_delay = 1.0
        for attempt in range(max_retries):
            try:
                self.client.insert(
                    'cdr_metrics_1m',
                    data,
                    column_names=[
                        'cell_id', 'start_window', 'region_id',
                        'completed', 'dropped', 'failed', 'version'
                    ]
                )
                logger.info("Batch %d: inserted %d rows to ClickHouse", batch_id, len(data))
                return
            except Exception as e:
                delay = base_delay * (2 ** attempt)
                logger.warning("ClickHouse insert failed (attempt %d/%d): %s. Retrying in %.1fs",
                               attempt + 1, max_retries, e, delay)
                if attempt == max_retries - 1:
                    logger.error("ClickHouse insert failed after %d retries, failing batch", max_retries)
                    raise
                time.sleep(delay)

    def write_pipeline_stats(self, stats: Dict[str, Any]) -> None:
        """Insert pipeline statistics."""
        try:
            self.client.insert(
                'pipeline_stats',
                [[
                    stats['ts'],
                    stats['batch_id'],
                    stats['input_rows'],
                    stats['valid_rows'],
                    stats['rejected_rows'],
                    stats['duplicate_rows'],
                    stats['batch_ms'],
                    stats['lag_records'],
                    stats.get('watermark')
                ]],
                column_names=[
                    'ts', 'batch_id', 'input_rows', 'valid_rows',
                    'rejected_rows', 'duplicate_rows', 'batch_ms',
                    'lag_records', 'watermark'
                ]
            )
        except Exception as e:
            logger.error("Failed to write pipeline_stats: %s", e)

    def close(self) -> None:
        if self.client:
            self.client.close()


class ParquetSink(Sink):
    """Parquet sink for local testing without ClickHouse."""

    def __init__(self):
        self.base_path = os.getenv('PARQUET_OUTPUT_PATH', '/data/output/metrics')
        self.stats_path = os.getenv('PARQUET_STATS_PATH', '/data/output/stats')
        logger.info("Parquet sink initialized: metrics=%s, stats=%s", self.base_path, self.stats_path)

    def write_metrics(self, df: DataFrame, batch_id: int) -> None:
        if df.isEmpty():
            return

        # Add version column for overwrite semantics
        version = int(time.time() * 1000) * 1000 + batch_id
        df_with_version = df.withColumn("version", lit(version))

        # Write in append mode - each micro-batch is a new file
        # For overwrite semantics, we rely on the fact that foreachBatch
        # is called with the full current state for each window
        df_with_version.write \
            .mode("append") \
            .partitionBy("cell_id") \
            .parquet(self.base_path)

        logger.info("Batch %d: wrote %d rows to Parquet at %s", batch_id, df.count(), self.base_path)

    def write_pipeline_stats(self, stats: Dict[str, Any]) -> None:
        from pyspark.sql import SparkSession
        spark = SparkSession.getActiveSession()
        if spark:
            stats_df = spark.createDataFrame([stats], schema=PIPELINE_STATS_SCHEMA)
            stats_df.write.mode("append").parquet(self.stats_path)

    def close(self) -> None:
        pass


class ConsoleSink(Sink):
    """Console sink for debugging."""

    def __init__(self):
        logger.info("Console sink initialized")

    def write_metrics(self, df: DataFrame, batch_id: int) -> None:
        if df.isEmpty():
            logger.info("Batch %d: empty result", batch_id)
            return

        rows = df.collect()
        for row in rows:
            logger.info("METRICS | cell_id=%s window=%s region=%s completed=%d dropped=%d failed=%d version=%d",
                        row.cell_id, row.start_window, row.region_id,
                        row.completed, row.dropped, row.failed, row.version)

    def write_pipeline_stats(self, stats: Dict[str, Any]) -> None:
        logger.info("STATS | batch_id=%d input=%d valid=%d rejected=%d dup=%d ms=%d lag=%d",
                    stats['batch_id'], stats['input_rows'], stats['valid_rows'],
                    stats['rejected_rows'], stats['duplicate_rows'],
                    stats['batch_ms'], stats['lag_records'])

    def close(self) -> None:
        pass


def get_sink() -> Sink:
    """Factory function to get sink implementation from env."""
    sink_type = os.getenv('SINK', 'parquet').lower()
    if sink_type == 'clickhouse':
        return ClickHouseSink()
    elif sink_type == 'console':
        return ConsoleSink()
    else:
        return ParquetSink()