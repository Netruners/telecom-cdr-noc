"""
Sink interface for writing CDR streaming events and pipeline metrics.
Implementations: ClickHouse (v1.7 cdr_clean_stream + stream_progress + pipeline_metrics), Parquet, Console.
Uses streaming toLocalIterator() + chunked inserts (no driver toPandas() OOM, I-09).
"""

import logging
import os
import time
from abc import ABC, abstractmethod
from datetime import datetime, timezone
from typing import Any, Dict, Iterable, List, Tuple

from pyspark.sql import DataFrame
from pyspark.sql.functions import lit

from streaming.schema import CDR_CLEAN_STREAM_COLS, PIPELINE_STATS_SCHEMA

logger = logging.getLogger(__name__)

CHUNK_SIZE = int(os.getenv("CH_INSERT_CHUNK_SIZE", "2000"))


def _to_naive_utc(val: Any) -> datetime:
    if isinstance(val, str):
        dt = datetime.fromisoformat(val.replace("Z", "+00:00"))
    else:
        dt = val
    if dt.tzinfo is not None:
        return dt.astimezone(timezone.utc).replace(tzinfo=None)
    return dt


class Sink(ABC):
    """Abstract sink interface for Data Contract v1.7."""

    @abstractmethod
    def write_events(self, df: DataFrame, batch_id: int) -> None:
        """Write clean events DataFrame to cdr_clean_stream and advance stream_progress."""
        pass

    @abstractmethod
    def write_event_rows(self, rows: Iterable[Tuple[Any, ...]], batch_id: int) -> None:
        """Write pre-materialized 9-field event tuples to cdr_clean_stream and advance stream_progress."""
        pass

    @abstractmethod
    def write_pipeline_stats(self, stats: Dict[str, Any]) -> None:
        """Record per-batch streaming progress."""
        pass

    @abstractmethod
    def write_pipeline_summary(self, summary: Dict[str, Any]) -> None:
        """Write final run summary to pipeline_metrics."""
        pass

    @abstractmethod
    def close(self) -> None:
        """Close underlying connections."""
        pass


class ClickHouseSink(Sink):
    """ClickHouse sink using clickhouse-connect with chunked inserts and exponential-backoff retry."""

    def __init__(self):
        import clickhouse_connect

        host = os.getenv("CLICKHOUSE_HOST", "clickhouse")
        port = int(os.getenv("CLICKHOUSE_PORT", "8123"))
        user = os.getenv("CLICKHOUSE_USER", "stream_writer")
        password = os.getenv("CLICKHOUSE_PASSWORD", "")
        database = os.getenv("CLICKHOUSE_DATABASE", "telecom_dev")
        self.run_id = os.getenv("CDR_RUN_ID", "dev-stream")

        self.client = clickhouse_connect.get_client(
            host=host,
            port=port,
            username=user,
            password=password,
            database=database,
            connect_timeout=10,
            send_receive_timeout=30,
        )
        logger.info(
            "ClickHouse sink initialized: %s:%d/%s (user=%s, run_id=%s)",
            host, port, database, user, self.run_id,
        )

    def _insert_with_retry(
        self,
        table: str,
        data: List[List[Any]],
        column_names: List[str],
        max_retries: int = 5,
        base_delay: float = 1.0,
    ) -> None:
        for attempt in range(max_retries):
            try:
                self.client.insert(table, data, column_names=column_names)
                return
            except Exception as exc:
                delay = base_delay * (2 ** attempt)
                logger.warning(
                    "ClickHouse insert to %s failed (attempt %d/%d): %s. Retrying in %.1fs",
                    table, attempt + 1, max_retries, exc, delay,
                )
                if attempt == max_retries - 1:
                    logger.error("ClickHouse insert to %s failed after %d retries", table, max_retries)
                    raise
                time.sleep(delay)

    def _insert_in_chunks(self, rows_iter: Iterable[List[Any]]) -> int:
        chunk: List[List[Any]] = []
        total = 0
        for row in rows_iter:
            chunk.append(row)
            if len(chunk) >= CHUNK_SIZE:
                self._insert_with_retry("cdr_clean_stream", chunk, CDR_CLEAN_STREAM_COLS)
                total += len(chunk)
                chunk.clear()
        if chunk:
            self._insert_with_retry("cdr_clean_stream", chunk, CDR_CLEAN_STREAM_COLS)
            total += len(chunk)
        return total

    def write_events(self, df: DataFrame, batch_id: int) -> None:
        """Stream 11-column events via toLocalIterator() in chunks, then advance stream_progress."""
        payload = (
            df.withColumn("run_id", lit(self.run_id))
            .withColumn("batch_id", lit(int(batch_id)).cast("long"))
            .select(*CDR_CLEAN_STREAM_COLS)
        )

        def _row_gen():
            for r in payload.toLocalIterator():
                yield [
                    r.run_id,
                    int(r.batch_id),
                    r.event_id,
                    r.subscriber_id,
                    r.cell_id,
                    r.region_id,
                    _to_naive_utc(r.start_ts),
                    _to_naive_utc(r.end_ts),
                    _to_naive_utc(r.window_start),
                    r.outcome,
                    int(r.schema_version),
                ]

        row_count = self._insert_in_chunks(_row_gen())
        self._insert_with_retry(
            "stream_progress",
            [[self.run_id, int(batch_id)]],
            ["run_id", "published_batch_id"],
        )
        logger.info(
            "Batch %d: wrote %d events to cdr_clean_stream and updated stream_progress (run_id=%s)",
            batch_id, row_count, self.run_id,
        )

    def write_event_rows(self, rows: Iterable[Tuple[Any, ...]], batch_id: int) -> None:
        """Insert buffered 9-field event tuples in chunks, then advance stream_progress."""
        bid = int(batch_id)

        def _row_gen():
            for r in rows:
                yield [
                    self.run_id,
                    bid,
                    r[0],
                    r[1],
                    r[2],
                    r[3],
                    _to_naive_utc(r[4]),
                    _to_naive_utc(r[5]),
                    _to_naive_utc(r[6]),
                    r[7],
                    int(r[8]),
                ]

        row_count = self._insert_in_chunks(_row_gen())
        self._insert_with_retry(
            "stream_progress",
            [[self.run_id, bid]],
            ["run_id", "published_batch_id"],
        )
        logger.info(
            "Published batch %d: wrote %d closed-window events to cdr_clean_stream (run_id=%s)",
            bid, row_count, self.run_id,
        )

    def write_pipeline_stats(self, stats: Dict[str, Any]) -> None:
        """Log per-batch streaming progress."""
        logger.info(
            "STATS | run_id=%s batch_id=%d input=%d valid=%d rejected=%d dup=%d lag=%d ms=%d",
            stats.get("run_id", self.run_id),
            stats.get("batch_id", 0),
            stats.get("input_rows", 0),
            stats.get("valid_rows", 0),
            stats.get("rejected_rows", 0),
            stats.get("duplicate_rows", 0),
            stats.get("lag_records", 0),
            stats.get("batch_ms", 0),
        )

    def write_pipeline_summary(self, summary: Dict[str, Any]) -> None:
        """Insert final run summary into ClickHouse pipeline_metrics."""
        cols = [
            "run_id", "pipeline_type", "input_rows", "valid_rows",
            "duplicate_rows", "rejected_rows", "duration_sec", "status", "kafka_lag",
        ]
        row = [[summary.get(c) for c in cols]]
        try:
            self._insert_with_retry("pipeline_metrics", row, cols)
            logger.info(
                "Pipeline summary written to pipeline_metrics: run_id=%s status=%s",
                summary.get("run_id"), summary.get("status"),
            )
        except Exception as exc:
            logger.error("Failed to write pipeline_metrics summary: %s", exc)

    def close(self) -> None:
        if self.client:
            self.client.close()


class ParquetSink(Sink):
    """Parquet sink for local testing without ClickHouse."""

    def __init__(self):
        self.base_path = os.getenv("PARQUET_OUTPUT_PATH", "/data/output/events")
        self.stats_path = os.getenv("PARQUET_STATS_PATH", "/data/output/stats")
        self.summary_path = os.getenv("PARQUET_SUMMARY_PATH", "/data/output/summary")
        self.run_id = os.getenv("CDR_RUN_ID", "dev-stream")
        logger.info(
            "Parquet sink initialized: events=%s, stats=%s, summary=%s",
            self.base_path, self.stats_path, self.summary_path,
        )

    def write_events(self, df: DataFrame, batch_id: int) -> None:
        if df.isEmpty():
            return
        payload = (
            df.withColumn("run_id", lit(self.run_id))
            .withColumn("batch_id", lit(int(batch_id)).cast("long"))
            .select(*CDR_CLEAN_STREAM_COLS)
        )
        payload.write.mode("append").partitionBy("cell_id").parquet(self.base_path)

    def write_event_rows(self, rows: Iterable[Tuple[Any, ...]], batch_id: int) -> None:
        rows_list = list(rows)
        if not rows_list:
            return
        from pyspark.sql import SparkSession

        spark = SparkSession.getActiveSession()
        if spark:
            data = [
                (
                    self.run_id, int(batch_id), r[0], r[1], r[2], r[3],
                    _to_naive_utc(r[4]), _to_naive_utc(r[5]), _to_naive_utc(r[6]),
                    r[7], int(r[8]),
                )
                for r in rows_list
            ]
            df = spark.createDataFrame(data, schema=CDR_CLEAN_STREAM_COLS)
            df.write.mode("append").partitionBy("cell_id").parquet(self.base_path)

    def write_pipeline_stats(self, stats: Dict[str, Any]) -> None:
        logger.info(
            "STATS | run_id=%s batch_id=%d input=%d valid=%d rejected=%d dup=%d lag=%d ms=%d",
            stats.get("run_id", self.run_id),
            stats.get("batch_id", 0),
            stats.get("input_rows", 0),
            stats.get("valid_rows", 0),
            stats.get("rejected_rows", 0),
            stats.get("duplicate_rows", 0),
            stats.get("lag_records", 0),
            stats.get("batch_ms", 0),
        )

    def write_pipeline_summary(self, summary: Dict[str, Any]) -> None:
        from pyspark.sql import SparkSession

        spark = SparkSession.getActiveSession()
        if spark:
            row = {
                "run_id": summary["run_id"],
                "pipeline_type": summary.get("pipeline_type", "streaming"),
                "input_rows": summary.get("input_rows"),
                "valid_rows": summary.get("valid_rows"),
                "duplicate_rows": summary.get("duplicate_rows"),
                "rejected_rows": summary.get("rejected_rows"),
                "duration_sec": int(round(summary.get("duration_sec", 0))),
                "status": summary.get("status", "SUCCESS"),
                "kafka_lag": summary.get("kafka_lag"),
            }
            summary_df = spark.createDataFrame([row], schema=PIPELINE_STATS_SCHEMA)
            summary_df.write.mode("append").parquet(self.summary_path)

    def close(self) -> None:
        pass


class ConsoleSink(Sink):
    """Console sink for debugging."""

    def __init__(self):
        self.run_id = os.getenv("CDR_RUN_ID", "dev-stream")
        logger.info("Console sink initialized")

    def write_events(self, df: DataFrame, batch_id: int) -> None:
        if df.isEmpty():
            return
        for row in df.toLocalIterator():
            logger.info(
                "EVENT | batch=%d event_id=%s cell_id=%s window=%s outcome=%s",
                batch_id, row.event_id, row.cell_id, row.window_start, row.outcome,
            )

    def write_event_rows(self, rows: Iterable[Tuple[Any, ...]], batch_id: int) -> None:
        for r in rows:
            logger.info(
                "EVENT | batch=%d event_id=%s cell_id=%s window=%s outcome=%s",
                batch_id, r[0], r[2], r[6], r[7],
            )

    def write_pipeline_stats(self, stats: Dict[str, Any]) -> None:
        logger.info(
            "STATS | batch_id=%d input=%d valid=%d rejected=%d dup=%d ms=%d lag=%d",
            stats.get("batch_id", 0),
            stats.get("input_rows", 0),
            stats.get("valid_rows", 0),
            stats.get("rejected_rows", 0),
            stats.get("duplicate_rows", 0),
            stats.get("batch_ms", 0),
            stats.get("lag_records", 0),
        )

    def write_pipeline_summary(self, summary: Dict[str, Any]) -> None:
        logger.info(
            "SUMMARY | run_id=%s status=%s input=%s valid=%s dup=%s rejected=%s duration=%s lag=%s",
            summary.get("run_id"),
            summary.get("status"),
            summary.get("input_rows"),
            summary.get("valid_rows"),
            summary.get("duplicate_rows"),
            summary.get("rejected_rows"),
            summary.get("duration_sec"),
            summary.get("kafka_lag"),
        )

    def close(self) -> None:
        pass


def get_sink() -> Sink:
    """Factory function to get sink implementation from env."""
    sink_type = os.getenv("SINK", "clickhouse").lower()
    if sink_type == "clickhouse":
        return ClickHouseSink()
    if sink_type == "console":
        return ConsoleSink()
    return ParquetSink()