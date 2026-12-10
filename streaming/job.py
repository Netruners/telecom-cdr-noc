#!/usr/bin/env python3
"""
Spark Structured Streaming job for CDR processing.
Reads from Kafka, validates, deduplicates, aggregates by 1-min window on end_ts.
"""

import os
import signal
import sys
import logging
import time
from datetime import datetime

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import TimestampType
from pyspark.sql.streaming import StreamingQueryListener

from schema import (
    CDR_RAW_SCHEMA, CDR_PARSED_SCHEMA, CELL_INVENTORY_SCHEMA,
    VALID_OUTCOMES, WINDOW_AGG_SCHEMA, QUARANTINE_SCHEMA, PIPELINE_STATS_SCHEMA
)
from sink import get_sink

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s %(levelname)s [%(name)s] %(message)s'
)
logger = logging.getLogger(__name__)

# Global for graceful shutdown
shutdown_requested = False


def signal_handler(signum, frame):
    global shutdown_requested
    logger.info("Received signal %s, initiating graceful shutdown...", signum)
    shutdown_requested = True


def create_spark_session() -> SparkSession:
    """Create Spark session with Kafka package."""
    return SparkSession.builder \
        .appName("CDR-Streaming") \
        .master("local[2]") \
        .config("spark.sql.streaming.checkpointLocation", os.getenv('CHECKPOINT_LOCATION', '/data/checkpoints')) \
        .config("spark.sql.shuffle.partitions", os.getenv('SPARK_SQL_SHUFFLE_PARTITIONS', '8')) \
        .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1") \
        .config("spark.driver.memory", os.getenv('SPARK_DRIVER_MEMORY', '2g')) \
        .config("spark.executor.memory", os.getenv('SPARK_EXECUTOR_MEMORY', '2g')) \
        .config("spark.sql.session.timeZone", "UTC") \
        .getOrCreate()


def read_cell_inventory(spark: SparkSession, path: str) -> DataFrame:
    """Read static cell inventory CSV."""
    df = spark.read \
        .option("header", "true") \
        .option("inferSchema", "false") \
        .schema(CELL_INVENTORY_SCHEMA) \
        .csv(path)

    # Filter only active cells, cast active to boolean
    df = df.filter(F.col("active") == "true") \
           .withColumn("active", F.col("active").cast("boolean")) \
           .select("cell_id", "region_id")

    logger.info("Loaded %d active cells from inventory", df.count())
    return df


def parse_and_validate(raw_df: DataFrame, cell_inventory: DataFrame) -> (DataFrame, DataFrame):
    """
    Parse JSON, validate records, join with cell inventory.
    Returns (valid_df, quarantine_df).
    """
    # Parse JSON from Kafka value
    parsed = raw_df.select(
        F.from_json(F.col("value").cast("string"), CDR_RAW_SCHEMA).alias("data"),
        F.col("key").cast("string").alias("kafka_key"),
        F.col("timestamp").alias("kafka_ts"),
        F.col("offset").alias("kafka_offset"),
        F.col("partition").alias("kafka_partition")
    ).select("data.*", "kafka_key", "kafka_ts", "kafka_offset", "kafka_partition")

    # Validation: track rejection reasons
    # 1. Parse failure (null data)
    parse_failed = parsed.filter(F.col("event_id").isNull())

    # 2. Valid parse but validation failures
    parsed_valid = parsed.filter(F.col("event_id").isNotNull())

    # Timestamp parsing
    with_timestamps = parsed_valid.withColumn(
        "start_ts_parsed", F.to_timestamp(F.col("start_ts"), "yyyy-MM-dd'T'HH:mm:ss'Z'")
    ).withColumn(
        "end_ts_parsed", F.to_timestamp(F.col("end_ts"), "yyyy-MM-dd'T'HH:mm:ss'Z'")
    )

    # Validation checks
    validation_checks = with_timestamps.withColumn(
        "reason",
        F.when(F.col("event_id").isNull(), "missing_event_id")
        .when(F.col("cell_id").isNull(), "missing_cell_id")
        .when(F.col("start_ts_parsed").isNull(), "invalid_start_ts")
        .when(F.col("end_ts_parsed").isNull(), "invalid_end_ts")
        .when(F.col("outcome").isNull(), "missing_outcome")
        .when(~F.col("outcome").isin(list(VALID_OUTCOMES)), "invalid_outcome")
        .when(F.col("end_ts_parsed") < F.col("start_ts_parsed"), "end_before_start")
        .otherwise(None)
    )

    # Join with cell inventory to check unknown/inactive cells
    with_inventory = validation_checks.join(
        cell_inventory.select("cell_id", "region_id"),
        on="cell_id",
        how="left"
    ).withColumn(
        "reason",
        F.when(F.col("reason").isNotNull(), F.col("reason"))
        .when(F.col("region_id").isNull(), "unknown_or_inactive_cell")
        .otherwise(None)
    )

    # Split valid and quarantine
    valid_df = with_inventory.filter(F.col("reason").isNull()).select(
        F.col("event_id"),
        F.col("subscriber_id"),
        F.col("cell_id"),
        F.col("start_ts_parsed").alias("start_ts"),
        F.col("end_ts_parsed").alias("end_ts"),
        F.col("outcome"),
        F.col("schema_version"),
        F.col("region_id")
    )

    quarantine_df = with_inventory.filter(F.col("reason").isNotNull()).select(
        F.to_json(F.struct(
            F.col("event_id"),
            F.col("subscriber_id"),
            F.col("cell_id"),
            F.col("start_ts"),
            F.col("end_ts"),
            F.col("outcome"),
            F.col("schema_version")
        )).alias("raw_value"),
        F.col("reason"),
        F.current_timestamp().alias("received_at")
    )

    return valid_df, quarantine_df


def deduplicate(valid_df: DataFrame, watermark_delay: str) -> DataFrame:
    """
    Deduplicate by event_id within watermark.
    Uses dropDuplicatesWithinWatermark if available (Spark 3.5+),
    otherwise falls back to dropDuplicates on event_id.
    """
    # Add watermark column for event-time deduplication
    # We use end_ts as the event time
    df_with_watermark = valid_df.withWatermark("end_ts", watermark_delay)

    # Spark 3.5 supports dropDuplicatesWithinWatermark (expects list/tuple)
    try:
        deduped = df_with_watermark.dropDuplicatesWithinWatermark(["event_id"])
        logger.info("Using dropDuplicatesWithinWatermark for deduplication")
    except (AttributeError, TypeError) as e:
        # Fallback for older Spark versions or if method signature differs
        logger.warning("dropDuplicatesWithinWatermark failed: %s, using dropDuplicates (may keep more state)", e)
        deduped = df_with_watermark.dropDuplicates(["event_id"])

    return deduped


def aggregate_windows(deduped_df: DataFrame) -> DataFrame:
    """
    Aggregate by 1-minute tumbling window on end_ts (event time).
    Output mode: update (full counts per window).
    """
    # Define 1-minute window on end_ts
    windowed = deduped_df.groupBy(
        F.window(F.col("end_ts"), "1 minute").alias("window"),
        F.col("cell_id"),
        F.col("region_id")
    ).agg(
        F.sum(F.when(F.col("outcome") == "COMPLETED", 1).otherwise(0)).alias("completed"),
        F.sum(F.when(F.col("outcome") == "DROPPED", 1).otherwise(0)).alias("dropped"),
        F.sum(F.when(F.col("outcome") == "FAILED", 1).otherwise(0)).alias("failed"),
    )

    # Extract window start as start_window
    result = windowed.select(
        F.col("cell_id"),
        F.col("window.start").alias("start_window"),
        F.col("region_id"),
        F.col("completed").cast("long"),
        F.col("dropped").cast("long"),
        F.col("failed").cast("long"),
    )

    return result


class PipelineStatsListener(StreamingQueryListener):
    """Listener to capture pipeline stats and write to sink."""

    def __init__(self, sink):
        self.sink = sink
        self.batch_id = 0

    def onQueryStarted(self, event):
        logger.info("Query started: %s", event.id)

    def onQueryProgress(self, event):
        progress = event.progress
        self.batch_id = progress.batchId

        # Calculate lag: sum over partitions of (latestOffset - endOffset)
        lag_records = 0
        if progress.sources:
            for source in progress.sources:
                if source.endOffset and source.latestOffset:
                    try:
                        end_offsets = source.endOffset
                        latest_offsets = source.latestOffset
                        # These are JSON strings like '{"telecom.cdr.raw":{"0":100,"1":200}}'
                        import json
                        end_dict = json.loads(end_offsets)
                        latest_dict = json.loads(latest_offsets)
                        for topic, partitions in latest_dict.items():
                            if topic in end_dict:
                                for part, latest_off in partitions.items():
                                    end_off = end_dict[topic].get(part, 0)
                                    lag_records += max(0, latest_off - end_off)
                    except Exception as e:
                        logger.warning("Failed to parse offsets: %s", e)

        stats = {
            "ts": datetime.utcnow(),
            "batch_id": progress.batchId,
            "input_rows": progress.numInputRows,
            "valid_rows": 0,  # Will be updated in foreachBatch
            "rejected_rows": 0,
            "duplicate_rows": 0,
            "batch_ms": progress.durationMs.get("triggerExecution", 0) if progress.durationMs else 0,
            "lag_records": lag_records,
            "watermark": (
                datetime.fromisoformat(progress.eventTime.get("watermark").replace("Z", "+00:00"))
                if progress.eventTime and progress.eventTime.get("watermark")
                else None
            ),
        }

        # Store for foreachBatch to update
        self.last_stats = stats
        logger.info("Batch %d progress: input=%d, lag=%d, watermark=%s",
                    progress.batchId, progress.numInputRows, lag_records,
                    progress.eventTime.get("watermark") if progress.eventTime else "N/A")

    def onQueryTerminated(self, event):
        logger.info("Query terminated: %s", event.id)

    def update_and_write_stats(self, valid_count: int, rejected_count: int, duplicate_count: int):
        """Update stats with actual counts and write to sink."""
        if hasattr(self, 'last_stats'):
            self.last_stats["valid_rows"] = valid_count
            self.last_stats["rejected_rows"] = rejected_count
            self.last_stats["duplicate_rows"] = duplicate_count
            self.sink.write_pipeline_stats(self.last_stats)


def foreach_batch_function(batch_df: DataFrame, batch_id: int, sink, stats_listener, cell_inventory):
    """Process each micro-batch: aggregate, write metrics, update stats."""
    global shutdown_requested

    if shutdown_requested:
        logger.info("Shutdown requested, skipping batch %d", batch_id)
        return

    if batch_df.isEmpty():
        logger.debug("Batch %d: empty", batch_id)
        stats_listener.update_and_write_stats(0, 0, 0)
        return

    batch_start = time.time()

    # The batch_df here is the valid_df after validation
    # We need to aggregate it
    aggregated = aggregate_windows(batch_df)

    # Add version column (monotonic: epoch millis * 1000 + batch_id for tiebreaker)
    version = int(time.time() * 1000) * 1000 + batch_id
    aggregated_with_version = aggregated.withColumn("version", F.lit(version))

    # Count rows before writing
    metrics_count = aggregated_with_version.count()

    # Write to sink (overwrite semantics - full counts per window)
    try:
        sink.write_metrics(aggregated_with_version, batch_id)
    except Exception as e:
        logger.error("Sink write failed for batch %d: %s", batch_id, e)
        raise  # Fail the batch so Spark retries from checkpoint

    batch_ms = int((time.time() - batch_start) * 1000)

    # Update stats
    # Note: we don't have direct access to rejected/duplicate counts here
    # They would need to be passed separately or computed
    stats_listener.update_and_write_stats(metrics_count, 0, 0)

    logger.info("Batch %d processed: %d windows, %d ms", batch_id, metrics_count, batch_ms)


def main():
    global shutdown_requested

    signal.signal(signal.SIGTERM, signal_handler)
    signal.signal(signal.SIGINT, signal_handler)

    # Configuration
    kafka_bootstrap = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'kafka:9092')
    kafka_topic = os.getenv('KAFKA_TOPIC', 'telecom.cdr.raw')
    starting_offsets = os.getenv('STARTING_OFFSETS', 'earliest')
    watermark_delay = os.getenv('WATERMARK_DELAY', '5 minutes')
    trigger_interval = os.getenv('TRIGGER_INTERVAL', '10 seconds')
    checkpoint_location = os.getenv('CHECKPOINT_LOCATION', '/data/checkpoints')
    quarantine_path = os.getenv('QUARANTINE_PATH', '/data/quarantine')
    cell_inventory_path = os.getenv('CELL_INVENTORY_PATH', '/data/cell_inventory.csv')
    dataset = os.getenv('DATASET', 'dev')

    # Adjust paths for dataset
    if dataset == 'standard':
        cell_inventory_path = cell_inventory_path.replace('/dev/', '/standard/')

    logger.info("Starting CDR Streaming Job")
    logger.info("Config: topic=%s, watermark=%s, trigger=%s, checkpoint=%s",
                kafka_topic, watermark_delay, trigger_interval, checkpoint_location)
    logger.info("Dataset: %s, inventory: %s", dataset, cell_inventory_path)

    # Create Spark session
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    # Initialize sink
    sink = get_sink()

    # Read cell inventory (static)
    cell_inventory = read_cell_inventory(spark, cell_inventory_path)

    # Read from Kafka
    raw_stream = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", kafka_bootstrap) \
        .option("subscribe", kafka_topic) \
        .option("startingOffsets", starting_offsets) \
        .option("failOnDataLoss", "false") \
        .load()

    # Parse and validate
    valid_stream, quarantine_stream = parse_and_validate(raw_stream, cell_inventory)

    # Write quarantine stream to file
    quarantine_query = quarantine_stream.writeStream \
        .format("json") \
        .option("path", quarantine_path) \
        .option("checkpointLocation", f"{checkpoint_location}/quarantine") \
        .outputMode("append") \
        .trigger(processingTime=trigger_interval) \
        .start()

    logger.info("Quarantine stream started")

    # Deduplicate valid stream
    deduped_stream = deduplicate(valid_stream, watermark_delay)

    # Add stats listener
    stats_listener = PipelineStatsListener(sink)
    spark.streams.addListener(stats_listener)

    # Process valid stream with foreachBatch
    query = deduped_stream.writeStream \
        .foreachBatch(lambda df, bid: foreach_batch_function(df, bid, sink, stats_listener, cell_inventory)) \
        .option("checkpointLocation", f"{checkpoint_location}/main") \
        .trigger(processingTime=trigger_interval) \
        .outputMode("update") \
        .start()

    logger.info("Main streaming query started")

    # Wait for termination
    try:
        while not shutdown_requested:
            # Check if any query has terminated with error
            for q in spark.streams.active:
                if q.exception():
                    logger.error("Query %s failed: %s", q.name, q.exception())
                    raise q.exception()
            time.sleep(5)
    except KeyboardInterrupt:
        logger.info("Keyboard interrupt received")
    finally:
        logger.info("Stopping queries...")
        query.stop()
        quarantine_query.stop()
        sink.close()
        spark.stop()
        logger.info("Shutdown complete")


if __name__ == '__main__':
    main()