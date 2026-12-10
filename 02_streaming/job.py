#!/usr/bin/env python3
"""
Spark Structured Streaming job for CDR processing.
Reads from Kafka, validates, quarantines invalid rows, deduplicates within watermark,
and aggregates stateful 1-minute tumbling windows on end_ts (UTC).
"""

import json
import logging
import os
import signal
import time
from datetime import datetime, timezone

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQueryListener

from schema import (
    CDR_RAW_SCHEMA, CELL_INVENTORY_SCHEMA, VALID_OUTCOMES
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
    """Create Spark session with Kafka package and UTC session timezone."""
    return SparkSession.builder \
        .appName("CDR-Streaming") \
        .master(os.getenv('SPARK_MASTER', 'local[2]')) \
        .config("spark.sql.streaming.checkpointLocation", os.getenv('CHECKPOINT_LOCATION', '/data/checkpoints')) \
        .config("spark.sql.shuffle.partitions", os.getenv('SPARK_SQL_SHUFFLE_PARTITIONS', '8')) \
        .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1") \
        .config("spark.driver.memory", os.getenv('SPARK_DRIVER_MEMORY', '1g')) \
        .config("spark.executor.memory", os.getenv('SPARK_EXECUTOR_MEMORY', '1g')) \
        .config("spark.sql.session.timeZone", "UTC") \
        .getOrCreate()


def read_cell_inventory(spark: SparkSession, path: str) -> DataFrame:
    """Read static cell inventory CSV and keep only active cells."""
    df = spark.read \
        .option("header", "true") \
        .option("inferSchema", "false") \
        .schema(CELL_INVENTORY_SCHEMA) \
        .csv(path)

    df = df.filter(F.lower(F.trim(F.col("active"))) == "true") \
           .select("cell_id", "region_id")

    logger.info("Loaded %d active cells from inventory (%s)", df.count(), path)
    return df


def parse_and_validate(raw_df: DataFrame, cell_inventory: DataFrame):
    """
    Parse JSON, validate records against CDR business rules, and enrich with cell inventory.
    Returns (valid_df, quarantine_df).
    """
    raw_with_json = raw_df.select(
        F.col("value").cast("string").alias("raw_value"),
        F.from_json(F.col("value").cast("string"), CDR_RAW_SCHEMA).alias("data"),
    )

    parsed = raw_with_json.select(
        F.col("raw_value"),
        F.col("data").isNull().alias("_malformed_json"),
        F.col("data.event_id").alias("event_id"),
        F.col("data.subscriber_id").alias("subscriber_id"),
        F.col("data.cell_id").alias("cell_id"),
        F.col("data.start_ts").alias("start_ts"),
        F.col("data.end_ts").alias("end_ts"),
        F.col("data.outcome").alias("outcome"),
        F.col("data.schema_version").alias("schema_version"),
    )

    # ISO-8601 UTC parsing (supports both Z, fractional seconds, and +00:00 offsets)
    with_timestamps = parsed.withColumn(
        "start_ts_parsed", F.to_timestamp(F.col("start_ts"))
    ).withColumn(
        "end_ts_parsed", F.to_timestamp(F.col("end_ts"))
    )

    # Validation checks (ordered by specificity)
    validation_checks = with_timestamps.withColumn(
        "reason",
        F.when(F.col("_malformed_json"), "malformed_json")
        .when(F.col("event_id").isNull() | (F.trim(F.col("event_id")) == ""), "missing_event_id")
        .when(F.col("cell_id").isNull() | (F.trim(F.col("cell_id")) == ""), "missing_cell_id")
        .when(F.col("start_ts_parsed").isNull(), "invalid_start_ts")
        .when(F.col("end_ts_parsed").isNull(), "invalid_end_ts")
        .when(F.col("outcome").isNull() | (F.trim(F.col("outcome")) == ""), "missing_outcome")
        .when(~F.col("outcome").isin(list(VALID_OUTCOMES)), "invalid_outcome")
        .when(F.col("end_ts_parsed") < F.col("start_ts_parsed"), "end_before_start")
        .when(F.col("schema_version").isNull() | (F.col("schema_version") != 1), "invalid_schema_version")
        .otherwise(None)
    )

    # Broadcast-friendly left join with active cell inventory
    with_inventory = validation_checks.join(
        F.broadcast(cell_inventory.select("cell_id", "region_id")),
        on="cell_id",
        how="left"
    ).withColumn(
        "reason",
        F.when(F.col("reason").isNotNull(), F.col("reason"))
        .when(F.col("region_id").isNull(), "unknown_or_inactive_cell")
        .otherwise(None)
    )

    valid_df = with_inventory.filter(F.col("reason").isNull()).select(
        F.col("event_id"),
        F.col("subscriber_id"),
        F.col("cell_id"),
        F.col("start_ts_parsed").alias("start_ts"),
        F.col("end_ts_parsed").alias("end_ts"),
        F.col("outcome"),
        F.col("schema_version"),
        F.col("region_id"),
    )

    quarantine_df = with_inventory.filter(F.col("reason").isNotNull()).select(
        F.coalesce(F.col("raw_value"), F.lit("")).alias("raw_value"),
        F.col("reason"),
        F.current_timestamp().alias("received_at"),
    )

    return valid_df, quarantine_df


def deduplicate(valid_df: DataFrame, watermark_delay: str) -> DataFrame:
    """
    Deduplicate by event_id within watermark on end_ts (event time).
    """
    df_with_watermark = valid_df.withWatermark("end_ts", watermark_delay)

    try:
        deduped = df_with_watermark.dropDuplicatesWithinWatermark(["event_id"])
        logger.info("Using dropDuplicatesWithinWatermark for deduplication")
    except (AttributeError, TypeError) as e:
        logger.warning("dropDuplicatesWithinWatermark unavailable (%s); falling back to dropDuplicates", e)
        deduped = df_with_watermark.dropDuplicates(["event_id"])

    return deduped


def aggregate_windows(deduped_df: DataFrame) -> DataFrame:
    """
    Stateful 1-minute tumbling window aggregation on end_ts (UTC).
    Must be applied to the streaming DataFrame before writeStream (outputMode='update')
    so counts accumulate properly across micro-batches.
    """
    windowed = deduped_df.groupBy(
        F.window(F.col("end_ts"), "1 minute").alias("window"),
        F.col("cell_id"),
        F.col("region_id")
    ).agg(
        F.sum(F.when(F.col("outcome") == "COMPLETED", 1).otherwise(0)).alias("completed"),
        F.sum(F.when(F.col("outcome") == "DROPPED", 1).otherwise(0)).alias("dropped"),
        F.sum(F.when(F.col("outcome") == "FAILED", 1).otherwise(0)).alias("failed"),
    )

    return windowed.select(
        F.col("cell_id"),
        F.col("window.start").alias("start_window"),
        F.col("region_id"),
        F.col("completed").cast("long"),
        F.col("dropped").cast("long"),
        F.col("failed").cast("long"),
    )


class PipelineStatsListener(StreamingQueryListener):
    """Listener to capture per-batch streaming progress and write stats to sink."""

    def __init__(self, sink):
        self.sink = sink

    def onQueryStarted(self, event):
        logger.info("Query started: %s", event.id)

    def onQueryProgress(self, event):
        progress = event.progress

        lag_records = 0
        if progress.sources:
            for source in progress.sources:
                if source.endOffset and source.latestOffset:
                    try:
                        end_dict = json.loads(source.endOffset)
                        latest_dict = json.loads(source.latestOffset)
                        for topic, partitions in latest_dict.items():
                            if topic in end_dict:
                                for part, latest_off in partitions.items():
                                    end_off = end_dict[topic].get(part, 0)
                                    lag_records += max(0, latest_off - end_off)
                    except Exception as e:
                        logger.warning("Failed to parse offsets: %s", e)

        watermark_str = progress.eventTime.get("watermark") if progress.eventTime else None
        watermark_dt = (
            datetime.fromisoformat(watermark_str.replace("Z", "+00:00"))
            if watermark_str
            else None
        )

        stats = {
            "ts": datetime.now(timezone.utc),
            "batch_id": progress.batchId,
            "input_rows": progress.numInputRows,
            "valid_rows": progress.numInputRows,
            "rejected_rows": 0,
            "duplicate_rows": 0,
            "batch_ms": progress.durationMs.get("triggerExecution", 0) if progress.durationMs else 0,
            "lag_records": lag_records,
            "watermark": watermark_dt,
        }

        self.sink.write_pipeline_stats(stats)
        logger.info(
            "Batch %d progress: input=%d, lag=%d, watermark=%s",
            progress.batchId, progress.numInputRows, lag_records, watermark_str or "N/A"
        )

    def onQueryTerminated(self, event):
        logger.info("Query terminated: %s", event.id)


def foreach_batch_function(aggregated_df: DataFrame, batch_id: int, sink):
    """Write stateful aggregated window updates for each micro-batch to the configured sink."""
    global shutdown_requested

    if shutdown_requested:
        logger.info("Shutdown requested, skipping batch %d", batch_id)
        return

    if aggregated_df.isEmpty():
        logger.debug("Batch %d: empty", batch_id)
        return

    batch_start = time.time()

    # Monotonic version for ClickHouse ReplacingMergeTree(version)
    version = int(time.time() * 1000) * 1000 + batch_id
    aggregated_with_version = aggregated_df.withColumn("version", F.lit(version))
    metrics_count = aggregated_with_version.count()

    try:
        sink.write_metrics(aggregated_with_version, batch_id)
    except Exception as e:
        logger.error("Sink write failed for batch %d: %s", batch_id, e)
        raise

    batch_ms = int((time.time() - batch_start) * 1000)
    logger.info("Batch %d written: %d windows in %d ms", batch_id, metrics_count, batch_ms)


def resolve_inventory_path(dataset: str) -> str:
    """Resolve cell_inventory.csv path for the active dataset."""
    explicit_path = os.getenv('CELL_INVENTORY_PATH', '').strip()
    if explicit_path:
        return explicit_path
    for candidate in (
        f"/data/input/{dataset}/cell_inventory.csv",
        f"/data/{dataset}/cell_inventory.csv",
        "/data/cell_inventory.csv",
    ):
        if os.path.exists(candidate):
            return candidate
    return f"/data/input/{dataset}/cell_inventory.csv"


def main():
    global shutdown_requested

    signal.signal(signal.SIGTERM, signal_handler)
    signal.signal(signal.SIGINT, signal_handler)

    kafka_bootstrap = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'kafka:9092')
    kafka_topic = os.getenv('KAFKA_TOPIC', 'telecom.cdr.raw')
    starting_offsets = os.getenv('STARTING_OFFSETS', 'earliest')
    watermark_delay = os.getenv('WATERMARK_DELAY', '5 minutes')
    trigger_interval = os.getenv('TRIGGER_INTERVAL', '10 seconds')
    checkpoint_location = os.getenv('CHECKPOINT_LOCATION', '/data/checkpoints')
    quarantine_path = os.getenv('QUARANTINE_PATH', '/data/quarantine')
    dataset = os.getenv('DATASET', 'dev')
    cell_inventory_path = resolve_inventory_path(dataset)

    logger.info("Starting CDR Streaming Job")
    logger.info("Config: topic=%s, watermark=%s, trigger=%s, checkpoint=%s",
                kafka_topic, watermark_delay, trigger_interval, checkpoint_location)
    logger.info("Dataset: %s, inventory: %s", dataset, cell_inventory_path)

    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    sink = get_sink()
    cell_inventory = read_cell_inventory(spark, cell_inventory_path)

    raw_stream = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", kafka_bootstrap) \
        .option("subscribe", kafka_topic) \
        .option("startingOffsets", starting_offsets) \
        .option("failOnDataLoss", "false") \
        .load()

    valid_stream, quarantine_stream = parse_and_validate(raw_stream, cell_inventory)

    quarantine_query = quarantine_stream.writeStream \
        .format("json") \
        .option("path", quarantine_path) \
        .option("checkpointLocation", f"{checkpoint_location}/quarantine") \
        .outputMode("append") \
        .trigger(processingTime=trigger_interval) \
        .start()

    logger.info("Quarantine stream started")

    deduped_stream = deduplicate(valid_stream, watermark_delay)
    aggregated_stream = aggregate_windows(deduped_stream)

    stats_listener = PipelineStatsListener(sink)
    spark.streams.addListener(stats_listener)

    query = aggregated_stream.writeStream \
        .foreachBatch(lambda df, bid: foreach_batch_function(df, bid, sink)) \
        .option("checkpointLocation", f"{checkpoint_location}/main") \
        .trigger(processingTime=trigger_interval) \
        .outputMode("update") \
        .start()

    logger.info("Main streaming query started")

    try:
        while not shutdown_requested:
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