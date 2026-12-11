#!/usr/bin/env python3
"""
Spark Structured Streaming job for CDR processing (Data Contract v1.7).
Reads from Kafka, validates, quarantines invalid rows, deduplicates within watermark,
and writes 11-column clean events to ClickHouse cdr_clean_stream + stream_progress.
"""

import json
import logging
import os
import signal
import tempfile
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Optional

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQueryListener

from streaming.schema import CDR_RAW_SCHEMA, CELL_INVENTORY_SCHEMA, VALID_OUTCOMES
from streaming.sink import get_sink

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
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
    return (
        SparkSession.builder.appName("CDR-Streaming")
        .master(os.getenv("SPARK_MASTER", "local[2]"))
        .config(
            "spark.sql.streaming.checkpointLocation",
            os.getenv("CHECKPOINT_LOCATION", "/data/checkpoints"),
        )
        .config(
            "spark.sql.shuffle.partitions",
            os.getenv("SPARK_SQL_SHUFFLE_PARTITIONS", "8"),
        )
        .config(
            "spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1",
        )
        .config("spark.driver.memory", os.getenv("SPARK_DRIVER_MEMORY", "1g"))
        .config("spark.executor.memory", os.getenv("SPARK_EXECUTOR_MEMORY", "1g"))
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )


def read_cell_inventory(spark: SparkSession, path: str) -> DataFrame:
    """Read static cell inventory CSV and keep only active cells."""
    df = (
        spark.read.option("header", "true")
        .option("inferSchema", "false")
        .schema(CELL_INVENTORY_SCHEMA)
        .csv(path)
    )
    df = df.filter(F.lower(F.trim(F.col("active"))) == "true").select(
        "cell_id", "region_id"
    )
    logger.info("Loaded %d active cells from inventory (%s)", df.count(), path)
    return df


def parse_and_validate(raw_df: DataFrame, cell_inventory: DataFrame):
    """
    Parse JSON, validate records against CDR v1.7 rules, and enrich with cell inventory.
    Returns (valid_df, quarantine_df).
    """
    raw_with_json = raw_df.select(
        F.col("value").cast("string").alias("raw_value"),
        F.from_json(F.col("value").cast("string"), CDR_RAW_SCHEMA).alias("data"),
        F.from_json(F.col("value").cast("string"), "MAP<STRING, STRING>")
        .isNull()
        .alias("_malformed_json"),
    )

    parsed = raw_with_json.select(
        F.col("raw_value"),
        F.col("_malformed_json"),
        F.col("data.event_id").alias("event_id"),
        F.col("data.subscriber_id").alias("subscriber_id"),
        F.col("data.cell_id").alias("cell_id"),
        F.col("data.start_ts").alias("start_ts"),
        F.col("data.end_ts").alias("end_ts"),
        F.col("data.outcome").alias("outcome"),
        F.col("data.schema_version").alias("schema_version"),
    )

    with_timestamps = parsed.withColumn(
        "start_ts_parsed", F.to_timestamp(F.col("start_ts"))
    ).withColumn("end_ts_parsed", F.to_timestamp(F.col("end_ts")))

    validation_checks = with_timestamps.withColumn(
        "reason",
        F.when(F.col("_malformed_json"), "malformed_json")
        .when(
            F.col("event_id").isNull() | (F.trim(F.col("event_id")) == ""),
            "missing_event_id",
        )
        .when(
            F.col("subscriber_id").isNull() | (F.trim(F.col("subscriber_id")) == ""),
            "missing_subscriber_id",
        )
        .when(
            F.col("cell_id").isNull() | (F.trim(F.col("cell_id")) == ""),
            "missing_cell_id",
        )
        .when(F.col("start_ts_parsed").isNull(), "invalid_start_ts")
        .when(F.col("end_ts_parsed").isNull(), "invalid_end_ts")
        .when(
            F.col("outcome").isNull() | (F.trim(F.col("outcome")) == ""),
            "missing_outcome",
        )
        .when(~F.col("outcome").isin(list(VALID_OUTCOMES)), "invalid_outcome")
        .when(F.col("end_ts_parsed") < F.col("start_ts_parsed"), "end_before_start")
        .when(
            F.col("schema_version").isNull() | (F.col("schema_version") != 1),
            "invalid_schema_version",
        )
        .otherwise(None),
    )

    with_inventory = (
        validation_checks.join(
            F.broadcast(cell_inventory.select("cell_id", "region_id")),
            on="cell_id",
            how="left",
        )
        .withColumn(
            "reason",
            F.when(F.col("reason").isNotNull(), F.col("reason"))
            .when(F.col("region_id").isNull(), "unknown_or_inactive_cell")
            .otherwise(None),
        )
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
    """Deduplicate by event_id within watermark on end_ts (event time)."""
    if not valid_df.isStreaming:
        return valid_df.dropDuplicates(["event_id"])

    df_with_watermark = valid_df.withWatermark("end_ts", watermark_delay)
    try:
        deduped = df_with_watermark.dropDuplicatesWithinWatermark(["event_id"])
        logger.info("Using dropDuplicatesWithinWatermark for deduplication")
    except (AttributeError, TypeError) as exc:
        logger.warning(
            "dropDuplicatesWithinWatermark unavailable (%s); falling back to dropDuplicates",
            exc,
        )
        deduped = df_with_watermark.dropDuplicates(["event_id"])
    return deduped


def add_window_start(df: DataFrame) -> DataFrame:
    """Compute 1-minute UTC floor window_start from end_ts (matches ClickHouse toStartOfMinute)."""
    return df.withColumn("window_start", F.date_trunc("minute", F.col("end_ts")))


def _flatten_offsets(offset_json: Optional[str]) -> Dict[str, int]:
    """Flatten Kafka Spark offset JSON ({topic: {part: offset}}) to {'topic:part': int}."""
    if not offset_json:
        return {}
    parsed = json.loads(offset_json)
    flat: Dict[str, int] = {}
    for topic, partitions in parsed.items():
        if isinstance(partitions, dict):
            for part, off in partitions.items():
                flat[f"{topic}:{part}"] = int(off)
    return flat


class PipelineStatsListener(StreamingQueryListener):
    """Track real streaming counts, offsets, watermark, and emit stream_summary.json."""

    def __init__(self, sink, run_id: str, dataset: str = "dev"):
        self.sink = sink
        self.run_id = run_id
        self.dataset = dataset
        self.job_start_time = time.monotonic()
        self._lock = threading.Lock()
        self.total_input_rows = 0
        self.total_valid_rows = 0
        self.total_rejected_rows = 0
        self.last_published_batch_id = 0
        self.max_watermark: Optional[datetime] = None
        self.processed_offsets: Dict[str, int] = {}
        self.target_offsets: Dict[str, int] = {}
        self.last_lag = 0

    @property
    def total_duplicate_rows(self) -> int:
        with self._lock:
            return max(0, self.total_input_rows - self.total_valid_rows - self.total_rejected_rows)

    def record_main_batch(self, batch_id: int, valid_count: int) -> None:
        with self._lock:
            self.total_valid_rows += int(valid_count)
            self.last_published_batch_id = max(self.last_published_batch_id, int(batch_id))

    def record_quarantine_batch(self, rejected_count: int) -> None:
        with self._lock:
            self.total_rejected_rows += int(rejected_count)

    def onQueryStarted(self, event):
        logger.info("Query started: %s (name=%s)", event.id, event.name)

    def onQueryProgress(self, event):
        progress = event.progress
        if progress.name and progress.name != "cdr_main":
            return

        lag_records = 0
        end_flat: Dict[str, int] = {}
        latest_flat: Dict[str, int] = {}
        if progress.sources:
            for source in progress.sources:
                try:
                    end_flat.update(_flatten_offsets(source.endOffset))
                    latest_flat.update(_flatten_offsets(source.latestOffset))
                except Exception as exc:
                    logger.warning("Failed to parse offsets: %s", exc)
        for key, latest_off in latest_flat.items():
            lag_records += max(0, latest_off - end_flat.get(key, 0))

        watermark_str = progress.eventTime.get("watermark") if progress.eventTime else None
        watermark_dt = (
            datetime.fromisoformat(watermark_str.replace("Z", "+00:00"))
            if watermark_str
            else None
        )

        with self._lock:
            self.total_input_rows += int(progress.numInputRows)
            if end_flat:
                self.processed_offsets = end_flat
            if latest_flat:
                self.target_offsets = latest_flat
            self.last_lag = lag_records
            if watermark_dt and (self.max_watermark is None or watermark_dt > self.max_watermark):
                self.max_watermark = watermark_dt

            dup_rows = max(0, self.total_input_rows - self.total_valid_rows - self.total_rejected_rows)
            stats = {
                "run_id": self.run_id,
                "pipeline_type": "streaming",
                "batch_id": progress.batchId,
                "input_rows": int(progress.numInputRows),
                "valid_rows": self.total_valid_rows,
                "rejected_rows": self.total_rejected_rows,
                "duplicate_rows": dup_rows,
                "batch_ms": progress.durationMs.get("triggerExecution", 0) if progress.durationMs else 0,
                "lag_records": lag_records,
                "watermark": watermark_dt,
            }

        self.sink.write_pipeline_stats(stats)

    def onQueryTerminated(self, event):
        logger.info("Query terminated: %s", event.id)

    def build_stream_summary(self, status: str = "SUCCESS") -> Dict[str, Any]:
        """Build stream_summary.json payload compatible with scripts/manage.py reconcile."""
        with self._lock:
            wm = self.max_watermark or datetime.now(timezone.utc)
            wm_utc = wm.astimezone(timezone.utc)
            cutoff_dt = wm_utc.replace(second=0, microsecond=0)
            dup_rows = max(0, self.total_input_rows - self.total_valid_rows - self.total_rejected_rows)
            duration_sec = round(max(0.0, time.monotonic() - self.job_start_time), 3)

            summary: Dict[str, Any] = {
                "run_id": self.run_id,
                "dataset": self.dataset,
                "pipeline_type": "streaming",
                "status": status,
                "quality_status": "PASS" if status == "SUCCESS" else "FAIL",
                "drained": self.last_lag == 0,
                "published_batch_id": self.last_published_batch_id,
                "watermark": wm_utc.strftime("%Y-%m-%dT%H:%M:%SZ"),
                "cutoff": cutoff_dt.strftime("%Y-%m-%dT%H:%M:%SZ"),
                "target_offsets": dict(self.target_offsets),
                "processed_offsets": dict(self.processed_offsets),
                "input_rows": self.total_input_rows,
                "valid_rows": self.total_valid_rows,
                "duplicate_rows": dup_rows,
                "rejected_rows": self.total_rejected_rows,
                "duration_sec": duration_sec,
                "kafka_lag": self.last_lag,
            }

        for env_key, field in (
            ("CDR_RAW_SHA256", "raw_sha256"),
            ("CDR_INVENTORY_SHA256", "inventory_sha256"),
            ("CDR_SCOPE_START", "scope_start"),
            ("CDR_SCOPE_END", "scope_end"),
        ):
            val = os.getenv(env_key, "").strip()
            if val:
                summary[field] = val
        return summary

    def write_stream_summary(self, summary_path: str, status: str = "SUCCESS") -> Dict[str, Any]:
        """Atomically write stream_summary.json and record pipeline_metrics in sink."""
        summary = self.build_stream_summary(status=status)
        out = Path(summary_path)
        out.parent.mkdir(parents=True, exist_ok=True)
        fd, tmp = tempfile.mkstemp(prefix=".stream_summary_", dir=str(out.parent))
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as fh:
                json.dump(summary, fh, ensure_ascii=False, indent=2)
                fh.write("\n")
            os.replace(tmp, out)
        finally:
            if os.path.exists(tmp):
                os.unlink(tmp)

        self.sink.write_pipeline_summary(summary)
        logger.info("Wrote stream summary to %s", summary_path)
        return summary


def foreach_quarantine_batch(
    quarantine_df: DataFrame,
    batch_id: int,
    quarantine_path: str,
    stats_listener: PipelineStatsListener,
) -> None:
    """Write quarantined records as JSON and update rejected_rows counter."""
    count = quarantine_df.count()
    if count > 0:
        quarantine_df.write.mode("append").json(quarantine_path)
    stats_listener.record_quarantine_batch(count)
    logger.debug("Quarantine batch %d: %d rows", batch_id, count)


def foreach_batch_function(
    batch_df: DataFrame,
    batch_id: int,
    sink,
    stats_listener: PipelineStatsListener,
) -> None:
    """Add window_start, write 11-column clean events to sink, and record real counts."""
    global shutdown_requested

    if shutdown_requested:
        logger.info("Shutdown requested, skipping batch %d", batch_id)
        return

    batch_start = time.time()
    events_df = add_window_start(batch_df)
    event_count = events_df.count()

    sink.write_events(events_df, batch_id)
    stats_listener.record_main_batch(batch_id, event_count)

    batch_ms = int((time.time() - batch_start) * 1000)
    logger.info("Batch %d written: %d events in %d ms", batch_id, event_count, batch_ms)


def resolve_inventory_path(dataset: str) -> str:
    """Resolve cell_inventory.csv path for the active dataset."""
    explicit_path = os.getenv("CELL_INVENTORY_PATH", "").strip()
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

    kafka_bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
    kafka_topic = os.getenv("KAFKA_TOPIC", "telecom.cdr.raw")
    starting_offsets = os.getenv("STARTING_OFFSETS", "earliest")
    watermark_delay = os.getenv("WATERMARK_DELAY", "5 minutes")
    trigger_interval = os.getenv("TRIGGER_INTERVAL", "10 seconds")
    checkpoint_location = os.getenv("CHECKPOINT_LOCATION", "/data/checkpoints")
    quarantine_path = os.getenv("QUARANTINE_PATH", "/data/quarantine")
    summary_path = os.getenv("STREAM_SUMMARY_PATH", "/data/output/stream_summary.json")
    dataset = os.getenv("DATASET", "dev")
    run_id = os.getenv("CDR_RUN_ID", f"{dataset}-stream-{int(time.time())}")
    cell_inventory_path = resolve_inventory_path(dataset)

    logger.info("Starting CDR Streaming Job (Data Contract v1.7)")
    logger.info(
        "Config: run_id=%s, dataset=%s, topic=%s, watermark=%s, trigger=%s",
        run_id, dataset, kafka_topic, watermark_delay, trigger_interval,
    )

    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    sink = get_sink()
    cell_inventory = read_cell_inventory(spark, cell_inventory_path)

    raw_stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", kafka_bootstrap)
        .option("subscribe", kafka_topic)
        .option("startingOffsets", starting_offsets)
        .option("failOnDataLoss", "false")
        .load()
    )

    valid_stream, quarantine_stream = parse_and_validate(raw_stream, cell_inventory)
    deduped_stream = deduplicate(valid_stream, watermark_delay)

    stats_listener = PipelineStatsListener(sink, run_id=run_id, dataset=dataset)
    spark.streams.addListener(stats_listener)

    quarantine_query = (
        quarantine_stream.writeStream.queryName("cdr_quarantine")
        .foreachBatch(
            lambda df, bid: foreach_quarantine_batch(df, bid, quarantine_path, stats_listener)
        )
        .option("checkpointLocation", f"{checkpoint_location}/quarantine")
        .outputMode("append")
        .trigger(processingTime=trigger_interval)
        .start()
    )

    query = (
        deduped_stream.writeStream.queryName("cdr_main")
        .foreachBatch(lambda df, bid: foreach_batch_function(df, bid, sink, stats_listener))
        .option("checkpointLocation", f"{checkpoint_location}/main")
        .trigger(processingTime=trigger_interval)
        .outputMode("update")
        .start()
    )

    logger.info("Streaming queries started (cdr_main, cdr_quarantine)")
    final_status = "SUCCESS"

    try:
        while not shutdown_requested:
            for q in spark.streams.active:
                if q.exception():
                    logger.error("Query %s failed: %s", q.name, q.exception())
                    final_status = "FAILED"
                    raise q.exception()
            time.sleep(5)
    except KeyboardInterrupt:
        logger.info("Keyboard interrupt received")
    except Exception:
        final_status = "FAILED"
        raise
    finally:
        logger.info("Stopping queries...")
        query.stop()
        quarantine_query.stop()
        stats_listener.write_stream_summary(summary_path, status=final_status)
        sink.close()
        spark.stop()
        logger.info("Shutdown complete")


if __name__ == "__main__":
    main()