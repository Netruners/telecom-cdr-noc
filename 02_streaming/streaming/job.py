#!/usr/bin/env python3
"""
Spark Structured Streaming job for CDR processing (Data Contract v1.7).
Reads from Kafka, validates, quarantines invalid rows, deduplicates within watermark,
buffers events until their 1-minute UTC window closes (window_end <= watermark),
and writes 11-column clean events to ClickHouse cdr_clean_stream + stream_progress.
"""

import hashlib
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

from streaming.audit import StreamAuditStore
from streaming.buffer import ClosedWindowBuffer
from streaming.committed import read_committed, publish_tick
from streaming.schema import CDR_RAW_SCHEMA, CELL_INVENTORY_SCHEMA, VALID_OUTCOMES
from streaming.sink import get_sink

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
)
logger = logging.getLogger(__name__)

# Global for graceful shutdown
shutdown_requested = False

DEFAULT_SCOPES = {
    "dev": ("2026-01-01T00:00:00Z", "2026-01-01T00:20:00Z"),
    "standard": ("2026-01-01T00:00:00Z", "2026-01-01T01:40:00Z"),
    "fixture": ("2026-01-01T00:00:00Z", "2026-01-01T00:20:00Z"),
}


def signal_handler(signum, frame):
    global shutdown_requested
    logger.info("Received signal %s, initiating graceful shutdown...", signum)
    shutdown_requested = True


def _sha256_file(path: str) -> Optional[str]:
    p = Path(path)
    if not p.is_file():
        return None
    digest = hashlib.sha256()
    with p.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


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


def _validate_with_inventory(raw_df: DataFrame, cell_inventory: DataFrame) -> DataFrame:
    """Internal shared validation + active cell inventory enrichment."""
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

    return (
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


def parse_and_validate(raw_df: DataFrame, cell_inventory: DataFrame):
    """
    Parse JSON, validate records against CDR v1.7 rules, and enrich with cell inventory.
    Returns (valid_df, quarantine_df).
    """
    with_inventory = _validate_with_inventory(raw_df, cell_inventory)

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


def build_audit_df(raw_df: DataFrame, cell_inventory: DataFrame) -> DataFrame:
    """Build pre-watermark audit projection (event_id, reason, raw_value) for I-07."""
    with_inventory = _validate_with_inventory(raw_df, cell_inventory)
    return with_inventory.select(
        F.col("event_id"),
        F.col("reason"),
        F.coalesce(F.col("raw_value"), F.lit("")).alias("raw_value"),
    )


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

    def __init__(
        self,
        sink,
        run_id: str,
        dataset: str = "dev",
        raw_path: Optional[str] = None,
        inventory_path: Optional[str] = None,
        audit_store: Optional[StreamAuditStore] = None,
    ):
        self.sink = sink
        self.run_id = run_id
        self.dataset = dataset
        self.raw_path = raw_path
        self.inventory_path = inventory_path
        self.audit_store = audit_store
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

    def current_watermark(self) -> Optional[datetime]:
        with self._lock:
            return self.max_watermark

    def record_main_batch(self, valid_count: int, published_id: int = 0, batch_id: int = 0) -> None:
        effective_id = published_id
        with self._lock:
            self.total_valid_rows += int(valid_count)
            if effective_id > 0:
                self.last_published_batch_id = max(self.last_published_batch_id, int(effective_id))

    def record_published_id(self, published_id: int) -> None:
        with self._lock:
            if published_id > 0:
                self.last_published_batch_id = max(self.last_published_batch_id, int(published_id))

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
        """Build stream_summary.json payload compatible with scripts/storage/manage.py reconcile."""
        with self._lock:
            wm = self.max_watermark or datetime.now(timezone.utc)
            wm_utc = wm.astimezone(timezone.utc)
            cutoff_dt = wm_utc.replace(second=0, microsecond=0)
            if self.audit_store is not None and self.audit_store.committed_batches() > 0:
                audit_counts = self.audit_store.get_counts()
                input_rows = audit_counts["input_rows"]
                valid_rows = audit_counts["valid_rows"]
                dup_rows = audit_counts["duplicate_rows"]
                rejected_rows = audit_counts["rejected_rows"]
            else:
                input_rows = self.total_input_rows
                valid_rows = self.total_valid_rows
                rejected_rows = self.total_rejected_rows
                dup_rows = max(0, input_rows - valid_rows - rejected_rows)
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
                "input_rows": input_rows,
                "valid_rows": valid_rows,
                "duplicate_rows": dup_rows,
                "rejected_rows": rejected_rows,
                "duration_sec": duration_sec,
                "kafka_lag": self.last_lag,
            }

        default_start, default_end = DEFAULT_SCOPES.get(self.dataset, ("", ""))
        raw_sha = os.getenv("CDR_RAW_SHA256", "").strip() or (
            _sha256_file(self.raw_path) if self.raw_path else None
        )
        inv_sha = os.getenv("CDR_INVENTORY_SHA256", "").strip() or (
            _sha256_file(self.inventory_path) if self.inventory_path else None
        )
        scope_start = os.getenv("CDR_SCOPE_START", "").strip() or default_start
        scope_end = os.getenv("CDR_SCOPE_END", "").strip() or default_end

        if raw_sha:
            summary["raw_sha256"] = raw_sha
        if inv_sha:
            summary["inventory_sha256"] = inv_sha
        if scope_start:
            summary["scope_start"] = scope_start
        if scope_end:
            summary["scope_end"] = scope_end
        return summary

    def write_stream_summary(self, summary_path: str, status: str = "SUCCESS") -> Dict[str, Any]:
        """Atomically write stream_summary.json and optionally record pipeline_metrics."""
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

        if os.getenv("STREAM_WRITE_PIPELINE_METRICS", "false").lower() == "true":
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


def foreach_audit_batch(
    audit_df: DataFrame,
    batch_id: int,
    audit_store: StreamAuditStore,
) -> None:
    """Commit pre-watermark valid/duplicate/rejected counts idempotently via toLocalIterator (I-07)."""
    valid_ids = []
    rejected_rows = []
    for row in audit_df.toLocalIterator():
        if row["reason"] is None:
            valid_ids.append(row["event_id"])
        else:
            rejected_rows.append((row["reason"], row["raw_value"]))
    counts = audit_store.record_microbatch(batch_id, valid_ids, rejected_rows)
    logger.debug("Audit batch %d committed: %s", batch_id, counts)


def foreach_batch_function(
    batch_df: DataFrame,
    batch_id: int,
    sink,
    stats_listener: PipelineStatsListener,
    window_buffer: Optional[ClosedWindowBuffer] = None,
    pace_seconds: float = 0.0,
) -> None:
    """
    Stage the entire batch; buffered publication is owned by the driver loop.
    """
    # Do not return success for a batch that was never staged.
    batch_start = time.time()
    events_df = add_window_start(batch_df)

    if window_buffer is None:
        event_count = events_df.count()
        sink.write_events(events_df, batch_id)
        stats_listener.record_main_batch(event_count, published_id=batch_id)
        batch_ms = int((time.time() - batch_start) * 1000)
        logger.info("Batch %d written directly: %d events in %d ms", batch_id, event_count, batch_ms)
        return

    staged_rows = []
    for r in events_df.select(
        "event_id", "subscriber_id", "cell_id", "region_id",
        "start_ts", "end_ts", "window_start", "outcome", "schema_version",
    ).toLocalIterator():
        ws_dt = r.window_start
        if ws_dt.tzinfo is None:
            ws_dt = ws_dt.replace(tzinfo=timezone.utc)
        staged_rows.append((
            r.event_id,
            r.subscriber_id,
            r.cell_id,
            r.region_id,
            r.start_ts.isoformat(),
            r.end_ts.isoformat(),
            ws_dt.isoformat(),
            r.outcome,
            int(r.schema_version),
        ))

    rows_for_db = [
        (row[0], int(datetime.fromisoformat(row[6]).timestamp()), *row[1:])
        for row in staged_rows
    ]
    window_buffer.add_events(rows_for_db, spark_batch_id=batch_id)
    stats_listener.record_main_batch(len(staged_rows))
    logger.info("Batch %d staged=%d (pending=%d)", batch_id, len(staged_rows),
                window_buffer.pending_count())


def resolve_input_file(dataset: str, filename: str) -> str:
    """Resolve input file path for the active dataset."""
    for candidate in (
        f"/data/input/{dataset}/{filename}",
        f"/data/{dataset}/{filename}",
        f"/data/{filename}",
    ):
        if os.path.exists(candidate):
            return candidate
    return f"/data/input/{dataset}/{filename}"


def resolve_inventory_path(dataset: str) -> str:
    """Resolve cell_inventory.csv path for the active dataset."""
    explicit_path = os.getenv("CELL_INVENTORY_PATH", "").strip()
    if explicit_path:
        return explicit_path
    return resolve_input_file(dataset, "cell_inventory.csv")


def main():
    global shutdown_requested

    signal.signal(signal.SIGTERM, signal_handler)
    signal.signal(signal.SIGINT, signal_handler)

    dataset = os.getenv("DATASET", "dev").strip() or "dev"
    expected_db = f"telecom_{dataset}"
    configured_db = os.getenv("CLICKHOUSE_DATABASE", expected_db).strip()
    if configured_db != expected_db:
        raise ValueError(
            f"Dataset/DB mismatch (I-16): DATASET={dataset} requires CLICKHOUSE_DATABASE={expected_db}, got {configured_db}"
        )

    kafka_bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
    kafka_topic = os.getenv("KAFKA_TOPIC", "telecom.cdr.raw")
    fail_on_data_loss = os.getenv("KAFKA_FAIL_ON_DATA_LOSS", "true").lower()
    starting_offsets = os.getenv("STARTING_OFFSETS", "earliest")
    watermark_delay = os.getenv("WATERMARK_DELAY", "5 minutes")
    trigger_interval = os.getenv("TRIGGER_INTERVAL", "10 seconds")
    checkpoint_location = os.getenv("CHECKPOINT_LOCATION", "/data/checkpoints")
    quarantine_path = os.getenv("QUARANTINE_PATH", "/data/quarantine")
    summary_path = os.getenv("STREAM_SUMMARY_PATH", "/data/output/stream_summary.json")
    run_id = os.getenv("CDR_RUN_ID", f"{dataset}-stream-{int(time.time())}")
    pub_mode = os.getenv("PUBLICATION_MODE", "performance").lower()
    pace_seconds = (
        float(os.getenv("WINDOW_PUBLISH_INTERVAL_SECONDS", "0"))
        if pub_mode == "demo"
        else 0.0
    )
    use_window_buffer = os.getenv("STREAM_CLOSE_WINDOW_BUFFER", "true").lower() == "true"
    buffer_db_path = os.getenv("STREAM_BUFFER_DB", f"{checkpoint_location}/window_buffer.db")
    use_audit = os.getenv("STREAM_AUDIT_ENABLED", "true").lower() == "true"
    audit_db_path = os.getenv("STREAM_AUDIT_DB", f"{checkpoint_location}/audit.db")

    cell_inventory_path = resolve_inventory_path(dataset)
    raw_input_path = resolve_input_file(dataset, "cdr.jsonl.gz")

    Path(summary_path).unlink(missing_ok=True)
    (Path(checkpoint_location) / "finish_publication.json").unlink(missing_ok=True)
    logger.info("Starting CDR Streaming Job (Data Contract v1.7)")
    logger.info(
        "Config: run_id=%s, dataset=%s, db=%s, topic=%s, failOnDataLoss=%s, mode=%s, pace=%.1fs",
        run_id, dataset, expected_db, kafka_topic, fail_on_data_loss, pub_mode, pace_seconds,
    )

    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    sink = get_sink()
    window_buffer = ClosedWindowBuffer(buffer_db_path) if use_window_buffer else None
    audit_store = StreamAuditStore(audit_db_path) if use_audit else None
    cell_inventory = read_cell_inventory(spark, cell_inventory_path)

    raw_stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", kafka_bootstrap)
        .option("subscribe", kafka_topic)
        .option("startingOffsets", starting_offsets)
        .option("failOnDataLoss", fail_on_data_loss)
        .load()
    )

    valid_stream, quarantine_stream = parse_and_validate(raw_stream, cell_inventory)
    deduped_stream = deduplicate(valid_stream, watermark_delay)
    audit_stream = build_audit_df(raw_stream, cell_inventory) if audit_store is not None else None

    stats_listener = PipelineStatsListener(
        sink,
        run_id=run_id,
        dataset=dataset,
        raw_path=raw_input_path,
        inventory_path=cell_inventory_path,
        audit_store=audit_store,
    )
    spark.streams.addListener(stats_listener)

    audit_query = None
    if audit_stream is not None and audit_store is not None:
        audit_query = (
            audit_stream.writeStream.queryName("cdr_audit")
            .foreachBatch(lambda df, bid: foreach_audit_batch(df, bid, audit_store))
            .option("checkpointLocation", f"{checkpoint_location}/audit")
            .outputMode("append")
            .trigger(processingTime=trigger_interval)
            .start()
        )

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
        .foreachBatch(
            lambda df, bid: foreach_batch_function(
                df, bid, sink, stats_listener,
                window_buffer=window_buffer, pace_seconds=pace_seconds,
            )
        )
        .option("checkpointLocation", f"{checkpoint_location}/main")
        .trigger(processingTime=trigger_interval)
        .outputMode("update")
        .start()
    )

    logger.info("Streaming queries started (cdr_main, cdr_quarantine, cdr_audit=%s)", bool(audit_query))
    final_status = "FAILED"
    main_checkpoint = Path(checkpoint_location) / "main"
    finish_request = Path(checkpoint_location) / "finish_publication.json"

    clean_loop_exit = False
    try:
        while not shutdown_requested:
            for q in (query, quarantine_query, audit_query):
                if q is not None:
                    if q.exception():
                        raise q.exception()
                    if not q.isActive:
                        raise RuntimeError(f"Query {q.name} stopped unexpectedly")
            if window_buffer is not None:
                state = read_committed(main_checkpoint)
                pub_id, rows = publish_tick(window_buffer, state, sink.write_event_rows, pace_seconds)
                stats_listener.record_published_id(pub_id)
                if rows:
                    logger.info("Live publication id=%d rows=%d pending=%d", pub_id, rows, window_buffer.pending_count())
                    continue  # performance mode can drain without a sleep between windows
            time.sleep(0.5)
        clean_loop_exit = True
    finally:
        logger.info("Stopping queries...")
        try:
            query.stop()
            quarantine_query.stop()
            if audit_query is not None:
                audit_query.stop()
            # Only the managed finish command may authorize the final next watermark.
            # A manual stop is not proof that the producer's input is frozen/drained.
            if clean_loop_exit and shutdown_requested and finish_request.is_file():
                request = json.loads(finish_request.read_text())
                state = read_committed(main_checkpoint)
                audit_state = read_committed(Path(checkpoint_location) / "audit")
                target = request["target_offsets"]
                if (request["run_id"] != run_id or not target or state is None or audit_state is None
                        or state.offsets != target or audit_state.offsets != target):
                    raise RuntimeError("Final committed offsets do not equal frozen target")
                if window_buffer is not None:
                    while window_buffer.eligible_count(state.next_watermark):
                        pub_id, rows = publish_tick(window_buffer, state, sink.write_event_rows, pace_seconds, final=True)
                        stats_listener.record_published_id(pub_id)
                        if rows:
                            logger.info("Final publication id=%d rows=%d pending=%d", pub_id, rows, window_buffer.pending_count())
                        else:
                            time.sleep(0.5)
                    stats_listener.record_published_id(window_buffer.last_published_id())
                with stats_listener._lock:
                    stats_listener.max_watermark = state.next_watermark
                    stats_listener.processed_offsets = dict(state.offsets)
                    stats_listener.target_offsets = dict(target)
                    stats_listener.last_lag = 0
                final_status = "SUCCESS"
                finish_request.unlink()
            stats_listener.write_stream_summary(summary_path, status=final_status)
        finally:
            if window_buffer is not None:
                window_buffer.close()
            if audit_store is not None:
                audit_store.close()
            sink.close()
            spark.stop()
        logger.info("Shutdown complete (status=%s)", final_status)


if __name__ == "__main__":
    main()