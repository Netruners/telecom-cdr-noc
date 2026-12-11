"""
Acceptance Test 4 (unit/streaming verification):
Proves that Spark Structured Streaming drops late events beyond the 5-minute watermark
on end_ts, while Spark Batch retains them for Lambda reconciliation.
"""

import json
import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from streaming.job import add_window_start, deduplicate, parse_and_validate
from batch.deduplication import deduplicate_cdr_records
from batch.ingestion import read_cdr_raw
from batch.reference_validation import validate_cdr_inventory_references
from batch.timestamp_normalization import normalize_cdr_timestamps
from batch.validation import validate_cdr_records


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder.appName("CDR-Late-Data-Tests")
        .master("local[1]")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


def test_streaming_drops_late_event_beyond_watermark_while_batch_recovers(spark, tmp_path):
    """
    1. Streaming processes an on-time event at 00:00:00Z, then an event at 00:10:00Z
       (advancing the 5-minute watermark to 00:05:00Z).
    2. A late event with end_ts=00:02:00Z arrives (>5 min behind watermark 00:05:00Z)
       and is dropped by Streaming.
    3. Batch processes all 3 events and retains the late 00:02:00Z event for reconciliation.
    """
    inv_df = spark.createDataFrame([("CELL0001", "R1")], ["cell_id", "region_id"])
    stream_dir = tmp_path / "stream_input"
    stream_dir.mkdir()
    chk_dir = tmp_path / "chk"

    e1 = {
        "event_id": "E_ONTIME_1", "subscriber_id": "S1", "cell_id": "CELL0001",
        "start_ts": "2025-12-31T23:59:00Z", "end_ts": "2026-01-01T00:00:00Z",
        "outcome": "COMPLETED", "schema_version": 1,
    }
    e2 = {
        "event_id": "E_ADVANCE_WM", "subscriber_id": "S2", "cell_id": "CELL0001",
        "start_ts": "2026-01-01T00:09:00Z", "end_ts": "2026-01-01T00:10:00Z",
        "outcome": "COMPLETED", "schema_version": 1,
    }
    e3_late = {
        "event_id": "E_LATE_DROPPED", "subscriber_id": "S3", "cell_id": "CELL0001",
        "start_ts": "2026-01-01T00:01:00Z", "end_ts": "2026-01-01T00:02:00Z",
        "outcome": "DROPPED", "schema_version": 1,
    }

    # Batch 1: E1 + E2 -> advances watermark to 00:05:00Z
    (stream_dir / "batch1.txt").write_text(
        json.dumps(e1) + "\n" + json.dumps(e2) + "\n", encoding="utf-8"
    )

    raw_stream = spark.readStream.format("text").load(str(stream_dir))
    valid_stream, _ = parse_and_validate(raw_stream, inv_df)
    deduped_stream = add_window_start(deduplicate(valid_stream, "5 minutes"))

    collected_ids = []

    def _collect(df, _batch_id):
        collected_ids.extend([r.event_id for r in df.select("event_id").collect()])

    query = (
        deduped_stream.writeStream.foreachBatch(_collect)
        .option("checkpointLocation", str(chk_dir))
        .outputMode("append")
        .trigger(availableNow=True)
        .start()
    )
    query.awaitTermination()

    # Batch 2: E3 arrives late (00:02:00Z < watermark 00:05:00Z) -> must be dropped by Streaming
    (stream_dir / "batch2.txt").write_text(json.dumps(e3_late) + "\n", encoding="utf-8")
    query2 = (
        deduped_stream.writeStream.foreachBatch(_collect)
        .option("checkpointLocation", str(chk_dir))
        .outputMode("append")
        .trigger(availableNow=True)
        .start()
    )
    query2.awaitTermination()

    assert "E_ONTIME_1" in collected_ids
    assert "E_ADVANCE_WM" in collected_ids
    assert "E_LATE_DROPPED" not in collected_ids

    # Batch pipeline processes all 3 records and MUST retain E_LATE_DROPPED for reconciliation
    batch_raw_file = tmp_path / "all_events.jsonl"
    batch_raw_file.write_text(
        "\n".join([json.dumps(e1), json.dumps(e2), json.dumps(e3_late)]) + "\n",
        encoding="utf-8",
    )
    raw_df = read_cdr_raw(spark, str(batch_raw_file))
    norm_df = normalize_cdr_timestamps(raw_df)
    val_df = validate_cdr_records(
        norm_df,
        scope_start_utc="2026-01-01T00:00:00Z",
        scope_end_utc="2026-01-01T00:20:00Z",
    )
    ref_df = validate_cdr_inventory_references(val_df, inv_df)
    deduped_batch = deduplicate_cdr_records(ref_df).accepted

    batch_ids = {
        r.event_id
        for r in deduped_batch.select(F.col("_parsed.event_id").alias("event_id")).collect()
    }
    assert batch_ids == {"E_ONTIME_1", "E_ADVANCE_WM", "E_LATE_DROPPED"}
