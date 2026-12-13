#!/usr/bin/env python3
"""
Unit tests for CDR v1.7 streaming validation, deduplication, window_start,
real PipelineStatsListener accounting, and stream_summary.json generation.
"""

import json
from types import SimpleNamespace
import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from streaming.job import (
    PipelineStatsListener,
    add_window_start,
    deduplicate,
    parse_and_validate,
    read_cell_inventory,
)
from streaming.schema import CDR_CLEAN_STREAM_COLS


@pytest.fixture(scope="session")
def spark():
    """Create Spark session for tests."""
    spark = (
        SparkSession.builder.appName("CDR-Validation-Tests")
        .master("local[1]")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    yield spark
    spark.stop()


@pytest.fixture
def cell_inventory(spark):
    """Create test active cell inventory."""
    data = [
        ("CELL0001", "R1"),
        ("CELL0002", "R2"),
        ("CELL0003", "R3"),
        ("CELL0004", "R4"),
    ]
    return spark.createDataFrame(data, ["cell_id", "region_id"])


@pytest.fixture
def fixture_records():
    """Create test records matching quality_fixture.jsonl (1 valid, 1 dup, 3 rejected)."""
    valid = {
        "event_id": "C000000001",
        "subscriber_id": "S000000051",
        "cell_id": "CELL0001",
        "start_ts": "2025-12-31T23:58:49Z",
        "end_ts": "2026-01-01T00:00:00Z",
        "outcome": "COMPLETED",
        "schema_version": 1,
    }
    duplicate = valid.copy()
    rejected1 = {**valid, "event_id": "BAD1", "cell_id": "UNKNOWN"}
    rejected2 = {**valid, "event_id": "BAD2", "start_ts": "2099-01-01T00:00:00Z"}
    rejected3 = {**valid, "event_id": "BAD3", "schema_version": 99}
    return [valid, duplicate, rejected1, rejected2, rejected3]


def test_fixture_validation(spark, cell_inventory, fixture_records):
    """Fixture yields 2 pre-dedup valid rows (1 unique + 1 dup) and 3 quarantined rows."""
    raw_rows = [(json.dumps(r),) for r in fixture_records]
    raw_df = spark.createDataFrame(raw_rows, ["value"])

    valid_df, quarantine_df = parse_and_validate(raw_df, cell_inventory)

    assert valid_df.count() == 2
    assert quarantine_df.count() == 3

    reasons = [row.reason for row in quarantine_df.collect()]
    assert "unknown_or_inactive_cell" in reasons
    assert "end_before_start" in reasons
    assert "invalid_schema_version" in reasons


def test_deduplication(spark, cell_inventory, fixture_records):
    """Deduplication removes duplicate event_id."""
    raw_rows = [(json.dumps(r),) for r in fixture_records]
    raw_df = spark.createDataFrame(raw_rows, ["value"])

    valid_df, _ = parse_and_validate(raw_df, cell_inventory)
    deduped = deduplicate(valid_df, "5 minutes")
    assert deduped.count() == 1


def test_add_window_start_and_11_columns(spark, cell_inventory, fixture_records):
    """add_window_start computes 1-minute UTC floor and supports 11-column ClickHouse v1.7 payload."""
    raw_rows = [(json.dumps(r),) for r in fixture_records]
    raw_df = spark.createDataFrame(raw_rows, ["value"])

    valid_df, _ = parse_and_validate(raw_df, cell_inventory)
    deduped = deduplicate(valid_df, "5 minutes")
    events_df = add_window_start(deduped)

    payload = (
        events_df.withColumn("run_id", F.lit("dev-stream-test"))
        .withColumn("batch_id", F.lit(1).cast("long"))
        .select(*CDR_CLEAN_STREAM_COLS)
    )
    rows = payload.collect()
    assert len(rows) == 1
    row = rows[0]
    assert len(payload.columns) == 11
    assert row.event_id == "C000000001"
    assert row.subscriber_id == "S000000051"
    assert row.cell_id == "CELL0001"
    assert row.region_id == "R1"
    assert row.window_start.strftime("%Y-%m-%d %H:%M:%S") == "2026-01-01 00:00:00"
    assert row.outcome == "COMPLETED"
    assert row.schema_version == 1


def test_validation_edge_cases(spark, cell_inventory):
    """Test malformed JSON, missing fields (incl. subscriber_id), invalid timestamps/outcomes, and end < start."""
    r1 = {
        "event_id": None, "subscriber_id": "S1", "cell_id": "CELL0001",
        "start_ts": "2026-01-01T00:00:00Z", "end_ts": "2026-01-01T00:01:00Z",
        "outcome": "COMPLETED", "schema_version": 1,
    }
    r2 = {
        "event_id": "E1", "subscriber_id": "S1", "cell_id": None,
        "start_ts": "2026-01-01T00:00:00Z", "end_ts": "2026-01-01T00:01:00Z",
        "outcome": "COMPLETED", "schema_version": 1,
    }
    r3 = {
        "event_id": "E2", "subscriber_id": "S1", "cell_id": "CELL0001",
        "start_ts": "not-a-timestamp", "end_ts": "2026-01-01T00:01:00Z",
        "outcome": "COMPLETED", "schema_version": 1,
    }
    r4 = {
        "event_id": "E3", "subscriber_id": "S1", "cell_id": "CELL0001",
        "start_ts": "2026-01-01T00:00:00Z", "end_ts": "2026-01-01T00:01:00Z",
        "outcome": "UNKNOWN", "schema_version": 1,
    }
    r5 = {
        "event_id": "E4", "subscriber_id": "S1", "cell_id": "CELL0001",
        "start_ts": "2026-01-01T00:01:00Z", "end_ts": "2026-01-01T00:00:00Z",
        "outcome": "COMPLETED", "schema_version": 1,
    }
    r6 = {
        "event_id": "E5", "subscriber_id": "S1", "cell_id": "CELL0001",
        "start_ts": "2026-01-01T00:00:00.123Z", "end_ts": "2026-01-01T00:01:00+00:00",
        "outcome": "COMPLETED", "schema_version": 1,
    }
    r7 = {
        "event_id": "E6", "subscriber_id": "", "cell_id": "CELL0001",
        "start_ts": "2026-01-01T00:00:00Z", "end_ts": "2026-01-01T00:01:00Z",
        "outcome": "COMPLETED", "schema_version": 1,
    }
    r8 = {
        "event_id": "E7", "subscriber_id": None, "cell_id": "CELL0001",
        "start_ts": "2026-01-01T00:00:00Z", "end_ts": "2026-01-01T00:01:00Z",
        "outcome": "COMPLETED", "schema_version": 1,
    }

    raw_rows = [(json.dumps(r),) for r in [r1, r2, r3, r4, r5, r6, r7, r8]] + [("{not-valid-json",)]
    raw_df = spark.createDataFrame(raw_rows, ["value"])

    valid_df, quarantine_df = parse_and_validate(raw_df, cell_inventory)

    assert valid_df.count() == 1
    assert quarantine_df.count() == 8

    reasons = [row.reason for row in quarantine_df.collect()]
    assert "malformed_json" in reasons
    assert "missing_event_id" in reasons
    assert "missing_cell_id" in reasons
    assert "invalid_start_ts" in reasons
    assert "invalid_outcome" in reasons
    assert "end_before_start" in reasons
    assert reasons.count("missing_subscriber_id") == 2


def test_inactive_cell_rejected(spark, tmp_path):
    """Inactive cells in cell_inventory.csv are filtered out and quarantined."""
    inv_file = tmp_path / "cell_inventory.csv"
    inv_file.write_text(
        "cell_id,region_id,technology,capacity_mbps,active\n"
        "CELL0001,R1,5G,1000,true\n"
        "CELL0002,R2,4G,500,false\n"
    )
    active_inventory = read_cell_inventory(spark, str(inv_file))

    r = {
        "event_id": "E1", "subscriber_id": "S1", "cell_id": "CELL0002",
        "start_ts": "2026-01-01T00:00:00Z", "end_ts": "2026-01-01T00:01:00Z",
        "outcome": "COMPLETED", "schema_version": 1,
    }
    raw_df = spark.createDataFrame([(json.dumps(r),)], ["value"])

    valid_df, quarantine_df = parse_and_validate(raw_df, active_inventory)

    assert valid_df.count() == 0
    assert quarantine_df.count() == 1
    assert quarantine_df.collect()[0].reason == "unknown_or_inactive_cell"


def test_pipeline_stats_listener_and_stream_summary(tmp_path, monkeypatch):
    """PipelineStatsListener tracks real counts and writes manage.py-compatible stream_summary.json."""
    monkeypatch.setenv("STREAM_WRITE_PIPELINE_METRICS", "true")
    recorded = {}

    class DummySink:
        def write_pipeline_stats(self, stats):
            recorded["stats"] = stats

        def write_pipeline_summary(self, summary):
            recorded["summary"] = summary

    listener = PipelineStatsListener(DummySink(), run_id="dev-run-1", dataset="dev")
    event = SimpleNamespace(
        progress=SimpleNamespace(
            name="cdr_main",
            batchId=2,
            numInputRows=5,
            durationMs={"triggerExecution": 120},
            eventTime={"watermark": "2026-01-01T00:05:30Z"},
            sources=[
                SimpleNamespace(
                    endOffset=json.dumps({"telecom.cdr.raw": {"0": 5}}),
                    latestOffset=json.dumps({"telecom.cdr.raw": {"0": 5}}),
                )
            ],
        )
    )
    listener.onQueryProgress(event)
    listener.record_main_batch(batch_id=2, valid_count=1, published_id=2)
    listener.record_quarantine_batch(rejected_count=3)

    summary_path = tmp_path / "stream_summary.json"
    summary = listener.write_stream_summary(str(summary_path), status="SUCCESS")

    assert summary_path.exists()
    loaded = json.loads(summary_path.read_text(encoding="utf-8"))
    assert loaded == summary
    assert loaded["run_id"] == "dev-run-1"
    assert loaded["status"] == "SUCCESS"
    assert loaded["quality_status"] == "PASS"
    assert loaded["drained"] is True
    assert loaded["published_batch_id"] == 2
    assert loaded["watermark"] == "2026-01-01T00:05:30Z"
    assert loaded["cutoff"] == "2026-01-01T00:05:00Z"
    assert loaded["input_rows"] == 5
    assert loaded["valid_rows"] == 1
    assert loaded["rejected_rows"] == 3
    assert loaded["duplicate_rows"] == 1
    assert loaded["target_offsets"] == {"telecom.cdr.raw:0": 5}
    assert loaded["processed_offsets"] == {"telecom.cdr.raw:0": 5}
    assert recorded["summary"]["run_id"] == "dev-run-1"


def test_closed_window_buffer_holds_open_windows(tmp_path):
    """ClosedWindowBuffer publishes only windows with window_end <= watermark (I-01)."""
    from datetime import datetime, timezone
    from streaming.buffer import ClosedWindowBuffer

    buf = ClosedWindowBuffer(str(tmp_path / "buf.db"))
    # Window 00:00 (epoch 1767225600) and Window 00:14 (epoch 1767226440)
    w0 = int(datetime(2026, 1, 1, 0, 0, tzinfo=timezone.utc).timestamp())
    w14 = int(datetime(2026, 1, 1, 0, 14, tzinfo=timezone.utc).timestamp())
    buf.add_events([
        ("E1", w0, "S1", "CELL0001", "R1", "2026-01-01T00:00:00+00:00", "2026-01-01T00:00:30+00:00", "2026-01-01T00:00:00+00:00", "COMPLETED", 1),
        ("E2", w14, "S2", "CELL0001", "R1", "2026-01-01T00:14:00+00:00", "2026-01-01T00:14:30+00:00", "2026-01-01T00:14:00+00:00", "COMPLETED", 1),
    ], spark_batch_id=0)

    published = []

    def _pub(rows, pub_id):
        published.append((pub_id, [r[0] for r in rows]))

    # Watermark at 00:14:59 -> w0 (ends 00:01:00) is closed, w14 (ends 00:15:00) is STILL OPEN
    wm = datetime(2026, 1, 1, 0, 14, 59, tzinfo=timezone.utc)
    last_id, count = buf.publish_closed(wm, _pub, committed_batch_id=0)
    assert last_id == 1
    assert count == 1
    assert published == [(1, ["E1"])]
    assert buf.pending_count() == 1
    buf.close()


def test_stream_summary_computes_snapshot_sha256_fallback(tmp_path):
    """PipelineStatsListener auto-computes raw_sha256 & inventory_sha256 when env vars are unset (I-02)."""
    raw_file = tmp_path / "cdr.jsonl.gz"
    inv_file = tmp_path / "cell_inventory.csv"
    raw_file.write_bytes(b"raw-cdr-bytes")
    inv_file.write_bytes(b"cell_id,region_id\n")

    class DummySink:
        def write_pipeline_stats(self, stats):
            pass

        def write_pipeline_summary(self, summary):
            pass

    listener = PipelineStatsListener(
        DummySink(),
        run_id="dev-run-2",
        dataset="dev",
        raw_path=str(raw_file),
        inventory_path=str(inv_file),
    )
    summary = listener.build_stream_summary(status="SUCCESS")
    assert len(summary["raw_sha256"]) == 64
    assert len(summary["inventory_sha256"]) == 64
    assert summary["scope_start"] == "2026-01-01T00:00:00Z"
    assert summary["scope_end"] == "2026-01-01T00:20:00Z"


if __name__ == "__main__":
    pytest.main([__file__, "-v"])