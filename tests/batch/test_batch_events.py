import json
from types import SimpleNamespace

import pytest
from pyspark.sql import SparkSession, functions as F

from batch.events import (BATCH_EVENT_DTYPES, build_batch_events,
                          select_batch_windows, validate_batch_events)
from batch.ingestion import read_cdr_raw, read_cell_inventory_raw
from batch.timestamp_normalization import normalize_cdr_timestamps
from batch.validation import validate_cdr_records
from batch.reference_validation import (validate_cell_inventory,
    build_trusted_inventory_reference, validate_cdr_inventory_references)
from batch.deduplication import deduplicate_cdr_records
from batch.silver import publish_silver


@pytest.fixture(scope="module")
def spark():
    session = (SparkSession.builder.master("local[2]").appName("Batch-Contract-1.7")
               .config("spark.sql.session.timeZone", "UTC")
               .config("spark.sql.shuffle.partitions", "2")
               .config("spark.ui.enabled", "false").getOrCreate())
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


def record(event_id, **changes):
    row = dict(event_id=event_id, subscriber_id=" S1 ", cell_id="CELL1",
               start_ts="2025-12-31T23:59:59Z", end_ts="2026-01-01T00:00:00Z",
               outcome="COMPLETED", schema_version=1)
    row.update(changes)
    return row


def pipeline(spark, tmp_path, records):
    source = tmp_path / "events.jsonl"
    source.write_text("\n".join(r if isinstance(r, str) else json.dumps(r)
                                for r in records) + ("\n" if records else ""))
    inventory_file = tmp_path / "inventory.csv"
    inventory_file.write_text("cell_id,region_id,technology,capacity_mbps,active\nCELL1,R1,4G,100,false\n")
    inventory = build_trusted_inventory_reference(
        validate_cell_inventory(read_cell_inventory_raw(spark, str(inventory_file))))
    validated = validate_cdr_records(normalize_cdr_timestamps(read_cdr_raw(spark, str(source))),
        scope_start_utc="2026-01-01T00:00:00Z", scope_end_utc="2026-01-01T00:20:00Z")
    validated = validate_cdr_inventory_references(validated, inventory)
    result = deduplicate_cdr_records(validated)
    return result, inventory


def test_nine_columns_boundaries_and_validation_before_dedup(spark, tmp_path):
    first = record("E1", end_ts="2026-01-01T00:02:59.999Z")
    records = [first, json.dumps(dict(reversed(list(first.items())))),
               record("E2", start_ts="2026-01-01T00:03:00+00:00",
                      end_ts="2026-01-01T00:03:00+00:00", outcome="FAILED"),
               record("E1", schema_version=99),
               record("BAD-MS", end_ts="2026-01-01T00:04:00.1234Z"),
               record("OUT", end_ts="2026-01-01T00:20:00Z"),
               record("UNKNOWN", cell_id="UNKNOWN"), "not-json"]
    result, inventory = pipeline(spark, tmp_path, records)
    events = build_batch_events(result.accepted, inventory, expected_rows=2)
    assert events.dtypes == BATCH_EVENT_DTYPES
    rows = {r.event_id: r for r in events.withColumn(
        "window_start", F.date_format("window_start", "yyyy-MM-dd HH:mm:ss")).collect()}
    assert rows["E1"].window_start == "2026-01-01 00:02:00"
    assert rows["E1"].end_ts.microsecond == 999000
    assert rows["E1"].start_ts.year == 2025
    assert rows["E1"].subscriber_id == " S1 "  # no hidden trim
    assert rows["E1"].region_id == "R1"  # inactive inventory is still eligible
    assert rows["E2"].start_ts == rows["E2"].end_ts
    assert rows["E2"].window_start == "2026-01-01 00:03:00"
    assert result.duplicates.count() == 1
    assert result.conflicts.count() == 0
    rejected = result.ineligible.collect()
    assert len(rejected) == 5
    reasons = {r._parsed.event_id: r.validation_errors for r in rejected}
    assert "BAD_TIMESTAMP" in reasons["BAD-MS"]
    assert "OUT_OF_RANGE" in reasons["OUT"]
    assert "UNKNOWN_CELL" in reasons["UNKNOWN"]
    assert "UNSUPPORTED_SCHEMA" in reasons["E1"]
    selected = select_batch_windows(events, start_utc="2026-01-01T00:03:00Z",
                                    end_utc="2026-01-01T00:04:00Z")
    assert [r.event_id for r in selected.collect()] == ["E2"]
    # Full-snapshot classification is unchanged by target selection.
    assert events.count() == 2
    with pytest.raises(ValueError, match="minute-aligned"):
        select_batch_windows(events, start_utc="2026-01-01T00:03:01Z",
                             end_utc="2026-01-01T00:04:00Z")


def test_enrichment_fails_closed_and_output_guards(spark, tmp_path):
    result, inventory = pipeline(spark, tmp_path, [record("E1")])
    for broken in (inventory.limit(0), inventory.unionByName(inventory)):
        with pytest.raises(ValueError, match="verification failed"):
            build_batch_events(result.accepted, broken, expected_rows=1)
    events = build_batch_events(result.accepted, inventory, expected_rows=1)
    invalid_frames = [events.unionByName(events),
        events.withColumn("subscriber_id", F.lit(None).cast("string")),
        events.withColumn("window_start", F.col("end_ts") + F.expr("INTERVAL 1 SECOND")),
        events.withColumn("end_ts", F.col("end_ts") + F.expr("INTERVAL 1 MICROSECOND")),
        events.withColumn("outcome", F.lit("OTHER")),
        events.withColumn("schema_version", F.lit(2))]
    for broken in invalid_frames:
        with pytest.raises(ValueError, match="verification failed"):
            validate_batch_events(broken, 1)
    with pytest.raises(ValueError, match="schema"):
        validate_batch_events(events.select(*reversed(events.columns)), 1)


@pytest.mark.parametrize("empty", [False, True])
def test_local_parquet_publish_retry_and_schema_version(spark, tmp_path, empty):
    result, inventory = pipeline(spark, tmp_path, [] if empty else [record("E1")])
    count = 0 if empty else 1
    classification = SimpleNamespace(deduplication=result,
        inputs=SimpleNamespace(trusted_inventory=inventory),
        counts=SimpleNamespace(accepted_rows=count))
    batch_result = SimpleNamespace(quality=SimpleNamespace(report={"quality_verdict": "PASS"}),
        quarantine=SimpleNamespace(classification=classification))
    metadata = SimpleNamespace(dataset="fixture", run_id="contract17",
        raw_snapshot_id="snapshot", raw_snapshot_sha256="a"*64, inventory_sha256="b"*64,
        scope_start_utc="2026-01-01T00:00:00Z", scope_end_utc="2026-01-01T00:20:00Z")
    root = str(tmp_path / "silver")
    first = publish_silver(batch_result, metadata, root)
    output = spark.read.parquet(first["events_path"])
    validate_batch_events(output, count)
    assert not first["reused_existing"]
    retry = publish_silver(batch_result, metadata, root)
    assert retry["reused_existing"]
    manifest = tmp_path / "silver/dataset=fixture/run_id=contract17/_silver_manifest.json"
    saved = json.loads(manifest.read_text())
    assert saved["schema_version"] == 2 and saved["batch_contract_version"] == "1.7"
    if not empty:
        # Same schema/count and valid values must not hide changed payload.
        original_rows = output.collect()
        for field in ("subscriber_id", "event_id"):
            modified = spark.createDataFrame(original_rows, output.schema).withColumn(
                field, F.lit("CHANGED_VALUE"))
            modified.write.mode("overwrite").parquet(first["events_path"])
            with pytest.raises(ValueError, match="content does not match"):
                publish_silver(batch_result, metadata, root)

    # An old manifest cannot silently adopt the new payload.
    saved["schema_version"] = 1
    # Use Hadoop so its local CRC sidecar is updated as well.
    jpath = spark.sparkContext._jvm.org.apache.hadoop.fs.Path(str(manifest))
    fs = jpath.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    stream = fs.create(jpath, True)
    try:
        stream.writeBytes(json.dumps(saved))
    finally:
        stream.close()
    with pytest.raises(ValueError, match="does not match"):
        publish_silver(batch_result, metadata, root)
