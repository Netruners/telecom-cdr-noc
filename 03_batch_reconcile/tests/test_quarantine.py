
import json
import os
import time
from datetime import datetime

import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from batch.ingestion import read_cdr_raw
from batch.timestamp_normalization import normalize_cdr_timestamps
from batch.validation import validate_cdr_records
from batch.deduplication import deduplicate_cdr_records

from batch.ingestion import read_cell_inventory_raw
from batch.reference_validation import validate_cell_inventory

from batch.quarantine import (
    build_cdr_quarantine_records,
    build_inventory_quarantine_records,
    _validate_metadata,
)

@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder
        .appName("CDR-Quarantine-Tests")
        .master("local[2]")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )

    session.sparkContext.setLogLevel("ERROR")

    yield session

    session.stop()


def make_record(event_id, subscriber_id):
    return json.dumps({
        "event_id": event_id,
        "subscriber_id": subscriber_id,
        "cell_id": "CELL0001",
        "start_ts": "2026-01-01T00:01:00Z",
        "end_ts": "2026-01-01T00:02:00Z",
        "outcome": "COMPLETED",
        "schema_version": 1,
    })


def prepare_cdr_deduplication(spark, tmp_path):

    malformed = "not a valid json"

    conflict_a = make_record("E-CONFLICT", "S010")
    conflict_b = make_record("E-CONFLICT", "S011")

    duplicate = make_record("E-DUP", "S020")

    accepted = make_record("E-OK", "S030")

    records = [
        malformed,
        conflict_a,
        conflict_b,
        duplicate,
        duplicate,
        accepted,
    ]

    input_file = tmp_path / "quarantine_cdr.jsonl"

    input_file.write_text(
        "\n".join(records) + "\n",
        encoding="utf-8",
    )

    raw_df = read_cdr_raw(
        spark,
        str(input_file),
    )

    normalized_df = normalize_cdr_timestamps(raw_df)

    validated_df = validate_cdr_records(
        normalized_df,
        scope_start_utc="2026-01-01T00:00:00Z",
        scope_end_utc="2026-01-01T00:20:00Z",
    )

    dedup_result = deduplicate_cdr_records(validated_df)

    return dedup_result, {
        "malformed": malformed,
        "conflict_a": conflict_a,
        "conflict_b": conflict_b,
        "duplicate": duplicate,
        "accepted": accepted,
    }


def build_quarantine(
    dedup_result,
    run_id="run-001",
):
    return build_cdr_quarantine_records(
        dedup_result.ineligible,
        dedup_result.conflicts,
        dataset="cdr_dev",
        run_id=run_id,
        observed_at_utc="2026-01-01T12:00:00Z",
    )


def test_cdr_quarantine_classification(
    spark,
    tmp_path,
):

    dedup_result, samples = prepare_cdr_deduplication(
        spark,
        tmp_path,
    )

    quarantine_df = build_quarantine(dedup_result)

    rows = quarantine_df.collect()

    assert len(rows) == 1
    payloads = {row["raw_payload"] for row in rows}
    assert payloads == {samples["malformed"]}
    assert rows[0]["reason_codes"] == ["MALFORMED_JSON"]
    assert dedup_result.conflicts.count() == 0

    # Exact duplicates and accepted records must be excluded.
    assert samples["duplicate"] not in payloads
    assert samples["accepted"] not in payloads

    # Metadata must be populated.
    assert all(row["dataset"] == "cdr_dev" for row in rows)
    assert all(row["run_id"] == "run-001" for row in rows)
    assert all(row["source_type"] == "CDR" for row in rows)

    # Source record IDs must be unique.
    source_ids = [
        row["source_record_id"]
        for row in rows
    ]

    assert len(source_ids) == len(set(source_ids))

    assert all(len(value) == 64 for value in source_ids)

    # Observed timestamp must be preserved in UTC.
    assert [row.stamp for row in quarantine_df.select(
        F.date_format("observed_at", "yyyy-MM-dd HH:mm:ss").alias("stamp")
    ).distinct().collect()] == ["2026-01-01 12:00:00"]

    print("\n=== CDR QUARANTINE RESULTS ===")
    print("Quarantine records:", len(rows))
    print("Malformed records: 1")
    print("Conflicting records: 2")
    print("Exact duplicates excluded: PASS")
    print("Accepted records excluded: PASS")
    print("Metadata validation: PASS")
    print("Raw payload preservation: PASS")

    print("\nCDR QUARANTINE TEST: PASS")



def test_cdr_quarantine_idempotency(
    spark,
    tmp_path,
):
    dedup_result, _ = prepare_cdr_deduplication(
        spark,
        tmp_path,
    )

    first = build_quarantine(
        dedup_result,
        run_id="run-001",
    )

    second = build_quarantine(
        dedup_result,
        run_id="run-002",
    )

    first_rows = first.collect()
    second_rows = second.collect()

    # Source record IDs must remain stable across runs.
    first_records = {
        row["source_record_id"]: row
        for row in first_rows
    }

    second_records = {
        row["source_record_id"]: row
        for row in second_rows
    }

    assert set(first_records) == set(second_records)

    # Run IDs must reflect the current execution.
    assert all(
        row["run_id"] == "run-001"
        for row in first_rows
    )

    assert all(
        row["run_id"] == "run-002"
        for row in second_rows
    )

    # Payload and reason codes must remain unchanged.
    for source_id in first_records:
        first_record = first_records[source_id]
        second_record = second_records[source_id]

        assert (
            first_record["raw_payload"]
            == second_record["raw_payload"]
        )

        assert (
            first_record["reason_codes"]
            == second_record["reason_codes"]
        )

    print("\nCDR QUARANTINE IDEMPOTENCY TEST: PASS")




def test_inventory_quarantine_classification(
    spark,
    tmp_path,
):
    rows = [
        "CELL0001,R1,4G,200,true",
        "CELL0002,R5,4G,200,true",
    ]

    input_file = tmp_path / "inventory_quarantine.csv"

    input_file.write_text(
        "cell_id,region_id,technology,capacity_mbps,active\n"
        + "\n".join(rows)
        + "\n",
        encoding="utf-8",
    )

    raw_df = read_cell_inventory_raw(
        spark,
        str(input_file),
    )

    validated_df = validate_cell_inventory(raw_df)

    quarantine_df = build_inventory_quarantine_records(
        validated_df,
        dataset="cdr_dev",
        run_id="run-001",
        observed_at_utc="2026-01-01T12:00:00Z",
    )

    results = quarantine_df.collect()

    assert len(results) == 1

    result = results[0]

    assert result["raw_payload"] == rows[1]
    assert result["reason_codes"] == ["INVALID_REGION"]

    assert result["dataset"] == "cdr_dev"
    assert result["run_id"] == "run-001"
    assert result["source_type"] == "CELL_INVENTORY"

    assert result["event_id"] is None

    assert len(result["source_record_id"]) == 64

    print("\nINVENTORY QUARANTINE TEST: PASS")


@pytest.mark.parametrize(
    "dataset,run_id,observed_at",
    [
        # Empty dataset
        ("", "run-001", "2026-01-01T12:00:00Z"),

        # Empty run_id
        ("cdr_dev", "", "2026-01-01T12:00:00Z"),

        # Missing timezone
        ("cdr_dev", "run-001", "2026-01-01T12:00:00"),

        # Non-UTC timezone
        ("cdr_dev", "run-001", "2026-01-01T13:00:00+01:00"),

        # Invalid timestamp
        ("cdr_dev", "run-001", "invalid-timestamp"),
    ],
)
def test_quarantine_rejects_invalid_metadata(
    dataset,
    run_id,
    observed_at,
):
    with pytest.raises(ValueError):
        _validate_metadata(
            dataset,
            run_id,
            observed_at,
        )


@pytest.mark.parametrize("host_timezone", ["America/New_York", "Asia/Tehran"])
def test_quarantine_preserves_utc_in_non_utc_host(spark, tmp_path, host_timezone):
    if not hasattr(time, "tzset"):
        pytest.skip("POSIX timezone regression")
    previous = os.environ.get("TZ")
    try:
        os.environ["TZ"] = host_timezone
        time.tzset()
        dedup, _ = prepare_cdr_deduplication(spark, tmp_path)
        frame = build_cdr_quarantine_records(
            dedup.ineligible, dedup.conflicts, dataset="cdr_dev", run_id="utc-test",
            observed_at_utc="2026-12-09T13:43:24.932739Z",
        )
        output = tmp_path / "utc-quarantine"
        frame.write.parquet(str(output))
        persisted = spark.read.parquet(str(output))
        stamps = persisted.select(F.date_format(
            "observed_at", "yyyy-MM-dd'T'HH:mm:ss.SSSSSS'Z'"
        ).alias("stamp")).distinct().collect()
        assert [row.stamp for row in stamps] == ["2026-12-09T13:43:24.932739Z"]
    finally:
        if previous is None:
            os.environ.pop("TZ", None)
        else:
            os.environ["TZ"] = previous
        time.tzset()
