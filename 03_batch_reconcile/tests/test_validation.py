import json

import pytest

from pyspark.sql import SparkSession

from batch.ingestion import read_cdr_raw
from batch.timestamp_normalization import normalize_cdr_timestamps
from batch.validation import validate_cdr_records


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder
        .appName("CDR-Validation-Tests")
        .master("local[2]")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )

    session.sparkContext.setLogLevel("ERROR")

    yield session

    session.stop()


def make_record(event_id, **changes):
    payload = {
        "event_id": event_id,
        "subscriber_id": "S001",
        "cell_id": "CELL0001",
        "start_ts": "2026-01-01T00:01:00Z",
        "end_ts": "2026-01-01T00:02:00Z",
        "outcome": "COMPLETED",
        "schema_version": 1,
    }

    payload.update(changes)

    return json.dumps(payload)


def test_cdr_structural_and_semantic_validation(
    spark,
    tmp_path,
):
    missing_field = json.loads(make_record("C003"))
    del missing_field["subscriber_id"]

    cases = [
        (
            "VALID",
            make_record("C001"),
            [],
        ),
        (
            "MALFORMED_JSON",
            "not a valid json",
            ["MALFORMED_JSON"],
        ),
        (
            "MISSING_FIELD",
            json.dumps(missing_field),
            ["MISSING_FIELD"],
        ),
        (
            "INVALID_FIELD_TYPE",
            make_record("C004", outcome=123),
            ["INVALID_FIELD_TYPE"],
        ),
        (
            "BAD_TIMESTAMP",
            make_record("C005", start_ts="invalid-timestamp"),
            ["BAD_TIMESTAMP"],
        ),
        (
            "INVALID_TIME_ORDER",
            make_record(
                "C006",
                start_ts="2026-01-01T00:02:00Z",
                end_ts="2026-01-01T00:01:00Z",
            ),
            ["INVALID_TIME_ORDER"],
        ),
        (
            "INVALID_OUTCOME",
            make_record("C007", outcome="UNKNOWN"),
            ["INVALID_OUTCOME"],
        ),
        (
            "UNSUPPORTED_SCHEMA",
            make_record("C008", schema_version=99),
            ["UNSUPPORTED_SCHEMA"],
        ),
        (
            "OUT_OF_RANGE",
            make_record(
                "C009",
                end_ts="2026-01-01T00:20:00Z",
            ),
            ["OUT_OF_RANGE"],
        ),
        (
            "INVALID_SCHEMA_TYPE",
            make_record("C010", schema_version="1"),
            ["INVALID_FIELD_TYPE"],
        ),
        (
            "VALID_ZERO_DURATION",
            make_record(
                "C011",
                start_ts="2026-01-01T00:00:00Z",
                end_ts="2026-01-01T00:00:00Z",
            ),
            [],
        ),
        (
            "VALID_PREVIOUS_DAY_START",
            make_record(
                "C012",
                start_ts="2025-12-31T23:59:00Z",
                end_ts="2026-01-01T00:00:00Z",
            ),
            [],
        ),
    ]

    raw_records = [raw for _, raw, _ in cases]

    input_file = tmp_path / "validation_fixture.jsonl"

    input_file.write_text(
        "\n".join(raw_records) + "\n",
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

    results = {
        row["_raw_json"]: row
        for row in validated_df.select(
            "_raw_json",
            "validation_errors",
            "is_valid",
        ).collect()
    }

    # Validation must not remove input records.
    assert len(results) == len(cases)

    # Original raw payloads must remain unchanged.
    assert set(results.keys()) == set(raw_records)

    for case_name, raw, expected_errors in cases:
        result = results[raw]

        assert result["validation_errors"] == expected_errors, (
            f"{case_name}: unexpected errors "
            f"{result['validation_errors']}"
        )

        assert result["is_valid"] == (
            len(expected_errors) == 0
        ), case_name

    print("\n=== VALIDATION TEST RESULTS ===")

    for case_name, raw, expected_errors in cases:
        print(
            f"{case_name}: "
            f"{'VALID' if not expected_errors else expected_errors}"
        )

    print("\nVALIDATION TEST: PASS")
