
import pytest

from pyspark.sql import SparkSession

from batch.ingestion import read_cell_inventory_raw


import json

from batch.ingestion import (
    read_cell_inventory_raw,
    read_cdr_raw,
)

from batch.timestamp_normalization import (
    normalize_cdr_timestamps,
)

from batch.validation import validate_cdr_records

from batch.reference_validation import (
    validate_cell_inventory,
    build_trusted_inventory_reference,
    validate_cdr_inventory_references,
)

@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder
        .appName("CDR-Reference-Validation-Tests")
        .master("local[2]")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )

    session.sparkContext.setLogLevel("ERROR")

    yield session

    session.stop()


def test_inventory_structural_and_semantic_validation(
    spark,
    tmp_path,
):
    rows = [
        ("VALID", "CELL0001,R1,4G,200,true", []),

        ("INCOMPLETE", "CELL0002,R2,5G,,true",
         ["INCOMPLETE_ROW"]),

        ("INVALID_REGION", "CELL0003,R5,4G,200,true",
         ["INVALID_REGION"]),

        ("INVALID_TECHNOLOGY", "CELL0004,R4,6G,200,true",
         ["INVALID_TECHNOLOGY"]),

        ("INVALID_ACTIVE", "CELL0005,R2,5G,500,yes",
         ["INVALID_ACTIVE"]),

        ("NAN_CAPACITY", "CELL0006,R1,4G,nan,true",
         ["INVALID_CAPACITY"]),

        ("INFINITE_CAPACITY", "CELL0007,R1,4G,inf,true",
         ["INVALID_CAPACITY"]),

        ("ZERO_CAPACITY", "CELL0008,R1,4G,0,true",
         ["INVALID_CAPACITY"]),

        ("NEGATIVE_CAPACITY", "CELL0009,R1,4G,-10,true",
         ["INVALID_CAPACITY"]),

        ("DUPLICATE_A", "CELL0010,R1,4G,200,true",
         ["DUPLICATE_CELL_ID"]),

        ("DUPLICATE_B", "CELL0010,R2,5G,500,true",
         ["DUPLICATE_CELL_ID"]),
    ]

    input_file = tmp_path / "inventory_fixture.csv"

    input_file.write_text(
        "cell_id,region_id,technology,capacity_mbps,active\n"
        + "\n".join(raw for _, raw, _ in rows)
        + "\n",
        encoding="utf-8",
    )

    raw_df = read_cell_inventory_raw(
        spark,
        str(input_file),
    )

    validated_df = validate_cell_inventory(raw_df)

    results = {
        row["_raw_csv"]: row
        for row in validated_df.select(
            "_raw_csv",
            "inventory_errors",
            "is_valid_inventory",
        ).collect()
    }

    # No input rows must be removed.
    assert len(results) == len(rows)

    # Original payload must remain unchanged.
    assert set(results) == {raw for _, raw, _ in rows}

    for case_name, raw, expected_errors in rows:
        result = results[raw]

        assert result["inventory_errors"] == expected_errors, (
            f"{case_name}: unexpected errors "
            f"{result['inventory_errors']}"
        )

        assert result["is_valid_inventory"] == (
            len(expected_errors) == 0
        )

    print("\n=== INVENTORY VALIDATION RESULTS ===")

    for case_name, raw, expected_errors in rows:
        print(
            f"{case_name}: "
            f"{'VALID' if not expected_errors else expected_errors}"
        )

    print("\nINVENTORY VALIDATION TEST: PASS")




def test_build_trusted_inventory_reference(spark, tmp_path):
    rows = [
        "CELL0001,R1,4G,200,true",
        "CELL0002,R2,5G,500,true",
        "CELL0003,R3,4G,300,false",
    ]

    input_file = tmp_path / "valid_inventory.csv"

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

    reference_df = build_trusted_inventory_reference(
        validated_df
    )

    assert reference_df.count() == 3

    assert reference_df.columns == [
        "cell_id",
        "region_id",
        "technology",
        "capacity_mbps",
        "active",
    ]

    results = {
        row["cell_id"]: row.asDict()
        for row in reference_df.collect()
    }

    assert results["CELL0001"]["region_id"] == "R1"
    assert results["CELL0002"]["technology"] == "5G"
    assert results["CELL0003"]["active"] == "false"


def test_trusted_reference_rejects_invalid_inventory(
    spark,
    tmp_path,
):
    rows = [
        "CELL0001,R1,4G,200,true",
        "CELL0002,R9,5G,500,true",
    ]

    input_file = tmp_path / "invalid_inventory.csv"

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

    with pytest.raises(ValueError, match="invalid rows"):
        build_trusted_inventory_reference(validated_df)


def test_trusted_reference_rejects_duplicate_cell_ids(
    spark,
    tmp_path,
):
    rows = [
        "CELL0001,R1,4G,200,true",
        "CELL0001,R2,5G,500,true",
    ]

    input_file = tmp_path / "duplicate_inventory.csv"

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

    with pytest.raises(ValueError, match="invalid rows"):
        build_trusted_inventory_reference(validated_df)


def test_trusted_reference_rejects_empty_inventory(
    spark,
    tmp_path,
):
    input_file = tmp_path / "empty_inventory.csv"

    input_file.write_text(
        "cell_id,region_id,technology,capacity_mbps,active\n",
        encoding="utf-8",
    )

    raw_df = read_cell_inventory_raw(
        spark,
        str(input_file),
    )

    validated_df = validate_cell_inventory(raw_df)

    with pytest.raises(ValueError, match="empty inventory"):
        build_trusted_inventory_reference(validated_df)



def test_cdr_inventory_reference_validation_preserves_rows(
    spark,
    tmp_path,
):
    inventory_rows = [
        "CELL0001,R1,4G,200,true",
        "CELL0002,R2,5G,500,true",
    ]

    inventory_file = tmp_path / "reference_inventory.csv"

    inventory_file.write_text(
        "cell_id,region_id,technology,capacity_mbps,active\n"
        + "\n".join(inventory_rows)
        + "\n",
        encoding="utf-8",
    )

    inventory_raw = read_cell_inventory_raw(
        spark,
        str(inventory_file),
    )

    inventory_validated = validate_cell_inventory(
        inventory_raw
    )

    trusted_inventory = build_trusted_inventory_reference(
        inventory_validated
    )

    def make_record(event_id, cell_id, outcome="COMPLETED"):
        return json.dumps({
            "event_id": event_id,
            "subscriber_id": "S001",
            "cell_id": cell_id,
            "start_ts": "2026-01-01T00:01:00Z",
            "end_ts": "2026-01-01T00:02:00Z",
            "outcome": outcome,
            "schema_version": 1,
        })

    missing_cell = {
        "event_id": "C005",
        "subscriber_id": "S001",
        "start_ts": "2026-01-01T00:01:00Z",
        "end_ts": "2026-01-01T00:02:00Z",
        "outcome": "COMPLETED",
        "schema_version": 1,
    }

    records = [
        make_record("C001", "CELL0001"),
        make_record("C002", "CELL9999"),
        make_record("C003", "CELL9999"),
        make_record("C004", "CELL9999", "UNKNOWN"),
        json.dumps(missing_cell),
    ]

    cdr_file = tmp_path / "reference_cdr.jsonl"

    cdr_file.write_text(
        "\n".join(records) + "\n",
        encoding="utf-8",
    )

    cdr_raw = read_cdr_raw(
        spark,
        str(cdr_file),
    )

    normalized_cdr = normalize_cdr_timestamps(
        cdr_raw
    )

    validated_cdr = validate_cdr_records(
        normalized_cdr,
        scope_start_utc="2026-01-01T00:00:00Z",
        scope_end_utc="2026-01-01T00:20:00Z",
    )

    result_df = validate_cdr_inventory_references(
        validated_cdr,
        trusted_inventory,
    )

    results = {
        row["_raw_json"]: row
        for row in result_df.select(
            "_raw_json",
            "validation_errors",
            "is_valid",
        ).collect()
    }

    # No records must be removed or added.
    assert result_df.count() == validated_cdr.count()
    assert len(results) == len(records)

    # Raw payload must remain unchanged.
    assert set(results) == set(records)

    expected = {
        records[0]: ([], True),
        records[1]: (["UNKNOWN_CELL"], False),
        records[2]: (["UNKNOWN_CELL"], False),
        records[3]: (["INVALID_OUTCOME"], False),
        records[4]: (["MISSING_FIELD"], False),
    }

    for raw, (expected_errors, expected_validity) in expected.items():
        result = results[raw]

        assert result["validation_errors"] == expected_errors
        assert result["is_valid"] == expected_validity

    print("\n=== REFERENCE INTEGRITY RESULTS ===")

    for raw, (expected_errors, _) in expected.items():
        payload = json.loads(raw)

        print(
            f"{payload['event_id']}: "
            f"{expected_errors if expected_errors else 'VALID'}"
        )

    print("\nCDR-INVENTORY REFERENCE TEST: PASS")
