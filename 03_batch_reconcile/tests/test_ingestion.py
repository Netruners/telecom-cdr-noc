import json

import pytest

from pyspark.sql import SparkSession

from batch.ingestion import (
    read_cdr_raw,
    read_cell_inventory_raw,
)

from batch.schemas import (
    CDR_SCHEMA,
    CELL_INVENTORY_SCHEMA,
)


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder
        .appName("CDR-Ingestion-Unit-Tests")
        .master("local[2]")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )

    session.sparkContext.setLogLevel("ERROR")

    yield session

    session.stop()


def test_read_cdr_raw_preserves_payload_and_schema(spark, tmp_path):
    records = [
        {
            "event_id": "C001",
            "subscriber_id": "S001",
            "cell_id": "CELL0001",
            "start_ts": "2026-01-01T00:00:00Z",
            "end_ts": "2026-01-01T00:01:00Z",
            "outcome": "COMPLETED",
            "schema_version": 1,
        },
        {
            "event_id": "C002",
            "subscriber_id": "S002",
            "cell_id": "CELL0002",
            "start_ts": "2026-01-01T00:01:00Z",
            "end_ts": "2026-01-01T00:02:00Z",
            "outcome": "DROPPED",
            "schema_version": 1,
        },
    ]

    input_file = tmp_path / "cdr_fixture.jsonl"

    input_file.write_text(
        "\n".join(json.dumps(row) for row in records) + "\n",
        encoding="utf-8",
    )

    df = read_cdr_raw(spark, str(input_file))

    assert df.count() == 2

    assert df.schema["_parsed"].dataType == CDR_SCHEMA

    raw_values = {
        row["_raw_json"]
        for row in df.select("_raw_json").collect()
    }

    expected_raw = {
        json.dumps(row)
        for row in records
    }

    assert raw_values == expected_raw

    event_ids = {
        row["event_id"]
        for row in df.select("_parsed.event_id").collect()
    }

    assert event_ids == {"C001", "C002"}

    source_files = {
        row["_source_file"]
        for row in df.select("_source_file").collect()
    }

    assert len(source_files) == 1
    assert next(iter(source_files)).endswith("cdr_fixture.jsonl")


def test_read_cell_inventory_raw_preserves_payload_and_schema(
    spark,
    tmp_path,
):
    rows = [
        "CELL0001,R1,4G,200,true",
        "CELL0002,R2,5G,500,true",
    ]

    input_file = tmp_path / "inventory_fixture.csv"

    input_file.write_text(
        "cell_id,region_id,technology,capacity_mbps,active\n"
        + "\n".join(rows)
        + "\n",
        encoding="utf-8",
    )

    df = read_cell_inventory_raw(spark, str(input_file))

    # Header must not be included as a data row.
    assert df.count() == 2

    assert (
        df.schema["_parsed"].dataType
        == CELL_INVENTORY_SCHEMA
    )

    raw_values = {
        row["_raw_csv"]
        for row in df.select("_raw_csv").collect()
    }

    assert raw_values == set(rows)

    cell_ids = {
        row["cell_id"]
        for row in df.select("_parsed.cell_id").collect()
    }

    assert cell_ids == {"CELL0001", "CELL0002"}

    source_files = {
        row["_source_file"]
        for row in df.select("_source_file").collect()
    }

    assert len(source_files) == 1
    assert next(iter(source_files)).endswith(
        "inventory_fixture.csv"
    )


def test_cdr_parser_behavior_with_malformed_and_incomplete_records(
    spark,
    tmp_path,
):
    records = [
        '{"event_id":"C001","subscriber_id":"S001","cell_id":"CELL0001",'
        '"start_ts":"2026-01-01T00:00:00Z",'
        '"end_ts":"2026-01-01T00:01:00Z",'
        '"outcome":"COMPLETED","schema_version":1}',

        "not a valid json",

        '{"event_id":"C002","subscriber_id":"S002","cell_id":"CELL0002",'
        '"start_ts":"2026-01-01T00:00:00Z",'
        '"end_ts":"2026-01-01T00:01:00Z",'
        '"outcome":"COMPLETED"}',

        '{"event_id":"C003","subscriber_id":"S003","cell_id":"CELL0003",'
        '"start_ts":"2026-01-01T00:00:00Z",'
        '"end_ts":"2026-01-01T00:01:00Z",'
        '"outcome":"COMPLETED","schema_version":"INVALID"}',

        '{"event_id":"C004","subscriber_id":"S004","cell_id":"CELL0004",'
        '"start_ts":"2026-01-01T00:00:00Z",'
        '"end_ts":"2026-01-01T00:01:00Z",'
        '"outcome":"COMPLETED","schema_version":1,'
        '"extra_field":"EXTRA"}',
    ]

    input_file = tmp_path / "malformed_cdr.jsonl"

    input_file.write_text(
        "\n".join(records) + "\n",
        encoding="utf-8",
    )

    df = read_cdr_raw(spark, str(input_file))

    assert df.count() == 5

    results = {
        row["_raw_json"]: row["_parsed"].asDict()
        if row["_parsed"] is not None
        else None
        for row in df.select("_raw_json", "_parsed").collect()
    }

    corrupt_results = {
    row["_raw_json"]: row["_corrupt_record"]
    for row in df.select(
        "_raw_json",
        "_corrupt_record",
    ).collect()
    }

    syntax_corrupt_results = {
    row["_raw_json"]: row["_json_corrupt_record"]
    for row in df.select(
        "_raw_json",
        "_json_corrupt_record",
    ).collect()
    }

    # Malformed JSON
    assert syntax_corrupt_results[records[1]] == records[1]

    # Invalid schema_version type is not a JSON syntax error.
    assert syntax_corrupt_results[records[3]] is None

    # Missing field and extra field are not syntax errors.
    assert syntax_corrupt_results[records[2]] is None
    assert syntax_corrupt_results[records[4]] is None

    # Valid JSON
    assert corrupt_results[records[0]] is None

    # Malformed JSON
    assert corrupt_results[records[1]] == records[1]

    # Missing field
    assert corrupt_results[records[2]] is None

    # Invalid field type
    assert corrupt_results[records[3]] == records[3]

    # Extra field is ignored by the current schema
    assert corrupt_results[records[4]] is None

    assert results[records[0]]["schema_version"] == 1

    # Malformed JSON produces a NULL parsed struct.
    # Malformed JSON produces a struct with all fields NULL.
    malformed_result = results[records[1]]

    assert malformed_result is not None
    assert all(
        value is None
        for value in malformed_result.values()
    )

    # Missing and incorrectly typed values both become NULL.
    assert results[records[2]]["schema_version"] is None
    assert results[records[3]]["schema_version"] is None

    # Extra JSON fields are ignored by the explicit schema.
    assert "extra_field" not in results[records[4]]


def test_inventory_parser_behavior_with_incomplete_rows(
    spark,
    tmp_path,
):
    rows = [
        "CELL0001,R1,4G,200,true",
        "CELL0002,R2,5G,500",
        "CELL0003,R3,4G,200,true,EXTRA",
        "CELL0004,R4,5G,,true",
    ]

    input_file = tmp_path / "malformed_inventory.csv"

    input_file.write_text(
        "cell_id,region_id,technology,capacity_mbps,active\n"
        + "\n".join(rows)
        + "\n",
        encoding="utf-8",
    )

    df = read_cell_inventory_raw(spark, str(input_file))

    assert df.count() == 4

    results = {
        row["_raw_csv"]: row["_parsed"].asDict()
        for row in df.select("_raw_csv", "_parsed").collect()
    }

    # Missing final column becomes NULL.
    assert results[rows[1]]["active"] is None

    # Extra CSV field is ignored.
    assert results[rows[2]]["active"] == "true"

    # Empty field becomes NULL.
    assert results[rows[3]]["capacity_mbps"] is None

    # Original raw rows must remain unchanged.
    assert set(results.keys()) == set(rows)
