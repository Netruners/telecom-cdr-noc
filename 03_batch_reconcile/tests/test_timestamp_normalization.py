
import json

import pytest

from datetime import datetime

from pyspark.sql import SparkSession
from pyspark.sql.types import TimestampType

from batch.ingestion import read_cdr_raw
from batch.timestamp_normalization import normalize_cdr_timestamps


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder
        .appName("CDR-Timestamp-Normalization-Tests")
        .master("local[2]")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )

    session.sparkContext.setLogLevel("ERROR")

    yield session

    session.stop()


def create_cdr_record(event_id, timestamp):
    return {
        "event_id": event_id,
        "subscriber_id": "S001",
        "cell_id": "CELL0001",
        "start_ts": timestamp,
        "end_ts": timestamp,
        "outcome": "COMPLETED",
        "schema_version": 1,
    }


def test_timestamp_normalization_and_raw_preservation(
    spark,
    tmp_path,
):
    samples = [
        ("whole_seconds", "2026-01-01T00:01:43Z", True),
        ("utc_plus", "2026-01-01T00:01:43+00:00", True),
        ("fraction_1", "2026-01-01T00:01:43.1Z", True),
        ("fraction_3", "2026-01-01T00:01:43.123Z", True),
        ("fraction_4", "2026-01-01T00:01:43.1230Z", False),
        ("fraction_6", "2026-01-01T00:01:43.123456Z", False),
        ("non_utc", "2026-01-01T01:01:43+01:00", False),
        ("missing_timezone", "2026-01-01T00:01:43", False),
        ("invalid", "not-a-timestamp", False),
        ("fraction_7", "2026-01-01T00:01:43.1234567Z", False),
        ("negative_zero", "2026-01-01T00:01:43-00:00", False),
    ]

    records = [
        create_cdr_record(event_id, timestamp)
        for event_id, timestamp, _ in samples
    ]

    input_file = tmp_path / "timestamp_fixture.jsonl"

    input_file.write_text(
        "\n".join(json.dumps(row) for row in records) + "\n",
        encoding="utf-8",
    )

    raw_df = read_cdr_raw(spark, str(input_file))

    normalized_df = normalize_cdr_timestamps(raw_df)

    rows = normalized_df.collect()

    assert len(rows) == len(samples)

    results = {
        row["_parsed"]["event_id"]: row
        for row in rows
    }

    for event_id, timestamp, expected_valid in samples:
        row = results[event_id]

        assert row["_parsed"]["start_ts"] == timestamp
        assert row["_parsed"]["end_ts"] == timestamp

        assert (
            (row["start_ts_utc"] is not None)
            == expected_valid
        )

        assert (
            (row["end_ts_utc"] is not None)
            == expected_valid
        )

        assert row["_raw_json"] == json.dumps(
            create_cdr_record(event_id, timestamp)
        )

    assert (
        normalized_df.schema["start_ts_utc"].dataType
        == TimestampType()
    )

    assert (
        normalized_df.schema["end_ts_utc"].dataType
        == TimestampType()
    )

    assert results["fraction_1"]["start_ts_utc"].microsecond == 100000

    assert results["fraction_3"]["start_ts_utc"].microsecond == 123000


def test_normalization_requires_utc_session(spark):
    spark.conf.set(
        "spark.sql.session.timeZone",
        "America/Los_Angeles",
    )

    try:
        df = spark.createDataFrame(
            [
                ("2026-01-01T00:00:00Z", "2026-01-01T00:01:00Z")
            ],
            ["start_ts", "end_ts"],
        )

        # Create the expected nested structure.
        from pyspark.sql import functions as F

        df = df.withColumn(
            "_parsed",
            F.struct(
                F.col("start_ts"),
                F.col("end_ts"),
            ),
        )

        with pytest.raises(
            ValueError,
            match="timezone must be UTC",
        ):
            normalize_cdr_timestamps(df)

    finally:
        spark.conf.set(
            "spark.sql.session.timeZone",
            "UTC",
        )
