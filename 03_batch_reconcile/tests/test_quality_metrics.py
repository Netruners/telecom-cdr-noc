
import pytest

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    BooleanType,
    ArrayType,
)

from batch.deduplication import deduplicate_cdr_records
from batch.quarantine import build_cdr_quarantine_records

from batch.quality_metrics import (
    collect_cdr_quality_stats,
    collect_inventory_quality_stats,
    collect_batch_quality_stats,
)

from batch.quality_report import (
    RunMetadata,
    build_quality_report,
)


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder
        .appName("CDR-Quality-Metrics-Tests")
        .master("local[2]")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )

    session.sparkContext.setLogLevel("ERROR")

    yield session

    session.stop()


def make_cdr_pipeline(spark):

    schema = StructType([
        StructField("_raw_json", StringType(), True),
        StructField("_source_file", StringType(), True),
        StructField(
            "_parsed",
            StructType([
                StructField("event_id", StringType(), True),
                StructField("subscriber_id", StringType(), True),
                StructField("cell_id", StringType(), True),
            ]),
            True,
        ),
        StructField("is_valid", BooleanType(), True),
        StructField(
            "validation_errors",
            ArrayType(StringType()),
            True,
        ),
    ])

    rows = [
        (
            '{"event_id":"E001","payload":"same"}',
            "cdr.jsonl",
            ("E001", "S001", "CELL001"),
            True,
            [],
        ),
        (
            '{"event_id":"E001","payload":"same"}',
            "cdr.jsonl",
            ("E001", "S001", "CELL001"),
            True,
            [],
        ),
        (
            '{"event_id":"E002","payload":"A"}',
            "cdr.jsonl",
            ("E002", "S002", "CELL002"),
            True,
            [],
        ),
        (
            '{"event_id":"E002","payload":"B"}',
            "cdr.jsonl",
            ("E002", "S002", "CELL002"),
            True,
            [],
        ),
        (
            "not-json",
            "cdr.jsonl",
            (None, "S003", "CELL003"),
            False,
            ["BAD_TIMESTAMP", "UNKNOWN_CELL"],
        ),
    ]

    raw_df = spark.createDataFrame(rows, schema)

    dedup_result = deduplicate_cdr_records(raw_df)

    quarantine_df = build_cdr_quarantine_records(
        dedup_result.ineligible,
        dedup_result.conflicts,
        dataset="cdr_dev",
        run_id="run-001",
        observed_at_utc="2026-01-01T12:00:00Z",
    )

    return raw_df, dedup_result, quarantine_df


def make_inventory_pipeline(spark):

    schema = StructType([
        StructField("is_valid_inventory", BooleanType(), True),
        StructField(
            "inventory_errors",
            ArrayType(StringType()),
            True,
        ),
    ])

    rows = [
        (True, []),
        (False, ["INVALID_REGION", "INVALID_CAPACITY"]),
        (False, ["INVALID_TECHNOLOGY"]),
    ]

    validated_df = spark.createDataFrame(rows, schema)

    quarantine_schema = StructType([
        StructField("source_type", StringType(), True),
    ])

    quarantine_df = spark.createDataFrame(
        [
            ("CELL_INVENTORY",),
            ("CELL_INVENTORY",),
        ],
        quarantine_schema,
    )

    return validated_df, quarantine_df


def test_collect_cdr_quality_stats(spark):

    raw_df, dedup_result, quarantine_df = (
        make_cdr_pipeline(spark)
    )

    stats = collect_cdr_quality_stats(
        raw_df,
        dedup_result,
        quarantine_df,
    )

    assert stats.input_rows == 5
    assert stats.accepted_rows == 2
    assert stats.duplicate_rows == 2
    assert stats.rejected_rows == 1

    assert stats.conflict_rows == 0
    assert stats.conflict_event_ids == 0

    assert stats.quarantine_rows == 1

    assert stats.reason_code_counts == {
        "BAD_TIMESTAMP": 1,
        "UNKNOWN_CELL": 1,
    }

    print("\nCDR QUALITY METRICS: PASS")


def test_collect_inventory_quality_stats(spark):

    validated_df, quarantine_df = (
        make_inventory_pipeline(spark)
    )

    stats = collect_inventory_quality_stats(
        validated_df,
        quarantine_df,
    )

    assert stats.input_rows == 3
    assert stats.rejected_rows == 2
    assert stats.quarantine_rows == 2

    assert stats.reason_code_counts == {
        "INVALID_CAPACITY": 1,
        "INVALID_REGION": 1,
        "INVALID_TECHNOLOGY": 1,
    }

    print("\nINVENTORY QUALITY METRICS: PASS")


def test_collect_batch_quality_stats(spark):

    raw_df, dedup_result, cdr_quarantine = (
        make_cdr_pipeline(spark)
    )

    inventory_df, inventory_quarantine = (
        make_inventory_pipeline(spark)
    )

    stats = collect_batch_quality_stats(
        raw_df,
        dedup_result,
        cdr_quarantine,
        inventory_df,
        inventory_quarantine,
    )

    assert stats.cdr.input_rows == 5
    assert stats.inventory.input_rows == 3

    assert stats.cdr.quarantine_rows == 1
    assert stats.inventory.quarantine_rows == 2

    print("\nBATCH QUALITY METRICS: PASS")


def test_cdr_quarantine_mismatch_is_detected(spark):

    raw_df, dedup_result, _ = make_cdr_pipeline(spark)

    empty_quarantine = spark.createDataFrame(
        [],
        StructType([
            StructField("source_type", StringType(), True),
        ]),
    )

    stats = collect_cdr_quality_stats(
        raw_df,
        dedup_result,
        empty_quarantine,
    )

    assert stats.quarantine_rows == 0

    inventory_df, inventory_quarantine = (
        make_inventory_pipeline(spark)
    )

    inventory_stats = collect_inventory_quality_stats(
        inventory_df,
        inventory_quarantine,
    )

    metadata = RunMetadata(
        dataset="cdr_dev",
        run_id="run-001",
        execution_status="SUCCESS",
        started_at_utc="2026-01-01T12:00:00Z",
        completed_at_utc="2026-01-01T12:00:02Z",
        duration_sec=2.0,
        spark_version=spark.version,
        scope_start_utc="2026-01-01T00:00:00Z",
        scope_end_utc="2026-01-02T00:00:00Z",
        raw_snapshot_id="snapshot-001",
        raw_snapshot_sha256="a" * 64,
        inventory_sha256="b" * 64,
    )

    with pytest.raises(
        ValueError,
        match="CDR quarantine count",
    ):
        build_quality_report(
            metadata,
            stats,
            inventory_stats,
        )

    print("\nQUARANTINE ACCOUNTING MISMATCH: PASS")


def test_empty_cdr_metrics(spark):

    schema = StructType([
        StructField("_raw_json", StringType(), True),
        StructField("_source_file", StringType(), True),
        StructField(
            "_parsed",
            StructType([
                StructField("event_id", StringType(), True),
                StructField("subscriber_id", StringType(), True),
                StructField("cell_id", StringType(), True),
            ]),
            True,
        ),
        StructField("is_valid", BooleanType(), True),
        StructField(
            "validation_errors",
            ArrayType(StringType()),
            True,
        ),
    ])

    empty_df = spark.createDataFrame([], schema)

    dedup_result = deduplicate_cdr_records(empty_df)

    empty_quarantine = spark.createDataFrame(
        [],
        StructType([
            StructField("source_type", StringType(), True),
        ]),
    )

    stats = collect_cdr_quality_stats(
        empty_df,
        dedup_result,
        empty_quarantine,
    )

    assert stats.input_rows == 0
    assert stats.accepted_rows == 0
    assert stats.duplicate_rows == 0
    assert stats.rejected_rows == 0
    assert stats.conflict_rows == 0
    assert stats.conflict_event_ids == 0
    assert stats.quarantine_rows == 0

    print("\nEMPTY CDR METRICS: PASS")


def test_invalid_quarantine_source_type_is_rejected(spark):

    raw_df, dedup_result, _ = make_cdr_pipeline(spark)

    wrong_quarantine = spark.createDataFrame(
        [("CELL_INVENTORY",)],
        StructType([
            StructField("source_type", StringType(), True),
        ]),
    )

    with pytest.raises(
        ValueError,
        match="Unexpected source_type",
    ):
        collect_cdr_quality_stats(
            raw_df,
            dedup_result,
            wrong_quarantine,
        )
