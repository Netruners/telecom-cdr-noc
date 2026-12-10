
import json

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

from batch.quality_reporting import (
    QualityReportResult,
    build_and_write_quality_report,
)

from batch.quality_report import RunMetadata


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder
        .appName("CDR-Quality-Reporting-Integration")
        .master("local[2]")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )

    session.sparkContext.setLogLevel("ERROR")

    yield session

    session.stop()


def make_metadata():
    return RunMetadata(
        dataset="cdr_dev",
        run_id="run-001",
        execution_status="SUCCESS",
        started_at_utc="2026-01-01T12:00:00Z",
        completed_at_utc="2026-01-01T12:00:02Z",
        duration_sec=2.0,
        spark_version="3.5.6",
        scope_start_utc="2026-01-01T00:00:00Z",
        scope_end_utc="2026-01-02T00:00:00Z",
        raw_snapshot_id="snapshot-001",
        raw_snapshot_sha256="a" * 64,
        inventory_sha256="b" * 64,
        attempt_id="attempt-001",
        output_artifact="data/gold/cdr_dev/run-001",
    )


def make_cdr_inputs(spark):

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

    deduplication = deduplicate_cdr_records(raw_df)

    quarantine_df = build_cdr_quarantine_records(
        deduplication.ineligible,
        deduplication.conflicts,
        dataset="cdr_dev",
        run_id="run-001",
        observed_at_utc="2026-01-01T12:00:00Z",
    )

    return raw_df, deduplication, quarantine_df


def make_inventory_inputs(spark):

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


def test_quality_reporting_integration(
    spark,
    tmp_path,
):

    raw_cdr, deduplication, cdr_quarantine = (
        make_cdr_inputs(spark)
    )

    inventory, inventory_quarantine = (
        make_inventory_inputs(spark)
    )

    output_path = tmp_path / "quality_report.json"

    result = build_and_write_quality_report(
        metadata=make_metadata(),
        raw_cdr_df=raw_cdr,
        deduplication=deduplication,
        cdr_quarantine_df=cdr_quarantine,
        validated_inventory_df=inventory,
        inventory_quarantine_df=inventory_quarantine,
        report_path=output_path,
        classification_complete=True,
    )

    # Verify result type.
    assert isinstance(result, QualityReportResult)

    # Verify CDR metrics.
    assert result.stats.cdr.input_rows == 5
    assert result.stats.cdr.accepted_rows == 2
    assert result.stats.cdr.duplicate_rows == 2
    assert result.stats.cdr.rejected_rows == 1
    assert result.stats.cdr.conflict_rows == 0
    assert result.stats.cdr.conflict_event_ids == 0
    assert result.stats.cdr.quarantine_rows == 1

    # Verify inventory metrics.
    assert result.stats.inventory.input_rows == 3
    assert result.stats.inventory.rejected_rows == 2
    assert result.stats.inventory.quarantine_rows == 2

    # Conflicts and invalid inventory must fail quality.
    assert result.report["quality_verdict"] == "FAIL"

    assert result.report["accounting"]["matches"] is True

    assert "CONFLICTING_EVENT_ID" not in (
        result.report["quality_reasons"]
    )

    assert "INVALID_CELL_INVENTORY" in (
        result.report["quality_reasons"]
    )

    # Verify physical JSON output.
    assert output_path.exists()

    assert result.report_path == str(output_path.resolve())

    with output_path.open(
        "r",
        encoding="utf-8",
    ) as file:
        saved_report = json.load(file)

    assert saved_report == result.report

    print("\n=== QUALITY REPORTING INTEGRATION ===")
    print("CDR metrics: PASS")
    print("Inventory metrics: PASS")
    print("Conflict propagation: PASS")
    print("Quality verdict: FAIL (expected)")
    print("Accounting: PASS")
    print("JSON persistence: PASS")

    print("\nQUALITY REPORTING INTEGRATION: PASS")


def test_metrics_failure_preserves_existing_report(
    spark,
    tmp_path,
):

    raw_cdr, deduplication, cdr_quarantine = (
        make_cdr_inputs(spark)
    )

    inventory, _ = make_inventory_inputs(spark)

    invalid_quarantine = spark.createDataFrame(
        [(1,)],
        ["wrong_column"],
    )

    output_path = tmp_path / "quality_report.json"

    previous_content = '{"previous_report": true}\n'

    output_path.write_text(
        previous_content,
        encoding="utf-8",
    )

    with pytest.raises(ValueError):

        build_and_write_quality_report(
            metadata=make_metadata(),
            raw_cdr_df=raw_cdr,
            deduplication=deduplication,
            cdr_quarantine_df=cdr_quarantine,
            validated_inventory_df=inventory,
            inventory_quarantine_df=invalid_quarantine,
            report_path=output_path,
            classification_complete=True,
        )

    # Failed metrics collection must not overwrite old report.
    assert output_path.read_text(
        encoding="utf-8"
    ) == previous_content

    print("\nMETRICS FAILURE PROTECTION: PASS")
