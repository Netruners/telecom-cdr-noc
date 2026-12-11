
from datetime import datetime
from pathlib import Path

import pytest

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    ArrayType,
    TimestampType,
)

from batch.quarantine import QUARANTINE_COLUMNS

from batch.quarantine_storage import (
    write_quarantine_records,
)

from batch import quarantine_storage


QUARANTINE_SCHEMA = StructType([
    StructField("dataset", StringType(), True),
    StructField("run_id", StringType(), True),
    StructField("source_type", StringType(), True),
    StructField("source_file", StringType(), True),
    StructField("source_record_id", StringType(), True),
    StructField("event_id", StringType(), True),
    StructField("raw_payload", StringType(), True),
    StructField("reason_codes", ArrayType(StringType()), True),
    StructField("observed_at", TimestampType(), True),
])


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder
        .appName("CDR-Quarantine-Storage-Tests")
        .master("local[2]")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )

    session.sparkContext.setLogLevel("ERROR")

    yield session

    session.stop()


def make_record(
    record_id,
    run_id="run-001",
    source_type="CDR",
):

    event_id = (
        record_id
        if source_type == "CDR"
        else None
    )

    reason_codes = (
        ["MALFORMED_JSON"]
        if source_type == "CDR"
        else ["INVALID_REGION"]
    )

    return (
        "cdr_dev",
        run_id,
        source_type,
        f"/data/raw/{record_id}.jsonl",
        record_id,
        event_id,
        f'{{"record_id":"{record_id}"}}',
        reason_codes,
        datetime(2026, 1, 1, 12, 0, 0),
    )


def make_df(spark, records):

    return spark.createDataFrame(
        records,
        schema=QUARANTINE_SCHEMA,
    )


def test_quarantine_initial_write(
    spark,
    tmp_path,
):

    records = [
        make_record("ID001"),
        make_record("ID002"),
        make_record(
            "ID003",
            source_type="CELL_INVENTORY",
        ),
    ]

    df = make_df(spark, records)

    result = write_quarantine_records(
        df,
        str(tmp_path),
        dataset="cdr_dev",
        run_id="run-001",
    )

    assert result.row_count == 3
    assert result.verified is True
    assert result.reused_existing is False

    readback = spark.read.parquet(
        result.output_path
    )

    assert readback.count() == 3

    assert set(readback.columns) == set(
        QUARANTINE_COLUMNS
    )

    actual_ids = {
        row["source_record_id"]
        for row in readback.collect()
    }

    assert actual_ids == {
        "ID001",
        "ID002",
        "ID003",
    }

    print("\nINITIAL QUARANTINE WRITE: PASS")


def test_quarantine_idempotent_write(
    spark,
    tmp_path,
):

    df = make_df(
        spark,
        [
            make_record("ID001"),
            make_record("ID002"),
        ],
    )

    first = write_quarantine_records(
        df,
        str(tmp_path),
        dataset="cdr_dev",
        run_id="run-001",
    )

    second = write_quarantine_records(
        df,
        str(tmp_path),
        dataset="cdr_dev",
        run_id="run-001",
    )

    assert first.row_count == 2
    assert second.row_count == 2

    

    readback = spark.read.parquet(
        second.output_path
    )

    assert readback.count() == 2

    ids = {
        row["source_record_id"]
        for row in readback.collect()
    }

    assert ids == {"ID001", "ID002"}

    assert first.reused_existing is False
    assert second.reused_existing is True

    print("\nQUARANTINE IDEMPOTENCY: PASS")




def test_quarantine_same_run_different_content_is_rejected(
    spark,
    tmp_path,
):

    original_df = make_df(
        spark,
        [make_record("OLD001")],
    )

    replacement_df = make_df(
        spark,
        [make_record("NEW001")],
    )

    original = write_quarantine_records(
        original_df,
        str(tmp_path),
        dataset="cdr_dev",
        run_id="run-001",
    )

    with pytest.raises(
        FileExistsError,
        match="different content",
    ):

        write_quarantine_records(
            replacement_df,
            str(tmp_path),
            dataset="cdr_dev",
            run_id="run-001",
        )

    # Previous output must remain unchanged.
    readback = spark.read.parquet(
        original.output_path
    )

    assert readback.count() == 1

    assert (
        readback.first()["source_record_id"]
        == "OLD001"
    )

    print("\nIMMUTABLE RUN OUTPUT: PASS")


def test_quarantine_independent_runs(
    spark,
    tmp_path,
):

    run1_df = make_df(
        spark,
        [make_record("RUN1_ID", "run-001")],
    )

    run2_df = make_df(
        spark,
        [make_record("RUN2_ID", "run-002")],
    )

    run1 = write_quarantine_records(
        run1_df,
        str(tmp_path),
        dataset="cdr_dev",
        run_id="run-001",
    )

    run2 = write_quarantine_records(
        run2_df,
        str(tmp_path),
        dataset="cdr_dev",
        run_id="run-002",
    )

    run1_read = spark.read.parquet(
        run1.output_path
    )

    run2_read = spark.read.parquet(
        run2.output_path
    )

    assert run1_read.count() == 1
    assert run2_read.count() == 1

    assert (
        run1_read.first()["source_record_id"]
        == "RUN1_ID"
    )

    assert (
        run2_read.first()["source_record_id"]
        == "RUN2_ID"
    )

    print("\nINDEPENDENT RUNS: PASS")


def test_quarantine_empty_output(
    spark,
    tmp_path,
):

    empty_df = make_df(
        spark,
        [],
    )

    result = write_quarantine_records(
        empty_df,
        str(tmp_path),
        dataset="cdr_dev",
        run_id="run-empty",
    )

    assert result.row_count == 0
    assert result.verified is True

    readback = spark.read.parquet(
        result.output_path
    )

    assert readback.count() == 0

    assert set(readback.columns) == set(
        QUARANTINE_COLUMNS
    )

    print("\nEMPTY QUARANTINE OUTPUT: PASS")



def test_quarantine_publish_failure_cleans_staging(
    spark,
    tmp_path,
    monkeypatch,
):

    df = make_df(
        spark,
        [make_record("ID001")],
    )

    target = (
        tmp_path
        / "dataset=cdr_dev"
        / "run_id=run-001"
    )

    original_replace = quarantine_storage.os.replace

    def failing_replace(source, destination):

        source_path = Path(source)
        destination_path = Path(destination)

        if (
            ".staging-" in source_path.name
            and destination_path == target
        ):
            raise OSError(
                "Simulated publication failure"
            )

        return original_replace(
            source,
            destination,
        )

    monkeypatch.setattr(
        quarantine_storage.os,
        "replace",
        failing_replace,
    )

    with pytest.raises(
        OSError,
        match="Simulated publication failure",
    ):

        write_quarantine_records(
            df,
            str(tmp_path),
            dataset="cdr_dev",
            run_id="run-001",
        )

    assert not target.exists()

    assert not list(
        target.parent.glob(".*.staging-*")
    )

    assert not list(
        target.parent.glob(".*.backup-*")
    )

    print("\nPUBLISH FAILURE CLEANUP: PASS")

