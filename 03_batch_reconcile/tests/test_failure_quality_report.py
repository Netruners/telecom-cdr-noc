
import json
from dataclasses import replace

import pytest

from batch.quality_report import (
    REPORT_SCHEMA_VERSION,
    RunMetadata,
    InventoryQualityStats,
    FailureDetails,
    build_failure_quality_report,
    write_quality_report,
    QuarantineStorageOutcome,
)


def make_metadata(**overrides):
    values = {
        "dataset": "cdr_dev",
        "run_id": "run-failure-001",
        "execution_status": "FAILED",
        "started_at_utc": "2026-01-01T12:00:00Z",
        "completed_at_utc": "2026-01-01T12:00:30Z",
        "duration_sec": 30.0,
        "spark_version": "3.5.6",
        "scope_start_utc": "2026-01-01T00:00:00Z",
        "scope_end_utc": "2026-01-02T00:00:00Z",
        "raw_snapshot_id": "snapshot-001",
        "raw_snapshot_sha256": "a" * 64,
        "inventory_sha256": "b" * 64,
        "attempt_id": "attempt-001",
        "output_artifact": None,
    }

    values.update(overrides)

    return RunMetadata(**values)


def make_inventory(
    input_rows=10,
    rejected_rows=2,
    quarantine_rows=2,
    reason_code_counts=None,
):
    return InventoryQualityStats(
        input_rows=input_rows,
        rejected_rows=rejected_rows,
        quarantine_rows=quarantine_rows,
        reason_code_counts=(
            reason_code_counts
            if reason_code_counts is not None
            else {"INVALID_REGION": 2}
        ),
    )


def make_failure(**overrides):
    values = {
        "stage": "TRUSTED_INVENTORY_REFERENCE",
        "code": "INVENTORY_REFERENCE_REJECTED",
        "message": "Inventory contains invalid rows",
        "exception_type": "ValueError",
    }

    values.update(overrides)

    return FailureDetails(**values)


def test_failure_report_contract():

    report = build_failure_quality_report(
        metadata=make_metadata(),
        inventory=make_inventory(),
        failure=make_failure(),
    )

    assert report["report_schema_version"] == REPORT_SCHEMA_VERSION

    assert report["run"]["execution_status"] == "FAILED"

    assert report["quality_verdict"] == "FAIL"

    assert report["failure"] == {
        "stage": "TRUSTED_INVENTORY_REFERENCE",
        "code": "INVENTORY_REFERENCE_REJECTED",
        "message": "Inventory contains invalid rows",
        "exception_type": "ValueError",
    }

    # CDR processing has not started.
    cdr = report["cdr"]

    assert cdr["input_rows"] is None
    assert cdr["accepted_unique_rows"] is None
    assert cdr["exact_duplicate_rows"] is None
    assert cdr["validation_rejected_rows"] is None
    assert cdr["conflict_rows"] is None
    assert cdr["quarantine_rows"] is None

    # Inventory statistics must remain available.
    assert report["inventory"]["input_rows"] == 10
    assert report["inventory"]["valid_rows"] == 8
    assert report["inventory"]["rejected_rows"] == 2
    assert report["inventory"]["quarantine_rows"] == 2

    # CDR accounting must remain incomplete.
    assert report["accounting"]["status"] == "INCOMPLETE"
    assert report["accounting"]["matches"] is None
    assert report["accounting"]["classification_complete"] is False

    assert report["pipeline_metrics"]["status"] == "FAILED"

    print("FAILURE REPORT CONTRACT: PASS")


def test_empty_inventory_failure_report():

    inventory = make_inventory(
        input_rows=0,
        rejected_rows=0,
        quarantine_rows=0,
        reason_code_counts={},
    )

    report = build_failure_quality_report(
        metadata=make_metadata(),
        inventory=inventory,
        failure=make_failure(
            code="EMPTY_INVENTORY",
            message="Inventory is empty",
        ),
    )

    assert report["inventory"]["input_rows"] == 0
    assert report["inventory"]["valid_rows"] == 0

    assert "EMPTY_CELL_INVENTORY" in report["quality_reasons"]

    assert report["quality_verdict"] == "FAIL"

    print("EMPTY INVENTORY FAILURE: PASS")


def test_duplicate_inventory_rows_are_reported():

    inventory = make_inventory(
        input_rows=4,
        rejected_rows=2,
        quarantine_rows=2,
        reason_code_counts={
            "DUPLICATE_CELL_ID": 2,
        },
    )

    report = build_failure_quality_report(
        metadata=make_metadata(),
        inventory=inventory,
        failure=make_failure(),
    )

    assert report["inventory"]["input_rows"] == 4
    assert report["inventory"]["valid_rows"] == 2
    assert report["inventory"]["rejected_rows"] == 2

    assert (
        report["inventory"]["reason_code_frequencies"]
        == {"DUPLICATE_CELL_ID": 2}
    )

    assert "INVALID_CELL_INVENTORY" in report["quality_reasons"]

    print("DUPLICATE INVENTORY REPORTING: PASS")


def test_failure_report_rejects_success_execution_status():

    metadata = make_metadata(
        execution_status="SUCCESS"
    )

    with pytest.raises(ValueError):
        build_failure_quality_report(
            metadata=metadata,
            inventory=make_inventory(),
            failure=make_failure(),
        )


@pytest.mark.parametrize(
    "field",
    [
        "stage",
        "code",
        "message",
        "exception_type",
    ],
)
def test_failure_report_rejects_empty_failure_details(field):

    failure = make_failure(**{field: ""})

    with pytest.raises(ValueError):
        build_failure_quality_report(
            metadata=make_metadata(),
            inventory=make_inventory(),
            failure=failure,
        )


def test_failure_report_rejects_invalid_snapshot_hash():

    metadata = make_metadata(
        raw_snapshot_sha256="invalid-hash"
    )

    with pytest.raises(ValueError):
        build_failure_quality_report(
            metadata=metadata,
            inventory=make_inventory(),
            failure=make_failure(),
        )


def test_failure_report_rejects_inventory_accounting_mismatch():

    inventory = make_inventory(
        input_rows=10,
        rejected_rows=2,
        quarantine_rows=1,
    )

    with pytest.raises(ValueError):
        build_failure_quality_report(
            metadata=make_metadata(),
            inventory=inventory,
            failure=make_failure(),
        )


def test_failure_report_json_persistence(tmp_path):

    report = build_failure_quality_report(
        metadata=make_metadata(),
        inventory=make_inventory(),
        failure=make_failure(),
    )

    output_path = tmp_path / "failed_report.json"

    saved_path = write_quality_report(
        report,
        output_path,
    )

    assert output_path.exists()
    assert saved_path == str(output_path.resolve())

    with output_path.open(
        encoding="utf-8"
    ) as file:
        loaded_report = json.load(file)

    assert loaded_report == report
    assert loaded_report["run"]["execution_status"] == "FAILED"
    assert loaded_report["cdr"]["input_rows"] is None

    print("FAILURE REPORT JSON PERSISTENCE: PASS")


@pytest.mark.parametrize(
    "stage",
    [
        "INVENTORY_READ",
        "INVENTORY_VALIDATION",
        "INVENTORY_METRICS",
    ],
)
def test_failure_report_without_inventory_stats(stage):
    report = build_failure_quality_report(
        metadata=make_metadata(),
        inventory=None,
        failure=make_failure(
            stage=stage,
            code="INVENTORY_PROCESSING_FAILED",
        ),
    )

    assert report["inventory"] == {
        "input_rows": None,
        "valid_rows": None,
        "rejected_rows": None,
        "quarantine_rows": None,
        "reason_code_frequencies": None,
    }

    assert report["quality_reasons"] == [
        "BATCH_EXECUTION_FAILED",
        "INVENTORY_PROCESSING_FAILED",
    ]

    assert report["failure"]["stage"] == stage
    assert report["run"]["execution_status"] == "FAILED"
    assert report["quality_verdict"] == "FAIL"

    assert report["cdr"]["processing_status"] == "NOT_STARTED"

    assert all(
        value is None
        for key, value in report["cdr"].items()
        if key != "processing_status"
    )

    assert report["accounting"] == {
        "status": "INCOMPLETE",
        "input_rows": None,
        "observed_classified_rows": None,
        "matches": None,
        "classification_complete": False,
    }

    assert report["pipeline_metrics"]["status"] == "FAILED"

    for field in (
        "input_rows",
        "valid_rows",
        "duplicate_rows",
        "rejected_rows",
    ):
        assert report["pipeline_metrics"][field] is None


def test_failure_report_without_inventory_stats_json_round_trip(
    tmp_path,
):
    report = build_failure_quality_report(
        metadata=make_metadata(),
        inventory=None,
        failure=make_failure(
            stage="INVENTORY_READ",
            code="INVENTORY_READ_FAILED",
        ),
    )

    output_path = tmp_path / "failure_without_inventory.json"

    write_quality_report(report, output_path)

    loaded = json.loads(
        output_path.read_text(encoding="utf-8")
    )

    assert loaded == report
    assert loaded["inventory"]["input_rows"] is None
    assert loaded["inventory"]["reason_code_frequencies"] is None


def test_failure_report_rejects_invalid_inventory_type():
    with pytest.raises(
        TypeError,
        match="inventory must be InventoryQualityStats or None",
    ):
        build_failure_quality_report(
            metadata=make_metadata(),
            inventory={},
            failure=make_failure(),
        )


def test_missing_inventory_does_not_bypass_metadata_validation():
    with pytest.raises(ValueError):
        build_failure_quality_report(
            metadata=make_metadata(
                raw_snapshot_sha256="invalid-hash",
            ),
            inventory=None,
            failure=make_failure(),
        )



@pytest.mark.parametrize(
    "status",
    ["NOT_STARTED", "FAILED", "COMPLETED"],
)
def test_failure_report_records_cdr_processing_status(status):
    report = build_failure_quality_report(
        metadata=make_metadata(),
        inventory=make_inventory(),
        failure=make_failure(),
        cdr_processing_status=status,
    )

    assert report["cdr"]["processing_status"] == status
    assert report["run"]["execution_status"] == "FAILED"
    assert report["quality_verdict"] == "FAIL"

    assert all(
        value is None
        for key, value in report["cdr"].items()
        if key != "processing_status"
    )


@pytest.mark.parametrize(
    "status",
    ["", "UNKNOWN", None, 1],
)
def test_failure_report_rejects_invalid_cdr_processing_status(status):
    with pytest.raises(
        ValueError,
        match="Invalid cdr_processing_status",
    ):
        build_failure_quality_report(
            metadata=make_metadata(),
            inventory=None,
            failure=make_failure(),
            cdr_processing_status=status,
        )


def test_inventory_quarantine_storage_defaults_to_not_attempted():
    report = build_failure_quality_report(
        metadata=make_metadata(),
        inventory=None,
        failure=make_failure(),
    )

    assert report["quarantine_storage"]["inventory"] == {
        "status": "NOT_ATTEMPTED",
        "output_path": None,
        "persisted_rows": None,
        "verified": False,
        "failure": None,
    }


def test_inventory_quarantine_storage_written():
    report = build_failure_quality_report(
        metadata=make_metadata(),
        inventory=make_inventory(),
        failure=make_failure(),
        inventory_quarantine_storage=QuarantineStorageOutcome(
            status="WRITTEN",
            output_path="/tmp/inventory-quarantine",
            persisted_rows=2,
            verified=True,
        ),
    )

    storage = report["quarantine_storage"]["inventory"]

    assert storage["status"] == "WRITTEN"
    assert storage["persisted_rows"] == 2
    assert storage["verified"] is True
    assert storage["failure"] is None


def test_inventory_quarantine_write_failure_preserves_measurements():
    primary_failure = make_failure()

    storage_failure = make_failure(
        stage="INVENTORY_QUARANTINE_WRITE",
        code="QUARANTINE_WRITE_FAILED",
        message="Storage unavailable",
        exception_type="OSError",
    )

    report = build_failure_quality_report(
        metadata=make_metadata(),
        inventory=make_inventory(),
        failure=primary_failure,
        inventory_quarantine_storage=QuarantineStorageOutcome(
            status="FAILED",
            failure=storage_failure,
        ),
    )

    assert report["inventory"]["input_rows"] == 10
    assert report["inventory"]["rejected_rows"] == 2
    assert report["inventory"]["quarantine_rows"] == 2

    storage = report["quarantine_storage"]["inventory"]

    assert storage["status"] == "FAILED"
    assert storage["persisted_rows"] is None
    assert storage["output_path"] is None
    assert storage["verified"] is False
    assert storage["failure"]["code"] == "QUARANTINE_WRITE_FAILED"

    # The storage error must not replace the primary failure.
    assert report["failure"]["code"] == primary_failure.code


@pytest.mark.parametrize(
    "outcome",
    [
        QuarantineStorageOutcome(status="UNKNOWN"),
        QuarantineStorageOutcome(
            status="WRITTEN",
            output_path="/tmp/quarantine",
            persisted_rows=2,
            verified=False,
        ),
        QuarantineStorageOutcome(
            status="WRITTEN",
            output_path="/tmp/quarantine",
            persisted_rows=-1,
            verified=True,
        ),
        QuarantineStorageOutcome(
            status="NOT_ATTEMPTED",
            persisted_rows=0,
        ),
        QuarantineStorageOutcome(status="FAILED"),
        QuarantineStorageOutcome(
            status="FAILED",
            persisted_rows=0,
            failure=make_failure(),
        ),
    ],
)
def test_invalid_inventory_quarantine_storage_is_rejected(outcome):
    with pytest.raises((ValueError, TypeError)):
        build_failure_quality_report(
            metadata=make_metadata(),
            inventory=make_inventory(),
            failure=make_failure(),
            inventory_quarantine_storage=outcome,
        )


def test_persisted_inventory_quarantine_count_must_match():
    with pytest.raises(
        ValueError,
        match="Persisted inventory quarantine count mismatch",
    ):
        build_failure_quality_report(
            metadata=make_metadata(),
            inventory=make_inventory(),
            failure=make_failure(),
            inventory_quarantine_storage=QuarantineStorageOutcome(
                status="WRITTEN",
                output_path="/tmp/quarantine",
                persisted_rows=1,
                verified=True,
            ),
        )