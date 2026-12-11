import json

import pytest

from batch.quality_report import (
    RunMetadata,
    CDRQualityStats,
    InventoryQualityStats,
    build_quality_report,
    write_quality_report,
)


def make_metadata(**overrides):

    values = {
        "dataset": "cdr_dev",
        "run_id": "run-001",
        "execution_status": "SUCCESS",
        "started_at_utc": "2026-01-01T12:00:00Z",
        "completed_at_utc": "2026-01-01T12:00:02Z",
        "duration_sec": 2.0,
        "spark_version": "3.5.6",
        "scope_start_utc": "2026-01-01T00:00:00Z",
        "scope_end_utc": "2026-01-02T00:00:00Z",
        "raw_snapshot_id": "snapshot-001",
        "raw_snapshot_sha256": "a" * 64,
        "inventory_sha256": "b" * 64,
        "attempt_id": "attempt-001",
        "output_artifact": "data/gold/cdr_dev/run-001",
    }

    values.update(overrides)

    return RunMetadata(**values)


def make_cdr(**overrides):

    values = {
        "input_rows": 5,
        "accepted_rows": 1,
        "duplicate_rows": 1,
        "rejected_rows": 3,
        "conflict_rows": 0,
        "conflict_event_ids": 0,
        "quarantine_rows": 3,
        "reason_code_counts": {
            "BAD_TIMESTAMP": 2,
            "UNKNOWN_CELL": 2,
            "INVALID_TIME_ORDER": 1,
        },
    }

    values.update(overrides)

    return CDRQualityStats(**values)


def make_inventory(**overrides):

    values = {
        "input_rows": 2,
        "rejected_rows": 0,
        "quarantine_rows": 0,
        "reason_code_counts": {},
    }

    values.update(overrides)

    return InventoryQualityStats(**values)


def test_quality_report_success():

    report = build_quality_report(
        make_metadata(),
        make_cdr(),
        make_inventory(),
    )

    assert report["quality_verdict"] == "PASS"

    assert report["accounting"]["matches"] is True

    assert report["cdr"]["input_rows"] == 5
    assert report["cdr"]["accepted_unique_rows"] == 1
    assert report["cdr"]["exact_duplicate_rows"] == 1
    assert report["cdr"]["validation_rejected_rows"] == 3

    assert report["pipeline_metrics"]["input_rows"] == 5
    assert report["pipeline_metrics"]["valid_rows"] == 1
    assert report["pipeline_metrics"]["duplicate_rows"] == 1
    assert report["pipeline_metrics"]["rejected_rows"] == 3


def test_multiple_reason_codes_do_not_increase_rejected_rows():

    cdr = make_cdr(
        rejected_rows=2,
        quarantine_rows=2,
        reason_code_counts={
            "BAD_TIMESTAMP": 2,
            "UNKNOWN_CELL": 1,
            "INVALID_TIME_ORDER": 1,
        },
    )

    report = build_quality_report(
        make_metadata(),
        cdr,
        make_inventory(),
    )

    assert report["cdr"]["validation_rejected_rows"] == 2

    # Reason frequencies count occurrences, not unique rejected records.
    assert sum(
        report["cdr"]["validation_reason_frequencies"].values()
    ) == 4


def test_conflicts_make_quality_fail_and_metrics_null():

    cdr = make_cdr(
        input_rows=5,
        accepted_rows=1,
        duplicate_rows=0,
        rejected_rows=1,
        conflict_rows=3,
        conflict_event_ids=1,
        quarantine_rows=4,
    )

    report = build_quality_report(
        make_metadata(),
        cdr,
        make_inventory(),
    )

    assert report["quality_verdict"] == "FAIL"

    assert report["cdr"]["conflict_rows"] == 3
    assert report["cdr"]["conflict_event_ids"] == 1

    metrics = report["pipeline_metrics"]

    assert metrics["input_rows"] is None
    assert metrics["valid_rows"] is None
    assert metrics["duplicate_rows"] is None
    assert metrics["rejected_rows"] is None

    assert "CONFLICTING_EVENT_ID" in report["quality_reasons"]


def test_accounting_mismatch_makes_quality_fail():

    cdr = make_cdr(
        input_rows=5,
        accepted_rows=1,
        duplicate_rows=1,
        rejected_rows=1,
        quarantine_rows=1,
    )

    report = build_quality_report(
        make_metadata(),
        cdr,
        make_inventory(),
    )

    assert report["accounting"]["matches"] is False
    assert report["accounting"]["status"] == "MISMATCH"
    assert report["quality_verdict"] == "FAIL"

    assert all(
        report["pipeline_metrics"][key] is None
        for key in (
            "input_rows",
            "valid_rows",
            "duplicate_rows",
            "rejected_rows",
        )
    )


def test_incomplete_classification_makes_metrics_null():

    report = build_quality_report(
        make_metadata(),
        make_cdr(),
        make_inventory(),
        classification_complete=False,
    )

    assert report["quality_verdict"] == "FAIL"
    assert report["accounting"]["classification_complete"] is False

    assert all(
        report["pipeline_metrics"][key] is None
        for key in (
            "input_rows",
            "valid_rows",
            "duplicate_rows",
            "rejected_rows",
        )
    )


def test_conflict_and_incomplete_classification_status():

    cdr = make_cdr(
        accepted_rows=1,
        duplicate_rows=0,
        rejected_rows=1,
        conflict_rows=3,
        conflict_event_ids=1,
        quarantine_rows=4,
    )

    report = build_quality_report(
        make_metadata(),
        cdr,
        make_inventory(),
        classification_complete=False,
    )

    assert report["accounting"]["status"] == "INCOMPLETE"


def test_inventory_quarantine_is_reported():

    inventory = make_inventory(
        input_rows=2,
        rejected_rows=1,
        quarantine_rows=1,
        reason_code_counts={
            "INVALID_REGION": 1,
        },
    )

    report = build_quality_report(
        make_metadata(),
        make_cdr(),
        inventory,
    )

    assert report["inventory"]["input_rows"] == 2
    assert report["inventory"]["valid_rows"] == 1
    assert report["inventory"]["rejected_rows"] == 1
    assert report["inventory"]["quarantine_rows"] == 1

    assert report["quality_verdict"] == "FAIL"


def test_empty_cdr_dataset_supports_zero_counts():

    cdr = make_cdr(
        input_rows=0,
        accepted_rows=0,
        duplicate_rows=0,
        rejected_rows=0,
        conflict_rows=0,
        conflict_event_ids=0,
        quarantine_rows=0,
        reason_code_counts={},
    )

    report = build_quality_report(
        make_metadata(),
        cdr,
        make_inventory(),
    )

    assert report["quality_verdict"] == "PASS"

    metrics = report["pipeline_metrics"]

    assert metrics["input_rows"] == 0
    assert metrics["valid_rows"] == 0
    assert metrics["duplicate_rows"] == 0
    assert metrics["rejected_rows"] == 0


def test_execution_status_is_independent_of_quality_verdict():

    report = build_quality_report(
        make_metadata(execution_status="FAILED"),
        make_cdr(),
        make_inventory(),
    )

    assert report["run"]["execution_status"] == "FAILED"
    assert report["pipeline_metrics"]["status"] == "FAILED"

    # Quality and execution status are different dimensions.
    assert report["quality_verdict"] == "PASS"


def test_invalid_snapshot_hash_is_rejected():

    with pytest.raises(ValueError):
        build_quality_report(
            make_metadata(raw_snapshot_sha256="invalid"),
            make_cdr(),
            make_inventory(),
        )


def test_invalid_quarantine_count_is_rejected():

    with pytest.raises(ValueError):
        build_quality_report(
            make_metadata(),
            make_cdr(quarantine_rows=99),
            make_inventory(),
        )


def test_quality_report_json_write(tmp_path):

    report = build_quality_report(
        make_metadata(),
        make_cdr(),
        make_inventory(),
    )

    output_path = tmp_path / "reports" / "quality.json"

    saved_path = write_quality_report(
        report,
        output_path,
    )

    assert output_path.exists()
    assert saved_path == str(output_path.resolve())

    loaded = json.loads(
        output_path.read_text(encoding="utf-8")
    )

    assert loaded == report


def test_quality_report_atomic_write_preserves_previous_file(
    tmp_path,
    monkeypatch,
):

    report = build_quality_report(
        make_metadata(),
        make_cdr(),
        make_inventory(),
    )

    output_path = tmp_path / "quality.json"

    output_path.write_text(
        '{"previous": true}\n',
        encoding="utf-8",
    )

    def fail_replace(source, destination):
        raise OSError("Simulated publication failure")

    monkeypatch.setattr(
        "batch.quality_report.os.replace",
        fail_replace,
    )

    with pytest.raises(OSError):
        write_quality_report(
            report,
            output_path,
        )

    assert json.loads(
        output_path.read_text(encoding="utf-8")
    ) == {"previous": True}

    temporary_files = list(
        tmp_path.glob("*.tmp")
    )

    assert temporary_files == []


def test_non_finite_json_value_is_rejected(tmp_path):

    report = {
        "quality_verdict": "PASS",
        "invalid_value": float("nan"),
    }

    output_path = tmp_path / "quality.json"

    output_path.write_text(
        '{"previous": true}\n',
        encoding="utf-8",
    )

    with pytest.raises(ValueError):
        write_quality_report(
            report,
            output_path,
        )

    assert json.loads(
        output_path.read_text(encoding="utf-8")
    ) == {"previous": True}

    assert list(tmp_path.glob("*.tmp")) == []
