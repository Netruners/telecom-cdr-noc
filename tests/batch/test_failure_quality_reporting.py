import json

import pytest

from batch import quality_reporting
from batch.quality_reporting import (
    FailureReportResult,
    build_and_write_failure_report,
)
from tests.batch.test_failure_quality_report import (
    make_metadata,
    make_inventory,
    make_failure,
)

from batch.quality_report import QuarantineStorageOutcome

@pytest.mark.parametrize("has_inventory", [True, False])
def test_build_and_write_failure_report(
    tmp_path,
    monkeypatch,
    has_inventory,
):
    def unexpected_collection(*args, **kwargs):
        pytest.fail("Failure reporting must not collect Spark statistics")

    monkeypatch.setattr(
        quality_reporting,
        "collect_batch_quality_stats",
        unexpected_collection,
    )

    inventory = make_inventory() if has_inventory else None
    output_path = tmp_path / "reports" / "failure.json"

    result = build_and_write_failure_report(
        metadata=make_metadata(),
        inventory=inventory,
        failure=make_failure(),
        report_path=output_path,
    )

    assert isinstance(result, FailureReportResult)
    assert result.report_path == str(output_path.resolve())

    loaded = json.loads(output_path.read_text(encoding="utf-8"))

    assert loaded == result.report
    assert loaded["run"]["execution_status"] == "FAILED"
    assert loaded["quality_verdict"] == "FAIL"
    assert loaded["cdr"]["input_rows"] is None

    if has_inventory:
        assert loaded["inventory"]["input_rows"] == 10
        assert loaded["inventory"]["rejected_rows"] == 2
    else:
        assert all(
            value is None
            for value in loaded["inventory"].values()
        )


def test_invalid_report_preserves_existing_file(tmp_path):
    output_path = tmp_path / "failure.json"
    previous_content = '{"previous": true}\n'
    output_path.write_text(previous_content, encoding="utf-8")

    with pytest.raises(ValueError):
        build_and_write_failure_report(
            metadata=make_metadata(execution_status="SUCCESS"),
            inventory=None,
            failure=make_failure(),
            report_path=output_path,
        )

    assert output_path.read_text(encoding="utf-8") == previous_content


def test_failure_report_write_error_propagates(
    tmp_path,
    monkeypatch,
):
    expected_error = OSError("Report storage unavailable")

    def failing_writer(*, report, output_path):
        raise expected_error

    monkeypatch.setattr(
        quality_reporting,
        "write_quality_report",
        failing_writer,
    )

    with pytest.raises(OSError) as captured:
        build_and_write_failure_report(
            metadata=make_metadata(),
            inventory=None,
            failure=make_failure(),
            report_path=tmp_path / "failure.json",
        )

    assert captured.value is expected_error



def test_failure_reporting_persists_cdr_processing_status(tmp_path):
    output_path = tmp_path / "failure.json"

    result = build_and_write_failure_report(
        metadata=make_metadata(),
        inventory=make_inventory(),
        failure=make_failure(
            stage="CDR_PROCESSING",
            code="CDR_PROCESSING_FAILED",
        ),
        report_path=output_path,
        cdr_processing_status="FAILED",
    )

    loaded = json.loads(
        output_path.read_text(encoding="utf-8")
    )

    assert result.report["cdr"]["processing_status"] == "FAILED"
    assert loaded["cdr"]["processing_status"] == "FAILED"
    assert loaded["cdr"]["input_rows"] is None


def test_failure_reporting_persists_quarantine_storage_failure(tmp_path):
    output_path = tmp_path / "failure.json"

    outcome = QuarantineStorageOutcome(
        status="FAILED",
        failure=make_failure(
            stage="INVENTORY_QUARANTINE_WRITE",
            code="QUARANTINE_WRITE_FAILED",
            message="Storage unavailable",
            exception_type="OSError",
        ),
    )

    result = build_and_write_failure_report(
        metadata=make_metadata(),
        inventory=make_inventory(),
        failure=make_failure(),
        report_path=output_path,
        inventory_quarantine_storage=outcome,
    )

    loaded = json.loads(
        output_path.read_text(encoding="utf-8")
    )

    assert loaded == result.report
    assert loaded["inventory"]["quarantine_rows"] == 2

    storage = loaded["quarantine_storage"]["inventory"]

    assert storage["status"] == "FAILED"
    assert storage["persisted_rows"] is None
    assert storage["failure"]["code"] == "QUARANTINE_WRITE_FAILED"