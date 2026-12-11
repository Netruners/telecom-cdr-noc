import json
from dataclasses import replace
from pathlib import Path
from unittest.mock import Mock

import pytest

from batch import orchestrator as runner
from batch import quality_reporting as reporting
from batch.quality_metrics import BatchQualityStats
from batch.quality_report import CDRQualityStats, InventoryQualityStats
from batch.quarantine_storage import QuarantineWriteResult
from tests.batch.test_failure_quality_report import make_metadata
from tests.batch.test_inventory_orchestration import setup_gate, spark
from tests.batch.test_cdr_orchestration import setup_cdr
from tests.batch.test_cdr_quarantine_orchestration import setup_quarantine


@pytest.fixture
def setup_batch(setup_quarantine, monkeypatch, tmp_path):
    calls, kwargs = setup_quarantine
    kwargs.pop("report_path")
    kwargs["report_root"] = tmp_path / "reports"
    stats = BatchQualityStats(
        cdr=CDRQualityStats(4, 1, 1, 1, 1, 1, 2, {"UNKNOWN_CELL": 1}),
        inventory=InventoryQualityStats(2, 0, 0, {}),
    )
    collector = Mock(return_value=stats)
    monkeypatch.setattr(reporting, "collect_batch_quality_stats", collector)
    calls["collect_batch_quality_stats"] = collector
    return calls, kwargs


def attempt_report(kwargs, attempt_id=None):
    meta = kwargs["metadata"]
    return (Path(kwargs["report_root"]) / f"dataset={meta.dataset}" / f"run_id={meta.run_id}"
            / "attempts" / f"attempt_id={attempt_id or meta.attempt_id}" / "quality_report.json")


def test_final_report_runs_only_after_verified_storage(setup_batch, monkeypatch):
    calls, kwargs = setup_batch
    order = Mock()
    order.attach_mock(calls["write_quarantine_records"], "storage")
    order.attach_mock(calls["collect_batch_quality_stats"], "metrics")
    writer = Mock(wraps=reporting.write_quality_report)
    monkeypatch.setattr(reporting, "write_quality_report", writer)
    order.attach_mock(writer, "report")
    result = runner.run_batch(**kwargs)
    assert [call[0] for call in order.mock_calls] == ["storage", "metrics", "report"]
    assert result.quality.report_path == str(attempt_report(kwargs).resolve())
    saved = json.loads(attempt_report(kwargs).read_text())
    assert saved == result.quality.report
    assert saved["run"]["execution_status"] == "SUCCESS"
    assert saved["quality_verdict"] == "FAIL"  # A conflict is not an execution exception.
    assert saved["accounting"]["classification_complete"] is True
    assert saved["quarantine_storage"]["cdr"]["status"] == "WRITTEN"
    assert saved["quarantine_storage"]["inventory"]["status"] == "NOT_ATTEMPTED"
    assert saved["run"]["output_artifact"] == result.quarantine.storage.output_path
    assert saved["run"]["started_at_utc"] == result.quarantine.classification.inputs.started_at_utc
    calls["collect_batch_quality_stats"].assert_called_once()


def test_completion_time_is_after_metrics_collection(setup_batch, monkeypatch):
    calls, kwargs = setup_batch
    stamp = {"value": "2026-01-01T12:00:00Z", "clock": 10.0}
    monkeypatch.setattr(runner, "_utc_now", lambda: stamp["value"])
    monkeypatch.setattr(runner, "monotonic", lambda: stamp["clock"])
    stats = calls["collect_batch_quality_stats"].return_value
    def collect(**_):
        stamp.update(value="2026-01-01T12:00:45Z", clock=55.0)
        return stats
    calls["collect_batch_quality_stats"].side_effect = collect
    report = runner.run_batch(**kwargs).quality.report
    assert report["run"]["completed_at_utc"] == "2026-01-01T12:00:45Z"
    assert report["run"]["duration_sec"] == 45.0


@pytest.mark.parametrize("failure_at", ["metrics", "build", "write"])
def test_final_reporting_failure_preserves_written_quarantine(setup_batch, monkeypatch, failure_at):
    calls, kwargs = setup_batch
    primary = OSError("Final reporting failed")
    if failure_at == "metrics":
        calls["collect_batch_quality_stats"].side_effect = primary
    elif failure_at == "build":
        monkeypatch.setattr(reporting, "build_quality_report", Mock(side_effect=primary))
    else:
        real_write = reporting.write_quality_report
        def write(report, output_path):
            if report["run"]["execution_status"] == "SUCCESS":
                raise primary
            return real_write(report, output_path)
        monkeypatch.setattr(reporting, "write_quality_report", write)
    with pytest.raises(runner.BatchReportingError) as caught:
        runner.run_batch(**kwargs)
    assert caught.value.primary_error is primary
    assert caught.value.__cause__ is primary
    report = json.loads(attempt_report(kwargs).read_text())
    assert report["failure"]["stage"] == "QUALITY_REPORTING"
    assert report["run"]["execution_status"] == "FAILED"
    assert report["cdr"]["processing_status"] == "COMPLETED"
    assert report["quarantine_storage"]["cdr"]["status"] == "WRITTEN"
    assert report["quarantine_storage"]["cdr"]["persisted_rows"] == 2
    calls["write_quarantine_records"].assert_called_once()
    assert calls["collect_batch_quality_stats"].call_count == 1


def test_both_reports_fail_without_losing_original(setup_batch, monkeypatch):
    calls, kwargs = setup_batch
    primary = RuntimeError("Metrics unavailable")
    secondary = OSError("Failure report unavailable")
    calls["collect_batch_quality_stats"].side_effect = primary
    monkeypatch.setattr(runner, "build_and_write_failure_report", Mock(side_effect=secondary))
    with pytest.raises(runner.BatchReportingError) as caught:
        runner.run_batch(**kwargs)
    assert caught.value.primary_error is primary
    assert caught.value.report_error is secondary
    assert caught.value.report_path is None
    assert caught.value.cdr_storage.status == "WRITTEN"


@pytest.mark.parametrize("failure_at", ["inventory", "storage"])
def test_upstream_failure_never_collects_final_metrics(setup_batch, failure_at):
    calls, kwargs = setup_batch
    if failure_at == "inventory":
        calls["collect_inventory_quality_stats"].return_value = InventoryQualityStats(0, 0, 0)
        calls["write_quarantine_records"].return_value = QuarantineWriteResult("/tmp/inventory", 0, True, False)
    else:
        calls["write_quarantine_records"].side_effect = OSError("Storage failed")
    with pytest.raises(runner.BatchInputError):
        runner.run_batch(**kwargs)
    calls["collect_batch_quality_stats"].assert_not_called()
    if failure_at == "inventory":
        calls["read_cdr_raw"].assert_not_called()


def test_report_root_cannot_overlap_quarantine(setup_batch):
    calls, kwargs = setup_batch
    kwargs["report_root"] = kwargs["cdr_quarantine_root"]
    with pytest.raises(ValueError, match="roots must be separate"):
        runner.run_batch(**kwargs)
    calls["read_cell_inventory_raw"].assert_not_called()


def test_retry_keeps_observed_at_and_preserves_first_report(setup_batch):
    calls, kwargs = setup_batch
    first = runner.run_batch(**kwargs)
    previous = Path(first.quality.report_path).read_bytes()
    observed = calls["build_cdr_quarantine_records"].call_args.kwargs["observed_at_utc"]
    kwargs["metadata"] = replace(kwargs["metadata"], attempt_id="attempt-002")
    calls["write_quarantine_records"].return_value = QuarantineWriteResult("/tmp/cdr", 2, True, True)
    second = runner.run_batch(**kwargs)
    assert second.quarantine.reused_existing is True
    assert calls["build_cdr_quarantine_records"].call_args.kwargs["observed_at_utc"] == observed
    assert first.quality.report_path != second.quality.report_path
    assert Path(first.quality.report_path).read_bytes() == previous


def test_reusing_attempt_id_is_rejected_before_read(setup_batch):
    calls, kwargs = setup_batch
    runner.run_batch(**kwargs)
    calls["read_cell_inventory_raw"].reset_mock()
    with pytest.raises(FileExistsError, match="attempt_id already used"):
        runner.run_batch(**kwargs)
    calls["read_cell_inventory_raw"].assert_not_called()


@pytest.mark.parametrize("field,value", [
    ("raw_snapshot_sha256", "c" * 64), ("inventory_sha256", "c" * 64),
    ("scope_end_utc", "2026-01-03T00:00:00Z"), ("raw_snapshot_id", "new-snapshot"),
])
def test_changed_run_identity_rejected_before_read(setup_batch, field, value):
    calls, kwargs = setup_batch
    runner.run_batch(**kwargs)
    kwargs["metadata"] = replace(kwargs["metadata"], attempt_id="attempt-002", **{field: value})
    calls["read_cell_inventory_raw"].reset_mock()
    with pytest.raises(ValueError, match="Run identity changed"):
        runner.run_batch(**kwargs)
    calls["read_cell_inventory_raw"].assert_not_called()


@pytest.mark.parametrize("field", ["inventory_path", "cdr_path", "cdr_quarantine_root"])
def test_changed_input_or_output_path_rejected_before_read(setup_batch, field):
    calls, kwargs = setup_batch
    runner.run_batch(**kwargs)
    kwargs["metadata"] = replace(kwargs["metadata"], attempt_id="attempt-002")
    kwargs[field] = kwargs[field] + "-changed"
    calls["read_cell_inventory_raw"].reset_mock()
    with pytest.raises(ValueError, match="Run identity changed"):
        runner.run_batch(**kwargs)
    calls["read_cell_inventory_raw"].assert_not_called()


def test_inventory_failure_retry_preserves_timestamp_and_reports(setup_batch):
    calls, kwargs = setup_batch
    calls["collect_inventory_quality_stats"].return_value = InventoryQualityStats(
        2, 1, 1, {"INVALID_REGION": 1}
    )
    calls["write_quarantine_records"].return_value = QuarantineWriteResult("/tmp/iq", 1, True, False)
    with pytest.raises(runner.BatchInputError):
        runner.run_batch(**kwargs)
    observed = calls["build_inventory_quarantine_records"].call_args.kwargs["observed_at_utc"]
    first_path = attempt_report(kwargs)
    first_report = first_path.read_bytes()
    kwargs["metadata"] = replace(kwargs["metadata"], attempt_id="attempt-002")
    calls["write_quarantine_records"].return_value = QuarantineWriteResult("/tmp/iq", 1, True, True)
    with pytest.raises(runner.BatchInputError):
        runner.run_batch(**kwargs)
    assert calls["build_inventory_quarantine_records"].call_args.kwargs["observed_at_utc"] == observed
    assert first_path.read_bytes() == first_report
    assert attempt_report(kwargs).is_file()
    calls["read_cdr_raw"].assert_not_called()


@pytest.mark.parametrize("case", ["clean", "retry_after_report_failure"])
def test_real_spark_complete_batch_and_retry(spark, tmp_path, monkeypatch, case):
    inventory = tmp_path / "inventory.csv"
    inventory.write_text("cell_id,region_id,technology,capacity_mbps,active\nCELL001,R1,4G,200,true\n")
    base = dict(event_id="E1", subscriber_id="S1", cell_id="CELL001",
                start_ts="2026-01-01T00:00:00Z", end_ts="2026-01-01T00:01:00Z",
                outcome="COMPLETED", schema_version=1)
    rows = [json.dumps(base)]
    if case != "clean":
        rows += [json.dumps(dict(base, event_id="E2", subscriber_id="S2")),
                 json.dumps(dict(base, event_id="E2", subscriber_id="S3")), "not-json"]
    cdr = tmp_path / "cdr.jsonl"
    cdr.write_text("\n".join(rows) + "\n")
    kwargs = dict(spark=spark, metadata=make_metadata(), inventory_path=str(inventory),
                  cdr_path=str(cdr), inventory_quarantine_root=str(tmp_path / "iq"),
                  cdr_quarantine_root=str(tmp_path / "cq"), report_root=tmp_path / "reports")
    previous = None
    if case != "clean":
        actual_reporter = runner.build_and_write_quality_report
        monkeypatch.setattr(runner, "build_and_write_quality_report", Mock(side_effect=OSError("Injected report failure")))
        with pytest.raises(runner.BatchReportingError):
            runner.run_batch(**kwargs)
        first_path = attempt_report(kwargs)
        previous = first_path.read_bytes()
        failed = json.loads(previous)
        assert failed["quarantine_storage"]["cdr"]["status"] == "WRITTEN"
        stored_path = failed["quarantine_storage"]["cdr"]["output_path"]
        parquet_before = {str(p): p.stat().st_mtime_ns for p in Path(stored_path).rglob("*.parquet")}
        monkeypatch.setattr(runner, "build_and_write_quality_report", actual_reporter)
        kwargs["metadata"] = replace(kwargs["metadata"], attempt_id="attempt-002")
    result = runner.run_batch(**kwargs)
    report = json.loads(Path(result.quality.report_path).read_text())
    assert report == result.quality.report
    assert report["run"]["execution_status"] == "SUCCESS"
    assert report["cdr"]["input_rows"] == len(rows)
    assert report["accounting"]["matches"] is True
    assert report["quarantine_storage"]["cdr"]["verified"] is True
    if case == "clean":
        assert report["quality_verdict"] == "PASS"
        assert report["cdr"]["quarantine_rows"] == 0
    else:
        assert report["quality_verdict"] == "PASS"
        assert report["cdr"]["conflict_rows"] == 0
        assert report["cdr"]["quarantine_rows"] == 1
        assert report["pipeline_metrics"]["input_rows"] == 4
        assert result.quarantine.reused_existing is True
        assert first_path.read_bytes() == previous
        parquet_after = {str(p): p.stat().st_mtime_ns for p in Path(stored_path).rglob("*.parquet")}
        assert parquet_after == parquet_before
