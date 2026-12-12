import json
from collections import Counter
from unittest.mock import Mock

import pytest

from batch import orchestrator as runner
from batch.quality_report import (
    InventoryQualityStats, QuarantineStorageOutcome, build_failure_quality_report,
)
from batch.quality_reporting import build_and_write_failure_report
from batch.quarantine_storage import QuarantineWriteResult
from tests.batch.test_failure_quality_report import make_metadata, make_failure
from tests.batch.test_inventory_orchestration import setup_gate, spark
from tests.batch.test_cdr_orchestration import setup_cdr


@pytest.fixture
def setup_quarantine(setup_cdr, monkeypatch, tmp_path):
    calls, kwargs = setup_cdr
    kwargs["cdr_quarantine_root"] = str(tmp_path / "cdr-quarantine")
    frame = Mock(name="cdr_quarantine")
    frame.count.return_value = 2
    calls["build_cdr_quarantine_records"] = Mock(return_value=frame)
    monkeypatch.setattr(runner, "build_cdr_quarantine_records", calls["build_cdr_quarantine_records"])
    calls["write_quarantine_records"].return_value = QuarantineWriteResult(
        str(tmp_path / "cdr-quarantine" / "run"), 2, True, False
    )
    return calls, kwargs


def read_report(kwargs):
    return json.loads(kwargs["report_path"].read_text(encoding="utf-8"))


@pytest.mark.parametrize("reused", [False, True])
def test_writes_only_rejected_and_conflicting_records(setup_quarantine, reused):
    calls, kwargs = setup_quarantine
    calls["write_quarantine_records"].return_value = QuarantineWriteResult(
        "/tmp/confirmed-cdr-quarantine", 2, True, reused
    )
    result = runner.quarantine_batch_cdr(**kwargs)
    dedup = result.classification.deduplication
    calls["build_cdr_quarantine_records"].assert_called_once_with(
        dedup.ineligible, dedup.conflicts,
        dataset=kwargs["metadata"].dataset, run_id=kwargs["metadata"].run_id,
        observed_at_utc=result.classification.inputs.started_at_utc,
    )
    calls["write_quarantine_records"].assert_called_once_with(
        result.cdr_quarantine, kwargs["cdr_quarantine_root"],
        dataset=kwargs["metadata"].dataset, run_id=kwargs["metadata"].run_id,
    )
    assert result.storage.persisted_rows == 2
    assert result.storage.status == "WRITTEN"
    assert result.reused_existing is reused
    assert not kwargs["report_path"].exists()


@pytest.mark.parametrize("stage", ["build", "count", "mismatch"])
def test_build_or_count_failure_never_calls_writer(setup_quarantine, stage):
    calls, kwargs = setup_quarantine
    if stage == "build":
        calls["build_cdr_quarantine_records"].side_effect = RuntimeError("Cannot build")
    elif stage == "count":
        calls["build_cdr_quarantine_records"].return_value.count.side_effect = RuntimeError("Spark task failed")
    else:
        calls["build_cdr_quarantine_records"].return_value.count.return_value = 99
    with pytest.raises(runner.CDRProcessingError) as caught:
        runner.quarantine_batch_cdr(**kwargs)
    calls["write_quarantine_records"].assert_not_called()
    report = read_report(kwargs)
    assert report["cdr"]["processing_status"] == "COMPLETED"
    assert report["run"]["execution_status"] == "FAILED"
    assert report["quarantine_storage"]["cdr"]["status"] == "NOT_ATTEMPTED"
    assert caught.value.report_error is None


def test_write_failure_preserves_inventory_and_cdr_failure(setup_quarantine):
    calls, kwargs = setup_quarantine
    primary = OSError("Storage unavailable")
    calls["write_quarantine_records"].side_effect = primary
    with pytest.raises(runner.CDRProcessingError) as caught:
        runner.quarantine_batch_cdr(**kwargs)
    report = read_report(kwargs)
    assert report["failure"]["stage"] == "CDR_QUARANTINE_WRITE"
    assert report["cdr"]["processing_status"] == "COMPLETED"
    assert report["cdr"]["input_rows"] is None
    assert report["inventory"]["input_rows"] == 2
    assert report["quarantine_storage"]["inventory"]["status"] == "NOT_ATTEMPTED"
    assert report["quarantine_storage"]["cdr"]["status"] == "FAILED"
    assert report["quarantine_storage"]["cdr"]["persisted_rows"] is None
    assert caught.value.primary_error is primary
    assert caught.value.__cause__ is primary
    assert caught.value.cdr_storage.status == "FAILED"
    calls["write_quarantine_records"].assert_called_once()


@pytest.mark.parametrize("verified,count", [(False, 2), (True, 99)])
def test_unconfirmed_write_does_not_return_success(setup_quarantine, verified, count):
    calls, kwargs = setup_quarantine
    calls["write_quarantine_records"].return_value = QuarantineWriteResult(
        "/tmp/quarantine", count, verified, False
    )
    with pytest.raises(runner.CDRProcessingError):
        runner.quarantine_batch_cdr(**kwargs)
    assert read_report(kwargs)["quarantine_storage"]["cdr"]["status"] == "FAILED"


def test_reporting_failure_preserves_storage_error(setup_quarantine, monkeypatch):
    calls, kwargs = setup_quarantine
    primary = OSError("Quarantine storage failed")
    secondary = OSError("Report storage failed")
    calls["write_quarantine_records"].side_effect = primary
    writer = Mock(side_effect=secondary)
    monkeypatch.setattr(runner, "build_and_write_failure_report", writer)
    with pytest.raises(runner.CDRProcessingError) as caught:
        runner.quarantine_batch_cdr(**kwargs)
    assert caught.value.primary_error is primary
    assert caught.value.report_error is secondary
    assert caught.value.report_path is None
    writer.assert_called_once()


@pytest.mark.parametrize("overlap", ["same", "child", "parent"])
def test_overlapping_roots_rejected_before_io(setup_quarantine, overlap):
    calls, kwargs = setup_quarantine
    inventory = kwargs["inventory_quarantine_root"]
    if overlap == "same":
        kwargs["cdr_quarantine_root"] = inventory + "/./"
    elif overlap == "child":
        kwargs["cdr_quarantine_root"] = inventory + "/cdr"
    else:
        kwargs["cdr_quarantine_root"] = str(kwargs["report_path"].parent)
    with pytest.raises(ValueError, match="roots must be separate"):
        runner.quarantine_batch_cdr(**kwargs)
    calls["read_cell_inventory_raw"].assert_not_called()
    calls["write_quarantine_records"].assert_not_called()


def test_inventory_gate_still_blocks_cdr_quarantine(setup_quarantine):
    calls, kwargs = setup_quarantine
    calls["collect_inventory_quality_stats"].return_value = InventoryQualityStats(0, 0, 0)
    calls["write_quarantine_records"].return_value = QuarantineWriteResult("/tmp/inventory", 0, True, False)
    with pytest.raises(runner.BatchInputError):
        runner.quarantine_batch_cdr(**kwargs)
    calls["read_cdr_raw"].assert_not_called()
    calls["build_cdr_quarantine_records"].assert_not_called()
    assert calls["write_quarantine_records"].call_args.args[1] == kwargs["inventory_quarantine_root"]
    report = read_report(kwargs)
    assert report["quarantine_storage"]["cdr"]["status"] == "NOT_ATTEMPTED"


def test_report_cdr_storage_defaults_and_invalid_state():
    report = build_failure_quality_report(make_metadata(), None, make_failure())
    assert report["quarantine_storage"]["cdr"] == {
        "status": "NOT_ATTEMPTED", "output_path": None,
        "persisted_rows": None, "verified": False, "failure": None,
    }
    with pytest.raises(ValueError, match="requires CDR processing"):
        build_failure_quality_report(
            make_metadata(), None, make_failure(),
            cdr_quarantine_storage=QuarantineStorageOutcome(
                status="WRITTEN", output_path="/tmp/cdr", persisted_rows=0, verified=True
            ),
        )


@pytest.mark.parametrize("status", ["WRITTEN", "FAILED"])
def test_cdr_storage_round_trip_in_failure_report(tmp_path, status):
    outcome = (
        QuarantineStorageOutcome(status=status, output_path="/tmp/cdr", persisted_rows=2, verified=True)
        if status == "WRITTEN" else
        QuarantineStorageOutcome(status=status, failure=make_failure())
    )
    result = build_and_write_failure_report(
        metadata=make_metadata(), inventory=None, failure=make_failure(),
        cdr_processing_status="COMPLETED", cdr_quarantine_storage=outcome,
        report_path=tmp_path / "failure.json",
    )
    loaded = json.loads((tmp_path / "failure.json").read_text())
    assert loaded == result.report
    assert loaded["quarantine_storage"]["cdr"]["status"] == status
    assert loaded["report_schema_version"] == "1.3"


@pytest.mark.parametrize("case", ["mixed", "empty", "publish_failure"])
def test_real_spark_cdr_quarantine(spark, tmp_path, monkeypatch, case):
    import batch.quarantine_storage as storage_module

    inventory = tmp_path / "inventory.csv"
    inventory.write_text(
        "cell_id,region_id,technology,capacity_mbps,active\nCELL001,R1,4G,200,true\n",
        encoding="utf-8",
    )
    base = dict(event_id="E1", subscriber_id="S1", cell_id="CELL001",
                start_ts="2026-01-01T00:00:00Z", end_ts="2026-01-01T00:01:00Z",
                outcome="COMPLETED", schema_version=1)
    valid = json.dumps(base)
    rows = [] if case == "empty" else [
        valid, valid,
        json.dumps(dict(base, event_id="E2", subscriber_id="S2")),
        json.dumps(dict(base, event_id="E2", subscriber_id="S3")),
        json.dumps(dict(base, event_id="E3", cell_id="UNKNOWN")),
        "not-json",
    ]
    cdr = tmp_path / "cdr.jsonl"
    cdr.write_text("\n".join(rows) + ("\n" if rows else ""), encoding="utf-8")
    kwargs = dict(
        spark=spark, metadata=make_metadata(), inventory_path=str(inventory), cdr_path=str(cdr),
        inventory_quarantine_root=str(tmp_path / "inventory-quarantine"),
        cdr_quarantine_root=str(tmp_path / "cdr-quarantine"), report_path=tmp_path / "failure.json",
    )
    if case == "publish_failure":
        original_replace = storage_module.os.replace
        def fail_quarantine_publish(source, destination):
            if ".staging-" in str(source):
                raise OSError("Injected quarantine publication failure")
            return original_replace(source, destination)
        monkeypatch.setattr(storage_module.os, "replace", fail_quarantine_publish)
        with pytest.raises(runner.CDRProcessingError) as caught:
            runner.quarantine_batch_cdr(**kwargs)
        assert caught.value.report_error is None
        report = read_report(kwargs)
        assert report["quarantine_storage"]["cdr"]["status"] == "FAILED"
        assert report["cdr"]["processing_status"] == "COMPLETED"
        root = tmp_path / "cdr-quarantine"
        assert not list(root.rglob("*.parquet"))
        assert not list(root.rglob("*.staging-*"))
        return

    result = runner.quarantine_batch_cdr(**kwargs)
    expected = 0 if case == "empty" else 2
    assert result.storage.status == "WRITTEN"
    assert result.storage.persisted_rows == expected
    persisted = spark.read.parquet(result.storage.output_path)
    assert persisted.count() == expected
    assert not kwargs["report_path"].exists()
    if case == "mixed":
        records = persisted.collect()
        assert Counter(row.raw_payload for row in records) == Counter(rows[4:])
        assert {row.source_type for row in records} == {"CDR"}
        assert valid not in {row.raw_payload for row in records}
        reasons = {row.raw_payload: row.reason_codes for row in records}
        assert rows[2] not in reasons and rows[3] not in reasons
        assert "UNKNOWN_CELL" in reasons[rows[4]]
        assert "MALFORMED_JSON" in reasons[rows[5]]
