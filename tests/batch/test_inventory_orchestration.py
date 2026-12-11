import json
from dataclasses import replace
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from pyspark.sql import SparkSession

from batch import orchestrator as runner
from batch.quality_report import InventoryQualityStats
from batch.quarantine_storage import QuarantineWriteResult
from tests.batch.test_failure_quality_report import make_metadata


@pytest.fixture
def setup_gate(monkeypatch, tmp_path):
    calls = {}
    for name in (
        "read_cell_inventory_raw", "validate_cell_inventory",
        "build_inventory_quarantine_records", "collect_inventory_quality_stats",
        "build_trusted_inventory_reference", "read_cdr_raw",
        "write_quarantine_records",
    ):
        calls[name] = Mock(name=name, return_value=object())
        monkeypatch.setattr(runner, name, calls[name])
    calls["collect_inventory_quality_stats"].return_value = InventoryQualityStats(
        input_rows=2, rejected_rows=0, quarantine_rows=0, reason_code_counts={}
    )
    calls["write_quarantine_records"].return_value = QuarantineWriteResult(
        str(tmp_path / "quarantine"), 0, True, False
    )
    spark = SimpleNamespace(version="3.5.6", conf=Mock())
    spark.conf.get.return_value = "UTC"
    kwargs = dict(
        spark=spark,
        metadata=make_metadata(),
        inventory_path="inventory.csv",
        cdr_path="cdr.jsonl",
        inventory_quarantine_root=str(tmp_path / "inventory-quarantine"),
        report_path=tmp_path / "failure.json",
    )
    return calls, kwargs


def load_report(kwargs):
    return json.loads(kwargs["report_path"].read_text(encoding="utf-8"))


@pytest.mark.parametrize(
    "stats,code",
    [
        (InventoryQualityStats(0, 0, 0, {}), "EMPTY_CELL_INVENTORY"),
        (InventoryQualityStats(3, 1, 1, {"INVALID_REGION": 1}), "INVALID_CELL_INVENTORY"),
        (InventoryQualityStats(3, 2, 2, {"DUPLICATE_CELL_ID": 2}), "INVALID_CELL_INVENTORY"),
    ],
)
def test_rejected_inventory_never_reads_cdr(setup_gate, stats, code):
    calls, kwargs = setup_gate
    calls["collect_inventory_quality_stats"].return_value = stats
    calls["write_quarantine_records"].return_value = QuarantineWriteResult(
        "/tmp/quarantine", stats.quarantine_rows, True, False
    )
    with pytest.raises(runner.BatchInputError) as caught:
        runner.prepare_batch_inputs(**kwargs)
    calls["read_cdr_raw"].assert_not_called()
    calls["build_trusted_inventory_reference"].assert_not_called()
    calls["write_quarantine_records"].assert_called_once()
    report = load_report(kwargs)
    assert caught.value.failure.code == code
    assert report["cdr"]["processing_status"] == "NOT_STARTED"
    assert report["inventory"]["rejected_rows"] == stats.rejected_rows
    assert report["quarantine_storage"]["inventory"]["status"] == "WRITTEN"
    assert caught.value.report_error is None
    assert caught.value.__cause__ is caught.value.primary_error


@pytest.mark.parametrize(
    "operation,stage",
    [
        ("read_cell_inventory_raw", "INVENTORY_READ"),
        ("validate_cell_inventory", "INVENTORY_VALIDATION"),
        ("build_inventory_quarantine_records", "INVENTORY_QUARANTINE_BUILD"),
        ("collect_inventory_quality_stats", "INVENTORY_METRICS"),
    ],
)
def test_early_failure_reports_unknown_stats(setup_gate, operation, stage):
    calls, kwargs = setup_gate
    primary = RuntimeError()  # Empty exception messages must still be reportable.
    calls[operation].side_effect = primary
    with pytest.raises(runner.BatchInputError) as caught:
        runner.prepare_batch_inputs(**kwargs)
    calls["read_cdr_raw"].assert_not_called()
    report = load_report(kwargs)
    assert all(value is None for value in report["inventory"].values())
    assert report["failure"]["stage"] == stage
    assert report["failure"]["message"] == "RuntimeError"
    assert "EMPTY_CELL_INVENTORY" not in report["quality_reasons"]
    assert caught.value.primary_error is primary
    assert calls["collect_inventory_quality_stats"].call_count <= 1


def test_inconsistent_stats_are_not_committed(setup_gate):
    calls, kwargs = setup_gate
    calls["collect_inventory_quality_stats"].return_value = InventoryQualityStats(
        3, 2, 1, {"INVALID_REGION": 2}
    )
    with pytest.raises(runner.BatchInputError):
        runner.prepare_batch_inputs(**kwargs)
    calls["read_cdr_raw"].assert_not_called()
    report = load_report(kwargs)
    assert report["inventory"]["input_rows"] is None
    assert report["failure"]["stage"] == "INVENTORY_METRICS"


def test_storage_failure_does_not_replace_policy_failure(setup_gate):
    calls, kwargs = setup_gate
    calls["collect_inventory_quality_stats"].return_value = InventoryQualityStats(
        3, 2, 2, {"DUPLICATE_CELL_ID": 2}
    )
    storage_error = OSError("Disk unavailable")
    calls["write_quarantine_records"].side_effect = storage_error
    with pytest.raises(runner.BatchInputError) as caught:
        runner.prepare_batch_inputs(**kwargs)
    calls["read_cdr_raw"].assert_not_called()
    report = load_report(kwargs)
    assert report["failure"]["code"] == "INVALID_CELL_INVENTORY"
    assert report["inventory"]["quarantine_rows"] == 2
    storage = report["quarantine_storage"]["inventory"]
    assert storage["status"] == "FAILED"
    assert storage["persisted_rows"] is None
    assert caught.value.storage_error is storage_error
    assert caught.value.report_error is None


@pytest.mark.parametrize("verified,count", [(False, 0), (True, 99)])
def test_invalid_write_confirmation_still_reports_failure(setup_gate, verified, count):
    calls, kwargs = setup_gate
    calls["collect_inventory_quality_stats"].return_value = InventoryQualityStats(0, 0, 0)
    calls["write_quarantine_records"].return_value = QuarantineWriteResult(
        "/tmp/quarantine", count, verified, False
    )
    with pytest.raises(runner.BatchInputError):
        runner.prepare_batch_inputs(**kwargs)
    report = load_report(kwargs)
    assert report["failure"]["code"] == "EMPTY_CELL_INVENTORY"
    assert report["quarantine_storage"]["inventory"]["status"] == "FAILED"
    calls["read_cdr_raw"].assert_not_called()


def test_report_failure_preserves_original_and_previous_file(setup_gate, monkeypatch):
    import batch.quality_report as reports

    calls, kwargs = setup_gate
    primary = OSError("Cannot read inventory")
    calls["read_cell_inventory_raw"].side_effect = primary
    kwargs["report_path"].write_text('{"previous": true}\n', encoding="utf-8")
    report_error = OSError("Cannot publish report")
    monkeypatch.setattr(reports.os, "replace", Mock(side_effect=report_error))
    with pytest.raises(runner.BatchInputError) as caught:
        runner.prepare_batch_inputs(**kwargs)
    assert caught.value.primary_error is primary
    assert caught.value.__cause__ is primary
    assert caught.value.report_error is report_error
    assert caught.value.report_path is None
    assert kwargs["report_path"].read_text() == '{"previous": true}\n'
    calls["read_cdr_raw"].assert_not_called()


def test_trusted_reference_failure_blocks_cdr(setup_gate):
    calls, kwargs = setup_gate
    calls["build_trusted_inventory_reference"].side_effect = ValueError("Duplicate keys")
    with pytest.raises(runner.BatchInputError):
        runner.prepare_batch_inputs(**kwargs)
    calls["read_cdr_raw"].assert_not_called()
    assert load_report(kwargs)["failure"]["stage"] == "TRUSTED_INVENTORY_REFERENCE"


def test_valid_inventory_allows_cdr_only_after_reference(setup_gate):
    calls, kwargs = setup_gate
    order = Mock()
    for name, call in calls.items():
        order.attach_mock(call, name)
    result = runner.prepare_batch_inputs(**kwargs)
    assert [call[0] for call in order.mock_calls] == [
        "read_cell_inventory_raw", "validate_cell_inventory",
        "build_inventory_quarantine_records", "collect_inventory_quality_stats",
        "build_trusted_inventory_reference", "read_cdr_raw",
    ]
    calls["build_trusted_inventory_reference"].assert_called_once_with(
        calls["validate_cell_inventory"].return_value
    )
    assert result.raw_cdr is calls["read_cdr_raw"].return_value
    assert not kwargs["report_path"].exists()  # Not a completed Batch run.


def test_cdr_read_failure_is_not_reported_as_not_started(setup_gate):
    calls, kwargs = setup_gate
    calls["read_cdr_raw"].side_effect = OSError("Cannot open CDR")
    with pytest.raises(runner.BatchInputError):
        runner.prepare_batch_inputs(**kwargs)
    report = load_report(kwargs)
    assert report["cdr"]["processing_status"] == "FAILED"
    assert report["inventory"]["input_rows"] == 2
    assert report["failure"]["stage"] == "CDR_READ"


def test_invalid_metadata_fails_preflight_without_io(setup_gate):
    calls, kwargs = setup_gate
    kwargs["metadata"] = replace(kwargs["metadata"], inventory_sha256="invalid")
    with pytest.raises(ValueError):
        runner.prepare_batch_inputs(**kwargs)
    calls["read_cell_inventory_raw"].assert_not_called()
    calls["read_cdr_raw"].assert_not_called()
    assert not kwargs["report_path"].exists()


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder.master("local[2]")
        .appName("Inventory-Orchestration-Tests")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


@pytest.mark.parametrize("case", ["valid", "empty", "duplicate"])
def test_real_spark_inventory_gate(spark, tmp_path, monkeypatch, case):
    inventory_path = tmp_path / "inventory.csv"
    rows = {
        "valid": "CELL001,R1,4G,200,true\n",
        "empty": "",
        "duplicate": "CELL001,R1,4G,200,true\nCELL001,R2,5G,500,true\n",
    }
    inventory_path.write_text(
        "cell_id,region_id,technology,capacity_mbps,active\n" + rows[case],
        encoding="utf-8",
    )
    cdr_path = tmp_path / "cdr.jsonl"
    cdr_path.write_text('{"event_id":"E1","cell_id":"CELL001"}\n', encoding="utf-8")
    reader = Mock(wraps=runner.read_cdr_raw)
    monkeypatch.setattr(runner, "read_cdr_raw", reader)
    kwargs = dict(
        spark=spark, metadata=make_metadata(),
        inventory_path=str(inventory_path), cdr_path=str(cdr_path),
        inventory_quarantine_root=str(tmp_path / "inventory-quarantine"),
        report_path=tmp_path / "failure.json",
    )
    if case == "valid":
        result = runner.prepare_batch_inputs(**kwargs)
        reader.assert_called_once()
        assert result.inventory_stats.input_rows == 1
        assert result.trusted_inventory.count() == 1
        assert result.raw_cdr.count() == 1
        assert not kwargs["report_path"].exists()
    else:
        with pytest.raises(runner.BatchInputError) as caught:
            runner.prepare_batch_inputs(**kwargs)
        reader.assert_not_called()
        assert caught.value.report_error is None
        report = load_report(kwargs)
        expected = 0 if case == "empty" else 2
        assert report["inventory"]["quarantine_rows"] == expected
        storage = report["quarantine_storage"]["inventory"]
        assert storage["status"] == "WRITTEN"
        assert spark.read.parquet(storage["output_path"]).count() == expected
        if case == "duplicate":
            assert report["inventory"]["reason_code_frequencies"] == {"DUPLICATE_CELL_ID": 2}
