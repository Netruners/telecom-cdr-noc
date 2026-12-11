import json
from unittest.mock import Mock

import pytest

from batch import orchestrator as runner
from batch.deduplication import DeduplicationResult
from batch.quality_report import InventoryQualityStats
from tests.batch.test_failure_quality_report import make_metadata
from tests.batch.test_inventory_orchestration import setup_gate, spark


@pytest.fixture
def setup_cdr(setup_gate, monkeypatch):
    calls, kwargs = setup_gate
    for name in (
        "normalize_cdr_timestamps", "validate_cdr_records",
        "validate_cdr_inventory_references", "deduplicate_cdr_records",
    ):
        calls[name] = Mock(name=name, return_value=object())
        monkeypatch.setattr(runner, name, calls[name])
    raw = Mock(name="raw_cdr")
    raw.count.return_value = 4
    calls["read_cdr_raw"].return_value = raw
    frames = [Mock(name=name) for name in ("accepted", "duplicates", "conflicts", "ineligible")]
    for frame in frames:
        frame.count.return_value = 1
    calls["deduplicate_cdr_records"].return_value = DeduplicationResult(*frames)
    return calls, kwargs


def test_classification_stage_order_and_arguments(setup_cdr):
    calls, kwargs = setup_cdr
    order = Mock()
    for name, call in calls.items():
        order.attach_mock(call, name)
    result = runner.classify_batch_cdr(**kwargs)
    names = [call[0] for call in order.mock_calls if "." not in call[0]]
    assert names == [
        "read_cell_inventory_raw", "validate_cell_inventory",
        "build_inventory_quarantine_records", "collect_inventory_quality_stats",
        "build_trusted_inventory_reference", "read_cdr_raw",
        "normalize_cdr_timestamps", "validate_cdr_records",
        "validate_cdr_inventory_references", "deduplicate_cdr_records",
    ]
    calls["normalize_cdr_timestamps"].assert_called_once_with(result.inputs.raw_cdr)
    calls["validate_cdr_records"].assert_called_once_with(
        calls["normalize_cdr_timestamps"].return_value,
        scope_start_utc=kwargs["metadata"].scope_start_utc,
        scope_end_utc=kwargs["metadata"].scope_end_utc,
    )
    calls["validate_cdr_inventory_references"].assert_called_once_with(
        calls["validate_cdr_records"].return_value, result.inputs.trusted_inventory
    )
    calls["deduplicate_cdr_records"].assert_called_once_with(result.validated_cdr)
    for frame in result.deduplication:
        frame.count.assert_called_once()
    assert result.counts == runner.ClassificationCounts(4, 1, 1, 1, 1)
    assert not kwargs["report_path"].exists()


@pytest.mark.parametrize(
    "operation,stage",
    [
        ("normalize_cdr_timestamps", "CDR_TIMESTAMP_NORMALIZATION"),
        ("validate_cdr_records", "CDR_VALIDATION"),
        ("validate_cdr_inventory_references", "CDR_REFERENCE_VALIDATION"),
        ("deduplicate_cdr_records", "CDR_DEDUPLICATION"),
    ],
)
def test_cdr_stage_failure_stops_later_stages(setup_cdr, operation, stage):
    calls, kwargs = setup_cdr
    operations = [
        "normalize_cdr_timestamps", "validate_cdr_records",
        "validate_cdr_inventory_references", "deduplicate_cdr_records",
    ]
    primary = RuntimeError("CDR processing unavailable")
    calls[operation].side_effect = primary
    with pytest.raises(runner.CDRProcessingError) as caught:
        runner.classify_batch_cdr(**kwargs)
    for later in operations[operations.index(operation) + 1:]:
        calls[later].assert_not_called()
    report = json.loads(kwargs["report_path"].read_text())
    assert report["failure"]["stage"] == stage
    assert report["cdr"]["processing_status"] == "FAILED"
    assert report["cdr"]["input_rows"] is None
    assert report["inventory"]["input_rows"] == 2
    assert report["accounting"]["classification_complete"] is False
    assert caught.value.primary_error is primary
    assert caught.value.__cause__ is primary
    calls["collect_inventory_quality_stats"].assert_called_once()


@pytest.mark.parametrize("branch", ["raw", "accepted", "duplicates", "conflicts", "ineligible"])
def test_deferred_spark_failure_is_reported(setup_cdr, branch):
    calls, kwargs = setup_cdr
    frames = calls["deduplicate_cdr_records"].return_value
    frame = calls["read_cdr_raw"].return_value if branch == "raw" else getattr(frames, branch)
    frame.count.side_effect = RuntimeError("Deferred Spark task failed")
    with pytest.raises(runner.CDRProcessingError) as caught:
        runner.classify_batch_cdr(**kwargs)
    assert caught.value.failure.stage == "CDR_CLASSIFICATION_EVALUATION"
    report = json.loads(kwargs["report_path"].read_text())
    assert report["cdr"]["accepted_unique_rows"] is None
    assert report["run"]["execution_status"] == "FAILED"


def test_accounting_mismatch_is_preserved_for_quality_reporting(setup_cdr):
    calls, kwargs = setup_cdr
    calls["read_cdr_raw"].return_value.count.return_value = 5
    result = runner.classify_batch_cdr(**kwargs)
    assert result.counts.input_rows == 5
    assert result.counts.accounting_matches is False
    assert not kwargs["report_path"].exists()


def test_invalid_inventory_blocks_all_cdr_processing(setup_cdr):
    calls, kwargs = setup_cdr
    calls["collect_inventory_quality_stats"].return_value = InventoryQualityStats(
        2, 1, 1, {"INVALID_REGION": 1}
    )
    with pytest.raises(runner.BatchInputError):
        runner.classify_batch_cdr(**kwargs)
    for name in (
        "read_cdr_raw", "normalize_cdr_timestamps", "validate_cdr_records",
        "validate_cdr_inventory_references", "deduplicate_cdr_records",
    ):
        calls[name].assert_not_called()


def test_report_failure_does_not_hide_cdr_failure(setup_cdr, monkeypatch):
    calls, kwargs = setup_cdr
    primary = RuntimeError("Deduplication failed")
    secondary = OSError("Report disk unavailable")
    calls["deduplicate_cdr_records"].side_effect = primary
    writer = Mock(side_effect=secondary)
    monkeypatch.setattr(runner, "build_and_write_failure_report", writer)
    with pytest.raises(runner.CDRProcessingError) as caught:
        runner.classify_batch_cdr(**kwargs)
    assert caught.value.primary_error is primary
    assert caught.value.report_error is secondary
    assert caught.value.report_path is None
    writer.assert_called_once()


@pytest.mark.parametrize("empty", [False, True])
def test_real_spark_cdr_classification(spark, tmp_path, empty):
    inventory = tmp_path / "inventory.csv"
    inventory.write_text(
        "cell_id,region_id,technology,capacity_mbps,active\nCELL001,R1,4G,200,true\n",
        encoding="utf-8",
    )
    base = dict(
        event_id="E1", subscriber_id="S1", cell_id="CELL001",
        start_ts="2026-01-01T00:00:00Z", end_ts="2026-01-01T00:01:00Z",
        outcome="COMPLETED", schema_version=1,
    )
    valid = json.dumps(base)
    rows = [] if empty else [
        valid, valid,
        json.dumps(dict(base, event_id="E2", subscriber_id="S2")),
        json.dumps(dict(base, event_id="E2", subscriber_id="S3")),
        json.dumps(dict(base, event_id="E3", cell_id="UNKNOWN")),
        json.dumps(dict(base, event_id="E4", start_ts="bad-time")),
        "not-json",
    ]
    cdr = tmp_path / "cdr.jsonl"
    cdr.write_text("\n".join(rows) + ("\n" if rows else ""), encoding="utf-8")
    report_path = tmp_path / "failure.json"
    result = runner.classify_batch_cdr(
        spark=spark, metadata=make_metadata(), inventory_path=str(inventory),
        cdr_path=str(cdr), inventory_quarantine_root=str(tmp_path / "inventory-quarantine"),
        report_path=report_path,
    )
    expected = (0, 0, 0, 0, 0) if empty else (7, 2, 2, 0, 3)
    assert result.counts == runner.ClassificationCounts(*expected)
    assert result.counts.accounting_matches is True
    assert not report_path.exists()  # No final quality verdict is claimed.
    if not empty:
        accepted = result.deduplication.accepted.select(
            "_raw_json", "start_ts_utc"
        ).collect()
        assert valid in {row["_raw_json"] for row in accepted}
        assert accepted[0]["start_ts_utc"] is not None
        reasons = {
            row["_raw_json"]: row["validation_errors"]
            for row in result.deduplication.ineligible.select(
                "_raw_json", "validation_errors"
            ).collect()
        }
        assert "UNKNOWN_CELL" in reasons[rows[4]]
        assert "BAD_TIMESTAMP" in reasons[rows[5]]
        assert "MALFORMED_JSON" in reasons[rows[6]]
