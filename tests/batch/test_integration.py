import json
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from batch import integration


@pytest.fixture
def storage_env(tmp_path, monkeypatch):

    raw = tmp_path / "cdr.jsonl.gz"
    inventory = tmp_path / "cell_inventory.csv"

    raw.touch()
    inventory.touch()

    raw_hash = "a" * 64
    inventory_hash = "b" * 64

    snapshot = SimpleNamespace(
        cdr_path=raw,
        inventory_path=inventory,
        cdr_sha256=raw_hash,
        inventory_sha256=inventory_hash,
        manifest_sha256="c" * 64,
    )

    monkeypatch.setattr(
        integration,
        "verify_snapshot",
        MagicMock(return_value=snapshot),
    )

    return {
        "CDR_DATASET": "dev",
        "CDR_DB": "telecom_dev",
        "CDR_RUN_ID": "test-run-001",
        "CDR_RAW_PATH": str(raw),
        "CDR_INVENTORY_PATH": str(inventory),
        "CDR_SUMMARY": str(tmp_path / "summary.json"),
        "CDR_RAW_SHA256": raw_hash,
        "CDR_INVENTORY_SHA256": inventory_hash,
        "CDR_SCOPE_START": "2026-01-01T00:00:00Z",
        "CDR_SCOPE_END": "2026-01-01T00:20:00Z",
        "CH_HTTP_URL": "http://127.0.0.1:8123",
        "CH_USER": "batch_writer",
        "CH_PASSWORD": "test-password",
    }


def test_valid_storage_config(storage_env):

    config = integration.load_storage_config(storage_env)

    assert config.dataset == "dev"
    assert config.batch_dataset == "cdr_dev"
    assert config.database == "telecom_dev"
    assert config.jdbc_url == (
        "jdbc:clickhouse://127.0.0.1:8123/telecom_dev"
    )
    assert "test-password" not in repr(config)


@pytest.mark.parametrize(
    "key, value",
    [
        ("CH_PASSWORD", ""),
        ("CDR_DB", "telecom_standard"),
        ("CDR_RAW_SHA256", "0" * 64),
        ("CDR_SCOPE_END", "2026-01-01T00:00:00Z"),
        ("CH_USER", "noc_admin"),
        ("CH_HTTP_URL", "invalid-url"),
    ],
)
def test_invalid_storage_config(storage_env, key, value):

    storage_env[key] = value

    with pytest.raises(ValueError):
        integration.load_storage_config(storage_env)


@pytest.fixture
def successful_result():

    return {
        "status": "SUCCESS",
        "quality_status": "PASS",
        "mock": False,
    }


def test_summary_publication(tmp_path, successful_result):

    path = tmp_path / "summary.json"

    integration.publish_summary(path, successful_result)

    assert json.loads(path.read_text()) == successful_result

    with pytest.raises(FileExistsError):
        integration.publish_summary(path, successful_result)

    assert json.loads(path.read_text()) == successful_result
    assert not list(tmp_path.glob(".summary-*.tmp"))


@pytest.mark.parametrize(
    "changes",
    [
        {"status": "FAILED"},
        {"quality_status": "FAIL"},
        {"mock": True},
    ],
)
def test_summary_rejection(
    tmp_path, successful_result, changes
):

    path = tmp_path / "summary.json"

    with pytest.raises(ValueError):
        integration.publish_summary(
            path,
            {**successful_result, **changes},
        )

    assert not path.exists()


def test_summary_serialization_failure(
    tmp_path, successful_result
):

    path = tmp_path / "summary.json"

    with pytest.raises(ValueError):
        integration.publish_summary(
            path,
            {**successful_result, "duration_sec": float("nan")},
        )

    assert not path.exists()
    assert not list(tmp_path.glob(".summary-*.tmp"))


@pytest.fixture
def mock_runtime(
    storage_env, monkeypatch, successful_result
):

    config = integration.load_storage_config(storage_env)
    spark = MagicMock()

    execute = MagicMock(return_value=successful_result)

    monkeypatch.setattr(
        integration,
        "load_storage_config",
        MagicMock(return_value=config),
    )

    monkeypatch.setattr(
        integration,
        "create_integration_spark",
        MagicMock(return_value=spark),
    )

    monkeypatch.setattr(
        integration,
        "execute_storage_batch",
        execute,
    )

    return config, spark, execute


def test_main_success(mock_runtime, tmp_path):

    config, spark, execute = mock_runtime

    exit_code = integration.main(
        ["--work-root", str(tmp_path)]
    )

    assert exit_code == 0
    assert config.summary_path.exists()

    summary = json.loads(config.summary_path.read_text())

    assert summary["status"] == "SUCCESS"
    assert summary["duration_sec"] >= 0

    execute.assert_called_once()
    spark.stop.assert_called_once()


@pytest.mark.parametrize(
    "failure_point",
    ["pipeline", "spark_stop"],
)
def test_main_failure(
    mock_runtime, tmp_path, capsys, failure_point
):

    config, spark, execute = mock_runtime

    error = RuntimeError("Failure: test-password")

    if failure_point == "pipeline":
        execute.side_effect = error
    else:
        spark.stop.side_effect = error

    exit_code = integration.main(
        ["--work-root", str(tmp_path)]
    )

    assert exit_code == 1
    assert not config.summary_path.exists()

    spark.stop.assert_called_once()

    captured = capsys.readouterr()

    assert "BATCH INTEGRATION FAILED" in captured.err
    assert "test-password" not in captured.err