import hashlib
import json
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from batch import cli
from batch.orchestrator import BatchInputError
from batch.quality_report import FailureDetails, QuarantineStorageOutcome


@pytest.fixture
def snapshot(tmp_path):
    files = {"cdr.jsonl.gz": b"compressed-placeholder", "cell_inventory.csv": b"inventory", "quality_fixture.jsonl": b"fixture"}
    for name, content in files.items():
        (tmp_path / name).write_bytes(content)
    manifest = {"project": "telecom", "sha256": {name: hashlib.sha256(content).hexdigest() for name, content in files.items()}}
    (tmp_path / "MANIFEST.json").write_text(json.dumps(manifest))
    return tmp_path, manifest


def argv(root):
    return ["--input-dir", str(root), "--dataset", "cdr_dev", "--run-id", "run-1",
            "--attempt-id", "attempt-1", "--scope-start-utc", "2026-01-01T00:00:00Z",
            "--scope-end-utc", "2026-01-01T00:20:00Z"]


def test_snapshot_hashes_and_fixture_selection(snapshot):
    root, manifest = snapshot
    result = cli.verify_snapshot(root, "quality_fixture.jsonl", "cell_inventory.csv")
    assert result.cdr_sha256 == manifest["sha256"]["quality_fixture.jsonl"]
    assert result.manifest_sha256 == hashlib.sha256((root / "MANIFEST.json").read_bytes()).hexdigest()
    assert result.cdr_path == root / "quality_fixture.jsonl"


@pytest.mark.parametrize("filename", ["cdr.jsonl.gz", "cell_inventory.csv", "quality_fixture.jsonl"])
def test_changed_file_fails_before_spark(snapshot, monkeypatch, capsys, filename):
    root, _ = snapshot
    (root / filename).write_bytes(b"changed")
    create = Mock()
    monkeypatch.setattr(cli, "_create_spark", create)
    assert cli.main(argv(root)) == 1
    create.assert_not_called()
    assert "Checksum mismatch" in json.loads(capsys.readouterr().out)["message"]


@pytest.mark.parametrize("name", ["../outside", "/outside", "sub/file", "sub\\file"])
def test_unsafe_manifest_names_rejected(snapshot, name):
    root, manifest = snapshot
    manifest["sha256"][name] = "a" * 64
    (root / "MANIFEST.json").write_text(json.dumps(manifest))
    with pytest.raises(ValueError, match="Unsafe manifest"):
        cli.verify_snapshot(root, "cdr.jsonl.gz", "cell_inventory.csv")


def test_manifest_symlink_outside_snapshot_is_rejected(snapshot, tmp_path_factory):
    root, _ = snapshot
    target = tmp_path_factory.mktemp("outside") / "cdr"
    target.write_bytes(b"compressed-placeholder")
    (root / "cdr.jsonl.gz").unlink()
    (root / "cdr.jsonl.gz").symlink_to(target)
    with pytest.raises(ValueError, match="within input-dir"):
        cli.verify_snapshot(root, "cdr.jsonl.gz", "cell_inventory.csv")


def test_manifest_itself_cannot_link_outside_snapshot(snapshot, tmp_path_factory):
    root, _ = snapshot
    manifest = root / "MANIFEST.json"
    target = tmp_path_factory.mktemp("outside-manifest") / "MANIFEST.json"
    target.write_bytes(manifest.read_bytes())
    manifest.unlink()
    manifest.symlink_to(target)
    with pytest.raises(ValueError, match="Manifest must stay within"):
        cli.verify_snapshot(root, "cdr.jsonl.gz", "cell_inventory.csv")


@pytest.mark.parametrize("verdict,exit_code", [("PASS", 0), ("FAIL", 3)])
def test_cli_exit_status_and_real_hash_metadata(snapshot, monkeypatch, capsys, verdict, exit_code):
    root, manifest = snapshot
    spark = Mock()
    monkeypatch.setattr(cli, "_create_spark", Mock(return_value=spark))
    result = SimpleNamespace(
        quality=SimpleNamespace(report={"run": {"execution_status": "SUCCESS"}, "quality_verdict": verdict, "cdr": {}, "inventory": {}}, report_path="/tmp/report.json"),
        quarantine=SimpleNamespace(storage=QuarantineStorageOutcome("WRITTEN", "/tmp/cq", 0, True), reused_existing=False),
    )
    run = Mock(return_value=result)
    monkeypatch.setattr(cli, "run_batch", run)
    assert cli.main(argv(root)) == exit_code
    meta = run.call_args.kwargs["metadata"]
    assert meta.raw_snapshot_sha256 == manifest["sha256"]["cdr.jsonl.gz"]
    assert meta.inventory_sha256 == manifest["sha256"]["cell_inventory.csv"]
    assert meta.raw_snapshot_id.startswith("manifest-sha256:")
    assert json.loads(capsys.readouterr().out)["quality_verdict"] == verdict
    spark.stop.assert_called_once()


def test_cli_reports_execution_failure_and_stops_spark(snapshot, monkeypatch, capsys):
    root, _ = snapshot
    spark = Mock()
    monkeypatch.setattr(cli, "_create_spark", Mock(return_value=spark))
    primary = OSError("disk full")
    error = BatchInputError(
        failure=FailureDetails("CDR_QUARANTINE_WRITE", "WRITE_FAILED", "disk full", "OSError"),
        primary_error=primary, inventory_stats=None, storage=QuarantineStorageOutcome(),
        storage_error=None, report_path="/tmp/failure.json", report_error=None,
    )
    monkeypatch.setattr(cli, "run_batch", Mock(side_effect=error))
    assert cli.main(argv(root)) == 1
    summary = json.loads(capsys.readouterr().out)
    assert summary["execution_status"] == "FAILED"
    assert summary["report_path"] == "/tmp/failure.json"
    spark.stop.assert_called_once()


def test_invalid_scope_fails_before_spark(snapshot, monkeypatch):
    root, _ = snapshot
    create = Mock()
    monkeypatch.setattr(cli, "_create_spark", create)
    options = argv(root)
    options[-1] = "2025-01-01T00:00:00Z"
    assert cli.main(options) == 1
    create.assert_not_called()


def test_argument_error_exit_code():
    with pytest.raises(SystemExit) as caught:
        cli.main([])
    assert caught.value.code == 2
