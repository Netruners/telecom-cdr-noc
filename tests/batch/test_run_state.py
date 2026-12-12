import json
from pathlib import Path

import pytest

from batch.run_state import reserve_attempt


def args(tmp_path, attempt="attempt-1"):
    return dict(report_root=tmp_path / "reports", dataset="cdr_dev", run_id="run-1",
                attempt_id=attempt, identity={"snapshot": "abc"}, existing_output_paths=())


def test_concurrent_same_run_is_rejected_and_lock_releases(tmp_path):
    with reserve_attempt(**args(tmp_path)):
        with pytest.raises(RuntimeError, match="active attempt"):
            with reserve_attempt(**args(tmp_path, "attempt-2")):
                pytest.fail("Concurrent run entered")
    with reserve_attempt(**args(tmp_path, "attempt-2")) as second:
        assert second.report_path.parent.is_dir()


def test_exception_releases_lock_but_consumes_attempt(tmp_path):
    with pytest.raises(RuntimeError, match="failed"):
        with reserve_attempt(**args(tmp_path)):
            raise RuntimeError("failed")
    with pytest.raises(FileExistsError, match="already used"):
        with reserve_attempt(**args(tmp_path)):
            pytest.fail("Attempt reused")
    with reserve_attempt(**args(tmp_path, "attempt-2")):
        pass


def test_corrupt_manifest_is_not_overwritten(tmp_path):
    with reserve_attempt(**args(tmp_path)) as first:
        manifest = first.report_path.parents[2] / "run.json"
    manifest.write_text("not-json")
    with pytest.raises(json.JSONDecodeError):
        with reserve_attempt(**args(tmp_path, "attempt-2")):
            pytest.fail("Corrupt manifest accepted")
    assert manifest.read_text() == "not-json"


def test_existing_unbound_output_is_not_adopted(tmp_path):
    existing = tmp_path / "old-quarantine"
    existing.mkdir()
    options = args(tmp_path)
    options["existing_output_paths"] = (existing,)
    with pytest.raises(FileExistsError, match="no run manifest"):
        with reserve_attempt(**options):
            pytest.fail("Existing output adopted")


def test_changed_identity_keeps_original_manifest(tmp_path):
    with reserve_attempt(**args(tmp_path)) as first:
        manifest = first.report_path.parents[2] / "run.json"
    before = manifest.read_bytes()
    options = args(tmp_path, "attempt-2")
    options["identity"] = {"snapshot": "changed"}
    with pytest.raises(ValueError, match="identity changed"):
        with reserve_attempt(**options):
            pytest.fail("Identity changed")
    assert manifest.read_bytes() == before


def test_process_termination_releases_lock_but_preserves_attempt(tmp_path):
    import select
    import subprocess
    import sys

    script = '''
import sys
from batch.run_state import reserve_attempt
with reserve_attempt(report_root=sys.argv[1], dataset="cdr_dev", run_id="run-1",
                     attempt_id="attempt-1", identity={"snapshot": "abc"},
                     existing_output_paths=()):
    print("READY", flush=True)
    sys.stdin.read()
'''
    child = subprocess.Popen(
        [sys.executable, "-u", "-c", script, str(tmp_path / "reports")],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        text=True,
    )
    try:
        ready, _, _ = select.select([child.stdout], [], [], 15)
        assert ready, "Child did not acquire the run lock"
        assert child.stdout.readline().strip() == "READY"
        child.terminate()
        child.wait(timeout=15)
    finally:
        if child.poll() is None:
            child.kill()
        child.communicate(timeout=15)
    with pytest.raises(FileExistsError, match="already used"):
        with reserve_attempt(**args(tmp_path)):
            pytest.fail("Interrupted attempt was reused")
    with reserve_attempt(**args(tmp_path, "attempt-2")) as second:
        assert second.report_path.parent.is_dir()
