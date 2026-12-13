"""Unit tests for scripts/infra/stream_run.py helpers (I-03, I-06, I-17)."""

import importlib.util
from pathlib import Path


def _load_stream_run():
    path = Path(__file__).resolve().parents[2] / "scripts" / "infra" / "stream_run.py"
    spec = importlib.util.spec_from_file_location("stream_run", path)
    mod = importlib.util.module_from_spec(spec)
    assert spec and spec.loader
    spec.loader.exec_module(mod)
    return mod


def test_topic_for_run_sanitizes_and_isolates():
    mod = _load_stream_run()
    assert mod.topic_for_run("dev", "run-2026-01") == "telecom.cdr.raw.dev.run-2026-01"
    assert mod.topic_for_run("standard", "run/1") == "telecom.cdr.raw.standard.run_1"


def test_parse_kafka_offsets_and_reached():
    mod = _load_stream_run()
    raw = (
        "telecom.cdr.raw.dev.r1:0:2500\n"
        "telecom.cdr.raw.dev.r1:1:2500\n"
        "telecom.cdr.raw.dev.r1:2:2500\n"
        "telecom.cdr.raw.dev.r1:3:2500\n"
    )
    target = mod.parse_kafka_offsets(raw)
    assert target == {
        "telecom.cdr.raw.dev.r1:0": 2500,
        "telecom.cdr.raw.dev.r1:1": 2500,
        "telecom.cdr.raw.dev.r1:2": 2500,
        "telecom.cdr.raw.dev.r1:3": 2500,
    }
    assert mod.offsets_reached(target, target) is True
    partial = dict(target)
    partial["telecom.cdr.raw.dev.r1:3"] = 2499
    assert mod.offsets_reached(partial, target) is False
    assert mod.offsets_reached({}, {}) is False


def test_compute_snapshot_hashes(tmp_path):
    mod = _load_stream_run()
    (tmp_path / "cdr.jsonl.gz").write_bytes(b"sample-raw")
    (tmp_path / "cell_inventory.csv").write_text("cell_id,region_id,active\nC1,R1,true\n", encoding="utf-8")
    snap = mod.compute_snapshot(tmp_path, "dev")
    assert len(snap["raw_sha256"]) == 64
    assert len(snap["inventory_sha256"]) == 64
    assert snap["scope_start"] == "2026-01-01T00:00:00Z"
    assert snap["scope_end"] == "2026-01-01T00:20:00Z"


def test_finish_authorizes_paced_drain_and_checks_summary(tmp_path, monkeypatch):
    import argparse
    import json
    import subprocess
    mod = _load_stream_run()
    monkeypatch.setattr(mod, 'REPO_ROOT', tmp_path)
    target = {'telecom.cdr.raw.dev.r1:0': 10000}
    freeze = dict(run_id='r1', dataset='dev', topic='telecom.cdr.raw.dev.r1',
                  target_offsets=target, raw_sha256='raw', inventory_sha256='inv',
                  scope_start='2026-01-01T00:00:00Z', scope_end='2026-01-01T00:20:00Z')
    root = tmp_path/'evidence'/'dev'/'r1'; root.mkdir(parents=True)
    (root/'frozen_offsets.json').write_text(json.dumps(freeze))
    monkeypatch.setattr(mod, '_get_broker_offsets', lambda _: target)
    monkeypatch.setattr(mod, '_read_checkpoint_committed_offsets', lambda *args: target)
    calls = []
    def run(cmd, **kwargs):
        calls.append(cmd)
        if 'exec' in cmd:
            assert json.loads(cmd[-1]) == {'run_id':'r1','target_offsets':target}
            return subprocess.CompletedProcess(cmd, 0, stdout='demo\n20\n')
        if 'cp' in cmd:
            Path(cmd[-1]).write_text(json.dumps(dict(freeze,status='SUCCESS',drained=True,processed_offsets=target)))
        return subprocess.CompletedProcess(cmd, 0)
    monkeypatch.setattr(mod, '_run', run)
    mod.cmd_finish(argparse.Namespace(dataset='dev',run_id='r1',timeout=1))
    assert calls[1][-3:] == ['-t','520','spark-streaming']
