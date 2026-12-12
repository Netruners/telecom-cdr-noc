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
