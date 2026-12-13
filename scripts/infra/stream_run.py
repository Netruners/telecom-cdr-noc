#!/usr/bin/env python3
"""
Official Streaming Run Lifecycle Launcher (I-03, I-04, I-06, I-17, I-19).

Responsibilities:
- `start`: validates ClickHouse + inventory, registers fresh run_id with Storage
  (`manage.py new-stream`), creates a dedicated per-run Kafka topic and Spark
  checkpoint path, starts `spark-streaming`, runs the official producer, and
  freezes final broker end-offsets into `evidence/<dataset>/<run_id>/frozen_offsets.json`.
- `finish`: verifies broker offsets have not drifted since freeze, waits for both
  `cdr_main` and `cdr_audit` checkpoints to commit all frozen offsets, triggers
  graceful SIGTERM shutdown of `spark-streaming`, exports `stream_summary.json`
  to `evidence/<dataset>/<run_id>/stream_summary.json`, and validates snapshot metadata.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
import re
import subprocess
import sys
import time
from pathlib import Path
from typing import Dict, Optional, Tuple

REPO_ROOT = Path(__file__).resolve().parents[2]

DEFAULT_SCOPES: Dict[str, Tuple[str, str]] = {
    "dev": ("2026-01-01T00:00:00Z", "2026-01-01T00:20:00Z"),
    "standard": ("2026-01-01T00:00:00Z", "2026-01-01T01:40:00Z"),
    "fixture": ("2026-01-01T00:00:00Z", "2026-01-01T00:20:00Z"),
}


def topic_for_run(dataset: str, run_id: str) -> str:
    """Build deterministic per-run Kafka topic name (I-17)."""
    safe_ds = re.sub(r"[^A-Za-z0-9._-]", "_", dataset.strip())
    safe_run = re.sub(r"[^A-Za-z0-9._-]", "_", run_id.strip())
    return f"telecom.cdr.raw.{safe_ds}.{safe_run}"


def parse_kafka_offsets(output: str) -> Dict[str, int]:
    """Parse `kafka-get-offsets` (`topic:partition:offset`) output into flat dict."""
    offsets: Dict[str, int] = {}
    for raw_line in output.splitlines():
        line = raw_line.strip()
        if not line or ":" not in line:
            continue
        parts = line.split(":")
        if len(parts) != 3:
            continue
        topic, part, off = parts
        try:
            offsets[f"{topic}:{int(part)}"] = int(off)
        except ValueError:
            continue
    return offsets


def offsets_reached(processed: Dict[str, int], target: Dict[str, int]) -> bool:
    """Return True iff every target topic:partition offset is committed."""
    if not target:
        return False
    return all(processed.get(k, -1) >= v for k, v in target.items())


def _sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def compute_snapshot(raw_dir: Path, dataset: str, raw_file: str = "cdr.jsonl.gz") -> Dict[str, str]:
    """Compute snapshot SHA256 hashes and default UTC scope bounds (I-02)."""
    raw_path = raw_dir / raw_file
    inv_path = raw_dir / "cell_inventory.csv"
    if not raw_path.is_file():
        raise FileNotFoundError(f"Raw CDR file not found: {raw_path}")
    if not inv_path.is_file():
        raise FileNotFoundError(f"Cell inventory file not found: {inv_path}")
    scope_start, scope_end = DEFAULT_SCOPES.get(dataset, ("2026-01-01T00:00:00Z", "2026-01-01T00:20:00Z"))
    return {
        "raw_path": str(raw_path),
        "inventory_path": str(inv_path),
        "raw_sha256": _sha256_file(raw_path),
        "inventory_sha256": _sha256_file(inv_path),
        "scope_start": scope_start,
        "scope_end": scope_end,
    }


def _run(cmd: list[str], env: Optional[Dict[str, str]] = None, capture: bool = False) -> subprocess.CompletedProcess:
    full_env = os.environ.copy()
    if env:
        full_env.update(env)
    return subprocess.run(
        cmd,
        cwd=str(REPO_ROOT),
        env=full_env,
        check=True,
        text=True,
        capture_output=capture,
    )


def _get_broker_offsets(topic: str) -> Dict[str, int]:
    res = _run(
        [
            "docker", "compose", "exec", "-T", "kafka",
            "kafka-get-offsets", "--bootstrap-server", "kafka:9092",
            "--topic", topic, "--time", "-1",
        ],
        capture=True,
    )
    return parse_kafka_offsets(res.stdout)


def _read_checkpoint_committed_offsets(dataset: str, run_id: str, subdir: str) -> Dict[str, int]:
    """Read latest committed Spark v1 checkpoint offset JSON from the spark_checkpoints volume."""
    py = (
        "import json, pathlib, sys; "
        f"base = pathlib.Path('/data/checkpoints/{dataset}/{run_id}/{subdir}'); "
        "commits = base / 'commits'; offsets = base / 'offsets'; "
        "cids = sorted(int(p.name) for p in commits.iterdir() if p.is_file() and p.name.isdigit()) if commits.exists() else []; "
        "sys.exit(0) if not cids else None; "
        "latest = offsets / str(cids[-1]); "
        "lines = [l.strip() for l in latest.read_text(encoding='utf-8').splitlines() if l.strip()] if latest.exists() else []; "
        "print(lines[-1] if lines else '{}')"
    )
    res = subprocess.run(
        ["docker", "compose", "--profile", "streaming", "exec", "-T", "spark-streaming", "python3", "-c", py],
        cwd=str(REPO_ROOT),
        text=True,
        capture_output=True,
    )
    if res.returncode != 0 or not res.stdout.strip():
        return {}
    try:
        raw = json.loads(res.stdout.strip())
    except json.JSONDecodeError:
        return {}
    flat: Dict[str, int] = {}
    if isinstance(raw, dict):
        for topic, parts in raw.items():
            if isinstance(parts, dict):
                for p, off in parts.items():
                    flat[f"{topic}:{int(p)}"] = int(off)
    return flat


def cmd_start(args: argparse.Namespace) -> None:
    dataset = args.dataset
    run_id = args.run_id
    data_dir = Path(args.data_dir).resolve()
    raw_dir = data_dir / dataset
    topic = topic_for_run(dataset, run_id)
    ev_dir = REPO_ROOT / "evidence" / dataset / run_id
    ev_dir.mkdir(parents=True, exist_ok=True)

    snapshot = compute_snapshot(raw_dir, dataset, raw_file=args.raw_file)

    # 1. Verify ClickHouse readiness and load inventory (I-19)
    _run(["python3", "scripts/storage/manage.py", "ping"])
    _run(["python3", "scripts/storage/manage.py", "load-inventory", dataset, snapshot["inventory_path"]])

    # 2. Register new run with Storage unless restarting an existing run (I-03)
    if not args.restart:
        _run(["python3", "scripts/storage/manage.py", "new-stream", dataset, "--run-id", run_id, "--yes"])

    # 3. Create dedicated per-run Kafka topic (I-17)
    _run([
        "docker", "compose", "exec", "-T", "kafka",
        "kafka-topics", "--bootstrap-server", "kafka:9092",
        "--create", "--if-not-exists", "--topic", topic,
        "--partitions", "4", "--replication-factor", "1",
        "--config", "retention.ms=-1",
    ])

    # 4. Launch spark-streaming bound to this run_id, topic, checkpoint, and snapshot metadata
    stream_env = {
        "DATASET_SCALE": dataset,
        "CDR_RUN_ID": run_id,
        "KAFKA_TOPIC": topic,
        "DATA_DIR": str(data_dir),
        "SINK": "clickhouse",
        "PUBLICATION_MODE": args.mode,
        "WINDOW_PUBLISH_INTERVAL_SECONDS": str(args.publish_interval),
        "CDR_RAW_SHA256": snapshot["raw_sha256"],
        "CDR_INVENTORY_SHA256": snapshot["inventory_sha256"],
        "CDR_SCOPE_START": args.scope_start or snapshot["scope_start"],
        "CDR_SCOPE_END": args.scope_end or snapshot["scope_end"],
    }
    _run(["docker", "compose", "--profile", "streaming", "up", "-d", "--force-recreate", "spark-streaming"], env=stream_env)

    # 5. Run official producer and freeze broker end-offsets (I-06)
    if not args.restart and not args.skip_produce:
        _run(
            [
                "docker", "compose", "--profile", "streaming", "run", "--rm", "producer",
                "--file", f"/data/{dataset}/{args.raw_file}",
                "--rate", str(args.rate),
            ],
            env=stream_env,
        )
        frozen = _get_broker_offsets(topic)
        freeze_payload = {
            "dataset": dataset,
            "run_id": run_id,
            "topic": topic,
            "frozen_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
            "target_offsets": frozen,
            "raw_sha256": snapshot["raw_sha256"],
            "inventory_sha256": snapshot["inventory_sha256"],
            "scope_start": stream_env["CDR_SCOPE_START"],
            "scope_end": stream_env["CDR_SCOPE_END"],
        }
        freeze_path = ev_dir / "frozen_offsets.json"
        freeze_path.write_text(json.dumps(freeze_payload, indent=2) + "\n", encoding="utf-8")
        print(f"Producer finished. Frozen broker offsets saved to {freeze_path}: {frozen}")


def cmd_finish(args: argparse.Namespace) -> None:
    dataset = args.dataset
    run_id = args.run_id
    ev_dir = REPO_ROOT / "evidence" / dataset / run_id
    freeze_path = ev_dir / "frozen_offsets.json"
    if not freeze_path.is_file():
        raise FileNotFoundError(
            f"Missing frozen_offsets.json at {freeze_path}. Start the run via `make stream` first (I-06)."
        )

    freeze = json.loads(freeze_path.read_text(encoding="utf-8"))
    topic = freeze["topic"]
    target_offsets: Dict[str, int] = freeze["target_offsets"]

    # 1. Verify broker offsets have not drifted since producer finished (I-06)
    current_broker = _get_broker_offsets(topic)
    if current_broker != target_offsets:
        raise RuntimeError(
            f"Broker offset drift detected for topic {topic}: frozen={target_offsets}, current={current_broker}"
        )

    # 2. Wait for both cdr_main and cdr_audit checkpoints to commit all frozen offsets (I-04, I-06)
    deadline = time.monotonic() + float(args.timeout)
    while time.monotonic() < deadline:
        main_off = _read_checkpoint_committed_offsets(dataset, run_id, "main")
        audit_off = _read_checkpoint_committed_offsets(dataset, run_id, "audit")
        if offsets_reached(main_off, target_offsets) and offsets_reached(audit_off, target_offsets):
            print(f"Both cdr_main and cdr_audit committed frozen offsets: {target_offsets}")
            break
        time.sleep(3)
    else:
        raise TimeoutError(
            f"Timed out waiting for Spark queries to commit frozen offsets {target_offsets} "
            f"(main={_read_checkpoint_committed_offsets(dataset, run_id, 'main')}, "
            f"audit={_read_checkpoint_committed_offsets(dataset, run_id, 'audit')})"
        )

    # 3. Authorize final publication only after the input has been frozen and committed.
    # The driver still applies demo pacing. Give it sufficient time for every minute
    # in the declared scope (plus a shutdown margin), not the old fixed 60 seconds.
    request = json.dumps({"run_id": run_id, "target_offsets": target_offsets})
    py = """import json, os, pathlib, sys
request = json.loads(sys.argv[1])
assert os.environ['CDR_RUN_ID'] == request['run_id'], 'Wrong running container'
root = pathlib.Path(os.environ['CHECKPOINT_LOCATION'])
path = root / 'finish_publication.json'
tmp = path.with_suffix('.tmp')
tmp.write_text(sys.argv[1]); tmp.replace(path)
print(os.environ.get('PUBLICATION_MODE', 'performance'))
print(os.environ.get('WINDOW_PUBLISH_INTERVAL_SECONDS', '0'))
"""
    res = _run(["docker", "compose", "--profile", "streaming", "exec", "-T", "spark-streaming",
                "python3", "-c", py, request], capture=True)
    mode, interval = res.stdout.strip().splitlines()[-2:]
    from datetime import datetime
    minutes = (datetime.fromisoformat(freeze["scope_end"].replace("Z", "+00:00")) -
               datetime.fromisoformat(freeze["scope_start"].replace("Z", "+00:00"))).total_seconds() / 60
    grace = 120 + math.ceil(max(0, minutes) * (float(interval) if mode == "demo" else 0))
    print(f"Final publication authorized; graceful stop timeout={grace}s")
    _run(["docker", "compose", "--profile", "streaming", "stop", "-t", str(grace), "spark-streaming"])

    # 4. Copy stream_summary.json out of the container volume into evidence/<dataset>/<run_id>/
    summary_dst = ev_dir / "stream_summary.json"
    summary_dst.unlink(missing_ok=True)
    _run(["docker", "cp", "cdr-spark-streaming:/data/output/stream_summary.json", str(summary_dst)])

    summary = json.loads(summary_dst.read_text(encoding="utf-8"))
    if summary.get("run_id") != run_id:
        raise RuntimeError(f"Summary run_id mismatch: expected {run_id}, got {summary.get('run_id')}")
    if summary.get("status") != "SUCCESS":
        raise RuntimeError(f"Streaming run did not finish with SUCCESS: {summary.get('status')}")
    for key in ("raw_sha256", "inventory_sha256", "scope_start", "scope_end"):
        if summary.get(key) != freeze.get(key):
            raise RuntimeError(f"Summary {key} does not match frozen snapshot.")
    if summary.get("processed_offsets") != target_offsets or summary.get("target_offsets") != target_offsets or summary.get("drained") is not True:
        raise RuntimeError("Summary does not prove final offset drain.")

    print(f"Streaming run {run_id} finished cleanly. Summary saved to {summary_dst}")


def main() -> None:
    parser = argparse.ArgumentParser(description="Official CDR Streaming Run Launcher")
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_start = sub.add_parser("start", help="Start a managed streaming run and freeze broker offsets")
    p_start.add_argument("--dataset", required=True, choices=["dev", "standard", "fixture"])
    p_start.add_argument("--run-id", required=True)
    p_start.add_argument("--data-dir", default="./data")
    p_start.add_argument("--raw-file", default="cdr.jsonl.gz")
    p_start.add_argument("--mode", default="performance", choices=["performance", "demo"])
    p_start.add_argument("--publish-interval", type=float, default=0.0)
    p_start.add_argument("--rate", type=int, default=0)
    p_start.add_argument("--scope-start", default="")
    p_start.add_argument("--scope-end", default="")
    p_start.add_argument("--restart", action="store_true", help="Resume existing run_id without resetting markers")
    p_start.add_argument("--skip-produce", action="store_true", help="Start Spark without running producer")
    p_start.set_defaults(func=cmd_start)

    p_finish = sub.add_parser("finish", help="Verify frozen offsets, drain, and stop streaming cleanly")
    p_finish.add_argument("--dataset", required=True, choices=["dev", "standard", "fixture"])
    p_finish.add_argument("--run-id", required=True)
    p_finish.add_argument("--timeout", type=int, default=180)
    p_finish.set_defaults(func=cmd_finish)

    args = parser.parse_args()
    args.func(args)


if __name__ == "__main__":
    main()
