"""Verify the recorded Phase 2 Dev/fixture acceptance runs; never rewrite raw data.

From the repository root:
python -m scripts.verify_phase2_acceptance record-fixture
python -m scripts.verify_phase2_acceptance verify
"""

import argparse
from collections import Counter
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import platform
import re
import subprocess

from pyspark.sql import functions as F

from batch.cli import _create_spark, verify_snapshot
from batch.quarantine import QUARANTINE_COLUMNS

ROOT = Path(__file__).resolve().parents[2] / "03_batch_reconcile"
EVIDENCE = ROOT / "reports/phase2-evidence-final"
DEV_RUN = "phase2-dev-acceptance-20261209-final"
FIXTURE_RUN = "phase2-fixture-acceptance-20261209-final"
MANIFEST_SHA = "3c16d5934621d14397704d76011cf38812999870ef88ca9089da5347faed3a74"


def sha(path):
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1048576), b""):
            digest.update(chunk)
    return digest.hexdigest()


def report_path(dataset, run_id, attempt):
    return ROOT / "reports/batch" / f"dataset={dataset}" / f"run_id={run_id}" / "attempts" / f"attempt_id={attempt}" / "quality_report.json"


def tree(path):
    return {
        str(file.relative_to(path)): {
            "sha256": sha(file), "size": file.stat().st_size,
            "mtime_ns": file.stat().st_mtime_ns,
        }
        for file in sorted(path.rglob("*")) if file.is_file()
    }


def save(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=["record-fixture", "verify"])
    mode = parser.parse_args().mode
    first_path = report_path("cdr_dev_fixture", FIXTURE_RUN, "attempt-001")
    first = json.loads(first_path.read_text())
    quarantine = Path(first["quarantine_storage"]["cdr"]["output_path"])
    recorded_path = EVIDENCE / "fixture-before-retry.json"
    if mode == "record-fixture":
        if recorded_path.exists():
            raise FileExistsError("Do not replace the pre-retry evidence")
        save(recorded_path, {"first_report_sha256": sha(first_path), "quarantine_files": tree(quarantine)})
        print("Fixture report and quarantine fingerprints recorded before retry")
        return

    recorded = json.loads(recorded_path.read_text())
    assert sha(first_path) == recorded["first_report_sha256"], "First attempt report changed"
    assert tree(quarantine) == recorded["quarantine_files"], "Quarantine was rewritten"
    raw_root = ROOT / "data/raw/dev"
    dev_snapshot = verify_snapshot(raw_root, "cdr.jsonl.gz", "cell_inventory.csv")
    fixture_snapshot = verify_snapshot(raw_root, "quality_fixture.jsonl", "cell_inventory.csv")
    assert dev_snapshot.manifest_sha256 == fixture_snapshot.manifest_sha256 == MANIFEST_SHA

    expected_cases = [
        ("cdr_dev", DEV_RUN, "attempt-001", dev_snapshot, (10000, 10000, 0, 0, 0)),
        ("cdr_dev_fixture", FIXTURE_RUN, "attempt-001", fixture_snapshot, (5, 1, 1, 3, 0)),
        ("cdr_dev_fixture", FIXTURE_RUN, "attempt-002", fixture_snapshot, (5, 1, 1, 3, 0)),
    ]
    spark = _create_spark("local[2]", 4)
    cases = []
    try:
        for dataset, run_id, attempt, snapshot, counts in expected_cases:
            path = report_path(dataset, run_id, attempt)
            report = json.loads(path.read_text())
            assert report["run"]["execution_status"] == "SUCCESS"
            assert report["quality_verdict"] == "PASS"
            assert report["run"]["attempt_id"] == attempt
            assert report["run"]["raw_snapshot"]["sha256"] == snapshot.cdr_sha256
            assert report["run"]["raw_snapshot"]["snapshot_id"] == "manifest-sha256:" + MANIFEST_SHA
            assert report["run"]["inventory_snapshot"]["sha256"] == snapshot.inventory_sha256
            keys = ("input_rows", "accepted_unique_rows", "exact_duplicate_rows", "validation_rejected_rows", "conflict_rows")
            assert tuple(report["cdr"][key] for key in keys) == counts
            assert report["accounting"]["matches"] is True
            assert report["accounting"]["classification_complete"] is True
            assert report["inventory"]["input_rows"] == 20
            assert report["inventory"]["rejected_rows"] == 0
            storage = report["quarantine_storage"]["cdr"]
            assert storage["status"] == "WRITTEN" and storage["verified"] is True
            assert storage["persisted_rows"] == report["cdr"]["quarantine_rows"] == counts[3] + counts[4]
            frame = spark.read.parquet(storage["output_path"])
            assert set(frame.columns) == set(QUARANTINE_COLUMNS)
            assert frame.count() == storage["persisted_rows"]
            if dataset == "cdr_dev_fixture":
                fixture_lines = snapshot.cdr_path.read_text().splitlines()
                rows = frame.collect()
                assert Counter(row.raw_payload for row in rows) == Counter(fixture_lines[2:])
                assert len({row.source_record_id for row in rows}) == 3
                assert {row.source_type for row in rows} == {"CDR"}
                assert {row.dataset for row in rows} == {dataset}
                assert {row.run_id for row in rows} == {run_id}
                assert report["cdr"]["validation_reason_frequencies"] == {
                    "INVALID_TIME_ORDER": 1, "UNKNOWN_CELL": 1, "UNSUPPORTED_SCHEMA": 1,
                }
                assert Counter(code for row in rows for code in row.reason_codes) == Counter(
                    report["cdr"]["validation_reason_frequencies"]
                )
                manifest = json.loads((path.parents[2] / "run.json").read_text())
                observed = datetime.fromisoformat(manifest["observed_at_utc"].replace("Z", "+00:00"))
                expected_stamp = observed.strftime("%Y-%m-%dT%H:%M:%S.%fZ")
                stamps = frame.select(F.date_format("observed_at", "yyyy-MM-dd'T'HH:mm:ss.SSSSSS'Z'").alias("stamp")).distinct().collect()
                assert [row.stamp for row in stamps] == [expected_stamp], ([row.stamp for row in stamps], expected_stamp)
            cases.append({"dataset": dataset, "run_id": run_id, "attempt_id": attempt,
                          "execution_status": "SUCCESS", "quality_verdict": "PASS",
                          "cdr": report["cdr"], "inventory": report["inventory"],
                          "report_path": str(path.relative_to(ROOT)), "report_sha256": sha(path),
                          "quarantine_path": storage["output_path"], "parquet_verified": True})
        spark_version = spark.version
    finally:
        spark.stop()

    retry_log = (EVIDENCE / "fixture-attempt-002.log").read_text()
    summaries = [json.loads(line) for line in retry_log.splitlines() if line.startswith('{"cdr"')]
    assert summaries and summaries[-1]["quarantine_reused"] is True
    tests = (EVIDENCE / "tests.log").read_text()
    assert not re.search(r"\b\d+ (failed|error|errors)\b", tests)
    match = re.search(r"(\d+) passed in ([\d.]+)s", tests)
    assert match and int(match.group(1)) == 193, "Expected final full 193-test run"
    java = subprocess.run(["java", "-version"], capture_output=True, text=True, check=True)
    evidence = {
        "acceptance_status": "PASS", "verified_at_utc": datetime.now(timezone.utc).isoformat(),
        "runtime": {"python": platform.python_version(), "spark": spark_version, "java": java.stderr.splitlines()[0]},
        "snapshot_manifest_sha256": MANIFEST_SHA, "all_manifest_files_verified_after_runs": True,
        "fixture_report_preserved_on_retry": True, "fixture_quarantine_files_unchanged_on_retry": True,
        "tests": {"passed": int(match.group(1)), "seconds": float(match.group(2)), "log": "reports/phase2-evidence-final/tests.log"},
        "cases": cases,
    }
    save(EVIDENCE / "acceptance.json", evidence)
    print(json.dumps(evidence, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
