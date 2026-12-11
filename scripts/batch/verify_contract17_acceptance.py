"""Run isolated local CLI acceptance for contract 1.7; never connects to a DB."""
import hashlib
import json
from pathlib import Path
import subprocess
import sys
from uuid import uuid4

from pyspark.sql import functions as F
from batch.cli import _create_spark, verify_snapshot
from batch.events import BATCH_EVENT_DTYPES, validate_batch_events


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def fingerprints(root):
    return {str(p.relative_to(root)): digest(p) for p in root.rglob("*") if p.is_file()}


def main():
    token = uuid4().hex[:10]
    evidence = Path("reports/contract17-evidence") / token
    evidence.mkdir(parents=True)
    snapshot = verify_snapshot(Path("data/raw/dev"), "cdr.jsonl.gz", "cell_inventory.csv")
    summaries = {}
    previous = None
    for label, dataset, cdr, attempt in [
        ("dev", "cdr_dev", "cdr.jsonl.gz", "001"),
        ("fixture", "cdr_dev_fixture", "quality_fixture.jsonl", "001"),
        ("fixture-retry", "cdr_dev_fixture", "quality_fixture.jsonl", "002"),
    ]:
        run_id = f"contract17-{dataset}-{token}"
        command = [sys.executable, "-m", "batch.cli", "--input-dir", "data/raw/dev",
            "--cdr-file", cdr, "--dataset", dataset, "--run-id", run_id,
            "--attempt-id", f"attempt-{attempt}",
            "--scope-start-utc", "2026-01-01T00:00:00Z",
            "--scope-end-utc", "2026-01-01T00:20:00Z",
            "--report-root", str(evidence / "reports"),
            "--inventory-quarantine-root", str(evidence / "quarantine/inventory"),
            "--cdr-quarantine-root", str(evidence / "quarantine/cdr"),
            "--silver-root", str(evidence / "silver")]
        with (evidence / f"{label}.stderr.log").open("w") as err:
            process = subprocess.run(command, stdout=subprocess.PIPE, stderr=err, text=True)
        (evidence / f"{label}.json").write_text(process.stdout)
        assert process.returncode == 0, (label, process.returncode, str(evidence))
        summary = json.loads(process.stdout)
        summaries[label] = summary
        assert summary["execution_status"] == "SUCCESS" and summary["quality_verdict"] == "PASS"
        counts = summary["cdr"]
        assert [counts[k] for k in ("input_rows", "accepted_unique_rows", "exact_duplicate_rows",
                "validation_rejected_rows", "conflict_rows")] == (
                [10000, 10000, 0, 0, 0] if label == "dev" else [5, 1, 1, 3, 0])
        if label == "fixture":
            previous = fingerprints(evidence / "silver")
            first_report = Path(summary["report_path"])
            report_hash = digest(first_report)
        if label == "fixture-retry":
            assert summary["silver"]["reused_existing"]
            assert previous == fingerprints(evidence / "silver")
            assert digest(first_report) == report_hash
        print(f"{label}: PASS", flush=True)
    spark = _create_spark("local[2]", 4)
    try:
        actual = spark.read.parquet(summaries["dev"]["silver"]["events_path"])
        validate_batch_events(actual, 10000)
        raw = spark.read.schema("event_id STRING, subscriber_id STRING, cell_id STRING, "
            "start_ts STRING, end_ts STRING, outcome STRING, schema_version INT").json(str(snapshot.cdr_path))
        inventory = spark.read.option("header", True).csv(str(snapshot.inventory_path))
        expected = (raw.withColumn("start_ts", F.to_timestamp("start_ts"))
            .withColumn("end_ts", F.to_timestamp("end_ts"))
            .withColumn("window_start", F.date_trunc("minute", "end_ts"))
            .join(inventory.select("cell_id", "region_id"), "cell_id")
            .select(*actual.columns))
        assert not expected.exceptAll(actual).limit(1).count()
        assert not actual.exceptAll(expected).limit(1).count()
        fixture = spark.read.parquet(summaries["fixture"]["silver"]["events_path"])
        validate_batch_events(fixture, 1)
        sample = json.loads(Path("data/raw/dev/quality_fixture.jsonl").read_text().splitlines()[0])
        row = fixture.first()
        assert row.event_id == sample["event_id"] and row.subscriber_id == sample["subscriber_id"]
        assert row.outcome == "COMPLETED" and row.window_start == row.end_ts
        (evidence / "sample-10.json").write_text("[" + ",\n".join(actual.orderBy("event_id").limit(10).toJSON().collect()) + "]\n")
        verify_snapshot(Path("data/raw/dev"), "cdr.jsonl.gz", "cell_inventory.csv")
        result = dict(status="PASS", batch_contract_version="1.7", silver_schema_version=2,
            schema=BATCH_EVENT_DTYPES, dev_rows=10000, fixture_rows=1,
            dev_exact_raw_inventory_match=True, retry_silver_bytes_unchanged=True,
            first_attempt_report_unchanged=True, raw_manifest_sha256=snapshot.manifest_sha256,
            summaries=summaries)
        (evidence / "acceptance.json").write_text(json.dumps(result, indent=2) + "\n")
        print(f"Acceptance evidence: {evidence}", flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
