"""Run Phase 2 against a verified local telecom snapshot: python -m batch.cli."""

import argparse
from dataclasses import dataclass
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import sys
from typing import Sequence

import pyspark
from pyspark.sql import SparkSession

from batch.orchestrator import BatchInputError, run_batch
from batch.quality_report import RunMetadata, SHA256_PATTERN, _validate_metadata
from batch.quarantine_storage import _validate_path_component


@dataclass(frozen=True)
class VerifiedSnapshot:
    cdr_path: Path
    inventory_path: Path
    cdr_sha256: str
    inventory_sha256: str
    manifest_sha256: str


def _leaf_name(value: str) -> str:
    if (not isinstance(value, str) or not value or Path(value).name != value
            or "/" in value or "\\" in value or value in (".", "..")):
        raise ValueError(f"Unsafe manifest filename: {value!r}")
    return value


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def verify_snapshot(
    input_dir: Path, cdr_file: str, inventory_file: str,
) -> VerifiedSnapshot:
    """Verify every manifest entry, including optional files, without rewriting raw.

    Hashes cover exact file bytes (compressed bytes for .gz). Snapshot files
    must remain immutable for the duration of Spark processing.
    """
    root = input_dir.expanduser().resolve(strict=True)
    if not root.is_dir():
        raise ValueError("input-dir must be a directory")
    manifest_path = (root / "MANIFEST.json").resolve(strict=True)
    if manifest_path.parent != root or not manifest_path.is_file():
        raise ValueError("Manifest must stay within input-dir")
    raw_manifest = manifest_path.read_bytes()
    manifest = json.loads(raw_manifest)
    if not isinstance(manifest, dict) or manifest.get("project") != "telecom":
        raise ValueError("Manifest project must be telecom")
    expected = manifest.get("sha256")
    if not isinstance(expected, dict) or not expected:
        raise ValueError("Manifest requires a non-empty sha256 mapping")
    _leaf_name(cdr_file)
    _leaf_name(inventory_file)
    if cdr_file == inventory_file:
        raise ValueError("CDR and Inventory must be different files")
    if cdr_file not in expected or inventory_file not in expected:
        raise ValueError("Selected CDR and Inventory must both be listed in Manifest")
    verified = {}
    paths = {}
    for name, digest in expected.items():
        _leaf_name(name)
        if not isinstance(digest, str) or not SHA256_PATTERN.fullmatch(digest):
            raise ValueError(f"Invalid SHA256 for {name}")
        path = (root / name).resolve(strict=True)
        if path.parent != root or not path.is_file():
            raise ValueError(f"Manifest file must stay within input-dir: {name}")
        actual = _sha256(path)
        if actual != digest.lower():
            raise ValueError(f"Checksum mismatch: {name}")
        verified[name] = actual
        paths[name] = path
    if manifest_path.read_bytes() != raw_manifest:
        raise ValueError("Manifest changed during verification")
    return VerifiedSnapshot(
        cdr_path=paths[cdr_file], inventory_path=paths[inventory_file],
        cdr_sha256=verified[cdr_file], inventory_sha256=verified[inventory_file],
        manifest_sha256=hashlib.sha256(raw_manifest).hexdigest(),
    )


def _positive_int(value: str) -> int:
    number = int(value)
    if number < 1:
        raise argparse.ArgumentTypeError("must be a positive integer")
    return number


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input-dir", type=Path, required=True)
    parser.add_argument("--cdr-file", default="cdr.jsonl.gz")
    parser.add_argument("--inventory-file", default="cell_inventory.csv")
    parser.add_argument("--dataset", required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--attempt-id", required=True)
    parser.add_argument("--scope-start-utc", required=True, help="Inclusive UTC start of the full dataset validity domain")
    parser.add_argument("--scope-end-utc", required=True, help="Exclusive UTC end of the full dataset validity domain")
    parser.add_argument("--report-root", type=Path, default=Path("reports/batch"))
    parser.add_argument("--inventory-quarantine-root", default="data/quarantine/inventory")
    parser.add_argument("--cdr-quarantine-root", default="data/quarantine/cdr")
    parser.add_argument("--silver-root", help="Optional local path or hdfs:// URI for contract 1.7 nine-column Silver (schema v2)")
    parser.add_argument("--master", default="local[2]")
    parser.add_argument("--shuffle-partitions", type=_positive_int, default=4)
    return parser


def _create_spark(master: str, shuffle_partitions: int) -> SparkSession:
    session = (
        SparkSession.builder.appName("CDR-Phase-02-Batch")
        .master(master)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.driver.extraJavaOptions", "-Duser.timezone=UTC")
        .config("spark.executor.extraJavaOptions", "-Duser.timezone=UTC")
        .config("spark.pyspark.python", sys.executable)
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("WARN")
    return session


def _emit(value: dict) -> None:
    print(json.dumps(value, ensure_ascii=False, allow_nan=False, sort_keys=True), flush=True)


def main(argv: Sequence[str] | None = None) -> int:
    """Exit: 0=SUCCESS/PASS, 3=SUCCESS/FAIL, 1=error, 2=argument syntax error."""
    args = _parser().parse_args(argv)
    spark = None
    try:
        for name, value in (("dataset", args.dataset), ("run_id", args.run_id), ("attempt_id", args.attempt_id)):
            _validate_path_component(value, name)
        snapshot = verify_snapshot(args.input_dir, args.cdr_file, args.inventory_file)
        now = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
        metadata = RunMetadata(
            dataset=args.dataset, run_id=args.run_id, attempt_id=args.attempt_id,
            execution_status="SUCCESS", started_at_utc=now, completed_at_utc=now,
            duration_sec=0.0, spark_version=pyspark.__version__,
            scope_start_utc=args.scope_start_utc, scope_end_utc=args.scope_end_utc,
            raw_snapshot_id=f"manifest-sha256:{snapshot.manifest_sha256}",
            raw_snapshot_sha256=snapshot.cdr_sha256, inventory_sha256=snapshot.inventory_sha256,
        )
        _validate_metadata(metadata)
        spark = _create_spark(args.master, args.shuffle_partitions)
        result = run_batch(
            spark=spark, metadata=metadata,
            inventory_path=str(snapshot.inventory_path), cdr_path=str(snapshot.cdr_path),
            inventory_quarantine_root=args.inventory_quarantine_root,
            cdr_quarantine_root=args.cdr_quarantine_root, report_root=args.report_root,
        )
        report = result.quality.report
        summary = {
            "execution_status": report["run"]["execution_status"],
            "quality_verdict": report["quality_verdict"],
            "report_path": result.quality.report_path,
            "cdr": report["cdr"], "inventory": report["inventory"],
            "quarantine_path": result.quarantine.storage.output_path,
            "quarantine_reused": result.quarantine.reused_existing,
            "manifest_sha256": snapshot.manifest_sha256,
        }
        if args.silver_root and report["quality_verdict"] == "PASS":
            from batch.silver import publish_silver

            try:
                published = publish_silver(result, metadata, args.silver_root)
            except Exception as exc:
                _emit({
                    **summary, "execution_status": "FAILED",
                    "failed_stage": "SILVER_PUBLICATION", "message": str(exc),
                })
                return 1
            summary["silver"] = published
        _emit(summary)
        return 0 if report["quality_verdict"] == "PASS" else 3
    except BatchInputError as exc:
        _emit({
            "execution_status": "FAILED", "quality_verdict": "FAIL",
            "failed_stage": exc.failure.stage, "failure_code": exc.failure.code,
            "message": exc.failure.message, "report_path": exc.report_path,
            "report_error": str(exc.report_error) if exc.report_error is not None else None,
        })
        return 1
    except Exception as exc:
        # Includes snapshot/configuration/run-reservation/startup failures;
        # no execution report is promised before the runner's failure boundary.
        _emit({"status": "ERROR", "error_type": type(exc).__name__, "message": str(exc)})
        return 1
    finally:
        if spark is not None:
            try:
                spark.stop()
            except Exception as exc:
                print(f"Spark cleanup warning: {exc}", file=sys.stderr)


if __name__ == "__main__":
    raise SystemExit(main())
