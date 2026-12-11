"""Storage integration for the Contract 1.7 Batch pipeline."""

import os
import re

from dataclasses import dataclass, field
from pathlib import Path
from urllib.parse import urlsplit

from batch.cli import verify_snapshot
from batch.validation import _parse_scope_boundary

from datetime import datetime, timezone
from time import monotonic
from uuid import uuid4

import pyspark
from pyspark.sql import SparkSession

from batch.orchestrator import run_batch
from batch.quality_report import RunMetadata
from batch.silver import publish_silver
from batch.clickhouse_sink import write_batch_events

import argparse
import json
import sys
import tempfile


DATASET_MAP = {
    "dev": "cdr_dev",
    "standard": "cdr_standard",
    "fixture": "cdr_dev_fixture",
}


@dataclass(frozen=True)
class StorageConfig:
    dataset: str
    batch_dataset: str
    database: str
    run_id: str

    raw_path: Path
    inventory_path: Path
    summary_path: Path

    raw_sha256: str
    inventory_sha256: str

    scope_start: str
    scope_end: str

    jdbc_url: str
    user: str
    password: str = field(repr=False)


def load_storage_config(env=None) -> StorageConfig:

    env = os.environ if env is None else env

    def required(name):
        value = env.get(name)

        if not value or not value.strip():
            raise ValueError(f"Missing environment variable: {name}")

        return value

    dataset = required("CDR_DATASET")
    database = required("CDR_DB")
    run_id = required("CDR_RUN_ID")

    if dataset not in DATASET_MAP:
        raise ValueError("Unsupported Storage dataset")

    if database != f"telecom_{dataset}":
        raise ValueError("Dataset and database mismatch")

    if not re.fullmatch(
        r"[A-Za-z0-9][A-Za-z0-9_.-]{0,100}", run_id
    ):
        raise ValueError("Invalid run ID")

    raw_path = Path(
        required("CDR_RAW_PATH")
    ).resolve(strict=True)

    inventory_path = Path(
        required("CDR_INVENTORY_PATH")
    ).resolve(strict=True)

    if raw_path.parent != inventory_path.parent:
        raise ValueError("Input files must share a snapshot directory")

    raw_sha256 = required("CDR_RAW_SHA256")
    inventory_sha256 = required("CDR_INVENTORY_SHA256")

    snapshot = verify_snapshot(
        raw_path.parent,
        raw_path.name,
        inventory_path.name,
    )

    if snapshot.cdr_sha256 != raw_sha256:
        raise ValueError("Raw snapshot checksum mismatch")

    if snapshot.inventory_sha256 != inventory_sha256:
        raise ValueError("Inventory checksum mismatch")

    scope_start = required("CDR_SCOPE_START")
    scope_end = required("CDR_SCOPE_END")

    start = _parse_scope_boundary(scope_start, "scope_start")
    end = _parse_scope_boundary(scope_end, "scope_end")

    if start >= end:
        raise ValueError("Invalid processing scope")

    if any(t.second or t.microsecond for t in (start, end)):
        raise ValueError("Scope must be minute-aligned")

    summary_path = Path(
        required("CDR_SUMMARY")
    ).resolve()

    if summary_path.exists():
        raise ValueError("Summary already exists")

    endpoint = urlsplit(required("CH_HTTP_URL"))

    if (
        endpoint.scheme != "http"
        or not endpoint.hostname
        or endpoint.username
        or endpoint.password
        or endpoint.path not in ("", "/")
        or endpoint.query
        or endpoint.fragment
    ):
        raise ValueError("Invalid ClickHouse HTTP endpoint")

    user = required("CH_USER")

    if user != "batch_writer":
        raise ValueError("Storage integration requires batch_writer")

    return StorageConfig(
        dataset=dataset,
        batch_dataset=DATASET_MAP[dataset],
        database=database,
        run_id=run_id,
        raw_path=raw_path,
        inventory_path=inventory_path,
        summary_path=summary_path,
        raw_sha256=raw_sha256,
        inventory_sha256=inventory_sha256,
        scope_start=scope_start,
        scope_end=scope_end,
        jdbc_url=f"jdbc:clickhouse://{endpoint.netloc}/{database}",
        user=user,
        password=required("CH_PASSWORD"),
    )



def execute_storage_batch(
    config: StorageConfig,
    spark: SparkSession,
    *,
    work_root: Path,
    silver_root: str,
    batch_size: int = 10000,
    write_partitions: int = 2,
) -> dict:
    """Execute Batch processing and deliver verified events."""

    started_clock = monotonic()
    work_root = work_root.resolve()

    snapshot = verify_snapshot(
        config.raw_path.parent,
        config.raw_path.name,
        config.inventory_path.name,
    )

    if (
        snapshot.cdr_sha256 != config.raw_sha256
        or snapshot.inventory_sha256 != config.inventory_sha256
    ):
        raise ValueError("Input snapshot changed before execution")

    now = datetime.now(timezone.utc).isoformat().replace(
        "+00:00", "Z"
    )

    metadata = RunMetadata(
        dataset=config.batch_dataset,
        run_id=config.run_id,
        attempt_id=f"attempt-{uuid4().hex}",
        execution_status="SUCCESS",
        started_at_utc=now,
        completed_at_utc=now,
        duration_sec=0.0,
        spark_version=pyspark.__version__,
        scope_start_utc=config.scope_start,
        scope_end_utc=config.scope_end,
        raw_snapshot_id=(
            f"manifest-sha256:{snapshot.manifest_sha256}"
        ),
        raw_snapshot_sha256=snapshot.cdr_sha256,
        inventory_sha256=snapshot.inventory_sha256,
    )

    # 1. Execute the existing Batch pipeline
    result = run_batch(
        spark=spark,
        metadata=metadata,
        inventory_path=str(snapshot.inventory_path),
        cdr_path=str(snapshot.cdr_path),
        inventory_quarantine_root=str(
            work_root / "data/quarantine/inventory"
        ),
        cdr_quarantine_root=str(
            work_root / "data/quarantine/cdr"
        ),
        report_root=work_root / "reports/batch",
    )

    report = result.quality.report

    # 2. Enforce the quality gate
    if report["run"]["execution_status"] != "SUCCESS":
        raise RuntimeError("Batch execution failed")

    if report["quality_verdict"] != "PASS":
        raise RuntimeError("Batch quality gate failed")

    metrics = report["pipeline_metrics"]

    count_fields = (
        "input_rows",
        "valid_rows",
        "duplicate_rows",
        "rejected_rows",
    )

    for name in count_fields:
        value = metrics[name]

        if type(value) is not int or value < 0:
            raise ValueError(f"Invalid quality count: {name}")

    if metrics["input_rows"] != (
        metrics["valid_rows"]
        + metrics["duplicate_rows"]
        + metrics["rejected_rows"]
    ):
        raise RuntimeError("Quality accounting mismatch")

    expected_rows = metrics["valid_rows"]

    if expected_rows == 0:
        raise RuntimeError("No valid events to publish")

    # 3. Publish verified Silver Parquet
    silver = publish_silver(
        result,
        metadata,
        silver_root,
    )

    if silver["accepted_unique_rows"] != expected_rows:
        raise RuntimeError("Silver row count mismatch")

    # 4. Read the published Silver snapshot
    events = spark.read.parquet(
        silver["events_path"]
    ).cache()

    try:
        # 5. Deliver the same Silver events to ClickHouse
        delivery = write_batch_events(
            events,
            jdbc_url=config.jdbc_url,
            database=config.database,
            user=config.user,
            password=config.password,
            expected_rows=expected_rows,
            batch_size=batch_size,
            write_partitions=write_partitions,
        )
    finally:
        events.unpersist()

    if (
        delivery["status"] != "SUCCESS"
        or delivery["inserted_rows"] != expected_rows
        or delivery["unique_event_ids"] != expected_rows
    ):
        raise RuntimeError("ClickHouse delivery failed")

    # 6. Return the verified execution result
    return {
        "dataset": config.dataset,
        "run_id": config.run_id,
        "attempt_id": metadata.attempt_id,
        "raw_sha256": config.raw_sha256,
        "inventory_sha256": config.inventory_sha256,
        "scope_start": config.scope_start,
        "scope_end": config.scope_end,
        **{name: metrics[name] for name in count_fields},
        "duration_sec": monotonic() - started_clock,
        "status": "SUCCESS",
        "quality_status": "PASS",
        "kafka_lag": None,
        "mock": False,
        "report_path": str(result.quality.report_path),
        "silver": silver,
        "clickhouse": delivery,
    }


def publish_summary(path: Path, result: dict) -> None:
    """Atomically publish a successful, non-mock summary."""

    if (
        result.get("status") != "SUCCESS"
        or result.get("quality_status") != "PASS"
        or result.get("mock") is not False
    ):
        raise ValueError("Cannot publish an unsuccessful or mock run")

    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)

    if path.exists():
        raise FileExistsError("Summary already exists")

    temporary_path = None

    try:
        with tempfile.NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            dir=path.parent,
            prefix=".summary-",
            suffix=".tmp",
            delete=False,
        ) as stream:

            temporary_path = Path(stream.name)

            json.dump(
                result,
                stream,
                indent=2,
                ensure_ascii=False,
                allow_nan=False,
            )

            stream.write("\n")
            stream.flush()
            os.fsync(stream.fileno())

        os.link(temporary_path, path)

    finally:
        if temporary_path is not None:
            temporary_path.unlink(missing_ok=True)



def create_integration_spark(
    jar_path: Path,
    master: str,
    shuffle_partitions: int,
) -> SparkSession:

    jar_path = jar_path.resolve(strict=True)

    if not jar_path.is_file():
        raise ValueError("JDBC JAR is not a regular file")

    spark = (
        SparkSession.builder
        .appName("CDR-Batch-Storage-Integration")
        .master(master)
        .config("spark.jars", str(jar_path))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.driver.extraJavaOptions", "-Duser.timezone=UTC")
        .config("spark.executor.extraJavaOptions", "-Duser.timezone=UTC")
        .config("spark.pyspark.python", sys.executable)
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.speculation", "false")
        .config("spark.task.maxFailures", "1")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    return spark


def main(argv=None) -> int:

    project_root = Path(__file__).resolve().parents[1]

    parser = argparse.ArgumentParser(
        description="Execute Batch with ClickHouse Storage integration"
    )

    parser.add_argument(
        "--work-root",
        type=Path,
        default=project_root,
    )

    parser.add_argument("--silver-root")

    parser.add_argument(
        "--jdbc-jar",
        type=Path,
        default=project_root / "jars/clickhouse-jdbc-all-0.9.5.jar",
    )

    parser.add_argument("--master", default="local[2]")
    parser.add_argument("--shuffle-partitions", type=int, default=4)
    parser.add_argument("--batch-size", type=int, default=10000)
    parser.add_argument("--write-partitions", type=int, default=2)

    args = parser.parse_args(argv)

    if min(
        args.shuffle_partitions,
        args.batch_size,
        args.write_partitions,
    ) < 1:
        parser.error("Partition and batch settings must be positive")

    config = None
    started_clock = monotonic()

    try:
        config = load_storage_config()

        work_root = args.work_root.resolve()

        silver_root = (
            args.silver_root
            or str(work_root / "data/silver")
        )

        spark = create_integration_spark(
            args.jdbc_jar,
            args.master,
            args.shuffle_partitions,
        )

        try:
            result = execute_storage_batch(
                config,
                spark,
                work_root=work_root,
                silver_root=silver_root,
                batch_size=args.batch_size,
                write_partitions=args.write_partitions,
            )
        finally:
            spark.stop()

        result["duration_sec"] = monotonic() - started_clock

        publish_summary(config.summary_path, result)

        print("BATCH STORAGE INTEGRATION: SUCCESS")
        print("Summary:", config.summary_path)

        return 0

    except Exception as exc:

        message = str(exc)

        if config is not None:
            message = message.replace(config.password, "***")

        print(
            f"BATCH INTEGRATION FAILED: "
            f"{type(exc).__name__}: {message}",
            file=sys.stderr,
        )

        return 1


if __name__ == "__main__":
    raise SystemExit(main())