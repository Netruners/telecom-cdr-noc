"""Independently compare the Dev HDFS snapshot with Raw CDR and Inventory."""

import json
from collections import Counter
from pathlib import Path
import sys

from pyspark.sql import functions as F

from batch.cli import _create_spark, verify_snapshot
from batch.events import BATCH_EVENT_DTYPES, validate_batch_events
from scripts.analyze_silver_hdfs import verify_daily_analysis


def main(lab: Path) -> None:
    summary = json.loads((lab / "attempt-001.json").read_text())
    source = verify_snapshot(Path("data/raw/dev"), "cdr.jsonl.gz", "cell_inventory.csv")
    report = json.loads(Path(summary["report_path"]).read_text())
    assert report["run"]["raw_snapshot"]["sha256"] == source.cdr_sha256
    assert report["run"]["inventory_snapshot"]["sha256"] == source.inventory_sha256
    spark = _create_spark("local[2]", 4)
    try:
        actual = spark.read.parquet(summary["silver"]["events_path"])
        assert actual.dtypes == BATCH_EVENT_DTYPES, actual.dtypes
        validate_batch_events(actual, 10_000)
        inventory = (
            spark.read.option("header", True).csv(str(source.inventory_path))
            .select("cell_id", "region_id")
        )
        expected = (
            spark.read.schema("event_id STRING, subscriber_id STRING, cell_id STRING, start_ts STRING, end_ts STRING, outcome STRING, schema_version INT")
            .json(str(source.cdr_path))
            .withColumn("start_ts", F.to_timestamp("start_ts"))
            .withColumn("end_ts", F.to_timestamp("end_ts"))
            .withColumn("window_start", F.date_trunc("minute", "end_ts"))
            .join(inventory, "cell_id")
            .select(*actual.columns)
        )
        stats = actual.agg(
            F.count("*").alias("rows"),
            F.countDistinct("event_id").alias("unique_events"),
            F.date_format(F.min("end_ts"), "yyyy-MM-dd'T'HH:mm:ss.SSSSSS'Z'").alias("min_end_ts"),
            F.date_format(F.max("end_ts"), "yyyy-MM-dd'T'HH:mm:ss.SSSSSS'Z'").alias("max_end_ts"),
        ).first().asDict()
        assert stats["rows"] == stats["unique_events"] == report["cdr"]["accepted_unique_rows"] == 10_000
        # Dev is bounded to 10,000 rows; compare exact multisets independently in Python.
        assert Counter(map(tuple, actual.collect())) == Counter(map(tuple, expected.collect())), "Silver differs from Raw/Inventory"
        manifest = json.loads((lab / "silver-manifest.json").read_text())
        assert manifest["schema_version"] == 2
        assert manifest["batch_contract_version"] == "1.7"
        assert manifest["accepted_unique_rows"] == 10_000
        assert (lab / "silver-before-retry.checksums").read_bytes() == (lab / "silver-after-retry.checksums").read_bytes()
        verify_daily_analysis(actual, source, lab, summary["silver"]["events_path"])

        evidence = {
            "status": "PASS",
            "spark_version": spark.version,
            "timezone": spark.conf.get("spark.sql.session.timeZone"), "adaptive_enabled": spark.conf.get("spark.sql.adaptive.enabled"),
            "run_id": report["run"]["run_id"],
            "hdfs_events_path": summary["silver"]["events_path"],
            "schema": actual.dtypes,
            "stats": stats,
            "matches_raw_and_inventory": True, "silver_schema_version": 2, "batch_contract_version": "1.7", "retry_checksums_unchanged": True, "spark_sql_analysis": "spark-sql-analysis.json",
            "snapshot_manifest_sha256": source.manifest_sha256,
        }
        (lab / "spark-readback.json").write_text(json.dumps(evidence, indent=2) + "\n")
        print(json.dumps(evidence, indent=2))
    finally:
        spark.stop()


if __name__ == "__main__":
    main(Path(sys.argv[1]))
