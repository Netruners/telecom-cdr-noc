"""Publish verified event-level Silver snapshots on local disk or HDFS."""

import json
from functools import reduce
from operator import or_
from pyspark.sql import functions as F
from pathlib import Path
from uuid import uuid4

from batch.events import BATCH_EVENT_DTYPES, build_batch_events, validate_batch_events

from batch.quarantine_storage import _validate_path_component


def _verify_parquet(spark, path, expected_schema, expected_rows):
    frame = spark.read.parquet(path)
    if frame.dtypes != expected_schema:
        raise ValueError(f"Unexpected Silver schema at {path}")
    validate_batch_events(frame, expected_rows)


def publish_silver(result, metadata, root):
    if result.quality.report["quality_verdict"] != "PASS":
        raise ValueError("Silver publication requires a PASS quality verdict")
    for name in ("dataset", "run_id"):
        _validate_path_component(getattr(metadata, name), name)

    classified = result.quarantine.classification
    accepted = classified.deduplication.accepted
    spark = accepted.sparkSession
    if spark.conf.get("spark.sql.session.timeZone") != "UTC":
        raise ValueError("Silver publication requires a UTC Spark session")
    expected_rows = classified.counts.accepted_rows
    events = build_batch_events(accepted, classified.inputs.trusted_inventory,
                                expected_rows=expected_rows)
    expected_schema = BATCH_EVENT_DTYPES
    manifest = {
        "schema_version": 2,
        "batch_contract_version": "1.7",
        "dataset": metadata.dataset,
        "run_id": metadata.run_id,
        "raw_snapshot_id": metadata.raw_snapshot_id,
        "raw_snapshot_sha256": metadata.raw_snapshot_sha256,
        "inventory_sha256": metadata.inventory_sha256,
        "scope_start_utc": metadata.scope_start_utc,
        "scope_end_utc": metadata.scope_end_utc,
        "accepted_unique_rows": expected_rows,
    }
    if "://" not in root and not root.startswith("file:"):
        root = Path(root).expanduser().resolve().as_uri()

    context = spark.sparkContext
    jvm = context._jvm
    hadoop = jvm.org.apache.hadoop.fs
    configuration = context._jsc.hadoopConfiguration()
    root_path = hadoop.Path(root)
    uri = root_path.toUri()
    if uri.getScheme() not in ("file", "hdfs"):
        raise ValueError("Silver root must be a local path or an hdfs:// URI")
    if not root_path.isAbsolute() or (uri.getScheme() == "hdfs" and not uri.getAuthority()):
        raise ValueError("Silver root must have an absolute path and HDFS requires an authority")
    fs = root_path.getFileSystem(configuration)
    dataset = hadoop.Path(root_path, f"dataset={metadata.dataset}")
    target = hadoop.Path(dataset, f"run_id={metadata.run_id}")
    parquet = hadoop.Path(target, "events").toString()
    manifest_name = "_silver_manifest.json"
    manifest_path = hadoop.Path(target, manifest_name)
    reused = fs.exists(target)

    if reused:
        stream = fs.open(manifest_path)
        try:
            reader = jvm.java.util.Scanner(stream, "UTF-8").useDelimiter(r"\A")
            try:
                previous = json.loads(reader.next())
            finally:
                reader.close()
        finally:
            stream.close()
        if previous != manifest:
            raise ValueError("Existing Silver snapshot does not match this run")
        _verify_parquet(spark, parquet, expected_schema, expected_rows)
        existing = spark.read.parquet(parquet)
        # Both frames have already passed unique-key and non-null validation.
        # A full outer join detects missing/extra IDs and any changed field.
        paired = events.alias("expected").join(
            existing.alias("actual"),
            F.col("expected.event_id") == F.col("actual.event_id"), "full_outer")
        different = reduce(or_, [
            ~F.col(f"expected.{name}").eqNullSafe(F.col(f"actual.{name}"))
            for name, _ in expected_schema
        ])
        if paired.filter(different).count():
            raise ValueError("Existing Silver content does not match this run")
    else:
        stage = hadoop.Path(dataset, f".silver-stage-{uuid4().hex}")
        staged_events = hadoop.Path(stage, "events").toString()
        try:
            events.write.mode("errorifexists").parquet(staged_events)
            _verify_parquet(spark, staged_events, expected_schema, expected_rows)
            stream = fs.create(hadoop.Path(stage, manifest_name), False)
            try:
                stream.writeBytes(json.dumps(manifest, sort_keys=True) + "\n")
            finally:
                stream.close()
            # Rename without overwrite, including when another writer wins the race.
            filesystem = hadoop.FileContext.getFileContext(uri, configuration)
            options = context._gateway.new_array(hadoop.Options.Rename, 1)
            options[0] = hadoop.Options.Rename.NONE
            filesystem.rename(stage, target, options)
        finally:
            if fs.exists(stage):
                fs.delete(stage, True)

    return {
        "events_path": parquet,
        "manifest_path": manifest_path.toString(),
        "accepted_unique_rows": expected_rows,
        "reused_existing": reused,
    }
