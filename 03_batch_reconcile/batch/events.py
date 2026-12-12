"""Contract 1.7 event handoff. No database access or KPI aggregation."""
from functools import reduce
from operator import or_

from pyspark.sql import DataFrame, functions as F

from batch.validation import _parse_scope_boundary

BATCH_EVENT_DTYPES = [
    ("event_id", "string"), ("subscriber_id", "string"),
    ("cell_id", "string"), ("region_id", "string"),
    ("start_ts", "timestamp"), ("end_ts", "timestamp"),
    ("window_start", "timestamp"), ("outcome", "string"),
    ("schema_version", "int"),
]
BATCH_EVENT_COLUMNS = [name for name, _ in BATCH_EVENT_DTYPES]


def validate_batch_events(events: DataFrame, expected_rows: int) -> None:
    """Check physical values, exact column order/types and unique event IDs.

    Spark expressions and Parquet readers may mark fields nullable in metadata;
    non-null is enforced on every row, not asserted by relabeling the schema.
    """
    if events.sparkSession.conf.get("spark.sql.session.timeZone") != "UTC":
        raise ValueError("Batch events require a UTC Spark session")
    if events.dtypes != BATCH_EVENT_DTYPES:
        raise ValueError(f"Unexpected Batch event schema: {events.dtypes}")
    nulls = reduce(or_, [F.col(c).isNull() for c in BATCH_EVENT_COLUMNS])
    empty_ids = reduce(or_, [F.trim(F.col(c)) == "" for c in
                            ("event_id", "subscriber_id", "cell_id", "region_id")])
    invalid = (nulls | empty_ids | (F.col("start_ts") > F.col("end_ts"))
               | ~F.col("outcome").isin("COMPLETED", "DROPPED", "FAILED")
               | (F.col("schema_version") != 1)
               | (F.col("window_start") != F.date_trunc("minute", "end_ts"))
               | (F.expr("unix_micros(start_ts) % 1000") != 0)
               | (F.expr("unix_micros(end_ts) % 1000") != 0))
    stats = events.agg(F.count("*").alias("rows"),
                       F.countDistinct("event_id").alias("events"),
                       F.count(F.when(invalid, 1)).alias("invalid")).first()
    if stats.rows != expected_rows or stats.events != expected_rows or stats.invalid:
        raise ValueError(f"Batch event verification failed: {stats.asDict()}")


def build_batch_events(accepted: DataFrame, trusted_inventory: DataFrame,
                       *, expected_rows: int) -> DataFrame:
    """Enrich the full deduplicated snapshot and verify the nine-column handoff.

    Inputs are outputs of the Batch inventory gate and deduplication. A left
    join retains unmatched events so the non-null check fails instead of losing
    them silently. Duplicate inventory keys fail row/uniqueness verification.
    """
    events = (accepted.select(
        F.col("_parsed.event_id").alias("event_id"),
        F.col("_parsed.subscriber_id").alias("subscriber_id"),
        F.col("_parsed.cell_id").alias("cell_id"),
        F.col("start_ts_utc").alias("start_ts"),
        F.col("end_ts_utc").alias("end_ts"),
        F.col("_parsed.outcome").alias("outcome"),
        F.col("_parsed.schema_version").alias("schema_version"),
    ).join(trusted_inventory.select("cell_id", "region_id"), "cell_id", "left")
      .withColumn("window_start", F.date_trunc("minute", "end_ts"))
      .select(*BATCH_EVENT_COLUMNS))
    validate_batch_events(events, expected_rows)
    return events


def select_batch_windows(events: DataFrame, *, start_utc: str, end_utc: str) -> DataFrame:
    """Select half-open target minute windows AFTER full-snapshot deduplication.

    This does not reclassify outside-window records as rejected and does not
    alter full-snapshot quality counts. The CLI publishes the full dataset.
    """
    if events.sparkSession.conf.get("spark.sql.session.timeZone") != "UTC":
        raise ValueError("Batch events require a UTC Spark session")
    start = _parse_scope_boundary(start_utc, "start_utc")
    end = _parse_scope_boundary(end_utc, "end_utc")
    if start >= end or any(t.second or t.microsecond for t in (start, end)):
        raise ValueError("Target windows require increasing minute-aligned UTC bounds")
    return events.filter((F.col("window_start") >= F.lit(start))
                         & (F.col("window_start") < F.lit(end)))
