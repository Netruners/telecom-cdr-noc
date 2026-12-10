"""Verify a daily Spark SQL aggregation of HDFS Silver against an independent Raw oracle."""
import gzip
import json
from collections import defaultdict
from datetime import datetime
from pathlib import Path
import sys

from batch.cli import _create_spark, verify_snapshot
from batch.events import validate_batch_events


def verify_daily_analysis(actual, source, lab, events_path):
    spark = actual.sparkSession
    actual.createOrReplaceTempView("silver_events")
    query = """SELECT CAST(to_date(end_ts) AS STRING) AS day_utc,
   COUNT(*) AS call_count,
   SUM(unix_micros(end_ts) - unix_micros(start_ts)) AS total_duration_us
FROM silver_events
GROUP BY to_date(end_ts)
ORDER BY day_utc"""
    (lab / "daily-aggregation.sql").write_text(query + ";\n")
    sql_rows = [row.asDict() for row in spark.sql(query).collect()]
    daily = defaultdict(lambda: {"call_count": 0, "total_duration_us": 0})
    seen = set()
    with gzip.open(source.cdr_path, "rt", encoding="utf-8") as stream:
        for line in stream:
            event = json.loads(line)
            assert event["event_id"] not in seen, "Dev oracle requires unique IDs"
            seen.add(event["event_id"])
            start = datetime.fromisoformat(event["start_ts"].replace("Z", "+00:00"))
            end = datetime.fromisoformat(event["end_ts"].replace("Z", "+00:00"))
            delta = end - start
            group = daily[end.date().isoformat()]
            group["call_count"] += 1
            group["total_duration_us"] += ((delta.days * 86400 + delta.seconds) * 1_000_000 + delta.microseconds)
    expected_daily = [dict(day_utc=day, **daily[day]) for day in sorted(daily)]
    assert sql_rows == expected_daily, (sql_rows, expected_daily)
    assert sum(row["call_count"] for row in sql_rows) == 10_000
    assert verify_snapshot(Path("data/raw/dev"), "cdr.jsonl.gz", "cell_inventory.csv") == source
    analysis = {
        "status": "PASS", "source": events_path,
        "query_file": "daily-aggregation.sql", "timezone": "UTC",
        "grouping": "UTC date of end_ts; all outcomes",
        "duration_definition": "end_ts minus start_ts, exact integer microseconds",
        "oracle": "Independent Python datetime aggregation of unique Dev Raw events",
        "rows": sql_rows, "expected_rows": expected_daily,
        "matches_independent_raw_aggregation": True,
    }
    (lab / "spark-sql-analysis.json").write_text(json.dumps(analysis, indent=2) + "\n")


def main(lab):
    summary = json.loads((lab / "attempt-001.json").read_text())
    path = summary["silver"]["events_path"]
    if not path.startswith("hdfs://"):
        raise ValueError("This acceptance requires HDFS Silver")
    source = verify_snapshot(Path("data/raw/dev"), "cdr.jsonl.gz", "cell_inventory.csv")
    spark = _create_spark("local[2]", 4)
    try:
        actual = spark.read.parquet(path)
        validate_batch_events(actual, 10_000)
        verify_daily_analysis(actual, source, lab, path)
        print((lab / "spark-sql-analysis.json").read_text())
    finally:
        spark.stop()


if __name__ == "__main__":
    main(Path(sys.argv[1]))