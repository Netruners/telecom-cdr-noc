"""Write verified Batch events to the ClickHouse staging table."""

from pyspark.sql import DataFrame

from batch.events import validate_batch_events


ALLOWED_DATABASES = {
    "telecom_dev",
    "telecom_standard",
    "telecom_fixture",
}

STAGE_TABLE = "cdr_clean_batch_stage"
JDBC_DRIVER = "com.clickhouse.jdbc.ClickHouseDriver"


def write_batch_events(
    events: DataFrame,
    *,
    jdbc_url: str,
    database: str,
    user: str,
    password: str,
    expected_rows: int,
    batch_size: int = 10000,
    write_partitions: int = 2,
) -> dict:

    if database not in ALLOWED_DATABASES:
        raise ValueError("Unsupported ClickHouse database")

    if user != "batch_writer":
        raise ValueError("Batch sink requires batch_writer")

    if not password:
        raise ValueError("ClickHouse password is required")

    if min(expected_rows, batch_size, write_partitions) < 1:
        raise ValueError("Expected positive row and writer settings")

    validate_batch_events(events, expected_rows)

    table = f"{database}.{STAGE_TABLE}"

    options = {
        "url": jdbc_url,
        "driver": JDBC_DRIVER,
        "user": user,
        "password": password,
    }

    spark = events.sparkSession

    def stage_stats():
        row = (
            spark.read
            .format("jdbc")
            .options(**options)
            .option(
                "query",
                f"""
                SELECT
                    toInt64(count()) AS row_count,
                    toInt64(uniqExact(event_id)) AS unique_count
                FROM {table}
                """,
            )
            .load()
            .first()
        )

        return int(row["row_count"]), int(row["unique_count"])

    before_rows, _ = stage_stats()

    if before_rows != 0:
        raise RuntimeError("ClickHouse staging table is not empty")

    (
        events.coalesce(write_partitions)
        .write
        .format("jdbc")
        .options(**options)
        .option("dbtable", table)
        .option("batchsize", str(batch_size))
        .option("isolationLevel", "NONE")
        .mode("append")
        .save()
    )

    actual_rows, unique_rows = stage_stats()

    if actual_rows != expected_rows or unique_rows != expected_rows:
        raise RuntimeError(
            "ClickHouse staging verification failed: "
            f"expected={expected_rows}, "
            f"actual={actual_rows}, "
            f"unique={unique_rows}"
        )

    return {
        "status": "SUCCESS",
        "table": table,
        "expected_rows": expected_rows,
        "inserted_rows": actual_rows,
        "unique_event_ids": unique_rows,
    }
