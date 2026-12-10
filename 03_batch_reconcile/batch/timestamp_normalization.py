
from pyspark.sql import DataFrame
from pyspark.sql import functions as F


UTC_TIMESTAMP_PATTERN = (
    r"^\d{4}-\d{2}-\d{2}"
    r"T\d{2}:\d{2}:\d{2}"
    r"(?:\.\d{1,3})?"
    r"(?:Z|\+00:00)$"
)

TIMESTAMP_FORMAT = "yyyy-MM-dd'T'HH:mm:ss[.SSS]XXX"


def _parse_utc_timestamp(column_name: str):
    raw_value = F.col(column_name)

    is_valid_utc_format = raw_value.rlike(
        UTC_TIMESTAMP_PATTERN
    )

    parsed_value = F.try_to_timestamp(
        raw_value,
        F.lit(TIMESTAMP_FORMAT),
    )

    return F.when(
        is_valid_utc_format,
        parsed_value,
    ).otherwise(
        F.lit(None).cast("timestamp")
    )


def normalize_cdr_timestamps(df: DataFrame) -> DataFrame:
    """
    Add normalized UTC timestamp columns to a raw CDR DataFrame.

    Original timestamp strings remain unchanged.

    Invalid or unsupported timestamp formats produce NULL
    normalized values. No records are filtered or rejected here.
    """

    if "_parsed" not in df.columns:
        raise ValueError(
            "Input DataFrame must contain '_parsed' column"
        )

    parsed_fields = df.schema["_parsed"].dataType.fieldNames()

    required_fields = {"start_ts", "end_ts"}
    missing_fields = required_fields - set(parsed_fields)

    if missing_fields:
        raise ValueError(
            f"Missing timestamp fields: {sorted(missing_fields)}"
        )

    session_timezone = df.sparkSession.conf.get(
        "spark.sql.session.timeZone"
    )

    if session_timezone.upper() != "UTC":
        raise ValueError(
            "Spark session timezone must be UTC. "
            f"Current timezone: {session_timezone}"
        )

    return (
        df
        .withColumn(
            "start_ts_utc",
            _parse_utc_timestamp("_parsed.start_ts"),
        )
        .withColumn(
            "end_ts_utc",
            _parse_utc_timestamp("_parsed.end_ts"),
        )
    )
