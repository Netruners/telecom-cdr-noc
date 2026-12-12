import json
from datetime import datetime, timedelta, timezone
from functools import reduce
from operator import or_

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, StringType, StructType


STRING_FIELDS = (
    "event_id",
    "subscriber_id",
    "cell_id",
    "start_ts",
    "end_ts",
    "outcome",
)

ALLOWED_OUTCOMES = (
    "COMPLETED",
    "DROPPED",
    "FAILED",
)

SUPPORTED_SCHEMA_VERSION = 1


def _invalid_json_field_types(raw_json):
    """
    Return required fields whose JSON types violate the contract.
    """

    try:
        payload = json.loads(raw_json)
    except (TypeError, json.JSONDecodeError):
        return []

    if not isinstance(payload, dict):
        return []

    invalid_fields = []

    for field in STRING_FIELDS:
        if field in payload and payload[field] is not None:
            if type(payload[field]) is not str:
                invalid_fields.append(field)

    if "schema_version" in payload:
        value = payload["schema_version"]

        if value is not None and type(value) is not int:
            invalid_fields.append("schema_version")

    return invalid_fields


def _parse_scope_boundary(value: str, name: str) -> datetime:
    if not isinstance(value, str):
        raise TypeError(f"{name} must be an ISO-8601 string")

    try:
        parsed = datetime.fromisoformat(
            value.replace("Z", "+00:00")
        )
    except ValueError as exc:
        raise ValueError(f"Invalid {name}: {value}") from exc

    if parsed.tzinfo is None or parsed.utcoffset() != timedelta(0):
        raise ValueError(f"{name} must explicitly use UTC")

    return parsed.astimezone(timezone.utc)


def validate_cdr_records(
    df: DataFrame,
    *,
    scope_start_utc: str,
    scope_end_utc: str,
) -> DataFrame:
    """
    Validate CDR records without filtering or modifying raw payloads.

    Adds:
        validation_errors: array<string>
        is_valid: boolean

    All input records are preserved. scope_* bounds describe the complete
    dataset validity domain, not a target-window filter. Select target windows
    only after snapshot-wide deduplication (batch.events.select_batch_windows).
    """

    required_columns = {
        "_raw_json",
        "_json_corrupt_record",
        "_corrupt_record",
        "_parsed",
        "start_ts_utc",
        "end_ts_utc",
    }

    missing_columns = required_columns - set(df.columns)

    if missing_columns:
        raise ValueError(
            f"Missing input columns: {sorted(missing_columns)}"
        )

    parsed_schema = df.schema["_parsed"].dataType

    if not isinstance(parsed_schema, StructType):
        raise TypeError("_parsed must be a StructType")

    parsed_fields = set(parsed_schema.fieldNames())

    required_fields = set(STRING_FIELDS) | {"schema_version"}

    missing_fields = required_fields - parsed_fields

    if missing_fields:
        raise ValueError(
            f"Missing parsed fields: {sorted(missing_fields)}"
        )

    session_timezone = df.sparkSession.conf.get(
        "spark.sql.session.timeZone"
    )

    if session_timezone.upper() != "UTC":
        raise ValueError("Spark session timezone must be UTC")

    scope_start = _parse_scope_boundary(
        scope_start_utc,
        "scope_start_utc",
    )

    scope_end = _parse_scope_boundary(
        scope_end_utc,
        "scope_end_utc",
    )

    if scope_start >= scope_end:
        raise ValueError("scope_start_utc must be before scope_end_utc")

    invalid_type_udf = F.udf(
        _invalid_json_field_types,
        ArrayType(StringType()),
    )

    work_df = df.withColumn(
        "_invalid_type_fields",
        invalid_type_udf(F.col("_raw_json")),
    )

    invalid_fields = F.col("_invalid_type_fields")

    is_malformed = F.col("_json_corrupt_record").isNotNull()

    has_invalid_type = (
        (F.size(invalid_fields) > 0)
        | F.col("_corrupt_record").isNotNull()
    )

    # Required field validation.
    missing_conditions = []

    for field in STRING_FIELDS:
        value = F.col(f"_parsed.{field}")

        missing_conditions.append(
            (
                value.isNull()
                | (F.trim(value) == "")
            )
            & ~F.array_contains(invalid_fields, field)
        )

    schema_version = F.col("_parsed.schema_version")

    missing_conditions.append(
        schema_version.isNull()
        & ~F.array_contains(invalid_fields, "schema_version")
    )

    has_missing_field = reduce(or_, missing_conditions)

    # Timestamp validation.
    bad_start_timestamp = (
        F.col("_parsed.start_ts").isNotNull()
        & (F.trim(F.col("_parsed.start_ts")) != "")
        & F.col("start_ts_utc").isNull()
        & ~F.array_contains(invalid_fields, "start_ts")
    )

    bad_end_timestamp = (
        F.col("_parsed.end_ts").isNotNull()
        & (F.trim(F.col("_parsed.end_ts")) != "")
        & F.col("end_ts_utc").isNull()
        & ~F.array_contains(invalid_fields, "end_ts")
    )

    has_bad_timestamp = (
        bad_start_timestamp | bad_end_timestamp
    )

    # Semantic validation.
    has_invalid_time_order = (
        F.col("start_ts_utc").isNotNull()
        & F.col("end_ts_utc").isNotNull()
        & (F.col("start_ts_utc") > F.col("end_ts_utc"))
    )

    has_invalid_outcome = (
        F.col("_parsed.outcome").isNotNull()
        & (F.trim(F.col("_parsed.outcome")) != "")
        & ~F.col("_parsed.outcome").isin(*ALLOWED_OUTCOMES)
        & ~F.array_contains(invalid_fields, "outcome")
    )

    has_unsupported_schema = (
        schema_version.isNotNull()
        & (schema_version != SUPPORTED_SCHEMA_VERSION)
        & ~F.array_contains(invalid_fields, "schema_version")
    )

    # Dataset scope validation uses end_ts only.
    scope_start_col = F.lit(scope_start).cast("timestamp")
    scope_end_col = F.lit(scope_end).cast("timestamp")

    has_out_of_range = (
        F.col("end_ts_utc").isNotNull()
        & (
            (F.col("end_ts_utc") < scope_start_col)
            | (F.col("end_ts_utc") >= scope_end_col)
        )
    )

    errors = [
        F.when(is_malformed, F.lit("MALFORMED_JSON")),

        F.when(
            ~is_malformed & has_missing_field,
            F.lit("MISSING_FIELD"),
        ),

        F.when(
            ~is_malformed & has_invalid_type,
            F.lit("INVALID_FIELD_TYPE"),
        ),

        F.when(
            ~is_malformed & has_bad_timestamp,
            F.lit("BAD_TIMESTAMP"),
        ),

        F.when(
            ~is_malformed & has_invalid_time_order,
            F.lit("INVALID_TIME_ORDER"),
        ),

        F.when(
            ~is_malformed & has_invalid_outcome,
            F.lit("INVALID_OUTCOME"),
        ),

        F.when(
            ~is_malformed & has_unsupported_schema,
            F.lit("UNSUPPORTED_SCHEMA"),
        ),

        F.when(
            ~is_malformed & has_out_of_range,
            F.lit("OUT_OF_RANGE"),
        ),
    ]

    return (
        work_df
        .withColumn(
            "validation_errors",
            F.filter(
                F.array(*errors),
                lambda item: item.isNotNull(),
            ),
        )
        .withColumn(
            "is_valid",
            F.size("validation_errors") == 0,
        )
        .drop("_invalid_type_fields")
    )
