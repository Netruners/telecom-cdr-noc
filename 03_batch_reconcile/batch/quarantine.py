from datetime import datetime, timedelta, timezone

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    StringType,
    StructType,
)
from pyspark.sql.window import Window


QUARANTINE_COLUMNS = [
    "dataset",
    "run_id",
    "source_type",
    "source_file",
    "source_record_id",
    "event_id",
    "raw_payload",
    "reason_codes",
    "observed_at",
]


def _validate_metadata(
    dataset: str,
    run_id: str,
    observed_at_utc: str,
) -> datetime:
    if not isinstance(dataset, str) or not dataset.strip():
        raise ValueError("dataset must be a non-empty string")

    if not isinstance(run_id, str) or not run_id.strip():
        raise ValueError("run_id must be a non-empty string")

    if not isinstance(observed_at_utc, str):
        raise TypeError("observed_at_utc must be a string")

    normalized = observed_at_utc

    if normalized.endswith("Z"):
        normalized = normalized[:-1] + "+00:00"

    try:
        parsed = datetime.fromisoformat(normalized)
    except ValueError as exc:
        raise ValueError(
            f"Invalid observed_at_utc: {observed_at_utc}"
        ) from exc

    if (
        parsed.tzinfo is None
        or parsed.utcoffset() != timedelta(0)
    ):
        raise ValueError(
            "observed_at_utc must explicitly use UTC"
        )

    # Spark interprets naive Python datetime literals in the host timezone.
    # Keep the UTC offset so the persisted instant is independent of that zone.
    return parsed.astimezone(timezone.utc)


def _require_utc_session(df: DataFrame) -> None:
    """Ensure Spark session uses UTC timezone."""

    session_timezone = df.sparkSession.conf.get(
        "spark.sql.session.timeZone"
    )

    if session_timezone.upper() != "UTC":
        raise ValueError(
            "Spark session timezone must be UTC. "
            f"Current timezone: {session_timezone}"
        )


def _validate_quarantine_output(df: DataFrame) -> None:
    """
    Ensure quarantine records satisfy mandatory data quality rules.

    Invalid records must never reach the quarantine sink.
    """

    invalid_condition = (
        F.col("raw_payload").isNull()
        | F.col("source_record_id").isNull()
        | (F.trim(F.col("source_record_id")) == "")
        | F.col("reason_codes").isNull()
        | (F.size(F.col("reason_codes")) == 0)
    )

    invalid_exists = (
        df.filter(invalid_condition)
        .limit(1)
        .count()
    )

    if invalid_exists:
        raise ValueError(
            "Quarantine output contains records "
            "with missing mandatory fields"
        )


def _build_quarantine_records(
    df: DataFrame,
    *,
    dataset: str,
    run_id: str,
    source_type: str,
    raw_column: str,
    reason_column: str,
    reason_is_array: bool,
    event_id_field: str | None,
    observed_at: datetime,
) -> DataFrame:

    required_columns = {
        raw_column,
        "_source_file",
        "_parsed",
        reason_column,
    }

    _require_utc_session(df)

    missing = required_columns - set(df.columns)

    if missing:
        raise ValueError(
            f"Missing quarantine input columns: {sorted(missing)}"
        )

    if df.schema[raw_column].dataType != StringType():
        raise TypeError(f"{raw_column} must be StringType")

    if df.schema["_source_file"].dataType != StringType():
        raise TypeError("_source_file must be StringType")

    parsed_schema = df.schema["_parsed"].dataType

    if not isinstance(parsed_schema, StructType):
        raise TypeError("_parsed must be a StructType")

    if event_id_field is not None:
        parsed_fields = {
            field.name: field.dataType
            for field in parsed_schema.fields
        }

        if event_id_field not in parsed_fields:
            raise ValueError(
                f"Missing parsed field: {event_id_field}"
            )

        if parsed_fields[event_id_field] != StringType():
            raise TypeError(
                f"{event_id_field} must be StringType"
            )

    reason_type = df.schema[reason_column].dataType

    if reason_is_array:
        if (
            not isinstance(reason_type, ArrayType)
            or reason_type.elementType != StringType()
        ):
            raise TypeError(
                f"{reason_column} must be array<string>"
            )
        reason_values = F.col(reason_column)

    else:
        if reason_type != StringType():
            raise TypeError(
                f"{reason_column} must be StringType"
            )

        reason_values = F.array(F.col(reason_column))

    # Remove NULL and empty reason codes.
    reason_values = F.array_distinct(
        F.filter(
            F.coalesce(
                reason_values,
                F.expr("CAST(array() AS ARRAY<STRING>)"),
            ),
            lambda item: (
                item.isNotNull()
                & (F.trim(item) != "")
            ),
        )
    )

    # Identify repeated identical payloads within the same file.
    occurrence_window = (
        Window
        .partitionBy(
            "_source_file",
            F.col(raw_column),
        )
        .orderBy(F.lit(1))
    )

    work_df = (
        df
        .withColumn(
            "_source_occurrence",
            F.row_number().over(occurrence_window),
        )
        .withColumn(
            "_normalized_reason_codes",
            reason_values,
        )
    )

    # Generate an ID independent of run_id.
    source_record_id = F.sha2(
        F.concat_ws(
            "\u001f",
            F.lit(source_type),
            F.lit(dataset),
            F.col("_source_file"),
            F.sha2(F.col(raw_column), 256),
            F.col("_source_occurrence").cast("string"),
        ),
        256,
    )

    if event_id_field is not None:
        event_id = F.col(
            f"_parsed.{event_id_field}"
        ).cast(StringType())
    else:
        event_id = F.lit(None).cast(StringType())

    return work_df.select(
        F.lit(dataset).alias("dataset"),
        F.lit(run_id).alias("run_id"),
        F.lit(source_type).alias("source_type"),
        F.col("_source_file").alias("source_file"),
        source_record_id.alias("source_record_id"),
        event_id.alias("event_id"),
        F.col(raw_column).alias("raw_payload"),
        F.col("_normalized_reason_codes").alias("reason_codes"),
        F.lit(observed_at).cast("timestamp").alias("observed_at"),
    )


def build_cdr_quarantine_records(
    ineligible_df: DataFrame,
    conflicts_df: DataFrame,
    *,
    dataset: str,
    run_id: str,
    observed_at_utc: str,
) -> DataFrame:
    """
    Combine previously rejected CDR records and event ID conflicts.

    Exact duplicates are intentionally excluded.
    """

    observed_at = _validate_metadata(
        dataset,
        run_id,
        observed_at_utc,
    )

    

    if (
        ineligible_df.schema["is_valid"].dataType
        != BooleanType()
    ):
        raise TypeError("is_valid must be BooleanType")

    rejected_df = ineligible_df.filter(
        ~F.coalesce(
            F.col("is_valid"),
            F.lit(False),
        )
    )

    rejected_records = _build_quarantine_records(
        rejected_df,
        dataset=dataset,
        run_id=run_id,
        source_type="CDR",
        raw_column="_raw_json",
        reason_column="validation_errors",
        reason_is_array=True,
        event_id_field="event_id",
        observed_at=observed_at,
    )

    conflict_records = _build_quarantine_records(
        conflicts_df,
        dataset=dataset,
        run_id=run_id,
        source_type="CDR",
        raw_column="_raw_json",
        reason_column="reason_code",
        reason_is_array=False,
        event_id_field="event_id",
        observed_at=observed_at,
    )

    quarantine_df = rejected_records.unionByName(
    conflict_records
    )

    _validate_quarantine_output(quarantine_df)

    return quarantine_df


def build_inventory_quarantine_records(
    validated_inventory_df: DataFrame,
    *,
    dataset: str,
    run_id: str,
    observed_at_utc: str,
) -> DataFrame:
    """
    Build quarantine records from invalid cell inventory rows.
    """

    observed_at = _validate_metadata(
        dataset,
        run_id,
        observed_at_utc,
    )

    

    if (
        validated_inventory_df.schema["is_valid_inventory"].dataType
        != BooleanType()
    ):
        raise TypeError(
            "is_valid_inventory must be BooleanType"
        )

    rejected_df = validated_inventory_df.filter(
        ~F.coalesce(
            F.col("is_valid_inventory"),
            F.lit(False),
        )
    )

    quarantine_df = _build_quarantine_records(
        rejected_df,
        dataset=dataset,
        run_id=run_id,
        source_type="CELL_INVENTORY",
        raw_column="_raw_csv",
        reason_column="inventory_errors",
        reason_is_array=True,
        event_id_field=None,
        observed_at=observed_at,
    )

    _validate_quarantine_output(quarantine_df)

    return quarantine_df
