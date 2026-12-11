
from typing import NamedTuple

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import (
    BooleanType,
    StringType,
    StructType,
)


class DeduplicationResult(NamedTuple):
    accepted: DataFrame
    duplicates: DataFrame
    conflicts: DataFrame
    ineligible: DataFrame


def deduplicate_cdr_records(
    df: DataFrame,
) -> DeduplicationResult:
    """Contract 1.7: one valid event per event_id within a dataset snapshot.

    Call separately for each dataset, after validation and before selecting
    target windows. Payload equality is not part of identity. A stable ordering
    chooses a representative (equivalent uniqueness to dropDuplicates(event_id))
    while preserving the other occurrences for accounting. The contract assumes
    repeated IDs describe the same immutable event; this is not conflict audit.
    The empty conflicts branch is retained for report/quarantine API compatibility.
    """

    required_columns = {
        "_raw_json",
        "_parsed",
        "is_valid",
    }

    missing_columns = required_columns - set(df.columns)

    if missing_columns:
        raise ValueError(
            f"Missing input columns: {sorted(missing_columns)}"
        )

    if "deduplication_status" in df.columns:
        raise ValueError(
            "Input already contains deduplication_status"
        )

    if "reason_code" in df.columns:
        raise ValueError(
            "Input already contains reason_code"
        )

    # Validate input schema.
    if not isinstance(
        df.schema["_parsed"].dataType,
        StructType,
    ):
        raise TypeError("_parsed must be a StructType")

    parsed_fields = {
        field.name: field.dataType
        for field in df.schema["_parsed"].dataType.fields
    }

    if "event_id" not in parsed_fields:
        raise ValueError(
            "Parsed CDR schema must contain event_id"
        )

    if parsed_fields["event_id"] != StringType():
        raise TypeError("event_id must be StringType")

    if df.schema["_raw_json"].dataType != StringType():
        raise TypeError("_raw_json must be StringType")

    if df.schema["is_valid"].dataType != BooleanType():
        raise TypeError("is_valid must be BooleanType")

    # Temporary column names must not collide with input.
    reserved_columns = {
        "_dedup_event_id",
        "_dedup_rank",
    }

    collisions = reserved_columns & set(df.columns)

    if collisions:
        raise ValueError(
            f"Reserved columns already exist: {sorted(collisions)}"
        )

    # Split valid and previously rejected records.
    eligible_df = df.filter(
        F.coalesce(
            F.col("is_valid"),
            F.lit(False),
        )
    )

    ineligible_df = df.filter(
        ~F.coalesce(
            F.col("is_valid"),
            F.lit(False),
        )
    )

    # Extract event_id for grouping.
    work_df = eligible_df.withColumn(
        "_dedup_event_id",
        F.col("_parsed.event_id"),
    )

    # No payload comparison in the 1.7 MVP. Keep the legacy branch schema only.
    conflict_records = eligible_df.limit(0).withColumn(
        "reason_code", F.lit(None).cast("string")
    )

    # Deterministic representative selection.
    ordering = [
        F.col("_raw_json").asc(),
    ]

    if "_source_file" in df.columns:
        ordering.append(
            F.col("_source_file").asc_nulls_last()
        )

    dedup_window = (
        Window
        .partitionBy("_dedup_event_id")
        .orderBy(*ordering)
    )

    ranked_df = work_df.withColumn(
        "_dedup_rank",
        F.row_number().over(dedup_window),
    )

    # Keep exactly one record per event_id.
    accepted_df = (
        ranked_df
        .filter(F.col("_dedup_rank") == 1)
        .drop(
            "_dedup_event_id",
            "_dedup_rank",
        )
    )

    # Preserve redundant copies for audit and reporting.
    duplicate_records = (
        ranked_df
        .filter(F.col("_dedup_rank") > 1)
        .withColumn(
            "deduplication_status",
            F.lit("DUPLICATE_EVENT_ID"),
        )
        .drop(
            "_dedup_event_id",
            "_dedup_rank",
        )
    )

    return DeduplicationResult(
        accepted=accepted_df,
        duplicates=duplicate_records,
        conflicts=conflict_records,
        ineligible=ineligible_df,
    )
