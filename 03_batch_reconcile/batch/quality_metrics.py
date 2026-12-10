
from typing import NamedTuple

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    StringType,
    StructType,
)

from batch.deduplication import DeduplicationResult
from batch.quality_report import (
    CDRQualityStats,
    InventoryQualityStats,
)


class BatchQualityStats(NamedTuple):
    cdr: CDRQualityStats
    inventory: InventoryQualityStats


def _require_columns(
    df: DataFrame,
    required: set[str],
    name: str,
) -> None:

    missing = required - set(df.columns)

    if missing:
        raise ValueError(
            f"{name} missing columns: {sorted(missing)}"
        )


def _require_boolean(
    df: DataFrame,
    column: str,
) -> None:

    if df.schema[column].dataType != BooleanType():
        raise TypeError(
            f"{column} must be BooleanType"
        )


def _require_string_array(
    df: DataFrame,
    column: str,
) -> None:

    data_type = df.schema[column].dataType

    if (
        not isinstance(data_type, ArrayType)
        or data_type.elementType != StringType()
    ):
        raise TypeError(
            f"{column} must be array<string>"
        )


def _count_reason_codes(
    df: DataFrame,
    column: str,
) -> dict[str, int]:
    """
    Count reason-code occurrences.

    A record with multiple errors contributes
    once to each corresponding reason code.
    """

    rows = (
        df
        .select(
            F.explode(F.col(column)).alias("_reason_code")
        )
        .filter(
            F.col("_reason_code").isNotNull()
            & (F.trim("_reason_code") != "")
        )
        .groupBy("_reason_code")
        .count()
        .collect()
    )

    return {
        row["_reason_code"]: int(row["count"])
        for row in sorted(
            rows,
            key=lambda row: row["_reason_code"],
        )
    }


def _count_quarantine_rows(
    df: DataFrame,
    expected_source_type: str,
) -> int:
    """
    Count actual quarantine records and verify source type.
    """

    _require_columns(
        df,
        {"source_type"},
        "Quarantine",
    )

    if df.schema["source_type"].dataType != StringType():
        raise TypeError(
            "Quarantine source_type must be StringType"
        )

    summary = df.agg(
        F.count(F.lit(1)).alias("row_count"),
        F.sum(
            F.when(
                F.col("source_type").isNull()
                | (
                    F.col("source_type")
                    != expected_source_type
                ),
                1,
            ).otherwise(0)
        ).alias("invalid_source_types"),
    ).first()

    if (summary["invalid_source_types"] or 0) > 0:
        raise ValueError(
            f"Unexpected source_type in quarantine. "
            f"Expected: {expected_source_type}"
        )

    return int(summary["row_count"])


def collect_cdr_quality_stats(
    raw_cdr_df: DataFrame,
    deduplication: DeduplicationResult,
    cdr_quarantine_df: DataFrame,
) -> CDRQualityStats:
    """
    Collect actual CDR statistics from Spark DataFrames.
    """

    _require_columns(
        raw_cdr_df,
        {"_raw_json"},
        "Raw CDR",
    )

    if raw_cdr_df.schema["_raw_json"].dataType != StringType():
        raise TypeError("_raw_json must be StringType")

    if not isinstance(deduplication, DeduplicationResult):
        raise TypeError(
            "deduplication must be DeduplicationResult"
        )

    accepted = deduplication.accepted
    duplicates = deduplication.duplicates
    conflicts = deduplication.conflicts
    ineligible = deduplication.ineligible

    # Validate classification outputs.
    for name, frame in (
        ("accepted", accepted),
        ("duplicates", duplicates),
        ("conflicts", conflicts),
        ("ineligible", ineligible),
    ):
        _require_columns(
            frame,
            {"is_valid"},
            name,
        )
        _require_boolean(frame, "is_valid")

    _require_columns(
        ineligible,
        {"validation_errors"},
        "Ineligible CDR",
    )

    _require_string_array(
        ineligible,
        "validation_errors",
    )

    # Eligible outputs must contain only valid records.
    for name, frame in (
        ("accepted", accepted),
        ("duplicates", duplicates),
        ("conflicts", conflicts),
    ):
        invalid_count = (
            frame
            .filter(
                ~F.coalesce(
                    F.col("is_valid"),
                    F.lit(False),
                )
            )
            .limit(1)
            .count()
        )

        if invalid_count:
            raise ValueError(
                f"{name} contains invalid records"
            )

    # Ineligible output must contain only rejected records.
    unexpected_valid = (
        ineligible
        .filter(F.coalesce(F.col("is_valid"), F.lit(False)))
        .limit(1)
        .count()
    )

    if unexpected_valid:
        raise ValueError(
            "Ineligible output contains valid records"
        )

    # Validate conflict event IDs.
    parsed_schema = conflicts.schema["_parsed"].dataType

    if not isinstance(parsed_schema, StructType):
        raise TypeError(
            "Conflict _parsed must be StructType"
        )

    parsed_fields = {
        field.name: field.dataType
        for field in parsed_schema.fields
    }

    if parsed_fields.get("event_id") != StringType():
        raise TypeError(
            "Conflict event_id must be StringType"
        )

    invalid_conflict_ids = (
        conflicts
        .filter(
            F.col("_parsed.event_id").isNull()
            | (F.trim("_parsed.event_id") == "")
        )
        .limit(1)
        .count()
    )

    if invalid_conflict_ids:
        raise ValueError(
            "Conflicts contain missing event IDs"
        )

    # Extract actual statistics.
    input_rows = raw_cdr_df.count()
    accepted_rows = accepted.count()
    duplicate_rows = duplicates.count()
    rejected_rows = ineligible.count()
    conflict_rows = conflicts.count()

    conflict_event_ids = (
        conflicts
        .agg(
            F.countDistinct(
                "_parsed.event_id"
            ).alias("count")
        )
        .first()["count"]
    )

    quarantine_rows = _count_quarantine_rows(
        cdr_quarantine_df,
        "CDR",
    )

    reason_counts = _count_reason_codes(
        ineligible,
        "validation_errors",
    )

    return CDRQualityStats(
        input_rows=input_rows,
        accepted_rows=accepted_rows,
        duplicate_rows=duplicate_rows,
        rejected_rows=rejected_rows,
        conflict_rows=conflict_rows,
        conflict_event_ids=int(conflict_event_ids or 0),
        quarantine_rows=quarantine_rows,
        reason_code_counts=reason_counts,
    )


def collect_inventory_quality_stats(
    validated_inventory_df: DataFrame,
    inventory_quarantine_df: DataFrame,
) -> InventoryQualityStats:
    """
    Collect actual cell inventory statistics.
    """

    _require_columns(
        validated_inventory_df,
        {
            "is_valid_inventory",
            "inventory_errors",
        },
        "Validated inventory",
    )

    _require_boolean(
        validated_inventory_df,
        "is_valid_inventory",
    )

    _require_string_array(
        validated_inventory_df,
        "inventory_errors",
    )

    is_valid = F.coalesce(
        F.col("is_valid_inventory"),
        F.lit(False),
    )

    summary = validated_inventory_df.agg(
        F.count(F.lit(1)).alias("input_rows"),
        F.sum(
            F.when(~is_valid, 1).otherwise(0)
        ).alias("rejected_rows"),
    ).first()

    input_rows = int(summary["input_rows"])
    rejected_rows = int(summary["rejected_rows"] or 0)

    rejected_df = validated_inventory_df.filter(~is_valid)

    quarantine_rows = _count_quarantine_rows(
        inventory_quarantine_df,
        "CELL_INVENTORY",
    )

    reason_counts = _count_reason_codes(
        rejected_df,
        "inventory_errors",
    )

    return InventoryQualityStats(
        input_rows=input_rows,
        rejected_rows=rejected_rows,
        quarantine_rows=quarantine_rows,
        reason_code_counts=reason_counts,
    )


def collect_batch_quality_stats(
    raw_cdr_df: DataFrame,
    deduplication: DeduplicationResult,
    cdr_quarantine_df: DataFrame,
    validated_inventory_df: DataFrame,
    inventory_quarantine_df: DataFrame,
) -> BatchQualityStats:
    """
    Collect all quality statistics for one Batch run.
    """

    return BatchQualityStats(
        cdr=collect_cdr_quality_stats(
            raw_cdr_df,
            deduplication,
            cdr_quarantine_df,
        ),
        inventory=collect_inventory_quality_stats(
            validated_inventory_df,
            inventory_quarantine_df,
        ),
    )
