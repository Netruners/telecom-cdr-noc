
from pathlib import Path
from collections.abc import Callable
from typing import Any, NamedTuple

from pyspark.sql import DataFrame

from batch.deduplication import DeduplicationResult

from batch.quality_metrics import (
    BatchQualityStats,
    collect_batch_quality_stats,
)

from batch.quality_report import (RunMetadata,
    InventoryQualityStats,
    FailureDetails,
    build_quality_report,
    build_failure_quality_report,
    write_quality_report,
    QuarantineStorageOutcome,
    _build_quarantine_storage_report,
)


class QualityReportResult(NamedTuple):
    stats: BatchQualityStats
    report: dict[str, Any]
    report_path: str

class FailureReportResult(NamedTuple):
    report: dict[str, Any]
    report_path: str

def build_and_write_failure_report(
    *,
    metadata: RunMetadata,
    inventory: InventoryQualityStats | None,
    failure: FailureDetails,
    report_path: str | Path,
    cdr_processing_status: str = "NOT_STARTED",
    inventory_quarantine_storage: QuarantineStorageOutcome | None = None,
    cdr_quarantine_storage: QuarantineStorageOutcome | None = None,
) -> FailureReportResult:
    """
    Build and atomically persist a failure quality report.

    Uses already collected inventory statistics.
    Does not execute Spark computations.
    """

    report = build_failure_quality_report(
        metadata=metadata,
        inventory=inventory,
        failure=failure,
        cdr_processing_status=cdr_processing_status,
        inventory_quarantine_storage=inventory_quarantine_storage,
        cdr_quarantine_storage=cdr_quarantine_storage,
    )

    saved_path = write_quality_report(
        report=report,
        output_path=report_path,
    )

    return FailureReportResult(
        report=report,
        report_path=saved_path,
    )





def build_and_write_quality_report(
    *,
    metadata: RunMetadata,
    raw_cdr_df: DataFrame,
    deduplication: DeduplicationResult,
    cdr_quarantine_df: DataFrame,
    validated_inventory_df: DataFrame,
    inventory_quarantine_df: DataFrame,
    report_path: str | Path,
    classification_complete: bool,
    finalize_metadata: Callable[[RunMetadata], RunMetadata] | None = None,
    inventory_quarantine_storage: QuarantineStorageOutcome | None = None,
    cdr_quarantine_storage: QuarantineStorageOutcome | None = None,
) -> QualityReportResult:
    """
    Collect batch quality statistics, build the quality
    report and persist it as an atomic JSON file.

    This function does not execute the batch pipeline.
    """

    stats = collect_batch_quality_stats(
        raw_cdr_df=raw_cdr_df,
        deduplication=deduplication,
        cdr_quarantine_df=cdr_quarantine_df,
        validated_inventory_df=validated_inventory_df,
        inventory_quarantine_df=inventory_quarantine_df,
    )

    # The complete runner stamps completion after Spark metrics finish.
    # The timestamp marks report preparation; atomic publication follows it.
    if finalize_metadata is not None:
        metadata = finalize_metadata(metadata)

    report = build_quality_report(
        metadata=metadata,
        cdr=stats.cdr,
        inventory=stats.inventory,
        classification_complete=classification_complete,
    )

    if inventory_quarantine_storage is not None or cdr_quarantine_storage is not None:
        outcomes = {
            "inventory": inventory_quarantine_storage or QuarantineStorageOutcome(),
            "cdr": cdr_quarantine_storage or QuarantineStorageOutcome(),
        }
        measured = {"inventory": stats.inventory.quarantine_rows, "cdr": stats.cdr.quarantine_rows}
        storage_report = {}
        for source, outcome in outcomes.items():
            storage_report[source] = _build_quarantine_storage_report(outcome)
            if outcome.status == "WRITTEN" and outcome.persisted_rows != measured[source]:
                raise ValueError(f"Persisted {source} quarantine count mismatch")
        report["quarantine_storage"] = storage_report

    saved_path = write_quality_report(
        report=report,
        output_path=report_path,
    )

    return QualityReportResult(
        stats=stats,
        report=report,
        report_path=saved_path,
    )
