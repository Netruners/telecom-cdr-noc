"""Phase 2 orchestration: Inventory gate and CDR classification.

run_batch executes the complete path through verified CDR quarantine and final
quality reporting. The lower-level entry points remain available for testing
and partial execution, without complete-run retry guarantees.
Inputs must be immutable snapshots. The caller owns the Spark session and
must supply a report path unique to the run/attempt and an Inventory-only
quarantine root (not the future CDR quarantine root).
"""

from dataclasses import dataclass, replace
from datetime import datetime, timezone
from pathlib import Path
from time import monotonic
from typing import cast

from pyspark.sql import DataFrame, SparkSession

from batch.ingestion import read_cdr_raw, read_cell_inventory_raw
from batch.deduplication import DeduplicationResult, deduplicate_cdr_records
from batch.timestamp_normalization import normalize_cdr_timestamps
from batch.validation import validate_cdr_records
from batch.quality_metrics import collect_inventory_quality_stats
from batch.quality_report import (
    REPORT_SCHEMA_VERSION,
    FailureDetails,
    InventoryQualityStats,
    QuarantineStorageOutcome,
    RunMetadata,
    _validate_inventory_stats,
    _validate_metadata,
    _validate_reason_counts,
)
from batch.quality_reporting import (
    QualityReportResult,
    build_and_write_failure_report,
    build_and_write_quality_report,
)
from batch.run_state import reserve_attempt
from batch.quarantine import (
    build_inventory_quarantine_records,
    build_cdr_quarantine_records,
)
from batch.quarantine_storage import (
    QuarantineWriteResult,
    _validate_path_component,
    write_quarantine_records,
)
from batch.reference_validation import (
    build_trusted_inventory_reference,
    validate_cell_inventory,
    validate_cdr_inventory_references,
)


@dataclass(frozen=True)
class BatchInputs:
    raw_cdr: DataFrame
    validated_inventory: DataFrame
    inventory_quarantine: DataFrame
    trusted_inventory: DataFrame
    inventory_stats: InventoryQualityStats
    # Timing belongs to this entry point; no SUCCESS report has been issued.
    started_at_utc: str


@dataclass(frozen=True)
class ClassificationCounts:
    """Measured row counts, not a final quality verdict or published KPI."""

    input_rows: int
    accepted_rows: int
    duplicate_rows: int
    conflict_rows: int
    rejected_rows: int

    @property
    def accounting_matches(self) -> bool:
        return self.input_rows == (
            self.accepted_rows + self.duplicate_rows
            + self.conflict_rows + self.rejected_rows
        )


@dataclass(frozen=True)
class CDRClassification:
    inputs: BatchInputs
    validated_cdr: DataFrame
    deduplication: DeduplicationResult
    counts: ClassificationCounts


@dataclass(frozen=True)
class CDRQuarantineResult:
    classification: CDRClassification
    cdr_quarantine: DataFrame
    storage: QuarantineStorageOutcome
    reused_existing: bool


@dataclass(frozen=True)
class BatchRunResult:
    quarantine: CDRQuarantineResult
    quality: QualityReportResult


class InventoryPolicyError(ValueError):
    def __init__(self, code: str, message: str):
        super().__init__(message)
        self.code = code


class BatchInputError(RuntimeError):
    """Input-stage error; also the compatibility base for classification errors."""

    def __init__(
        self,
        *,
        failure: FailureDetails,
        primary_error: Exception,
        inventory_stats: InventoryQualityStats | None,
        storage: QuarantineStorageOutcome,
        storage_error: Exception | None,
        report_path: str | None,
        report_error: Exception | None,
        cdr_storage: QuarantineStorageOutcome | None = None,
    ):
        super().__init__(f"{failure.stage}: {failure.message}")
        self.failure = failure
        self.primary_error = primary_error
        self.inventory_stats = inventory_stats
        self.storage = storage
        self.storage_error = storage_error
        self.report_path = report_path
        self.report_error = report_error
        self.cdr_storage = cdr_storage or QuarantineStorageOutcome()


class CDRProcessingError(BatchInputError):
    """Failure after the Inventory gate and raw CDR input preparation."""


class BatchReportingError(BatchInputError):
    """Final metrics/reporting failed after CDR quarantine was verified."""


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def _failure(stage: str, code: str, exc: Exception) -> FailureDetails:
    return FailureDetails(
        stage=stage,
        code=code,
        message=str(exc).strip() or type(exc).__name__,
        exception_type=type(exc).__name__,
    )


def _confirmed_storage(
    result: QuarantineWriteResult,
    expected_rows: int | None,
) -> QuarantineStorageOutcome:
    if (
        result.verified is not True
        or type(result.row_count) is not int
        or result.row_count < 0
        or not isinstance(result.output_path, str)
        or not result.output_path.strip()
        or type(result.reused_existing) is not bool
        or (expected_rows is not None and result.row_count != expected_rows)
    ):
        raise ValueError("Invalid quarantine write confirmation")
    return QuarantineStorageOutcome(
        status="WRITTEN", output_path=result.output_path,
        persisted_rows=result.row_count, verified=True,
    )


def prepare_batch_inputs(
    *,
    spark: SparkSession,
    metadata: RunMetadata,
    inventory_path: str,
    cdr_path: str,
    inventory_quarantine_root: str,
    report_path: str | Path,
) -> BatchInputs:
    """Run the Inventory gate and construct lazy CDR inputs (existing API)."""
    return cast(BatchInputs, _run_batch_stages(
        spark=spark, metadata=metadata, inventory_path=inventory_path,
        cdr_path=cdr_path, inventory_quarantine_root=inventory_quarantine_root,
        report_path=report_path, classify_cdr=False,
    ))


def classify_batch_cdr(
    *,
    spark: SparkSession,
    metadata: RunMetadata,
    inventory_path: str,
    cdr_path: str,
    inventory_quarantine_root: str,
    report_path: str | Path,
) -> CDRClassification:
    """Gate Inventory, normalize/validate CDR, then deduplicate and count.

    Every classification branch is evaluated inside the failure boundary.
    Deferred Spark failures are attributed to CDR_CLASSIFICATION_EVALUATION,
    not guessed to originate in a particular earlier transformation.
    DataFrames remain recomputable from the immutable inputs; no cache or
    checkpoint is retained. This function never publishes a success report.
    """
    return cast(CDRClassification, _run_batch_stages(
        spark=spark, metadata=metadata, inventory_path=inventory_path,
        cdr_path=cdr_path, inventory_quarantine_root=inventory_quarantine_root,
        report_path=report_path, classify_cdr=True,
    ))


def quarantine_batch_cdr(
    *,
    spark: SparkSession,
    metadata: RunMetadata,
    inventory_path: str,
    cdr_path: str,
    inventory_quarantine_root: str,
    cdr_quarantine_root: str,
    report_path: str | Path,
) -> CDRQuarantineResult:
    """Classify CDR, build rejected/conflicting records and persist quarantine.

    Exact duplicates are excluded. The result proves verified quarantine
    storage, not successful completion or a quality verdict for the Batch run.
    Whole-run retry semantics remain separate from the immutable writer's
    reuse checks: observed_at is generated anew for each invocation.
    """
    _validate_quarantine_roots(inventory_quarantine_root, cdr_quarantine_root)
    return cast(CDRQuarantineResult, _run_batch_stages(
        spark=spark, metadata=metadata, inventory_path=inventory_path,
        cdr_path=cdr_path, inventory_quarantine_root=inventory_quarantine_root,
        report_path=report_path, classify_cdr=True,
        cdr_quarantine_root=cdr_quarantine_root,
    ))


def _validate_quarantine_roots(inventory_quarantine_root: str, cdr_quarantine_root: str) -> None:
    if not isinstance(inventory_quarantine_root, str) or not inventory_quarantine_root.strip():
        raise ValueError("inventory_quarantine_root must be non-empty")
    if not isinstance(cdr_quarantine_root, str) or not cdr_quarantine_root.strip():
        raise ValueError("cdr_quarantine_root must be non-empty")
    inventory_root = Path(inventory_quarantine_root).expanduser().resolve()
    cdr_root = Path(cdr_quarantine_root).expanduser().resolve()
    if (
        inventory_root == cdr_root
        or inventory_root in cdr_root.parents
        or cdr_root in inventory_root.parents
    ):
        raise ValueError("Inventory and CDR quarantine roots must be separate")


def run_batch(
    *,
    spark: SparkSession,
    metadata: RunMetadata,
    inventory_path: str,
    cdr_path: str,
    inventory_quarantine_root: str,
    cdr_quarantine_root: str,
    report_root: str | Path,
) -> BatchRunResult:
    """Execute one complete attempt against immutable, caller-identified inputs.

    Report location is derived from dataset/run_id/attempt_id. Supply a NEW
    attempt_id on every invocation, including after a failure. A stable run
    manifest fixes observed_at for quarantine reuse. Different snapshot IDs,
    hashes, scope, paths, roots, Spark/report versions require a new run_id.
    Hash syntax is validated; input file bytes are not hashed by this API.
    """
    _validate_metadata(metadata)
    _validate_path_component(metadata.dataset, "dataset")
    _validate_path_component(metadata.run_id, "run_id")
    _validate_path_component(metadata.attempt_id, "attempt_id")
    _validate_quarantine_roots(inventory_quarantine_root, cdr_quarantine_root)
    for name, value in (("inventory_path", inventory_path), ("cdr_path", cdr_path)):
        if not isinstance(value, str) or not value.strip():
            raise ValueError(f"{name} must be non-empty")
    if not isinstance(report_root, (str, Path)) or not str(report_root).strip():
        raise ValueError("report_root must be non-empty")
    if spark.conf.get("spark.sql.session.timeZone").upper() != "UTC":
        raise ValueError("Spark session timezone must be UTC")
    root = Path(report_root).expanduser().resolve()
    inventory_root = Path(inventory_quarantine_root).expanduser().resolve()
    cdr_root = Path(cdr_quarantine_root).expanduser().resolve()
    for storage_root in (inventory_root, cdr_root):
        if root == storage_root or root in storage_root.parents or storage_root in root.parents:
            raise ValueError("Report and quarantine roots must be separate")
    identity = {
        "batch_contract_version": "1.7",
        "dataset": metadata.dataset, "run_id": metadata.run_id,
        "scope_start_utc": metadata.scope_start_utc, "scope_end_utc": metadata.scope_end_utc,
        "raw_snapshot_id": metadata.raw_snapshot_id,
        "raw_snapshot_sha256": metadata.raw_snapshot_sha256,
        "inventory_sha256": metadata.inventory_sha256,
        "inventory_path": str(Path(inventory_path).expanduser().resolve()),
        "cdr_path": str(Path(cdr_path).expanduser().resolve()),
        "inventory_quarantine_root": str(inventory_root),
        "cdr_quarantine_root": str(cdr_root),
        "spark_version": spark.version, "report_schema_version": REPORT_SCHEMA_VERSION,
    }
    targets = tuple(
        path / f"dataset={metadata.dataset}" / f"run_id={metadata.run_id}"
        for path in (inventory_root, cdr_root)
    )
    with reserve_attempt(
        report_root=root, dataset=metadata.dataset, run_id=metadata.run_id,
        attempt_id=metadata.attempt_id, identity=identity, existing_output_paths=targets,
    ) as attempt:
        return cast(BatchRunResult, _run_batch_stages(
        spark=spark, metadata=metadata, inventory_path=inventory_path,
        cdr_path=cdr_path, inventory_quarantine_root=inventory_quarantine_root,
        report_path=attempt.report_path, classify_cdr=True,
        cdr_quarantine_root=cdr_quarantine_root,
        final_reporting=True, observed_at_utc=attempt.observed_at_utc,
        ))


def _run_batch_stages(
    *,
    spark: SparkSession,
    metadata: RunMetadata,
    inventory_path: str,
    cdr_path: str,
    inventory_quarantine_root: str,
    report_path: str | Path,
    classify_cdr: bool,
    cdr_quarantine_root: str | None = None,
    final_reporting: bool = False,
    observed_at_utc: str | None = None,
) -> BatchInputs | CDRClassification | CDRQuarantineResult | BatchRunResult:
    """Run the Inventory gate, then construct the raw CDR DataFrame.

    Configuration errors are raised before the reportable execution boundary.
    Metadata must already contain valid snapshot identifiers/hashes. These are
    supplied provenance, not hashes computed or verified by this function.
    Existing metadata timestamps are validated; this invocation records its own
    start/end times. No session is created or stopped here.
    """
    _validate_metadata(metadata)
    _validate_path_component(metadata.dataset, "dataset")
    _validate_path_component(metadata.run_id, "run_id")
    if metadata.attempt_id is not None:
        _validate_path_component(metadata.attempt_id, "attempt_id")
    for name, value in (
        ("inventory_path", inventory_path),
        ("cdr_path", cdr_path),
        ("inventory_quarantine_root", inventory_quarantine_root),
    ):
        if not isinstance(value, str) or not value.strip():
            raise ValueError(f"{name} must be non-empty")
    if not isinstance(report_path, (str, Path)) or not str(report_path).strip():
        raise ValueError("report_path must be non-empty")
    if spark.conf.get("spark.sql.session.timeZone").upper() != "UTC":
        raise ValueError("Spark session timezone must be UTC")

    started = _utc_now()
    observed_at = observed_at_utc or started
    started_clock = monotonic()
    run_metadata = replace(
        metadata,
        execution_status="FAILED",
        started_at_utc=started,
        completed_at_utc=started,
        duration_sec=0.0,
        spark_version=spark.version,
        output_artifact=None,
    )
    _validate_metadata(run_metadata)
    stats = None
    quarantine = None
    cdr_status = "NOT_STARTED"
    cdr_storage = QuarantineStorageOutcome()
    stage = "INVENTORY_READ"

    try:
        raw_inventory = read_cell_inventory_raw(spark, inventory_path)

        stage = "INVENTORY_VALIDATION"
        validated = validate_cell_inventory(raw_inventory)

        stage = "INVENTORY_QUARANTINE_BUILD"
        quarantine = build_inventory_quarantine_records(
            validated,
            dataset=metadata.dataset,
            run_id=metadata.run_id,
            observed_at_utc=observed_at,
        )

        stage = "INVENTORY_METRICS"
        candidate = collect_inventory_quality_stats(validated, quarantine)
        # Collection can return inconsistent counts: only commit validated stats.
        _validate_inventory_stats(candidate)
        reasons = _validate_reason_counts(
            candidate.reason_code_counts, "inventory_reason_code_counts"
        )
        stats = replace(candidate, reason_code_counts=reasons)

        stage = "INVENTORY_GATE"
        if stats.input_rows == 0:
            raise InventoryPolicyError(
                "EMPTY_CELL_INVENTORY", "Cell inventory is empty"
            )
        if stats.rejected_rows > 0:
            raise InventoryPolicyError(
                "INVALID_CELL_INVENTORY", "Cell inventory contains invalid rows"
            )

        stage = "TRUSTED_INVENTORY_REFERENCE"
        # Never filter out invalid rows to make the reference pass.
        trusted = build_trusted_inventory_reference(validated)

        stage = "CDR_READ"
        cdr_status = "FAILED"
        raw_cdr = read_cdr_raw(spark, cdr_path)

        inputs = BatchInputs(
            raw_cdr=raw_cdr,
            validated_inventory=validated,
            inventory_quarantine=quarantine,
            trusted_inventory=trusted,
            inventory_stats=stats,
            started_at_utc=started,
        )
        if not classify_cdr:
            return inputs

        stage = "CDR_TIMESTAMP_NORMALIZATION"
        normalized = normalize_cdr_timestamps(raw_cdr)

        stage = "CDR_VALIDATION"
        validated_cdr = validate_cdr_records(
            normalized,
            scope_start_utc=metadata.scope_start_utc,
            scope_end_utc=metadata.scope_end_utc,
        )

        stage = "CDR_REFERENCE_VALIDATION"
        referenced = validate_cdr_inventory_references(validated_cdr, trusted)

        stage = "CDR_DEDUPLICATION"
        deduplication = deduplicate_cdr_records(referenced)

        # DataFrame construction alone does not establish successful execution.
        stage = "CDR_CLASSIFICATION_EVALUATION"
        counts = ClassificationCounts(
            input_rows=raw_cdr.count(),
            accepted_rows=deduplication.accepted.count(),
            duplicate_rows=deduplication.duplicates.count(),
            conflict_rows=deduplication.conflicts.count(),
            rejected_rows=deduplication.ineligible.count(),
        )
        # A mismatch is data-quality evidence, not an execution exception.
        # Final reporting keeps its existing execution/quality distinction.

        classification = CDRClassification(
            inputs=inputs,
            validated_cdr=referenced,
            deduplication=deduplication,
            counts=counts,
        )
        if cdr_quarantine_root is None:
            return classification

        cdr_status = "COMPLETED"
        stage = "CDR_QUARANTINE_BUILD"
        cdr_quarantine = build_cdr_quarantine_records(
            deduplication.ineligible,
            deduplication.conflicts,
            dataset=metadata.dataset,
            run_id=metadata.run_id,
            observed_at_utc=observed_at,
        )

        stage = "CDR_QUARANTINE_ACCOUNTING"
        expected_rows = counts.rejected_rows + counts.conflict_rows
        if cdr_quarantine.count() != expected_rows:
            raise ValueError("CDR quarantine count does not match rejected and conflicting records")

        stage = "CDR_QUARANTINE_WRITE"
        try:
            write_result = write_quarantine_records(
                cdr_quarantine, cdr_quarantine_root,
                dataset=metadata.dataset, run_id=metadata.run_id,
            )
            cdr_storage = _confirmed_storage(write_result, expected_rows)
        except Exception as exc:
            cdr_storage = QuarantineStorageOutcome(
                status="FAILED",
                failure=_failure(stage, "CDR_QUARANTINE_WRITE_FAILED", exc),
            )
            raise

        quarantine_result = CDRQuarantineResult(
            classification=classification,
            cdr_quarantine=cdr_quarantine,
            storage=cdr_storage,
            reused_existing=write_result.reused_existing,
        )
        if not final_reporting:
            return quarantine_result

        stage = "QUALITY_REPORTING"

        def finalize_metadata(value: RunMetadata) -> RunMetadata:
            return replace(
                value,
                execution_status="SUCCESS",
                completed_at_utc=_utc_now(),
                duration_sec=monotonic() - started_clock,
                output_artifact=cdr_storage.output_path,
            )

        quality_result = build_and_write_quality_report(
            metadata=run_metadata,
            raw_cdr_df=raw_cdr,
            deduplication=deduplication,
            cdr_quarantine_df=cdr_quarantine,
            validated_inventory_df=validated,
            inventory_quarantine_df=quarantine,
            report_path=report_path,
            classification_complete=True,
            finalize_metadata=finalize_metadata,
            inventory_quarantine_storage=QuarantineStorageOutcome(),
            cdr_quarantine_storage=cdr_storage,
        )
        return BatchRunResult(quarantine=quarantine_result, quality=quality_result)

    except Exception as primary_error:
        code = (
            primary_error.code
            if isinstance(primary_error, InventoryPolicyError)
            else f"{stage}_FAILED"
        )
        failure = _failure(stage, code, primary_error)
        storage = QuarantineStorageOutcome()
        storage_error = None
        # A failed gate never resumes CDR. Quarantine persistence is best effort.
        # Do not recollect statistics here, including after a Spark failure.
        if quarantine is not None and cdr_status == "NOT_STARTED":
            try:
                result = write_quarantine_records(
                    quarantine,
                    inventory_quarantine_root,
                    dataset=metadata.dataset,
                    run_id=metadata.run_id,
                )
                storage = _confirmed_storage(
                    result, stats.quarantine_rows if stats is not None else None,
                )
            except Exception as exc:
                storage_error = exc
                storage = QuarantineStorageOutcome(
                    status="FAILED",
                    failure=_failure(
                        "INVENTORY_QUARANTINE_WRITE", "QUARANTINE_WRITE_FAILED", exc
                    ),
                )

        saved_path = None
        report_error = None
        try:
            result = build_and_write_failure_report(
                metadata=replace(
                    run_metadata,
                    completed_at_utc=_utc_now(),
                    duration_sec=monotonic() - started_clock,
                ),
                inventory=stats,
                failure=failure,
                report_path=report_path,
                cdr_processing_status=cdr_status,
                inventory_quarantine_storage=storage,
                cdr_quarantine_storage=cdr_storage,
            )
            saved_path = result.report_path
        except Exception as exc:
            report_error = exc

        error_type = (
            BatchReportingError if stage == "QUALITY_REPORTING" else CDRProcessingError
            if classify_cdr and stage.startswith("CDR_") and stage != "CDR_READ"
            else BatchInputError
        )
        raise error_type(
            failure=failure,
            primary_error=primary_error,
            inventory_stats=stats,
            storage=storage,
            storage_error=storage_error,
            report_path=saved_path,
            report_error=report_error,
            cdr_storage=cdr_storage,
        ) from primary_error
