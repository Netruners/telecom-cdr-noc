from dataclasses import dataclass, field
from datetime import datetime, timedelta
from pathlib import Path
from collections.abc import Mapping
from typing import Any
import json
import math
import os
import re
import tempfile


REPORT_SCHEMA_VERSION = "1.3"

SHA256_PATTERN = re.compile(r"^[a-fA-F0-9]{64}$")

ALLOWED_EXECUTION_STATUSES = {
    "SUCCESS",
    "FAILED",
}


@dataclass(frozen=True)
class RunMetadata:
    dataset: str
    run_id: str
    execution_status: str
    started_at_utc: str
    completed_at_utc: str
    duration_sec: float
    spark_version: str
    scope_start_utc: str
    scope_end_utc: str
    raw_snapshot_id: str
    raw_snapshot_sha256: str
    inventory_sha256: str
    attempt_id: str | None = None
    output_artifact: str | None = None


@dataclass(frozen=True)
class CDRQualityStats:
    input_rows: int
    accepted_rows: int
    duplicate_rows: int
    rejected_rows: int
    conflict_rows: int
    conflict_event_ids: int
    quarantine_rows: int
    reason_code_counts: Mapping[str, int] = field(
        default_factory=dict
    )


@dataclass(frozen=True)
class InventoryQualityStats:
    input_rows: int
    rejected_rows: int
    quarantine_rows: int
    reason_code_counts: Mapping[str, int] = field(
        default_factory=dict
    )

@dataclass(frozen=True)
class FailureDetails:
    stage: str
    code: str
    message: str
    exception_type: str


@dataclass(frozen=True)
class QuarantineStorageOutcome:
    status: str = "NOT_ATTEMPTED"
    output_path: str | None = None
    persisted_rows: int | None = None
    verified: bool = False
    failure: FailureDetails | None = None

def _validate_non_empty_string(value: str, name: str) -> None:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{name} must be non-empty")


def _validate_count(value: int, name: str) -> None:
    if type(value) is not int or value < 0:
        raise ValueError(
            f"{name} must be a non-negative integer"
        )


def _validate_reason_counts(
    counts: Mapping[str, int],
    name: str,
) -> dict[str, int]:

    if not isinstance(counts, Mapping):
        raise TypeError(f"{name} must be a mapping")

    result = {}

    for reason, count in counts.items():
        _validate_non_empty_string(reason, "reason_code")
        _validate_count(count, f"{name}[{reason}]")
        result[reason] = count

    return dict(sorted(result.items()))


def _parse_utc(value: str, name: str) -> datetime:

    _validate_non_empty_string(value, name)

    normalized = (
        value[:-1] + "+00:00"
        if value.endswith("Z")
        else value
    )

    try:
        parsed = datetime.fromisoformat(normalized)
    except ValueError as exc:
        raise ValueError(f"Invalid {name}") from exc

    if (
        parsed.tzinfo is None
        or parsed.utcoffset() != timedelta(0)
    ):
        raise ValueError(f"{name} must explicitly use UTC")

    return parsed


def _validate_metadata(metadata: RunMetadata) -> None:

    for name in (
        "dataset",
        "run_id",
        "spark_version",
        "raw_snapshot_id",
    ):
        _validate_non_empty_string(
            getattr(metadata, name),
            name,
        )

    if metadata.execution_status not in ALLOWED_EXECUTION_STATUSES:
        raise ValueError("Invalid execution_status")

    if (
        isinstance(metadata.duration_sec, bool)
        or not isinstance(metadata.duration_sec, (int, float))
        or not math.isfinite(metadata.duration_sec)
        or metadata.duration_sec < 0
    ):
        raise ValueError("Invalid duration_sec")

    started = _parse_utc(
        metadata.started_at_utc,
        "started_at_utc",
    )

    completed = _parse_utc(
        metadata.completed_at_utc,
        "completed_at_utc",
    )

    scope_start = _parse_utc(
        metadata.scope_start_utc,
        "scope_start_utc",
    )

    scope_end = _parse_utc(
        metadata.scope_end_utc,
        "scope_end_utc",
    )

    if completed < started:
        raise ValueError("completed_at precedes started_at")

    if scope_end <= scope_start:
        raise ValueError("Invalid processing scope")

    for name in (
        "raw_snapshot_sha256",
        "inventory_sha256",
    ):
        value = getattr(metadata, name)

        if (
            not isinstance(value, str)
            or not SHA256_PATTERN.fullmatch(value)
        ):
            raise ValueError(
                f"{name} must be a valid SHA256 hash"
            )


def _validate_cdr_stats(stats: CDRQualityStats) -> None:

    for name in (
        "input_rows",
        "accepted_rows",
        "duplicate_rows",
        "rejected_rows",
        "conflict_rows",
        "conflict_event_ids",
        "quarantine_rows",
    ):
        _validate_count(getattr(stats, name), name)

    if stats.rejected_rows > stats.input_rows:
        raise ValueError("Rejected rows exceed input rows")

    if stats.accepted_rows > stats.input_rows:
        raise ValueError("Accepted rows exceed input rows")

    if stats.duplicate_rows > stats.input_rows:
        raise ValueError("Duplicate rows exceed input rows")

    if stats.conflict_rows > stats.input_rows:
        raise ValueError("Conflict rows exceed input rows")

    if stats.conflict_event_ids > stats.conflict_rows:
        raise ValueError("Conflict event IDs exceed conflict rows")

    if stats.conflict_rows == 0 and stats.conflict_event_ids != 0:
        raise ValueError("Conflict event IDs without conflict rows")

    if stats.conflict_rows > 0 and stats.conflict_event_ids == 0:
        raise ValueError("Conflict rows require conflict event IDs")

    if (
        stats.quarantine_rows
        != stats.rejected_rows + stats.conflict_rows
    ):
        raise ValueError(
            "CDR quarantine count does not match rejected "
            "and conflicting records"
        )


def _validate_inventory_stats(
    stats: InventoryQualityStats,
) -> None:

    for name in (
        "input_rows",
        "rejected_rows",
        "quarantine_rows",
    ):
        _validate_count(getattr(stats, name), name)

    if stats.rejected_rows > stats.input_rows:
        raise ValueError("Inventory rejects exceed input rows")

    if stats.quarantine_rows != stats.rejected_rows:
        raise ValueError(
            "Inventory quarantine count mismatch"
        )


def build_quality_report(
    metadata: RunMetadata,
    cdr: CDRQualityStats,
    inventory: InventoryQualityStats,
    *,
    classification_complete: bool = True,
) -> dict[str, Any]:
    """
    Build a deterministic quality report from measured statistics.

    This function does not execute Spark transformations,
    validation, deduplication or quarantine processing.
    """

    if not isinstance(classification_complete, bool):
        raise TypeError("classification_complete must be bool")

    _validate_metadata(metadata)
    _validate_cdr_stats(cdr)
    _validate_inventory_stats(inventory)

    cdr_reasons = _validate_reason_counts(
        cdr.reason_code_counts,
        "cdr_reason_code_counts",
    )

    inventory_reasons = _validate_reason_counts(
        inventory.reason_code_counts,
        "inventory_reason_code_counts",
    )

    observed_classified_rows = (
        cdr.accepted_rows
        + cdr.duplicate_rows
        + cdr.rejected_rows
        + cdr.conflict_rows
    )

    accounting_matches = (
        cdr.input_rows == observed_classified_rows
    )

    no_conflicts = cdr.conflict_rows == 0

    publishable_counts = (
        classification_complete
        and no_conflicts
        and accounting_matches
    )

    quality_reasons = []

    if not classification_complete:
        quality_reasons.append(
            "CDR_CLASSIFICATION_INCOMPLETE"
        )

    if cdr.conflict_rows > 0:
        quality_reasons.append(
            "CONFLICTING_EVENT_ID"
        )

    if not accounting_matches:
        quality_reasons.append(
            "CDR_ACCOUNTING_MISMATCH"
        )

    if inventory.input_rows == 0:
        quality_reasons.append(
            "EMPTY_CELL_INVENTORY"
        )

    if inventory.rejected_rows > 0:
        quality_reasons.append(
            "INVALID_CELL_INVENTORY"
        )

    quality_verdict = (
        "PASS"
        if not quality_reasons
        else "FAIL"
    )

    if not classification_complete:
        accounting_status = "INCOMPLETE"
    elif not accounting_matches:
        accounting_status = "MISMATCH"
    elif not no_conflicts:
        accounting_status = "PASS_WITH_CONFLICTS"
    else:
        accounting_status = "PASS"

    pipeline_metrics = {
        "run_id": metadata.run_id,
        "pipeline_type": "batch",
        "input_rows": (
            cdr.input_rows if publishable_counts else None
        ),
        "valid_rows": (
            cdr.accepted_rows if publishable_counts else None
        ),
        "duplicate_rows": (
            cdr.duplicate_rows if publishable_counts else None
        ),
        "rejected_rows": (
            cdr.rejected_rows if publishable_counts else None
        ),
        "duration_sec": float(metadata.duration_sec),
        "status": metadata.execution_status,
        "kafka_lag": None,
    }

    return {
        "report_schema_version": REPORT_SCHEMA_VERSION,

        "run": {
            "dataset": metadata.dataset,
            "batch_contract_version": "1.7",
            "run_id": metadata.run_id,
            "attempt_id": metadata.attempt_id,
            "execution_status": metadata.execution_status,
            "started_at_utc": metadata.started_at_utc,
            "completed_at_utc": metadata.completed_at_utc,
            "duration_sec": float(metadata.duration_sec),
            "spark_version": metadata.spark_version,
            "scope": {
                "start_utc": metadata.scope_start_utc,
                "end_utc": metadata.scope_end_utc,
            },
            "raw_snapshot": {
                "snapshot_id": metadata.raw_snapshot_id,
                "sha256": metadata.raw_snapshot_sha256,
            },
            "inventory_snapshot": {
                "sha256": metadata.inventory_sha256,
            },
            "output_artifact": metadata.output_artifact,
        },

        "quality_verdict": quality_verdict,
        "quality_reasons": quality_reasons,
        "failure": None,

        "cdr": {
            "input_rows": cdr.input_rows,
            "accepted_unique_rows": cdr.accepted_rows,
            "exact_duplicate_rows": cdr.duplicate_rows,
            "validation_rejected_rows": cdr.rejected_rows,
            "conflict_rows": cdr.conflict_rows,
            "conflict_event_ids": cdr.conflict_event_ids,
            "quarantine_rows": cdr.quarantine_rows,
            "validation_reason_frequencies": cdr_reasons,
        },

        "inventory": {
            "input_rows": inventory.input_rows,
            "valid_rows": (
                inventory.input_rows - inventory.rejected_rows
            ),
            "rejected_rows": inventory.rejected_rows,
            "quarantine_rows": inventory.quarantine_rows,
            "reason_code_frequencies": inventory_reasons,
        },

        "accounting": {
            "status": accounting_status,
            "input_rows": cdr.input_rows,
            "observed_classified_rows": observed_classified_rows,
            "matches": accounting_matches,
            "classification_complete": classification_complete,
        },

        "pipeline_metrics": pipeline_metrics,
    }


def _build_quarantine_storage_report(
    outcome: QuarantineStorageOutcome,
) -> dict[str, Any]:
    if not isinstance(outcome, QuarantineStorageOutcome):
        raise TypeError(
            "outcome must be QuarantineStorageOutcome"
        )

    if outcome.status not in (
        "NOT_ATTEMPTED",
        "WRITTEN",
        "FAILED",
    ):
        raise ValueError("Invalid quarantine storage status")

    if type(outcome.verified) is not bool:
        raise ValueError("verified must be bool")

    failure_report = None

    if outcome.status == "WRITTEN":
        _validate_non_empty_string(
            outcome.output_path,
            "output_path",
        )
        _validate_count(
            outcome.persisted_rows,
            "persisted_rows",
        )

        if not outcome.verified:
            raise ValueError("WRITTEN requires verified=True")

        if outcome.failure is not None:
            raise ValueError("WRITTEN cannot contain a failure")

    else:
        if (
            outcome.output_path is not None
            or outcome.persisted_rows is not None
            or outcome.verified
        ):
            raise ValueError(
                "Unconfirmed storage cannot report persisted output"
            )

        if outcome.status == "NOT_ATTEMPTED":
            if outcome.failure is not None:
                raise ValueError(
                    "NOT_ATTEMPTED cannot contain a failure"
                )

        elif outcome.status == "FAILED":
            if not isinstance(outcome.failure, FailureDetails):
                raise TypeError(
                    "FAILED requires FailureDetails"
                )

            for name in (
                "stage",
                "code",
                "message",
                "exception_type",
            ):
                _validate_non_empty_string(
                    getattr(outcome.failure, name),
                    name,
                )

            failure_report = {
                "stage": outcome.failure.stage,
                "code": outcome.failure.code,
                "message": outcome.failure.message,
                "exception_type": outcome.failure.exception_type,
            }

    return {
        "status": outcome.status,
        "output_path": outcome.output_path,
        "persisted_rows": outcome.persisted_rows,
        "verified": outcome.verified,
        "failure": failure_report,
    }


def build_failure_quality_report(
    metadata: RunMetadata,
    inventory: InventoryQualityStats | None,
    failure: FailureDetails,
    *,
    cdr_processing_status: str = "NOT_STARTED",
    inventory_quarantine_storage: QuarantineStorageOutcome | None = None,
    cdr_quarantine_storage: QuarantineStorageOutcome | None = None,
) -> dict[str, Any]:
    """
    Build a quality report for a failed Batch execution.

    Unavailable inventory statistics are represented as NULL.
    Missing statistics must not be interpreted as empty inventory.

    CDR metrics remain NULL and accounting remains INCOMPLETE.
    """

    if (
        not isinstance(cdr_processing_status, str)
        or cdr_processing_status not in (
            "NOT_STARTED",
            "FAILED",
            "COMPLETED",
        )
    ):
        raise ValueError("Invalid cdr_processing_status")

    if not isinstance(failure, FailureDetails):
        raise TypeError("failure must be FailureDetails")

    _validate_metadata(metadata)

    if metadata.execution_status != "FAILED":
        raise ValueError(
            "Failure report requires execution_status=FAILED"
        )

    if inventory is None:
        inventory_report = {
            "input_rows": None,
            "valid_rows": None,
            "rejected_rows": None,
            "quarantine_rows": None,
            "reason_code_frequencies": None,
        }
    else:
        if not isinstance(inventory, InventoryQualityStats):
            raise TypeError(
                "inventory must be InventoryQualityStats or None"
            )

        _validate_inventory_stats(inventory)

        inventory_reasons = _validate_reason_counts(
            inventory.reason_code_counts,
            "inventory_reason_code_counts",
        )

        inventory_report = {
            "input_rows": inventory.input_rows,
            "valid_rows": (
                inventory.input_rows - inventory.rejected_rows
            ),
            "rejected_rows": inventory.rejected_rows,
            "quarantine_rows": inventory.quarantine_rows,
            "reason_code_frequencies": inventory_reasons,
        }

    for name in (
        "stage",
        "code",
        "message",
        "exception_type",
    ):
        _validate_non_empty_string(
            getattr(failure, name),
            name,
        )

    quality_reasons = [
        "BATCH_EXECUTION_FAILED"
    ]

    if inventory is not None:
        if inventory.input_rows == 0:
            quality_reasons.append(
                "EMPTY_CELL_INVENTORY"
            )

        if inventory.rejected_rows > 0:
            quality_reasons.append(
                "INVALID_CELL_INVENTORY"
            )

    if failure.code not in quality_reasons:
        quality_reasons.append(failure.code)

    if inventory_quarantine_storage is None:
        inventory_quarantine_storage = QuarantineStorageOutcome()

    storage_report = _build_quarantine_storage_report(
        inventory_quarantine_storage
    )

    if cdr_quarantine_storage is None:
        cdr_quarantine_storage = QuarantineStorageOutcome()
    cdr_storage_report = _build_quarantine_storage_report(cdr_quarantine_storage)
    if (
        cdr_processing_status == "NOT_STARTED"
        and cdr_quarantine_storage.status != "NOT_ATTEMPTED"
    ):
        raise ValueError("CDR quarantine storage requires CDR processing to have started")

    if (
        inventory is not None
        and inventory_quarantine_storage.status == "WRITTEN"
        and inventory_quarantine_storage.persisted_rows
        != inventory.quarantine_rows
    ):
        raise ValueError(
            "Persisted inventory quarantine count mismatch"
        )

    return {
        "report_schema_version": REPORT_SCHEMA_VERSION,

        "run": {
            "dataset": metadata.dataset,
            "batch_contract_version": "1.7",
            "run_id": metadata.run_id,
            "attempt_id": metadata.attempt_id,
            "execution_status": "FAILED",
            "started_at_utc": metadata.started_at_utc,
            "completed_at_utc": metadata.completed_at_utc,
            "duration_sec": float(metadata.duration_sec),
            "spark_version": metadata.spark_version,

            "scope": {
                "start_utc": metadata.scope_start_utc,
                "end_utc": metadata.scope_end_utc,
            },

            "raw_snapshot": {
                "snapshot_id": metadata.raw_snapshot_id,
                "sha256": metadata.raw_snapshot_sha256,
            },

            "inventory_snapshot": {
                "sha256": metadata.inventory_sha256,
            },

            "output_artifact": metadata.output_artifact,
        },

        "quality_verdict": "FAIL",
        "quality_reasons": quality_reasons,

        "failure": {
            "stage": failure.stage,
            "code": failure.code,
            "message": failure.message,
            "exception_type": failure.exception_type,
        },

        "cdr": {
            "processing_status": cdr_processing_status,
            "input_rows": None,
            "accepted_unique_rows": None,
            "exact_duplicate_rows": None,
            "validation_rejected_rows": None,
            "conflict_rows": None,
            "conflict_event_ids": None,
            "quarantine_rows": None,
            "validation_reason_frequencies": None,
        },

        "inventory": inventory_report,

        "quarantine_storage": {
            "inventory": storage_report,
            "cdr": cdr_storage_report,
        },

        "accounting": {
            "status": "INCOMPLETE",
            "input_rows": None,
            "observed_classified_rows": None,
            "matches": None,
            "classification_complete": False,
        },

        "pipeline_metrics": {
            "run_id": metadata.run_id,
            "pipeline_type": "batch",
            "input_rows": None,
            "valid_rows": None,
            "duplicate_rows": None,
            "rejected_rows": None,
            "duration_sec": float(metadata.duration_sec),
            "status": "FAILED",
            "kafka_lag": None,
        },
    }


def write_quality_report(
    report: Mapping[str, Any],
    output_path: str | Path,
) -> str:
    """
    Write JSON atomically using a temporary file and os.replace.
    """

    if not isinstance(report, Mapping):
        raise TypeError("report must be a mapping")

    destination = Path(output_path).expanduser().resolve()

    destination.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    temporary_path = None

    try:
        with tempfile.NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            dir=destination.parent,
            prefix=f".{destination.name}.",
            suffix=".tmp",
            delete=False,
        ) as temporary_file:

            temporary_path = Path(temporary_file.name)

            json.dump(
                report,
                temporary_file,
                ensure_ascii=False,
                indent=2,
                allow_nan=False,
            )

            temporary_file.write("\n")
            temporary_file.flush()
            os.fsync(temporary_file.fileno())

        os.replace(
            temporary_path,
            destination,
        )

    except Exception:
        if temporary_path is not None:
            temporary_path.unlink(missing_ok=True)
        raise

    return str(destination)
