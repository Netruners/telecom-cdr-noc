"""Local POSIX run identity and attempt reservation for the complete Batch API.

The caller must keep report_root stable across retries. flock serializes a
dataset/run_id and is released by the OS on process exit; the lock file is
deliberately retained. Each attempt ID is single use, even after interruption.
These are local-filesystem guarantees, not distributed locking or backfill.
"""

from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
import fcntl
import json
from pathlib import Path
from typing import Iterator

from batch.quality_report import _parse_utc, write_quality_report
from batch.quarantine_storage import _validate_path_component


@dataclass(frozen=True)
class RunAttempt:
    observed_at_utc: str
    report_path: Path


@contextmanager
def reserve_attempt(
    *,
    report_root: str | Path,
    dataset: str,
    run_id: str,
    attempt_id: str,
    identity: dict[str, str],
    existing_output_paths: tuple[Path, ...],
) -> Iterator[RunAttempt]:
    """Bind one immutable run identity; never overwrite an earlier attempt."""
    for name, value in (("dataset", dataset), ("run_id", run_id), ("attempt_id", attempt_id)):
        _validate_path_component(value, name)
    root = Path(report_root).expanduser().resolve()
    run_dir = root / f"dataset={dataset}" / f"run_id={run_id}"
    run_dir.mkdir(parents=True, exist_ok=True)
    with (run_dir / ".run.lock").open("a", encoding="utf-8") as lock:
        try:
            fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise RuntimeError("This run_id already has an active attempt") from exc
        try:
            manifest_path = run_dir / "run.json"
            if manifest_path.exists():
                manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
                if (
                    not isinstance(manifest, dict)
                    or manifest.get("state_schema_version") != 1
                    or manifest.get("identity") != identity
                ):
                    raise ValueError("Run identity changed; use a new run_id")
                observed_at = manifest.get("observed_at_utc")
                _parse_utc(observed_at, "observed_at_utc")
            else:
                # Earlier low-level APIs did not create run state. Do not guess
                # their timestamps or adopt an unbound existing artifact.
                if any(path.exists() for path in existing_output_paths):
                    raise FileExistsError("Existing quarantine has no run manifest; use a new run_id")
                observed_at = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
                write_quality_report(
                    {"state_schema_version": 1, "identity": identity,
                     "observed_at_utc": observed_at},
                    manifest_path,
                )

            attempt_dir = run_dir / "attempts" / f"attempt_id={attempt_id}"
            attempt_dir.parent.mkdir(exist_ok=True)
            try:
                attempt_dir.mkdir()
            except FileExistsError as exc:
                raise FileExistsError("attempt_id already used; supply a new attempt_id") from exc
            yield RunAttempt(observed_at, attempt_dir / "quality_report.json")
        finally:
            fcntl.flock(lock.fileno(), fcntl.LOCK_UN)
