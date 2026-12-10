"""Read-only baseline profiling for the CDR project (Phase 01)."""
import argparse
import csv
import gzip
import hashlib
import json
import math
import os
import subprocess
import sys
import tempfile
from collections import Counter
from datetime import datetime, timedelta, timezone
from pathlib import Path
from statistics import mean, median

SCHEMA = {"event_id": str, "subscriber_id": str, "cell_id": str,
          "start_ts": str, "end_ts": str, "outcome": str, "schema_version": int}
INVENTORY_FIELDS = ["cell_id", "region_id", "technology", "capacity_mbps", "active"]
OUTCOMES = ("COMPLETED", "DROPPED", "FAILED")
REGIONS = {"R1", "R2", "R3", "R4"}
SCOPE_START = datetime(2026, 1, 1, tzinfo=timezone.utc)
# Baseline acceptance references, not observed results.
BASELINES = {
    "dev": dict(rows=10000, cells=20, minutes=20, windows=400,
                outcomes=dict(zip(OUTCOMES, (9474, 247, 279))),
                max_disorder=239, calls_per_window=25),
    "standard": dict(rows=1000000, cells=200, minutes=100, windows=20000,
                     outcomes=dict(zip(OUTCOMES, (954615, 20053, 25332))),
                     max_disorder=119),
}
SOURCE_FILES = ("MANIFEST.json", "cdr.jsonl.gz", "cell_inventory.csv",
                "quality_fixture.jsonl", "telemetry_optional.csv.gz")


def sha256(path):
    with path.open("rb") as file:
        return hashlib.file_digest(file, "sha256").hexdigest()


def parse_timestamp(value):
    if type(value) is not str:
        raise ValueError("Expected timestamp string")
    result = datetime.fromisoformat(value.replace("Z", "+00:00") if value.endswith("Z") else value)
    if result.utcoffset() != timedelta(0):
        raise ValueError("Expected explicit UTC offset")
    return result.astimezone(timezone.utc)


def percentage(numerator, denominator):
    return 100 * numerator / denominator if denominator else None


def profile_inventory(path):
    cells, regions, technologies, capacities, active, issues = (Counter() for _ in range(6))
    lookup = {}
    total = invalid = 0
    with path.open(encoding="utf-8", newline="") as file:
        reader = csv.DictReader(file, strict=True)
        if reader.fieldnames != INVENTORY_FIELDS:
            raise ValueError("Unexpected inventory header")
        for row in reader:
            total += 1
            errors = []
            if None in row or any(v is None or not v.strip() for v in row.values()):
                errors.append("INCOMPLETE_ROW")
            else:
                cells[row["cell_id"]] += 1
                if row["region_id"] not in REGIONS:
                    errors.append("INVALID_REGION")
                if row["technology"] not in {"4G", "5G"}:
                    errors.append("INVALID_TECHNOLOGY")
                if row["active"] not in {"true", "false"}:
                    errors.append("INVALID_ACTIVE")
                try:
                    capacity = float(row["capacity_mbps"])
                    if not math.isfinite(capacity) or capacity <= 0:
                        raise ValueError("Invalid capacity")
                except (ValueError, TypeError):
                    errors.append("INVALID_CAPACITY")
            if errors:
                invalid += 1
                issues.update(errors)
                continue
            lookup[row["cell_id"]] = row["region_id"]
            regions[row["region_id"]] += 1
            technologies[row["technology"]] += 1
            capacities[row["capacity_mbps"]] += 1
            active[row["active"]] += 1
    result = {"rows": total, "unique_cells": len(cells), "invalid_rows": invalid,
              "duplicate_rows": sum(n - 1 for n in cells.values()), "issues": dict(issues),
              "cells_per_region": dict(regions), "technology": dict(technologies),
              "capacity_mbps": dict(capacities), "active": dict(active)}
    return result, lookup


def structural_issues(record):
    issues = []
    for field, expected in SCHEMA.items():
        if field not in record:
            issues.append(f"MISSING:{field}")
        elif record[field] is None:
            issues.append(f"NULL:{field}")
        elif type(record[field]) is not expected:
            issues.append(f"TYPE:{field}")
        elif expected is str and not record[field].strip():
            issues.append(f"EMPTY:{field}")
    issues.extend(f"EXTRA:{field}" for field in sorted(set(record) - SCHEMA.keys()))
    return issues


def profile_cdr(path, lookup, minutes):
    ids, subscribers, unknown_cells = set(), set(), set()
    outcomes, cells, regions, minute_counts, windows, issues, zero_outcomes = (Counter() for _ in range(7))
    total = parsed = structural_bad = semantic_bad = duplicates = disorder_rows = unknown_rows = 0
    min_end = max_end = None
    max_disorder = 0.0
    durations = []
    scope_end = SCOPE_START + timedelta(minutes=minutes)
    with gzip.open(path, "rt", encoding="utf-8") as file:
        for line in file:
            total += 1
            try:
                record = json.loads(line)
                if not isinstance(record, dict):
                    raise ValueError("Expected object")
            except ValueError:
                structural_bad += 1
                issues["MALFORMED_JSON_OR_OBJECT"] += 1
                continue
            parsed += 1
            errors = structural_issues(record)
            if errors:
                structural_bad += 1
                issues.update(errors)
                continue
            errors = []
            if record["schema_version"] != 1:
                errors.append("UNSUPPORTED_SCHEMA")
            if record["outcome"] not in OUTCOMES:
                errors.append("INVALID_OUTCOME")
            cell = record["cell_id"]
            if cell not in lookup:
                errors.append("UNKNOWN_CELL")
                unknown_cells.add(cell)
                unknown_rows += 1
            try:
                start = parse_timestamp(record["start_ts"])
                end = parse_timestamp(record["end_ts"])
            except ValueError:
                errors.append("BAD_TIMESTAMP")
            else:
                if start > end:
                    errors.append("INVALID_TIME_ORDER")
                if not SCOPE_START <= end < scope_end:
                    errors.append("OUT_OF_RANGE")
            if errors:
                semantic_bad += 1
                issues.update(errors)
                continue
            # Count all quality-passing rows; duplicates cause baseline failure.
            event_id = record["event_id"]
            duplicates += int(event_id in ids)
            ids.add(event_id)
            subscribers.add(record["subscriber_id"])
            outcomes[record["outcome"]] += 1
            cells[cell] += 1
            regions[lookup[cell]] += 1
            duration = (end - start).total_seconds()
            durations.append(duration)
            if duration == 0:
                zero_outcomes[record["outcome"]] += 1
            if max_end is not None and end < max_end:
                disorder_rows += 1
                max_disorder = max(max_disorder, (max_end - end).total_seconds())
            min_end = end if min_end is None else min(min_end, end)
            max_end = end if max_end is None else max(max_end, end)
            minute = end.replace(second=0, microsecond=0)
            minute_counts[minute] += 1
            windows[(cell, minute)] += 1
    completed, dropped, failed = (outcomes[o] for o in OUTCOMES)
    established = completed + dropped
    profiled_rows = sum(outcomes.values())
    return {
        "total_rows": total, "parsed_rows": parsed, "structural_issue_rows": structural_bad,
        "semantic_issue_rows": semantic_bad, "issues": dict(issues),
        "profiled_rows": profiled_rows, "unique_event_ids": len(ids),
        "duplicate_event_rows": duplicates, "unique_subscribers": len(subscribers),
        "schema_versions": {"1": profiled_rows} if profiled_rows else {},
        "outcomes": {o: outcomes[o] for o in OUTCOMES}, "established": established,
        "drop_rate_pct": percentage(dropped, established),
        "fail_rate_pct": percentage(failed, profiled_rows),
        "unknown_cells": sorted(unknown_cells), "unknown_cell_rows": unknown_rows,
        "unused_inventory_cells": sorted(set(lookup) - cells.keys()),
        "calls_per_cell": dict(cells), "calls_per_region": dict(regions),
        "min_end_ts": min_end.isoformat() if min_end else None,
        "max_end_ts": max_end.isoformat() if max_end else None,
        "duration_sec": {"min": min(durations, default=None), "max": max(durations, default=None),
                         "mean": mean(durations) if durations else None,
                         "median": median(durations) if durations else None,
                         "zero_by_outcome": dict(zero_outcomes)},
        "out_of_order_rows": disorder_rows, "max_out_of_order_sec": max_disorder,
        "unique_minutes": len(minute_counts), "unique_cell_minute_windows": len(windows),
        "calls_per_minute": {k.isoformat(): v for k, v in sorted(minute_counts.items())},
        "min_calls_per_window": min(windows.values(), default=0),
        "max_calls_per_window": max(windows.values(), default=0),
        "count_consistency": total == structural_bad + semantic_bad + profiled_rows,
        "identity_consistency": profiled_rows == len(ids) + duplicates,
        "window_consistency": sum(windows.values()) == profiled_rows,
        "region_consistency": sum(regions.values()) == profiled_rows,
    }


def acceptance(inventory, cdr, fixture_rows, baseline):
    checks = {
        "inventory_count": inventory["rows"] == inventory["unique_cells"] == baseline["cells"],
        "inventory_quality": inventory["invalid_rows"] == inventory["duplicate_rows"] == 0,
        "region_coverage": set(inventory["cells_per_region"]) == REGIONS,
        "input_count": cdr["total_rows"] == baseline["rows"],
        "structural_quality": cdr["structural_issue_rows"] == 0,
        "semantic_quality": cdr["semantic_issue_rows"] == 0,
        "unique_events": cdr["unique_event_ids"] == baseline["rows"] and cdr["duplicate_event_rows"] == 0,
        "outcomes": cdr["outcomes"] == baseline["outcomes"],
        "cell_coverage": len(cdr["calls_per_cell"]) == baseline["cells"] and not cdr["unknown_cells"] and not cdr["unused_inventory_cells"],
        "minute_coverage": cdr["unique_minutes"] == baseline["minutes"],
        "window_coverage": cdr["unique_cell_minute_windows"] == baseline["windows"],
        "disorder_reference": cdr["max_out_of_order_sec"] == baseline["max_disorder"],
        "fixture_count": fixture_rows == 5,
    }
    checks.update({key: cdr[key] for key in ("count_consistency", "identity_consistency", "window_consistency", "region_consistency")})
    if "calls_per_window" in baseline:
        checks["uniform_window_counts"] = cdr["min_calls_per_window"] == cdr["max_calls_per_window"] == baseline["calls_per_window"]
    return checks


def write_report(path, report):
    # Atomic replacement prevents a reader from seeing a partially written JSON file.
    path.parent.mkdir(parents=True, exist_ok=True)
    temp_path = None
    try:
        with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=path.parent, delete=False) as file:
            temp_path = Path(file.name)
            json.dump(report, file, indent=2, sort_keys=True, ensure_ascii=False, allow_nan=False)
            file.write("\n")
        os.replace(temp_path, path)
    finally:
        if temp_path is not None:
            temp_path.unlink(missing_ok=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dataset", required=True, choices=sorted(BASELINES))
    parser.add_argument("--root", type=Path, default=Path.cwd(), help="Project root")
    args = parser.parse_args()
    root = args.root.resolve()
    raw = root / "data" / "raw" / args.dataset
    output = root / "reports" / args.dataset
    output.mkdir(parents=True, exist_ok=True)
    report_path = output / "profile.json"
    report = {"dataset": args.dataset, "status": "RUNNING", "checks": {}}
    write_report(report_path, report)
    try:
        before = {name: sha256(raw / name) for name in SOURCE_FILES}
        # Reuse the existing verifier and preserve its exact output.
        with (output / "integrity_check.log").open("w", encoding="utf-8") as log:
            result = subprocess.run([sys.executable, str(root / "tools" / "verify_integrity.py"), str(raw)],
                                    cwd=root, stdout=log, stderr=subprocess.STDOUT, check=False)
        report["integrity_exit_code"] = result.returncode
        report["checks"]["manifest_integrity"] = result.returncode == 0
        if result.returncode:
            raise ValueError("Manifest verification failed; see integrity_check.log")
        report["source_sha256"] = before
        inventory, lookup = profile_inventory(raw / "cell_inventory.csv")
        report["inventory"] = inventory
        if inventory["invalid_rows"] or inventory["duplicate_rows"] or not lookup:
            raise ValueError("Inventory quality failure; no unambiguous lookup")
        baseline = BASELINES[args.dataset]
        report["expected_baseline"] = baseline
        report["cdr"] = profile_cdr(raw / "cdr.jsonl.gz", lookup, baseline["minutes"])
        with (raw / "quality_fixture.jsonl").open(encoding="utf-8") as file:
            report["fixture_rows"] = sum(1 for _ in file)
        report["checks"].update(acceptance(inventory, report["cdr"], report["fixture_rows"], baseline))
        report["checks"]["snapshot_unchanged"] = before == {name: sha256(raw / name) for name in SOURCE_FILES}
        report["status"] = "PASS" if all(report["checks"].values()) else "FAIL"
    except Exception as exc:
        report["status"] = "FAIL"
        report["error"] = f"{type(exc).__name__}: {exc}"
    write_report(report_path, report)
    for name, passed in report["checks"].items():
        print(f"{name}: {'PASS' if passed else 'FAIL'}")
    if "error" in report:
        print(report["error"], file=sys.stderr)
    print(f"Status: {report['status']}")
    print(f"Report: {report_path}")
    return 0 if report["status"] == "PASS" else 1


if __name__ == "__main__":
    sys.exit(main())
