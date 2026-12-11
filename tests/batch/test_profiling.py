"""Small synthetic tests; no real project data is modified."""
import gzip
import json
import tempfile
import unittest
from pathlib import Path

from batch.profiling import (
    parse_timestamp, percentage, profile_cdr, profile_inventory,
    structural_issues, write_report,
)


def event(**changes):
    return {"event_id": "E1", "subscriber_id": "S1", "cell_id": "CELL0001",
            "start_ts": "2025-12-31T23:59:50Z", "end_ts": "2026-01-01T00:00:00Z",
            "outcome": "COMPLETED", "schema_version": 1, **changes}


class ProfilingTests(unittest.TestCase):
    def test_timestamp_and_zero_denominator(self):
        self.assertEqual(parse_timestamp("2026-01-01T00:00:00Z").isoformat(), "2026-01-01T00:00:00+00:00")
        for invalid in ("2026-01-01T00:00:00", "2026-01-01T00:00:00+01:00", "invalid", None):
            with self.assertRaises(ValueError):
                parse_timestamp(invalid)
        self.assertIsNone(percentage(0, 0))

    def test_exact_schema(self):
        self.assertEqual(structural_issues(event()), [])
        self.assertIn("TYPE:schema_version", structural_issues(event(schema_version=True)))
        self.assertIn("NULL:cell_id", structural_issues(event(cell_id=None)))
        self.assertIn("EMPTY:subscriber_id", structural_issues(event(subscriber_id="  ")))
        row = event(extra=1)
        del row["outcome"]
        self.assertEqual(set(structural_issues(row)), {"MISSING:outcome", "EXTRA:extra"})

    def test_profile_counts_and_boundaries(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "sample.jsonl.gz"
            rows = [event(), event(),
                    event(event_id="E2", end_ts="2026-01-01T00:01:00Z"),
                    event(event_id="E3", outcome="FAILED", start_ts="2026-01-01T00:00:00Z"),
                    event(event_id="BAD1", cell_id="UNKNOWN"),
                    event(event_id="BAD2", start_ts="2099-01-01T00:00:00Z"),
                    event(event_id="BAD3", schema_version=99),
                    event(event_id="BAD4", end_ts="2026-01-01T00:20:00Z")]
            with gzip.open(path, "wt", encoding="utf-8") as file:
                for row in rows:
                    file.write(json.dumps(row) + "\n")
                file.write("not json\n")
            result = profile_cdr(path, {"CELL0001": "R1"}, 20)
            self.assertEqual(result["total_rows"], 9)
            self.assertEqual(result["profiled_rows"], 4)
            self.assertEqual(result["unique_event_ids"], 3)
            self.assertEqual(result["duplicate_event_rows"], 1)
            self.assertEqual(result["semantic_issue_rows"], 4)
            self.assertEqual(result["structural_issue_rows"], 1)
            self.assertEqual(result["max_out_of_order_sec"], 60)
            self.assertEqual(result["unique_cell_minute_windows"], 2)
            self.assertEqual(result["duration_sec"]["zero_by_outcome"], {"FAILED": 1})
            self.assertTrue(result["count_consistency"])
            self.assertTrue(result["window_consistency"])

    def test_inventory_duplicate_and_bad_capacity(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "inventory.csv"
            path.write_text("cell_id,region_id,technology,capacity_mbps,active\n"
                            "CELL0001,R1,4G,200,true\nCELL0001,R2,4G,200,true\n"
                            "CELL0002,R2,5G,nan,true\n", encoding="utf-8")
            result, _ = profile_inventory(path)
            self.assertEqual(result["duplicate_rows"], 1)
            self.assertEqual(result["invalid_rows"], 1)
            self.assertEqual(result["issues"], {"INVALID_CAPACITY": 1})

    def test_report_replacement(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "profile.json"
            write_report(path, {"status": "PASS"})
            write_report(path, {"status": "FAIL"})
            self.assertEqual(json.loads(path.read_text()), {"status": "FAIL"})
            self.assertEqual(list(path.parent.iterdir()), [path])


if __name__ == "__main__":
    unittest.main()
