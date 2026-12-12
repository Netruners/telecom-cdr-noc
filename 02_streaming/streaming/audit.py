"""
Independent pre-watermark Audit Store for CDR Streaming (I-07).

Maintains an idempotent per-Spark-batch SQLite ledger so that:
- `valid_rows`     = unique valid events (by event_id, pre-watermark)
- `duplicate_rows` = repeated valid events (same event_id seen before)
- `rejected_rows`  = invalid schema/field/inventory records
- `input_rows`     = valid_rows + duplicate_rows + rejected_rows

Because this query runs BEFORE Spark's watermark/dropDuplicates state operator,
late events dropped by watermark state are never misclassified as duplicates or
rejected rows, and Spark micro-batch retries on the same batch_id are ignored.
"""

from __future__ import annotations

import logging
import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, Iterable, List, Tuple

logger = logging.getLogger(__name__)


class StreamAuditStore:
    """SQLite-backed idempotent pre-watermark audit ledger."""

    def __init__(self, db_path: str) -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._conn = sqlite3.connect(str(self.db_path), timeout=30.0, check_same_thread=False)
        self._conn.execute("PRAGMA journal_mode=WAL;")
        self._conn.execute("PRAGMA synchronous=NORMAL;")
        self._init_schema()

    def _init_schema(self) -> None:
        with self._conn:
            self._conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS seen_events (
                    event_id TEXT PRIMARY KEY,
                    first_batch_id INTEGER NOT NULL
                );
                CREATE TABLE IF NOT EXISTS batch_ledger (
                    batch_id INTEGER PRIMARY KEY,
                    input_rows INTEGER NOT NULL,
                    valid_rows INTEGER NOT NULL,
                    duplicate_rows INTEGER NOT NULL,
                    rejected_rows INTEGER NOT NULL,
                    recorded_at TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS rejected_events (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    batch_id INTEGER NOT NULL,
                    reason TEXT,
                    raw_payload TEXT
                );
                """
            )

    def record_microbatch(
        self,
        batch_id: int,
        valid_event_ids: Iterable[str],
        rejected_rows: Iterable[Tuple[str, str]] = (),
    ) -> Dict[str, int]:
        """Atomically record a Spark micro-batch. Retries on the same batch_id are no-ops."""
        cur = self._conn.cursor()
        existing = cur.execute(
            "SELECT input_rows, valid_rows, duplicate_rows, rejected_rows "
            "FROM batch_ledger WHERE batch_id = ?",
            (int(batch_id),),
        ).fetchone()
        if existing is not None:
            logger.debug("Audit batch %d already committed; skipping retry", batch_id)
            return {
                "input_rows": int(existing[0]),
                "valid_rows": int(existing[1]),
                "duplicate_rows": int(existing[2]),
                "rejected_rows": int(existing[3]),
            }

        valid_count = 0
        dup_count = 0
        rejected_list: List[Tuple[int, str, str]] = []

        with self._conn:
            for eid in valid_event_ids:
                if not eid:
                    continue
                res = self._conn.execute(
                    "INSERT OR IGNORE INTO seen_events (event_id, first_batch_id) VALUES (?, ?)",
                    (str(eid), int(batch_id)),
                )
                if res.rowcount == 1:
                    valid_count += 1
                else:
                    dup_count += 1

            for reason, payload in rejected_rows:
                rejected_list.append((int(batch_id), str(reason or ""), str(payload or "")))

            if rejected_list:
                self._conn.executemany(
                    "INSERT INTO rejected_events (batch_id, reason, raw_payload) VALUES (?, ?, ?)",
                    rejected_list,
                )

            rejected_count = len(rejected_list)
            input_count = valid_count + dup_count + rejected_count
            now_utc = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
            self._conn.execute(
                "INSERT INTO batch_ledger "
                "(batch_id, input_rows, valid_rows, duplicate_rows, rejected_rows, recorded_at) "
                "VALUES (?, ?, ?, ?, ?, ?)",
                (int(batch_id), input_count, valid_count, dup_count, rejected_count, now_utc),
            )

        return {
            "input_rows": input_count,
            "valid_rows": valid_count,
            "duplicate_rows": dup_count,
            "rejected_rows": rejected_count,
        }

    def get_counts(self) -> Dict[str, int]:
        """Return exact cumulative pre-watermark counts across all committed batches."""
        row = self._conn.execute(
            "SELECT COALESCE(SUM(input_rows), 0), COALESCE(SUM(valid_rows), 0), "
            "COALESCE(SUM(duplicate_rows), 0), COALESCE(SUM(rejected_rows), 0) "
            "FROM batch_ledger"
        ).fetchone()
        return {
            "input_rows": int(row[0]),
            "valid_rows": int(row[1]),
            "duplicate_rows": int(row[2]),
            "rejected_rows": int(row[3]),
        }

    def committed_batches(self) -> int:
        row = self._conn.execute("SELECT COUNT(*) FROM batch_ledger").fetchone()
        return int(row[0])

    def close(self) -> None:
        self._conn.close()
