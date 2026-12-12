"""
Persistent SQLite staging buffer for closed-window publication (I-01, I-11, I-12).
Holds deduplicated events until their 1-minute UTC window is closed by Spark's watermark
(window_start + 60s <= watermark), then publishes each closed minute with a stable publication_id.
"""

import sqlite3
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, List, Optional, Tuple


class ClosedWindowBuffer:
    """SQLite-backed buffer that releases only closed 1-minute windows."""

    def __init__(self, db_path: str):
        Path(db_path).parent.mkdir(parents=True, exist_ok=True)
        self.conn = sqlite3.connect(db_path, check_same_thread=False)
        self.conn.execute("PRAGMA journal_mode=WAL;")
        self.conn.execute("PRAGMA synchronous=NORMAL;")
        self._init_schema()

    def _init_schema(self) -> None:
        self.conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS buffered_events (
                event_id TEXT PRIMARY KEY,
                window_start_epoch INTEGER NOT NULL,
                subscriber_id TEXT NOT NULL,
                cell_id TEXT NOT NULL,
                region_id TEXT NOT NULL,
                start_ts TEXT NOT NULL,
                end_ts TEXT NOT NULL,
                window_start TEXT NOT NULL,
                outcome TEXT NOT NULL,
                schema_version INTEGER NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_buf_win ON buffered_events (window_start_epoch);

            CREATE TABLE IF NOT EXISTS published_windows (
                pub_id INTEGER PRIMARY KEY AUTOINCREMENT,
                window_start_epoch INTEGER NOT NULL UNIQUE,
                published INTEGER NOT NULL DEFAULT 0
            );
            """
        )
        self.conn.commit()

    def add_events(self, rows: List[Tuple[Any, ...]]) -> int:
        """Stage deduplicated events idempotently (keyed by event_id)."""
        if not rows:
            return 0
        with self.conn:
            self.conn.executemany(
                """
                INSERT OR IGNORE INTO buffered_events (
                    event_id, window_start_epoch, subscriber_id, cell_id, region_id,
                    start_ts, end_ts, window_start, outcome, schema_version
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                rows,
            )
        return len(rows)

    def _get_or_create_pub_id(self, win_epoch: int) -> Tuple[int, bool]:
        with self.conn:
            self.conn.execute(
                "INSERT OR IGNORE INTO published_windows (window_start_epoch, published) VALUES (?, 0)",
                (win_epoch,),
            )
        cur = self.conn.execute(
            "SELECT pub_id, published FROM published_windows WHERE window_start_epoch = ?",
            (win_epoch,),
        )
        pub_id, published = cur.fetchone()
        return int(pub_id), bool(published)

    def publish_closed(
        self,
        watermark_dt: Optional[datetime],
        publish_fn: Callable[[List[Tuple[Any, ...]], int], None],
        pace_seconds: float = 0.0,
    ) -> Tuple[int, int]:
        """
        Publish all buffered windows where window_start + 60s <= watermark_dt.
        Returns (last_published_id, total_rows_published).
        """
        if watermark_dt is None:
            return self.last_published_id(), 0

        wm_epoch = int(watermark_dt.astimezone(timezone.utc).timestamp())
        closed_cutoff_epoch = wm_epoch - 60

        cur = self.conn.execute(
            """
            SELECT DISTINCT window_start_epoch
            FROM buffered_events
            WHERE window_start_epoch <= ?
            ORDER BY window_start_epoch ASC
            """,
            (closed_cutoff_epoch,),
        )
        closed_epochs = [int(r[0]) for r in cur.fetchall()]
        if not closed_epochs:
            return self.last_published_id(), 0

        last_pub_id = self.last_published_id()
        total_published = 0

        for idx, win_epoch in enumerate(closed_epochs):
            pub_id, already_published = self._get_or_create_pub_id(win_epoch)
            rows = self.conn.execute(
                """
                SELECT event_id, subscriber_id, cell_id, region_id,
                       start_ts, end_ts, window_start, outcome, schema_version
                FROM buffered_events
                WHERE window_start_epoch = ?
                """,
                (win_epoch,),
            ).fetchall()

            if rows and not already_published:
                publish_fn(rows, pub_id)
                total_published += len(rows)

            with self.conn:
                self.conn.execute(
                    "UPDATE published_windows SET published = 1 WHERE pub_id = ?",
                    (pub_id,),
                )
                self.conn.execute(
                    "DELETE FROM buffered_events WHERE window_start_epoch = ?",
                    (win_epoch,),
                )
            last_pub_id = max(last_pub_id, pub_id)

            if pace_seconds > 0 and idx < len(closed_epochs) - 1:
                time.sleep(pace_seconds)

        return last_pub_id, total_published

    def last_published_id(self) -> int:
        row = self.conn.execute(
            "SELECT COALESCE(MAX(pub_id), 0) FROM published_windows WHERE published = 1"
        ).fetchone()
        return int(row[0]) if row else 0

    def pending_count(self) -> int:
        row = self.conn.execute("SELECT COUNT(*) FROM buffered_events").fetchone()
        return int(row[0]) if row else 0

    def close(self) -> None:
        self.conn.close()
