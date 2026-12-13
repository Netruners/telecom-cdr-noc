"""Durable staging and single-owner publication of committed closed windows."""
import math
import sqlite3
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, List, Optional, Tuple


class ClosedWindowBuffer:
    def __init__(self, db_path: str):
        Path(db_path).parent.mkdir(parents=True, exist_ok=True)
        self.lock = threading.RLock()
        self.conn = sqlite3.connect(db_path, check_same_thread=False, timeout=60)
        self.conn.execute('PRAGMA journal_mode=WAL')
        self.conn.execute('PRAGMA synchronous=FULL')
        self.conn.executescript('''
            CREATE TABLE IF NOT EXISTS buffered_events (
                event_id TEXT PRIMARY KEY, window_start_epoch INTEGER NOT NULL,
                subscriber_id TEXT NOT NULL, cell_id TEXT NOT NULL, region_id TEXT NOT NULL,
                start_ts TEXT NOT NULL, end_ts TEXT NOT NULL, window_start TEXT NOT NULL,
                outcome TEXT NOT NULL, schema_version INTEGER NOT NULL,
                spark_batch_id INTEGER NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_buf_win ON buffered_events(window_start_epoch);
            CREATE TABLE IF NOT EXISTS published_windows (
                pub_id INTEGER PRIMARY KEY AUTOINCREMENT,
                window_start_epoch INTEGER NOT NULL UNIQUE,
                published INTEGER NOT NULL DEFAULT 0, published_at REAL
            );
            CREATE TABLE IF NOT EXISTS staged_batches (batch_id INTEGER PRIMARY KEY);
        ''')
        # Old buffers cannot establish which Spark batch owns an event. Never guess.
        if ('spark_batch_id' not in {r[1] for r in self.conn.execute('PRAGMA table_info(buffered_events)')}
                or 'published_at' not in {r[1] for r in self.conn.execute('PRAGMA table_info(published_windows)')}):
            self.conn.close()
            raise RuntimeError('Legacy window buffer: start a fresh run_id with the patched image')
        self.conn.commit()

    def add_events(self, rows: List[Tuple[Any, ...]], spark_batch_id: int) -> int:
        """Stage the whole Spark batch atomically, including empty batches."""
        with self.lock, self.conn:
            if self.conn.execute('SELECT 1 FROM staged_batches WHERE batch_id=?', (spark_batch_id,)).fetchone():
                return 0
            for row in rows:
                if self.conn.execute('SELECT 1 FROM published_windows WHERE window_start_epoch=? AND published=1', (row[1],)).fetchone():
                    raise RuntimeError('Spark emitted an event into an already published window')
                self.conn.execute('''INSERT OR IGNORE INTO buffered_events VALUES (?,?,?,?,?,?,?,?,?,?,?)''', (*row, spark_batch_id))
            self.conn.execute('INSERT INTO staged_batches VALUES (?)', (spark_batch_id,))
        return len(rows)

    def publish_closed(self, watermark_dt: Optional[datetime],
                       publish_fn: Callable[[List[Tuple[Any, ...]], int], None],
                       pace_seconds: float = 0.0, *, committed_batch_id: int,
                       clock=time.time) -> Tuple[int, int]:
        """Publish at most one chronological minute. Caller polls independently of Spark.

        Nonblocking pacing spans calls and restarts. Keep the local writer lock only
        during selection, sink insert/marker, and ledger update (not during pacing).
        """
        if not math.isfinite(pace_seconds) or pace_seconds < 0:
            raise ValueError('Invalid publication interval')
        with self.lock:
            last_id = self.last_published_id()
            if watermark_dt is None:
                return last_id, 0
            cutoff = int(watermark_dt.timestamp()) - 60
            if not self.conn.execute('SELECT 1 FROM staged_batches WHERE batch_id=?', (committed_batch_id,)).fetchone():
                raise RuntimeError('Committed Spark batch has no durable staging record')
            row = self.conn.execute('SELECT MIN(window_start_epoch) FROM buffered_events WHERE window_start_epoch<=?', (cutoff,)).fetchone()
            if row[0] is None:
                return last_id, 0
            win = int(row[0])
            if self.conn.execute('SELECT 1 FROM buffered_events WHERE window_start_epoch=? AND spark_batch_id>?', (win, committed_batch_id)).fetchone():
                return last_id, 0  # Do not publish a partial or uncommitted minute.
            last = self.conn.execute('SELECT MAX(published_at) FROM published_windows WHERE published=1').fetchone()[0]
            if pace_seconds > 0 and last is not None and clock() - last < pace_seconds:
                return last_id, 0
            entry = self.conn.execute('SELECT pub_id,published FROM published_windows WHERE window_start_epoch=?', (win,)).fetchone()
            if entry is None:
                with self.conn:
                    cur = self.conn.execute('INSERT INTO published_windows(window_start_epoch,published) VALUES (?,0)', (win,))
                    entry = (cur.lastrowid, 0)
            pub_id, published = entry
            if published:
                raise RuntimeError('Published window unexpectedly contains buffered events')
            rows = self.conn.execute('''SELECT event_id,subscriber_id,cell_id,region_id,start_ts,end_ts,window_start,outcome,schema_version
                FROM buffered_events WHERE window_start_epoch=? ORDER BY event_id''', (win,)).fetchall()
            # Stable ID survives a failed sink write. Existing ClickHouse sink writes
            # events before the marker; FINAL deduplicates retries of identical rows.
            publish_fn(rows, int(pub_id))
            with self.conn:
                self.conn.execute('UPDATE published_windows SET published=1,published_at=? WHERE pub_id=?', (clock(), pub_id))
                self.conn.execute('DELETE FROM buffered_events WHERE window_start_epoch=?', (win,))
            return int(pub_id), len(rows)

    def eligible_count(self, watermark_dt: datetime) -> int:
        with self.lock:
            return self.conn.execute('SELECT COUNT(*) FROM buffered_events WHERE window_start_epoch<=?', (int(watermark_dt.timestamp())-60,)).fetchone()[0]

    def last_published_id(self) -> int:
        with self.lock:
            return int(self.conn.execute('SELECT COALESCE(MAX(pub_id),0) FROM published_windows WHERE published=1').fetchone()[0])

    def pending_count(self) -> int:
        with self.lock:
            return int(self.conn.execute('SELECT COUNT(*) FROM buffered_events').fetchone()[0])

    def close(self) -> None:
        with self.lock:
            self.conn.close()
