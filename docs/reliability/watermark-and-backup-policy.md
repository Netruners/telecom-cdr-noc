# Watermark Policy, Late-Data Reconciliation & ClickHouse Backup/Restore

## 1. Event-Time Watermark Policy (`5 minutes` on `end_ts`)

- **Configuration:** `WATERMARK_DELAY=5 minutes` (UTC) applied on `end_ts` in `02_streaming/streaming/job.py`.
- **Mechanism:**
  - Spark Structured Streaming tracks event-time progress as `max(end_ts) - 5 minutes`.
  - Deduplication uses `dropDuplicatesWithinWatermark(["event_id"])` so state is bounded instead of growing indefinitely.
  - Any event arriving with `end_ts < current_watermark` is **dropped by Streaming** to keep real-time KPIs (`v_kpi_stream`) and active alerts (`v_active_alerts`) low-latency and memory-safe.

## 2. Lambda Reconciliation for Late Data (Acceptance Test 4)

- **Batch Authority:** `03_batch_reconcile/batch/` processes all raw CDR snapshots without an event-time watermark drop. Every valid unique record (including late arrivals) is written to `<db>.cdr_clean_batch_stage` and published atomically to `<db>.kpi_cell_minute_batch`.
- **Discrepancy Classification (`v_reconciliation_diff` & `manage.py reconcile`):**
  - Windows still inside the open watermark are classified `PENDING_WATERMARK`.
  - Closed windows where late events were dropped by Streaming are classified `MISSING_CLOSED` or `VALUE_MISMATCH`.
  - Passing `--allow-closed-diff --reason "..."` to `scripts/storage/manage.py reconcile` builds `kpi_cell_minute_final` from the authoritative Batch table and marks repaired windows with `source = 'reconciled'` (while matching windows retain `source = 'streaming'`).
- **Automated Verification (`tests/streaming/test_late_data.py`):**
  - Verifies with Spark Structured Streaming (`trigger(availableNow=True)`) that after advancing the watermark to `00:05:00Z`, a late event at `00:02:00Z` is dropped by Streaming while the Batch pipeline retains all 3 events (`E_ONTIME_1`, `E_ADVANCE_WM`, `E_LATE_DROPPED`).

## 3. ClickHouse Native Backup & Restore Verification

- **Tooling:** `scripts/storage/manage.py backup <dataset> --run-id <id>`
- **Procedure:**
  1. Verifies `<db>.kpi_cell_minute_final` is non-empty.
  2. Exports all rows in ClickHouse `Native` binary format (`final.native`), computes `SHA256.txt`, and captures `SHOW CREATE TABLE` in `schema.sql`.
  3. Creates temporary `<db>.final_restore_test`, restores `final.native`, and executes a full symmetric diff across all columns (`region_id`, `completed_cnt`, `dropped_cnt`, `failed_cnt`, `established_cnt`, `total_attempts`, `source`, `updated_at`).
  4. Drops `<db>.final_restore_test` and writes `restore.json` with `exact_diff: 0`.
- **Verified Local Run (`telecom_fixture`):**
  - `SHA256.txt`: `6561b4b6ec0d5460433715c0d4cadd29510c9cc2bc92ec51027e6c2843ef06c6  final.native`
  - `restore.json`: `{"rows": 1, "exact_diff": 0}`
