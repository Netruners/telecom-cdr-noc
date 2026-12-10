# PROJECT_STATE — Phase 01 update

> این بخش برای ادغام در `PROJECT_STATE.md` موجود است؛ کل تاریخچه یا وضعیت سایر اعضای تیم را جایگزین نکنید.

## Person 4 — Phase 01: Data Integrity & Data Profiling

- Status: **COMPLETED / PASS (Dev baseline)**
- Evidence: user-provided WSL execution output, 2026-12-07.
- Progress: 8/8 phase steps executed; documentation ready to add to repository.
- Scope: offline raw Dev dataset; no Spark, Kafka, ClickHouse or Airflow integration acceptance yet.

### Activities and files

- Dataset discovery and raw archive inventory; SHA-256 verification against Manifest.
- CDR structural, semantic, identity, outcome, event-time and window profiling; cell inventory and referential coverage; fixture inspection.
- New reusable `batch/profiling.py`; tests in `tests/test_profiling.py`; reuse `tools/verify_integrity.py`.
- Generated actual artifacts: `reports/dev/profile.json`, `reports/dev/integrity_check.log`.
- Educational docs: `docs/phase_01/01_dataset_discovery.md` through `08_phase_summary.md` (including 02_integrity_verification, 03_basic_profiling, 04_outcome_analysis, 05_timestamp_analysis, 06_cell_inventory, 07_data_quality).

### Acceptance evidence

- WSL unit tests: 5/5 PASS, 0.007 s; initial ImportError resolved by replacing incomplete `profiling.py` (95 lines locally before replacement).
- Dev automated checks: 20/20 PASS, exit code 0; all four data files verified, `snapshot_unchanged: PASS`.
- Two consecutive Dev runs produced the same final report SHA-256:
  `2b7d7b2a61fa717e9baf320ea6f080bc808cf64915379a9b5e9aeddca369c25b`.
- Manifest SHA-256: `3c16d5934621d14397704d76011cf38812999870ef88ca9089da5347faed3a74`.
- Raw rows 10000, unique event IDs 10000, duplicate/structural/semantic issues 0/0/0; subscribers 1986; cells 20; regions 4; minutes 20; windows 400; 25 calls/window; C/D/F 9474/247/279; established 9721; drop rate 2.540890854850324%; fail rate 2.79%; 9928 out-of-order, max 239 s; unknown cells 0. Scope 2026-01-01 UTC [00:00,00:20).
- Fixture: five lines inspected, expected 1 valid unique / 1 duplicate / 3 rejected; Spark fixture test pending.

### Decisions / open items

- Develop on Dev; later validate Standard using same code and separate inputs/output scope. Standard not locally executed; resource/performance tests pending.
- `end_ts` UTC; one-minute half-open windows; raw immutable; independent Batch without watermark; separate dataset/fixture scopes; division by zero returns NULL/None.
- Watermark 1 minute: **proposed, pending team decision and streaming validation**; no effect on Batch. File disorder is not measured Kafka arrival delay.
- Baseline profiler counts duplicate occurrences and fails the gate, not actual deduplication. Per-key KPI reference, Spark dedup/conflict handling, quarantine, retry/crash/concurrent execution tests pending.
- Phase 00 Spark/Java/Python versions, UTC smoke test and final shared contracts require confirmation; not marked complete here. Use latest team Batch contract for reason codes and stage ownership; reconcile changes with team before integration.

### Next

Phase 02 — Spark Batch Validation & Deduplication. Establish environment and explicit schema, validate independently from raw, retain raw evidence, classify fixture and baseline; enforce `input = valid_unique + duplicate + rejected` for non-conflicting inputs. No Phase 02 tests have run yet.
