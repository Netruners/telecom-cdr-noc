# Batch, Reconciliation & Backfill — Project Overview

## 1. Project Information

| Item | Description |
|---|---|
| Project | Telecom CDR Network Quality Monitoring |
| Team | NetRuners |
| Engineer | Amir Masoudi |
| Role | Batch, Reconciliation & Backfill Engineer |
| Repository Module | `03_batch_reconcile/` |
| Last Updated | 2026-12-07 |

## 2. Objectives

Build an independent historical processing pipeline to ensure the accuracy, completeness, and consistency of streaming results.

The main objectives are:

- Process raw CDR datasets independently of Streaming.
- Implement explicit schema, validation, and deduplication.
- Preserve rejected records through quarantine.
- Store validated and enriched data in Parquet.
- Calculate one-minute network quality KPIs using Spark SQL.
- Detect discrepancies between Batch and Streaming results.
- Support historical corrections through Backfill.
- Ensure idempotency, reproducibility, and data quality.
- Orchestrate the Batch workflow using Apache Airflow.

## 3. Technology Stack

| Technology | Purpose |
|---|---|
| Python | Pipeline development |
| Apache Spark / PySpark | Batch processing |
| Spark SQL | KPI aggregation |
| Apache Parquet | Silver and Gold storage |
| HDFS | Distributed storage lab |
| ClickHouse | KPI storage and reconciliation |
| Apache Airflow | Workflow orchestration |
| Docker | Reproducible execution environment |
| Pytest | Automated testing |
| Git / GitHub | Version control and collaboration |

The technology stack represents the planned architecture. Runtime compatibility and integration tests are tracked separately.

## 4. Execution Roadmap

| Phase | Description | Status |
|---|---|---|
| 00 | Environment & Integration Contracts | In Progress |
| 01 | Data Integrity & Profiling | Completed |
| 02 | Validation & Deduplication | Not Started |
| 03 | Enrichment & Silver Parquet | Planned |
| 04 | Batch KPI Aggregation | Planned |
| 05 | HDFS Lab & Benchmark | Planned |
| 06 | Standard Dataset & ClickHouse | Planned |
| 07 | Reconciliation | Planned |
| 08 | Backfill & Final Publication | Planned |
| 09 | Integration & Airflow Orchestration | Planned |

## 5. Current Progress

### Phase 01 — Data Integrity & Profiling

Completed on the Dev dataset.

Recorded execution results:

| Metric | Result |
|---|---:|
| Input records | 10,000 |
| Unique event IDs | 10,000 |
| Cells | 20 |
| Regions | 4 |
| Cell-minute windows | 400 |
| Completed calls | 9,474 |
| Dropped calls | 247 |
| Failed calls | 279 |
| Unknown cells | 0 |
| Maximum out-of-order delay | 239 seconds |
| Manifest integrity checks | 4/4 passed |
| Unit tests | 5/5 passed |
| Acceptance checks | 20/20 passed |

Profiling artifact: `reports/dev/profile.json`

Additional execution evidence:

- All 20 automated acceptance checks passed.
- All 5 unittest tests passed.
- Two consecutive profiling runs produced the same report SHA-256.
- Raw snapshot integrity remained unchanged.
- No duplicate, structural, or semantic issues were detected.

Report SHA-256 (recorded in Phase 01 execution evidence):

`2b7d7b2a61fa717e9baf320ea6f080bc808cf64915379a9b5e9aeddca369c25b`

Phase 01 acceptance applies only to the offline Dev baseline.
Spark and downstream integration have not yet been validated.

These results are recorded in the local Phase 01 execution reports. The artifacts have not yet been published to the shared repository.

### Phase 02 — Validation & Deduplication

Implementation and execution are pending.

Expected quality fixture results:

| Metric | Expected |
|---|---:|
| Input records | 5 |
| Valid unique records | 1 |
| Duplicate records | 1 |
| Rejected records | 3 |

These are acceptance criteria, not executed test results.

## 6. Integration Contracts

- Use `end_ts` as event time.
- Use UTC and one-minute windows.
- Deduplicate records using `event_id` within each dataset.
- Keep Dev, Standard, and Fixture datasets isolated.
- Calculate Batch results independently of Streaming and without a watermark.
- Follow the Batch Data Contract v1.4 for ClickHouse integration.
- Publish validated Batch snapshots through the agreed staging workflow.
- Preserve reconciliation evidence before publishing corrections.

Contract freeze and runtime integration validation remain pending.

## 7. Definition of Done

The Batch pipeline must:

- Process the complete Standard dataset.
- Produce accurate and unique cell-minute KPIs.
- Preserve invalid records and data quality evidence.
- Detect missing, extra, and mismatched streaming windows.
- Support late-event correction and safe re-execution.
- Verify the corrected Final snapshot against Batch.
- Demonstrate reproducible execution through an orchestrated workflow.
- Provide documented test results and operational instructions.

## 8. Documentation

- `01_overview.md` — Scope, roadmap, and progress.
- `02_architecture.md` — Architecture and technical decisions.
- `03_setup_runbook.md` — Environment and execution instructions.
- `04_issues_notes.md` — Engineering notes, issues, and resolutions.
