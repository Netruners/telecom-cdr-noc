# Batch, Reconciliation & Backfill — Technical Architecture

- **Engineer:** Amir Masoudi
- **Team:** NetRuners
- **Last Updated:** 2026-12-07
- **Status:** Design Baseline — Implementation in Progress

## 1. Architecture Objectives

The Batch pipeline provides an independent historical reference for validating Streaming results and correcting incomplete or inconsistent network quality KPIs.

The architecture prioritizes:

- Data correctness and completeness.
- Independent Batch computation.
- Idempotent and reproducible execution.
- Data quality and traceability.
- Safe publication of corrected results.
- Maintainability and operational simplicity.

## 2. High-Level Architecture

```mermaid
flowchart TD
    RAW["Raw CDR Archive + Inventory"]
    RAW --> K["Kafka"]
    K --> S["Spark Structured Streaming"]
    S --> ST["ClickHouse Stream KPI"]

    RAW --> V["Spark Batch Validation"]
    V --> Q["Quarantine"]
    V --> D["Deduplication"]
    D --> E["Cell Inventory Enrichment"]
    E --> SL["Silver Parquet"]

    SL --> H["HDFS Lab"]
    SL --> A["Spark SQL Aggregation"]
    A --> G["Gold Parquet"]

    G --> BS["ClickHouse Batch Stage"]
    BS --> BT["Published Batch KPI"]

    ST --> R["Reconciliation"]
    BT --> R
    R --> BF["Backfill / Correction"]
    BF --> F["Final KPI Snapshot"]

    F --> AL["Final Alert Recalculation"]
    ST --> BI["Grafana Live"]
    F --> API["FastAPI / Grafana Final"]
    AL --> API
```

The Batch path operates independently of Kafka and Streaming execution. HDFS is a separate educational and benchmarking lab rather than a mandatory dependency of the main Batch pipeline.

## 3. Data Layers

### 3.1 Bronze — Raw Data

The Bronze layer preserves the original input files.

- `cdr.jsonl.gz`
- `cell_inventory.csv`
- `MANIFEST.json`
- Isolated quality fixtures

Original datasets remain immutable.

Each processing run records the dataset identity, input checksums, inventory version, and run metadata.

### 3.2 Silver — Validated and Enriched Data

The Silver layer contains valid, deduplicated CDR events enriched with cell inventory information.

Processing steps:

1. Read raw records using an explicit schema.
2. Validate required fields and timestamps.
3. Reject unsupported schema versions and outcomes.
4. Validate cell references.
5. Preserve rejected records in quarantine.
6. Deduplicate valid events using `event_id`.
7. Enrich valid records with `region_id`.
8. Persist the result in Parquet.

Conflicting payloads sharing the same event ID must not be resolved through arbitrary record selection. They require explicit reporting and resolution before publication.

### 3.3 Gold — Aggregated KPIs

The Gold layer contains one-minute cell-level network quality metrics calculated using Spark SQL.

Aggregation grain:

`cell_id + window_start`

Event time is based on `end_ts`, using UTC and half-open one-minute windows.

The Batch pipeline does not apply a watermark.

## 4. KPI Output Contract

The ClickHouse Batch Data Contract v1.4 defines eight mandatory output columns.

| Column | Spark Type |
|---|---|
| cell_id | StringType |
| window_start | TimestampType |
| region_id | StringType |
| completed_cnt | LongType |
| dropped_cnt | LongType |
| failed_cnt | LongType |
| established_cnt | LongType |
| total_attempts | LongType |

Counter definitions:

```text
established_cnt = completed_cnt + dropped_cnt

total_attempts = completed_cnt + dropped_cnt + failed_cnt
```

Rate definitions:

```text
drop_rate = 100 * dropped_cnt / established_cnt

fail_rate = 100 * failed_cnt / total_attempts
```

A zero denominator produces NULL.

Spark may calculate rates independently for validation and reporting, but does not send rate columns or alert flags to ClickHouse.

Regional rates must be calculated using aggregated numerators and denominators rather than averages of cell-level percentages.

## 5. Dataset Isolation

The following datasets must remain independent:

| Dataset | ClickHouse Database |
|---|---|
| Dev | telecom_dev |
| Standard | telecom_standard |
| Fixture | telecom_fixture |

Dataset-specific input files, output paths, and execution metadata must be maintained.

Quality fixtures must never contaminate production-like baseline results.

## 6. ClickHouse Integration

| Table | Responsibility |
|---|---|
| kpi_cell_minute_stream | Streaming output |
| kpi_cell_minute_batch_stage | Batch staging snapshot |
| kpi_cell_minute_batch | Published Batch reference |
| kpi_cell_minute_final | Corrected final snapshot |
| pipeline_metrics | Execution observability |
| cell_alerts | Final alert history |

Batch publication workflow:

```text
Gold Snapshot
    -> Validate
    -> Insert into Batch Stage
    -> Validate Stage
    -> Atomic Publication
```

The Batch engineer produces and validates the independent KPI snapshot.

The ClickHouse owner manages staging preparation, access permissions, atomic publication, and final table operations.

Direct destructive operations against shared tables are prohibited.

## 7. Reconciliation Strategy

Reconciliation compares Batch and Streaming results using:

`cell_id + window_start`

The comparison must detect:

- Matching windows.
- Counter or region mismatches.
- Missing Streaming windows.
- Extra Streaming windows.
- Duplicate logical keys.
- Pending windows caused by Streaming watermark behavior.

Reconciliation requires a consistent input snapshot and an identifiable Streaming processing cutoff.

Differences must be recorded before correction.

A pending window must not automatically be classified as data loss.

## 8. Backfill Strategy

Backfill recomputes historical KPI windows using the independent Batch reference.

Corrections replace complete window values rather than adding incremental counters to existing results.

The proposed baseline publication strategy is a complete validated Final snapshot.

The original Streaming results and pre-correction reconciliation evidence must remain available for investigation.

Acceptance criteria:

- Zero differences between Batch and Final for the same validated snapshot.
- No duplicate logical KPI keys.
- Correct aggregate counters.
- Repeatable execution without double counting.

## 9. Alerting Integration

ClickHouse is responsible for evaluating the one-minute threshold flag and detecting qualifying consecutive windows.

The current Batch contract uses:

```text
established_cnt >= 15

drop_rate > 20%

At least two consecutive one-minute windows
```

The Batch pipeline independently verifies expected incidents and alert windows.

Final alert publication is managed by the ClickHouse owner after successful reconciliation.

The Batch pipeline does not write directly to alert tables or live alert control tables.

## 10. Workflow Orchestration

Apache Airflow is planned as the orchestration layer for the Batch workflow.

Proposed task dependencies:

```text
verify_integrity
    -> profile_data
    -> validate_and_deduplicate
    -> enrich_and_write_silver
    -> aggregate_gold
    -> validate_kpi_snapshot
    -> load_batch_stage
    -> validate_and_publish_batch
    -> reconcile_stream
    -> publish_final
    -> verify_final
    -> refresh_final_alerts
    -> generate_report
```

The orchestration layer must support:

- Task dependency management.
- Controlled retries.
- Dataset-specific execution.
- Failure visibility.
- Prevention of concurrent conflicting publications.
- Reproducible historical reprocessing.

Shared publication tasks require coordination with the ClickHouse owner.

## 11. Idempotency and Data Quality

Idempotency is maintained at multiple levels:

| Layer | Strategy |
|---|---|
| Raw | Immutable input snapshots |
| Event | Deduplication by event_id |
| Silver | Controlled dataset snapshot replacement |
| Gold | Unique cell-minute keys |
| ClickHouse | Validated staging and controlled publication |
| Backfill | Full-window replacement |
| Orchestration | Controlled retries and run isolation |

Data quality gates must prevent invalid or incomplete snapshots from reaching downstream consumers.

## 12. Integration Dependencies

| Module | Integration Requirement |
|---|---|
| Ingestion | Complete and reproducible raw archive |
| Streaming | Compatible validation and KPI definitions |
| Storage | ClickHouse schema and publication contract |
| API / Grafana | Consistent serving and alert semantics |
| Infrastructure | Docker, networking, CI/CD and execution resources |

## 13. Architecture Status

The architecture is a design baseline, not proof of successful runtime integration.

Pending validation includes:

- Spark runtime compatibility.
- Quality fixture execution.
- Silver and Gold implementation.
- HDFS integration and benchmarking.
- Standard dataset execution.
- ClickHouse staging and publication.
- Late-event and replay scenarios.
- Airflow workflow execution.
- End-to-end acceptance testing.

Architecture changes must be documented and coordinated with the relevant module owners.

## 14. References

- Project repository README.
- Person 4 Batch Execution Roadmap.
- Batch Data Contract v1.4.
- Streaming technical documentation.
- ClickHouse and Grafana architecture documentation.
