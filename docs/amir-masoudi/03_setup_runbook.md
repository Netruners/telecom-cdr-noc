# Batch, Reconciliation & Backfill — Setup and Runbook

- **Engineer:** Amir Masoudi
- **Team:** NetRuners
- **Last Updated:** 2026-12-07
- **Status:** Incremental Development

## 1. Purpose

This runbook documents the environment, setup procedures, execution commands, verification steps, and operational guidelines for the Batch, Reconciliation, and Backfill pipeline.

Only verified procedures are considered operational. Planned components and unverified commands are identified separately.

## 2. Development Environment

### 2.1. Observed Local Environment

| Component | Version / Specification |
|---|---|
| Operating System | Ubuntu on WSL |
| Python | 3.12.3 |
| Git | 2.43.0 |
| Docker | 29.9.0 |
| Docker Compose | 5.6.0 |
| CPU | 4 cores |
| Total RAM | 9.7 GiB |
| Available RAM at inspection | 6.2 GiB |
| Swap | 2 GiB |
| Host Java | OpenJDK 17.0.21.1 |
| Available Disk Space | Approximately 889 GiB |

Resource values represent the development environment at the time of inspection and may change.

### 2.2. Planned Runtime Dependencies

| Component | Planned Version / Status |
|---|---|
| Python | 3.11.x target runtime |
| Apache Spark | 3.5.6 |
| PySpark | 3.5.6 |
| Java | OpenJDK 17 |
| Parquet | Spark-native support |
| HDFS | Hadoop 3.3.6 candidate |
| ClickHouse | Team-managed instance |
| Apache Airflow | Version pending integration |
| Pytest | Automated testing |

The planned runtime versions must be verified before integration. The host Python version does not necessarily represent the Spark container runtime.

## 3. Repository and Development Workflow

Team repository:

```text
git@github.com:Netruners/telecom-cdr-noc.git
```

Repository default branch:

```text
dev
```

Batch module:

```text
03_batch_reconcile/
```

Documentation branch:

```text
docs/team-wiki-draft
```

Documentation directory:

```text
docs/amir-masoudi/
```

### 3.1. Repository Setup

Verify Git installation and SSH authentication:

```bash
git --version
ssh -T git@github.com
```

Clone the team repository:

```bash
cd ~/projects

git clone git@github.com:Netruners/telecom-cdr-noc.git

cd telecom-cdr-noc
git status
git branch -a
```

### 3.2. Documentation Worktree

Create a separate working directory for documentation:

```bash
git fetch origin

git worktree add \
  -b docs/team-wiki-draft \
  ../telecom-cdr-wiki \
  origin/docs/team-wiki-draft
```

Verify the worktree configuration:

```bash
git worktree list
```

The repository clone, SSH authentication, and documentation worktree have been verified locally.

### 3.3. Current Development Directories

| Directory | Purpose |
|---|---|
| `~/projects/cdr-project/` | Initial Batch implementation |
| `~/projects/telecom-cdr-noc/` | Shared team repository |
| `~/projects/telecom-cdr-wiki/` | Documentation worktree |

Phases 00–02 are initially developed in the original local project directory.

After Phase 02, reviewed source code and tests will be migrated into `03_batch_reconcile/`.

Subsequent development will take place in the team repository using feature branches.

Personal learning notes remain outside the shared repository.

## 4. Dataset Preparation

### 4.1. Current Dev Dataset

The current local dataset directory is:

```text
data/raw/dev/
├── cdr.jsonl.gz
├── cell_inventory.csv
├── quality_fixture.jsonl
├── telemetry_optional.csv.gz
└── MANIFEST.json
```

Dataset requirements:

- Preserve original raw files.
- Do not modify the original manifest.
- Keep Dev and Standard datasets isolated.
- Execute quality fixtures independently.
- Preserve input checksums and dataset metadata.
- Exclude large datasets from Git.

### 4.2. Dataset Integrity Verification

Run from the current local Batch project root:

```bash
cd ~/projects/cdr-project

python3 tools/verify_integrity.py data/raw/dev
```

Recorded result:

| Check | Result |
|---|---|
| Manifest checksum verification | 4/4 passed |
| Dev input records | 10,000 |

Integrity report:

```text
reports/dev/integrity_check.log
```

Stop processing if an input file fails its integrity check.

## 5. Phase 01 — Data Profiling

Phase 01 analyzes the raw dataset before Spark transformations.

The profiling process checks:

- Record counts.
- Unique event IDs.
- Outcome distribution.
- Timestamp validity.
- Event-time boundaries.
- Unknown cell references.
- Inventory consistency.
- Schema versions.
- Out-of-order event behavior.

Profiling artifact:

```text
reports/dev/profile.json
```

Recorded Dev dataset results:

| Metric | Result |
|---|---:|
| Input records | 10,000 |
| Unique event IDs | 10,000 |
| Cells | 20 |
| Regions | 4 |
| Cell-minute windows | 400 |
| Unknown cells | 0 |
| Maximum out-of-order delay | 239 seconds |

Phase 01 has been reported as completed locally.

### 5.1. Profiling Execution

Run from the local Batch project root:

```bash
python3 -m batch.profiling --dataset dev
```

### 5.2. Unit Tests

```bash
python3 -m unittest discover -s tests -p "test_profiling.py" -v
```

Recorded acceptance results:

| Check | Result |
|---|---|
| Unit tests | 5/5 PASS |
| Automated acceptance checks | 20/20 PASS |
| Consecutive profiling runs | Identical report SHA-256 |
| Raw snapshot preservation | PASS |

Implementation files:

- `batch/profiling.py`
- `tests/test_profiling.py`
- `tools/verify_integrity.py`

Phase 01 uses Python unittest. The testing framework
for later phases remains subject to implementation decisions.

These results apply to the offline Dev baseline only.

## 6. Phase 02 — Spark Validation and Deduplication

**Status:** Implementation pending at the time of this document revision.

Planned processing steps:

1. Create a Spark session with UTC configuration.
2. Read the input dataset using an explicit schema.
3. Preserve raw record evidence.
4. Validate required fields and timestamps.
5. Validate outcome and schema version.
6. Validate cell references against inventory.
7. Separate invalid records into quarantine.
8. Detect conflicting event IDs.
9. Deduplicate valid records.
10. Generate a data quality report.

Expected quality fixture results:

| Metric | Expected |
|---|---:|
| Input records | 5 |
| Valid unique records | 1 |
| Duplicate records | 1 |
| Rejected records | 3 |

These values are acceptance criteria, not executed Phase 02 test results.

Spark installation, smoke-test commands, job entry points, and actual test results will be added after successful implementation and verification.

## 7. Planned Pipeline Execution

The complete Batch workflow is expected to follow this sequence:

```text
Verify raw dataset
    -> Profile data
    -> Validate records
    -> Quarantine invalid records
    -> Deduplicate valid records
    -> Enrich with inventory
    -> Write Silver Parquet
    -> Aggregate Gold KPIs
    -> Validate KPI snapshot
    -> Load ClickHouse Batch Stage
    -> Publish validated Batch snapshot
    -> Reconcile with Streaming
    -> Publish corrected Final snapshot
    -> Verify Final
    -> Refresh final alerts
    -> Generate execution report
```

The sequence represents the planned workflow.

Executable commands will be documented as each component is implemented and tested.

## 8. ClickHouse Integration

Follow Batch Data Contract v1.4.

Database targets:

| Dataset | Database |
|---|---|
| Dev | telecom_dev |
| Standard | telecom_standard |
| Fixture | telecom_fixture |

Direct Batch write target:

```text
kpi_cell_minute_batch_stage
```

Operational requirements:

- Confirm staging availability with the ClickHouse owner.
- Validate the complete KPI snapshot before insertion.
- Write only the eight contracted KPI columns.
- Do not send materialized rates or alert flags.
- Do not use overwrite mode against shared tables.
- Do not perform uncontrolled truncation or table exchange.
- Preserve execution evidence before publication.
- Coordinate retries and staging cleanup with the ClickHouse owner.

ClickHouse connectivity and publication procedures remain pending runtime verification.

## 9. Failure Handling and Recovery

| Failure | Required Action |
|---|---|
| Checksum mismatch | Stop execution and investigate input integrity |
| Invalid CDR record | Preserve in quarantine |
| Conflicting event ID | Report conflict and prevent unsafe publication |
| Invalid inventory | Stop affected processing |
| Duplicate KPI key | Reject the output snapshot |
| Incomplete staging write | Do not publish; coordinate cleanup and retry |
| Initial reconciliation difference | Preserve evidence and investigate |
| Final reconciliation difference | Fail acceptance and investigate |
| Concurrent publication | Block conflicting execution |

Retries must not introduce duplicate events or KPI rows.

A valid historical snapshot must not be replaced by an incomplete result.

## 10. Airflow Orchestration

Airflow implementation is planned for Phase 09.

The orchestration layer will coordinate:

- Dataset-specific execution.
- Task dependencies.
- Controlled retries.
- Data quality gates.
- Batch publication.
- Reconciliation and Backfill.
- Execution reporting.

DAG definitions, environment configuration, schedules, and task-level recovery procedures will be documented after implementation.

## 11. Git and Security Guidelines

Do not commit:

- Private SSH keys.
- Credentials and access tokens.
- Real `.env` files.
- Local virtual environments.
- Large raw datasets.
- Generated Parquet datasets.
- Spark checkpoints.
- Temporary runtime files.

Use feature branches for code changes.

Use the documentation worktree for team documentation.

Review staged changes before every commit.

## 12. Operational Verification Status

| Component | Status |
|---|---|
| Git installation | Verified |
| GitHub SSH authentication | Verified |
| Team repository clone | Verified |
| Documentation worktree | Verified |
| Dev dataset integrity | Verified |
| Dev data profiling | Completed locally |
| Spark Batch runtime | Pending verification |
| Quality fixture execution | Pending |
| Silver Parquet | Planned |
| Gold KPI aggregation | Planned |
| HDFS lab | Planned |
| Standard dataset execution | Planned |
| ClickHouse integration | Planned |
| Reconciliation and Backfill | Planned |
| Airflow orchestration | Planned |

This runbook will be updated incrementally with verified commands, test evidence, configuration details, and recovery procedures.
