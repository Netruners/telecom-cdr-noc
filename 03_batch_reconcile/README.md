# Telecom CDR NOC — Batch Processing

**Component:** `03_batch_reconcile`
**Batch Contract:** `1.7`
**Silver Schema:** `2`
**Runtime:** Python `3.12` · PySpark `3.5.6` · Java `17`

## 1. Overview

This component implements the Batch processing and storage integration
for the Telecom CDR Network Operations Center (NOC) project.

It processes immutable CDR snapshots, validates and deduplicates
events, manages rejected records, publishes event-level Silver
Parquet data to HDFS, and delivers verified events to ClickHouse.

The implementation follows Batch Data Contract `1.7`.

Spark is responsible for event-level processing and data quality.
ClickHouse owns all KPI aggregation and calculations.

## 2. Responsibilities and Scope

### Implemented Responsibilities

- Verify raw snapshot manifests and SHA-256 checksums.
- Read CDR data using explicit Spark schemas.
- Normalize timestamps to UTC.
- Validate CDR events and cell inventory references.
- Enrich events with `region_id`.
- Deduplicate events using `event_id`.
- Store rejected records in Quarantine.
- Generate data-quality reports.
- Enforce the quality gate before publication.
- Publish immutable, event-level Silver Parquet snapshots.
- Support local filesystem and HDFS Silver storage.
- Reuse and verify existing Silver snapshots on retries.
- Deliver verified Silver events to ClickHouse using JDBC.
- Verify ClickHouse staging row counts and event uniqueness.
- Publish execution summaries atomically after successful delivery.

### Out of Scope

| Responsibility | Owner |
|---|---|
| Streaming ingestion and processing | Streaming team |
| KPI aggregation and calculations | ClickHouse / Storage |
| Reconciliation and final publication | Reconciliation workstream |
| Backfill orchestration | Not included in current scope |
| API and Grafana | API / Visualization team |

This component does not implement Spark KPI aggregation or a
separate Gold layer.

The current `batch.integration` module writes event-level data
to `cdr_clean_batch_stage`. It does not directly publish KPI
tables, Final tables, Alert tables, or `pipeline_metrics`.

## 3. Architecture and Processing Flow

```text
             Immutable Raw Snapshot
                       |
                       v
             Manifest Verification
                SHA-256 Checks
                       |
                       v
                Spark Ingestion
                       |
                       v
              Timestamp Normalization
                    (UTC)
                       |
                       v
             Validation and Enrichment
                Cell Inventory Join
                       |
                       v
               Deduplication
                 event_id
                       |
              +--------+--------+
              |                 |
              v                 v
        Accepted Events     Quarantine
              |                 |
              |           Quality Reports
              v
          Quality Gate
              |
         PASS required
              |
              v
       Silver Parquet Publish
              |
             HDFS
              |
              v
        Silver Read-back
              |
              v
       ClickHouse JDBC Sink
              |
              v
      cdr_clean_batch_stage
              |
        Row Count and
       Uniqueness Checks
              |
              v
       Atomic Run Summary
```

## 4. Batch Event Schema

The Batch output follows Contract `1.7` and contains nine
event-level columns.

| Column | Spark Type | Description |
|---|---|---|
| `event_id` | String | Unique event identifier |
| `subscriber_id` | String | Subscriber identifier |
| `cell_id` | String | Telecom cell identifier |
| `region_id` | String | Region resolved from inventory |
| `start_ts` | Timestamp | Call start timestamp in UTC |
| `end_ts` | Timestamp | Call end timestamp in UTC |
| `window_start` | Timestamp | Minute boundary derived from `end_ts` |
| `outcome` | String | COMPLETED, DROPPED or FAILED |
| `schema_version` | Integer | Event schema version |

All event timestamps use UTC.

`window_start` is calculated by flooring `end_ts` to the
minute boundary.

Deduplication is performed using `event_id` within the
same dataset and raw snapshot.

Batch does not use a streaming watermark.

## 5. Silver Storage

Silver contains accepted, unique, enriched events in Parquet format.

Logical storage layout:

```text
<silver-root>/
└── dataset=<dataset>/
    └── run_id=<run-id>/
        ├── _silver_manifest.json
        └── events/
            ├── _SUCCESS
            └── part-*.parquet
```

The Silver manifest contains:

- Batch contract version
- Silver schema version
- Dataset and run identifiers
- Raw snapshot identifier and SHA-256
- Inventory SHA-256
- Processing scope
- Accepted unique row count

Silver publication uses a staging directory and a
non-overwriting final rename.

If an existing snapshot is found, its manifest, schema,
row count and complete event content are verified before reuse.

### HDFS Configuration

Silver supports an explicit HDFS URI:

```text
hdfs://<namenode-host>:<rpc-port>/cdr/silver
```

The Batch container uses the Hadoop configuration mounted
at `/opt/hadoop-conf`.

The current Quarantine implementation supports local filesystem
storage only.

Therefore, `fs.defaultFS` must remain `file:///` or use the
Hadoop default when no value is configured. Do not set it to HDFS
until Quarantine storage supports remote filesystems.

Silver uses its explicit `hdfs://` URI independently.

The NameNode and DataNode addresses must be reachable from
the Batch container.

## 6. ClickHouse Integration

Batch delivers verified Silver events through the ClickHouse
JDBC driver.

**Destination:**

```text
<database>.cdr_clean_batch_stage
```

Supported dataset/database mappings:

| Dataset | Batch Silver Dataset | ClickHouse Database |
|---|---|---|
| `dev` | `cdr_dev` | `telecom_dev` |
| `standard` | `cdr_standard` | `telecom_standard` |
| `fixture` | `cdr_dev_fixture` | `telecom_fixture` |

**JDBC Driver:** ClickHouse JDBC `0.9.5`

The sink performs the following checks:

1. Validates the event DataFrame schema and values.
2. Requires the `batch_writer` ClickHouse user.
3. Verifies that the staging table is empty.
4. Inserts events through JDBC.
5. Checks the actual row count.
6. Checks the number of unique `event_id` values.

The inserted and unique row counts must both equal
the expected number of accepted events.

### Important Staging Rules

- Only one Batch execution should use the staging table at a time.
- The staging table must be empty before execution.
- Batch does not automatically truncate or drop the staging table.
- Staging cleanup must be coordinated with the Storage / DB owner.
- A failed execution after JDBC insertion may leave records in staging.
- Do not retry until the Storage owner has checked and cleaned
  the staging table when necessary.

Batch does not publish directly to KPI or Final tables.

## 7. Execution Summary and Failure Handling

A successful execution produces:

```text
reports/
└── integration/
    └── <run-id>/
        └── summary.json
```

The summary contains:

- Dataset and run identifiers
- Attempt identifier
- Raw and inventory checksums
- Processing scope
- Input, valid, duplicate and rejected row counts
- Execution duration
- Quality status
- Silver publication metadata
- ClickHouse delivery verification

The summary is published only when:

- Batch execution succeeds.
- Quality verdict is `PASS`.
- Silver publication succeeds.
- ClickHouse delivery verification succeeds.

Summary publication uses an atomic filesystem operation
and does not overwrite an existing summary.

### Retry Behavior

For the same logical raw snapshot and processing scope:

- Keep the same `run_id` when retrying a failed execution.
- A new attempt identifier is generated automatically.
- Existing Silver data is reused only after complete verification.
- A successful existing summary prevents reusing the same
  run identifier for another successful execution.

If ClickHouse insertion completed but summary publication failed,
the staging table must be checked before retrying.

## 8. Repository Structure

```text
03_batch_reconcile/
├── batch/
│   ├── cli.py
│   ├── integration.py
│   ├── clickhouse_sink.py
│   ├── ingestion.py
│   ├── validation.py
│   ├── deduplication.py
│   ├── events.py
│   ├── silver.py
│   ├── quarantine.py
│   ├── quarantine_storage.py
│   ├── quality_report.py
│   └── ...
│
├── config/
│   └── hadoop/
│
├── scripts/
│   ├── run_silver_hdfs_lab.sh
│   ├── verify_silver_dev_hdfs.py
│   ├── verify_contract17_acceptance.py
│   └── ...
│
├── tests/
├── tools/
├── docs/
├── data/                 # Local input and runtime data
├── runtime/              # Docker bind-mounted outputs
│
├── Dockerfile
├── .dockerignore
├── .gitignore
├── .env.example
├── compose.batch.yml
├── requirements.txt
└── README.md
```

Runtime data, credentials, local environments and generated
artifacts must not be committed to Git.

## 9. Local Development

### Prerequisites

- Linux / WSL2
- Python `3.12.x`
- Java `17`
- PySpark `3.5.6`
- Docker Engine
- Docker Compose v2 or later
- Access to the shared `noc_net` Docker network
- Reachable HDFS NameNode and DataNodes

### Python Environment

```bash
cd ~/projects/telecom-cdr-noc/03_batch_reconcile

python3.12 -m venv .venv
source .venv/bin/activate

python -m pip install --upgrade pip
python -m pip install -r requirements.txt
```

Verify versions:

```bash
python --version
python -c 'import pyspark; print(pyspark.__version__)'
java -version
```

## 10. Docker Deployment

### Step 1: Prepare Environment

```bash
cp .env.example .env
```

Edit `.env` and provide:

- Dataset and matching ClickHouse database
- Unique run identifier
- Raw snapshot directory and filenames
- SHA-256 values from `MANIFEST.json`
- Minute-aligned UTC scope boundaries
- ClickHouse credentials
- Actual HDFS Silver URI
- Hadoop configuration directory

Set `APP_UID` and `APP_GID` to the appropriate host
user and group IDs when necessary.

Never commit `.env`.

### Step 2: Prepare Hadoop Configuration

Place the deployment's actual Hadoop configuration files in:

```text
config/hadoop/
├── core-site.xml
└── hdfs-site.xml
```

Keep `fs.defaultFS` local (`file:///`) for the current
local-only Quarantine implementation.

Configure the actual HDFS NameNode and DataNode connectivity
for the deployment environment.

### Step 3: Validate Compose

```bash
docker compose \
  --env-file .env \
  -f compose.batch.yml \
  config --quiet
```

### Step 4: Build Image

```bash
docker compose \
  --env-file .env \
  -f compose.batch.yml \
  build batch
```

### Step 5: Execute Batch

First ensure that the ClickHouse staging table is empty
and the required HDFS paths are accessible.

```bash
docker compose \
  --env-file .env \
  -f compose.batch.yml \
  run --rm batch
```

The Batch container is a one-shot job and exits after
execution. It is not intended to run continuously.

### Docker Networking

The Compose file uses the existing external Docker network:

```text
noc_net
```

ClickHouse is accessed through:

```text
http://clickhouse:8123
```

Deploy the Storage stack first so that the shared network
and ClickHouse service are available.

Do not use `localhost` as the ClickHouse hostname inside
the Batch container.

## 11. Environment Variables

| Variable | Description |
|---|---|
| `CDR_DATASET` | `dev`, `standard` or `fixture` |
| `CDR_DB` | Matching ClickHouse database |
| `CDR_RUN_ID` | Unique logical run identifier |
| `CDR_RAW_HOST_DIR` | Host directory containing the raw snapshot |
| `CDR_RAW_FILENAME` | CDR input filename |
| `CDR_INVENTORY_FILENAME` | Cell inventory filename |
| `CDR_RAW_SHA256` | Expected CDR checksum |
| `CDR_INVENTORY_SHA256` | Expected inventory checksum |
| `CDR_SCOPE_START` | Inclusive UTC scope start |
| `CDR_SCOPE_END` | Exclusive UTC scope end |
| `CH_HTTP_URL` | ClickHouse HTTP endpoint |
| `CH_USER` | Must be `batch_writer` |
| `CH_PASSWORD` | ClickHouse password |
| `CDR_SILVER_ROOT` | Explicit local or HDFS Silver URI |
| `HADOOP_CONF_HOST_DIR` | Host Hadoop configuration directory |
| `SPARK_MASTER` | Spark master, default `local[2]` |
| `SPARK_SHUFFLE_PARTITIONS` | Spark shuffle partitions |
| `BATCH_SIZE` | JDBC batch size |
| `BATCH_WRITE_PARTITIONS` | JDBC writer partitions |
| `APP_UID` | Container application UID |
| `APP_GID` | Container application GID |

The CDR and inventory files must belong to the same
verified snapshot directory.

All files referenced by `MANIFEST.json` must be present
and pass checksum verification.

The processing scope must use increasing, minute-aligned
UTC boundaries.

## 12. Tests and Verification

### Unit and Integration Test Suite

Run from the component root:

```bash
python -m pytest tests/ -q
```

**Verified local result — 2026-12-10**

```text
219 passed in 384.70s
```

### HDFS Silver Acceptance Lab

The local HDFS acceptance script creates a temporary
single-node HDFS cluster and verifies:

- Silver Parquet publication.
- HDFS manifest creation.
- Spark read-back.
- Event count and content validation.
- Retry and immutable snapshot reuse.
- HDFS checksum consistency.

Execution:

```bash
export HADOOP_HOME="$HOME/opt/hadoop-3.5.0"
export CDR_PYTHON="$PWD/.venv/bin/python"

./scripts/run_silver_hdfs_lab.sh
```

**Verified local result — 2026-12-10**

| Check | Result |
|---|---:|
| CDR input rows | 10,000 |
| Accepted unique events | 10,000 |
| Inventory rows | 20 |
| Validation rejected rows | 0 |
| Quality verdict | PASS |
| HDFS Silver publication | PASS |
| Spark read-back | PASS |
| Retry snapshot reuse | PASS |
| HDFS checksums unchanged | PASS |

This is a local single-node HDFS acceptance test,
not a production multi-node HDFS deployment.

### ClickHouse Storage Integration

Local end-to-end tests were executed using the
separate Storage integration test harness.

| Dataset | Input | Valid | Duplicate | Rejected | ClickHouse Stage |
|---|---:|---:|---:|---:|---:|
| Fixture | 5 | 1 | 1 | 3 | 1 |
| Dev | 10,000 | 10,000 | 0 | 0 | 10,000 |

The Dev staging verification returned:

```text
Rows:         10000
Unique IDs:   10000
KPI rows:       400
Quality:       PASS
```

Failure injection was also tested after JDBC insertion
and before summary publication.

The test verified that:

- The failed execution did not publish a success summary.
- No new publication evidence was created.
- The current publication pointer was invalidated.
- Previous KPI data was preserved.
- Silver content remained unchanged.
- A subsequent successful retry reused the existing Silver snapshot.

These integration results were obtained through the local
Storage test harness. They do not constitute Docker/VPS
runtime verification.

## 13. Deployment Status

| Item | Status |
|---|---|
| Batch validation and deduplication | Verified |
| Data Quality reporting | Verified |
| Silver Parquet publication | Verified |
| Local HDFS acceptance | Passed |
| ClickHouse JDBC sink | Implemented |
| Fixture storage integration | Passed |
| Dev storage integration | Passed |
| Failure recovery verification | Passed |
| Python regression suite | 219 passed |
| Dockerfile build | Pending VPS verification |
| Docker container execution | Pending VPS verification |
| Docker-to-HDFS connectivity | Pending VPS verification |
| Docker-to-ClickHouse connectivity | Pending VPS verification |
| Production HDFS deployment | Pending |

A local Docker build was previously blocked by network
timeouts while downloading Debian packages.

The Docker image and runtime must be built and tested
on the VPS before deployment can be marked complete.

## 14. Operational and Security Notes

- Treat raw snapshots as immutable.
- Verify every manifest checksum before processing.
- Keep all timestamps and Spark session timezones in UTC.
- Never expose ClickHouse or HDFS ports publicly.
- Keep credentials and private configuration outside Git.
- Do not execute concurrent Batch jobs against the same
  staging table.
- Coordinate staging cleanup with the Storage owner.
- Preserve failed-run reports and Quarantine evidence.
- Do not overwrite an existing successful Summary.
- Do not introduce Spark KPI aggregation or a Gold layer
  under Batch Contract `1.7`.
