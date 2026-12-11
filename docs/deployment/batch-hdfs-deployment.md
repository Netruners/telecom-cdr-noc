# CDR Batch Pipeline — Deployment Runbook

## 1. Architecture

~~~text
Raw Archive + Cell Inventory
             |
             v
        Spark Batch
             |
    Validation / Enrichment
        Deduplication
             |
        Quality Gate
             |
             v
      HDFS Silver Parquet
             |
       Spark Read-back
             |
         JDBC Insert
             |
             v
  ClickHouse Clean Batch Stage
             |
      Storage Orchestrator
             |
       KPI Publication
~~~

Spark delivers valid unique events.

ClickHouse owns production KPI aggregation and reconciliation.

No separate Gold layer or Backfill service is required.

## 2. Prerequisites

- Linux host with Docker Engine and Docker Compose.
- Shared Docker network: `noc_net`.
- ClickHouse initialized by the Storage owner.
- Batch writer credentials managed by Storage.
- Complete Raw snapshot and its MANIFEST.json.
- Sufficient CPU, RAM and persistent disk space.

Run the following commands from `03_batch_reconcile/`
unless another directory is explicitly specified.

## 3. Build Batch Image

~~~bash
docker build \
    --network host \
    --progress=plain \
    --build-arg APP_UID="$(id -u)" \
    --build-arg APP_GID="$(id -g)" \
    -t telecom-cdr-batch:dev .
~~~

The Batch container runs as a non-root user.

Runtime components:

| Component | Version |
|---|---|
| Python | 3.12 |
| Java | 17 |
| PySpark | 3.5.6 |
| Hadoop Client | 3.3.4 |
| ClickHouse JDBC | 0.9.5 |

## 4. Build HDFS Image

~~~bash
docker build \
    --network host \
    --progress=plain \
    -t telecom-cdr-hdfs:3.5.0 \
    -f hdfs/Dockerfile hdfs/
~~~

## 5. Start HDFS

Confirm that the shared Docker network exists:

~~~bash
docker network inspect noc_net
~~~

The Storage or infrastructure owner must create the shared
network if it is not present.

Start HDFS:

~~~bash
docker compose \
    -p cdr-hdfs \
    -f compose.hdfs.yml \
    up -d --wait --wait-timeout 180
~~~

Check service health:

~~~bash
docker compose -p cdr-hdfs -f compose.hdfs.yml ps
~~~

Both NameNode and DataNode must be healthy.

## 6. Initialize Silver Directory

For a fresh HDFS deployment, initialize the Silver root:

~~~bash
docker compose -p cdr-hdfs -f compose.hdfs.yml \
    exec -T namenode hdfs dfs -mkdir -p /cdr/silver

docker compose -p cdr-hdfs -f compose.hdfs.yml \
    exec -T namenode hdfs dfs -chown app /cdr/silver

docker compose -p cdr-hdfs -f compose.hdfs.yml \
    exec -T namenode hdfs dfs -chmod 750 /cdr/silver
~~~

Verify HDFS readiness:

~~~bash
docker compose -p cdr-hdfs -f compose.hdfs.yml \
    exec -T namenode hdfs dfsadmin -safemode get

docker compose -p cdr-hdfs -f compose.hdfs.yml \
    exec -T namenode hdfs dfs -ls /cdr
~~~

Expected:

~~~text
Safe mode is OFF
~~~

HDFS uses persistent Docker volumes and replication factor 1.

This deployment is not highly available.

Never use `docker compose down -v` unless intentional
data destruction is authorized.

## 7. Prepare Raw Dataset

Expected Dev snapshot layout:

~~~text
data/raw/dev/
├── MANIFEST.json
├── cdr.jsonl.gz
├── cell_inventory.csv
├── quality_fixture.jsonl
└── telemetry_optional.csv.gz
~~~

Provide all files referenced by MANIFEST.json.

Raw files are mounted read-only.

Snapshot checksums are verified before processing.

## 8. Deployment Preflight

~~~bash
./scripts/check_batch_ready.sh
~~~

For a different snapshot directory:

~~~bash
./scripts/check_batch_ready.sh /absolute/path/to/snapshot
~~~

Expected:

~~~text
BATCH DEPLOYMENT PREFLIGHT: PASS
~~~

The preflight checks:

- Batch Docker image availability.
- Shared Docker network.
- NameNode and DataNode health.
- Silver root directory existence.
- Non-root execution.
- Input snapshot accessibility.
- Hadoop configuration accessibility.
- Runtime directory permissions.
- JDBC driver availability.
- ClickHouse HTTP connectivity.

Preflight does not establish authenticated ClickHouse
write permissions, HDFS write permissions or full input
snapshot integrity.

## 9. Execute Batch through Storage

The supported execution entry point is Storage's
`manage.py batch`.

Do not execute the Batch Compose service directly for
an integrated production run.

The Storage wrapper owns:

- Run locking.
- Stage preparation.
- Execution coordination.
- Summary verification.
- Metrics registration.
- KPI validation and publication.

Set the paths according to the deployment:

~~~bash
export BATCH_ROOT=/absolute/path/to/03_batch_reconcile
export STORAGE_ROOT=/absolute/path/to/storage/repository
~~~

For a merged repository, STORAGE_ROOT may be the repository
root containing scripts/manage.py.

The Storage owner must initialize ClickHouse and credentials
before execution.

### Dev Execution

~~~bash
(
    set -euo pipefail

    cd "$STORAGE_ROOT"

    RAW_DIR="$BATCH_ROOT/data/raw/dev"
    RUN_ID="docker-dev-$(date -u +%Y%m%d-%H%M%S)"
    SUMMARY="$BATCH_ROOT/runtime/reports/integration/$RUN_ID/summary.json"

    python3 scripts/manage.py load-inventory \
        dev "$RAW_DIR/cell_inventory.csv"

    python3 scripts/manage.py batch dev \
        --run-id "$RUN_ID" \
        --profile baseline \
        --raw-dir "$RAW_DIR" \
        --scope-start 2026-01-01T00:00:00Z \
        --scope-end 2026-01-01T00:20:00Z \
        --summary "$SUMMARY" \
        --yes \
        -- bash "$BATCH_ROOT/scripts/run_batch_container.sh"

    python3 -m json.tool "$SUMMARY"
)
~~~

### Fixture Execution

~~~bash
(
    set -euo pipefail

    cd "$STORAGE_ROOT"

    RAW_DIR="$BATCH_ROOT/data/raw/dev"
    RUN_ID="docker-fixture-$(date -u +%Y%m%d-%H%M%S)"
    SUMMARY="$BATCH_ROOT/runtime/reports/integration/$RUN_ID/summary.json"

    python3 scripts/manage.py load-inventory \
        fixture "$RAW_DIR/cell_inventory.csv"

    python3 scripts/manage.py batch fixture \
        --run-id "$RUN_ID" \
        --profile fixture \
        --raw-dir "$RAW_DIR" \
        --scope-start 2026-01-01T00:00:00Z \
        --scope-end 2026-01-01T00:20:00Z \
        --summary "$SUMMARY" \
        --yes \
        -- bash "$BATCH_ROOT/scripts/run_batch_container.sh"

    python3 -m json.tool "$SUMMARY"
)
~~~

### Dataset Parameters

| Parameter | Fixture | Dev | Standard |
|---|---|---|---|
| Storage dataset | fixture | dev | standard |
| Profile | fixture | baseline | baseline |
| Database | telecom_fixture | telecom_dev | telecom_standard |
| Raw snapshot | dev | dev | standard |
| Scope start | 00:00 UTC | 00:00 UTC | 00:00 UTC |
| Scope end | 00:20 UTC | 00:20 UTC | 01:40 UTC |
| Scope date | 2026-01-01 | 2026-01-01 | 2026-01-01 |
| Expected input | 5 | 10,000 | 1,000,000 |
| Expected valid | 1 | 10,000 | 1,000,000 |
| Expected KPI rows | 1 | 400 | 20,000 |

Standard parameters must be confirmed against the actual
snapshot before execution.

Standard execution is deferred to the VPS.

## 10. Runtime Configuration

Default deployment configuration:

| Setting | Default |
|---|---|
| Spark master | local[2] |
| Shuffle partitions | 4 |
| JDBC batch size | 10000 |
| JDBC write partitions | 2 |
| ClickHouse endpoint | http://clickhouse:8123 |
| HDFS Silver root | hdfs://namenode:9000/cdr/silver |
| Docker network | noc_net |
| Timezone | UTC |
| HDFS replication | 1 |

The Batch launcher uses `.env.example` as a Compose
configuration template.

Run-specific values and credentials are supplied by the
Storage wrapper.

Do not store real credentials in tracked files.

Resource settings must be reviewed for the VPS before
running the Standard dataset.

## 11. Outputs

### HDFS Silver

~~~text
/cdr/silver/
└── dataset=<batch_dataset>/
    └── run_id=<run_id>/
        ├── _silver_manifest.json
        └── events/
            ├── _SUCCESS
            └── part-*.parquet
~~~

Silver snapshots are immutable per logical run.

### Dataset Mapping

| Storage dataset | Silver dataset |
|---|---|
| fixture | cdr_dev_fixture |
| dev | cdr_dev |
| standard | cdr_standard |

### Host Runtime

~~~text
runtime/
├── data/
│   └── quarantine/
│       ├── cdr/
│       └── inventory/
└── reports/
    ├── batch/
    └── integration/
        └── <run_id>/
            └── summary.json
~~~

Paths in the execution summary may refer to container
locations.

The reports and quarantine directories are bind-mounted
to the host runtime directory.

### ClickHouse Outputs

Spark writes valid unique events to:

~~~text
telecom_<dataset>.cdr_clean_batch_stage
~~~

The Storage owner calculates and publishes:

~~~text
telecom_<dataset>.kpi_cell_minute_batch
~~~

The Storage owner also registers the execution summary
in the pipeline_metrics table.

## 12. Failure and Recovery

A controlled failure after ClickHouse delivery but before
summary publication was tested successfully.

Recovery test run:

~~~text
docker-recovery-20261211-175027
~~~

Observed failure state:

- Silver snapshot remained available.
- ClickHouse stage contained one event.
- No execution summary was published.
- Current publication pointer was invalidated.
- No metrics row was registered for the failed attempt.

Retry with the same logical run ID succeeded after
verification of this failure state.

Recovery results:

| Metric | Result |
|---|---|
| Same run ID | PASS |
| Existing Silver reused | true |
| Silver file SHA256 checksums | Unchanged |
| ClickHouse stage rows | 1 |
| Unique event IDs | 1 |
| Successful metrics rows | 1 |
| Published KPI rows | 1 |
| Publication pointer | Restored |
| Execution status | SUCCESS |
| Quality status | PASS |
| Retry duration | 149.82 seconds |

The three verified Silver files were:

- Silver manifest.
- Parquet data file.
- _SUCCESS marker.

Do not blindly retry ambiguous failures after summary
publication, metric registration or table exchange.

Inspect the execution state with the Storage owner first.

This test does not establish universal exactly-once
delivery or automatic recovery from arbitrary failures.

## 13. Verified Local Results

Environment: WSL and Docker.

Test date: 2026-12-11.

### End-to-End Results

| Metric | Fixture | Dev |
|---|---:|---:|
| Input rows | 5 | 10000 |
| Valid rows | 1 | 10000 |
| Duplicates | 1 | 0 |
| Rejected rows | 3 | 0 |
| Silver rows | 1 | 10000 |
| ClickHouse unique IDs | 1 | 10000 |
| KPI rows | 1 | 400 |
| Batch duration, seconds | 87.69 | 205.62 |
| Quality verdict | PASS | PASS |

### Fixture Rejection Reasons

| Reason | Count |
|---|---:|
| UNKNOWN_CELL | 1 |
| UNSUPPORTED_SCHEMA | 1 |
| INVALID_TIME_ORDER | 1 |

### Dev Outcomes

| Outcome | Count |
|---|---:|
| COMPLETED | 9474 |
| DROPPED | 247 |
| FAILED | 279 |
| Established calls | 9721 |
| Total attempts | 10000 |

### Test Summary

| Test | Result |
|---|---|
| Previous local regression suite | 219 passed |
| Docker image build | PASS |
| Spark runtime smoke test | PASS |
| HDFS write and read | PASS |
| HDFS persistent volume verification | PASS |
| ClickHouse JDBC connectivity | PASS |
| Fixture end-to-end | PASS |
| Dev end-to-end | PASS |
| Execution summary verification | PASS |
| Data quality report verification | PASS |
| Silver manifest verification | PASS |
| Silver schema verification | PASS |
| Event uniqueness verification | PASS |
| Quarantine verification | PASS |
| HDFS healthchecks | PASS |
| Deployment preflight | PASS |
| Controlled failure injection | PASS |
| Docker recovery and Silver reuse | PASS |

The duration values are observed execution-summary durations,
not formal performance benchmarks.

### Known Warnings

NativeCodeLoader warnings were observed during Spark execution.
They did not prevent successful execution.

A DataSource warning about ignored temporary Quarantine paths
was also observed.

Final Quarantine Parquet files, row counts and rejection
reasons were independently verified successfully for both
Fixture and Dev.

## 14. Pending VPS Acceptance

- Deploy the integrated team stack.
- Verify CPU, RAM and disk availability.
- Confirm the shared Docker network.
- Build and start Batch and HDFS services.
- Initialize the Silver directory.
- Execute deployment preflight.
- Verify the Standard input snapshot.
- Execute Standard dataset (1,000,000 records).
- Measure runtime and resource utilization.
- Verify Standard Silver and ClickHouse results.
- Complete Streaming/Batch integration.
- Execute reconciliation with the Storage owner.
- Verify dashboards and alerts.

Cross-engine KPI verification is deferred and is not part
of the current execution architecture.

## 15. Security and Operational Limitations

- HDFS is single-NameNode and single-DataNode.
- Replication factor is 1.
- Persistent volumes are not backups.
- HDFS is intended for a trusted internal Docker network.
- No Kerberos or HDFS high availability is configured.
- HDFS must not be publicly exposed.
- ClickHouse credentials are managed by Storage.
- The Batch container runs as a non-root user.
- The main Batch pipeline depends on HDFS availability.
- Raw data, runtime outputs, secrets and test artifacts
  must not be committed to Git.
- VPS deployment and Standard dataset performance
  have not yet been verified.

## 16. Key Deployment Files

| File | Responsibility |
|---|---|
| Dockerfile | Batch runtime image |
| compose.batch.yml | Batch container configuration |
| compose.hdfs.yml | HDFS service configuration |
| hdfs/Dockerfile | Hadoop server image |
| hdfs/entrypoint.sh | NameNode and DataNode startup |
| hdfs/conf/core-site.xml | Hadoop server configuration |
| hdfs/conf/hdfs-site.xml | HDFS server configuration |
| config/hadoop/core-site.xml | Hadoop client configuration |
| config/hadoop/hdfs-site.xml | HDFS client configuration |
| config/hadoop/spark-defaults.conf | Spark Hadoop properties |
| scripts/run_batch_container.sh | Storage-managed Batch launcher |
| scripts/check_batch_ready.sh | Deployment preflight |
| .env.example | Compose environment template |
| batch/integration.py | Batch integration entry point |
| batch/clickhouse_sink.py | ClickHouse JDBC delivery |
| batch/silver.py | Immutable Silver publication |

## 17. Shutdown and Restart

Stop HDFS while preserving persistent volumes:

~~~bash
docker compose -p cdr-hdfs -f compose.hdfs.yml stop
~~~

Alternatively, remove containers while preserving volumes:

~~~bash
docker compose -p cdr-hdfs -f compose.hdfs.yml down
~~~

Restart HDFS:

~~~bash
docker compose \
    -p cdr-hdfs \
    -f compose.hdfs.yml \
    up -d --wait --wait-timeout 180
~~~

Verify existing Silver snapshots:

~~~bash
docker compose -p cdr-hdfs -f compose.hdfs.yml \
    exec -T namenode hdfs dfs -ls -R /cdr/silver
~~~

Never remove HDFS volumes during normal deployment
or recovery operations.
