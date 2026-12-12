# 03_batch_reconcile — Spark Batch & HDFS Lab

Performs authoritative Spark Batch validation, deduplication, quarantine accounting, Silver Parquet publication (local or HDFS), and ClickHouse `v1.7` staging (`cdr_clean_batch_stage`) for Lambda reconciliation.

## Architecture & Responsibilities
- Validates `cell_inventory.csv` and raw CDR snapshots against strict SHA-256 manifest integrity and Data Contract `v1.7` rules.
- Quarantines invalid rows with deterministic reason codes and produces verifiable `quality_report.json` accounting (`input_rows == valid_rows + duplicate_rows + rejected_rows`).
- Publishes partitioned Silver Parquet datasets (local filesystem or HDFS cluster via `compose.hdfs.yml`).
- Writes 9-column clean batch events to `<db>.cdr_clean_batch_stage` using `batch_writer` so `scripts/storage/manage.py` can atomically exchange `kpi_cell_minute_batch` and reconcile `kpi_cell_minute_final`.

## Directory Structure
- `batch/` — Core Python package (`ingestion.py`, `validation.py`, `deduplication.py`, `quarantine.py`, `silver.py`, `clickhouse_sink.py`, `integration.py`, `orchestrator.py`, `quality_report.py`, ...)
- `config/hadoop/` — Hadoop and Spark HDFS client configuration (`core-site.xml`, `hdfs-site.xml`, `spark-defaults.conf`)
- `hdfs/` — Custom HDFS NameNode/DataNode image (`Dockerfile`, `entrypoint.sh`, `conf/`)
- `compose.batch.yml` — Standalone Batch runner compose definition on `noc_net`
- `compose.hdfs.yml` — Optional HDFS NameNode + DataNode lab compose on `noc_net`
- `tools/` — Dataset generator and manifest integrity verifier (`generate.py`, `verify_integrity.py`)
- `requirements.txt` — Python dependencies (`pyspark==3.5.6`, `pytest`)
- `Dockerfile` — Non-root (`UID 1000`, Java 17 + ClickHouse JDBC `0.9.5`) container image
- `README.md` — Service documentation

## Configuration (Environment Variables)
| Variable | Default | Description |
| :--- | :--- | :--- |
| `CDR_DATASET` | `dev` | Active dataset (`dev`, `standard`, `fixture`) |
| `CDR_DB` | `telecom_dev` | Target ClickHouse database |
| `CDR_RUN_ID` | `dev-batch` | Unique batch run identifier |
| `CH_USER` | `batch_writer` | Least-privilege ClickHouse batch writer account |
| `CH_HTTP_URL` | `http://clickhouse:8123` | ClickHouse HTTP endpoint on `noc_net` |
| `CDR_SILVER_ROOT` | `/opt/cdr-batch/data/silver` | Silver Parquet root (local or `hdfs://namenode:9000/cdr/silver`) |

## Quickstart (Root Docker Compose)
```bash
# Build batch container
docker compose --profile batch build batch

# Preflight & HDFS deployment guide: see docs/deployment/batch-hdfs-deployment.md
bash scripts/batch/check_batch_ready.sh ./data/dev
```

## Testing & Verification
```bash
docker run --rm --entrypoint pytest -v "$PWD":/work -w /work \
  -e PYTHONPATH=/work:/work/03_batch_reconcile telecom-cdr-noc-spark-streaming \
  tests/batch/ -v
```
