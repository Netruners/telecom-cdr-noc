# 06_orchestration — Apache Airflow (LocalExecutor)

## Purpose
Provides optional workflow orchestration for the Telecom CDR NOC Batch, HDFS, and Storage Reconciliation pipeline using Apache Airflow (`LocalExecutor`) backed by an isolated PostgreSQL 16 metadata database.

## Architecture
- **Executor:** `LocalExecutor` (no Celery/Redis overhead, suitable for single-node VPS deployment).
- **Metadata DB:** `airflow-postgres` (`postgres:16-alpine`, `256m` RAM limit) on `noc_net`.
- **Services:** `airflow-init`, `airflow-webserver` (`127.0.0.1:8080`), `airflow-scheduler` — gated under Compose profile `airflow` so core streaming/storage runs remain lightweight when orchestration is not needed.
- **DAG:** [dags/cdr_batch_reconcile_dag.py](dags/cdr_batch_reconcile_dag.py) (`check_clickhouse_readiness -> run_batch_and_hdfs -> run_reconciliation -> verify_stack_health`).

## Quick Start
1. Set `AIRFLOW_POSTGRES_PASSWORD`, `AIRFLOW_ADMIN_PASSWORD`, `AIRFLOW_FERNET_KEY`, and `AIRFLOW_SECRET_KEY` in `.env` (see [.env.example](../.env.example)).
2. Start the Airflow profile:
   ```bash
   make up-airflow
   ```
3. Access locally at `http://127.0.0.1:8080` or in production at `https://airflow.netruners.ir` (see [docs/deployment/airflow-nginx.md](../docs/deployment/airflow-nginx.md)).
