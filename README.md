# telecom-cdr-noc

Real-time Telecom CDR Network Quality Monitoring & NOC Pipeline — **NetRuners** Team (Hamrah-e Aval Academy Data Engineering Bootcamp 2).

## Architecture & Data Flow

```text
Python Producer → Kafka (KRaft) → Spark Structured Streaming → ClickHouse (OLAP) → FastAPI / Grafana
                                          │
                                          └──► Quarantine + Spark SQL Batch Reconciliation
```

## Repository Structure & Ownership

| Directory | Responsibility | Owner |
| :--- | :--- | :--- |
| `01_ingestion/` | Rate-configurable CDR Producer & Kafka (KRaft) setup | Nikan Mafakheri |
| `02_streaming/` | Spark Structured Streaming, explicit schema, Quarantine & Watermark | Nikan Mafakheri |
| `03_batch_reconcile/` | Batch Spark SQL, HDFS/Parquet lab, Reconciliation engine & Airflow | Amir Masoudi |
| `04_storage/` | ClickHouse schema (`ReplacingMergeTree`), Backup/Restore & Benchmark | Mehrdad Saljooghi |
| `05_api_grafana/` | FastAPI service (`/health`, `/metrics`, `/alerts`, `/trace`) & Grafana dashboards | Amir Rafat |
| `k8s/` & Infra | Lightweight Kubernetes lab, Docker Compose, VPS & CI/CD | Amin Khademi |
| `scripts/` & `docs/` | Categorized ops scripts (`storage`, `infra`, `batch`, `hdfs`), RCA & benchmarks | All Team |
| `tests/` | Unified `pytest` suite (`streaming/`, `batch/`, `api/`) | All Team |

## Quick Start

```bash
# 1. Initialize .env, ClickHouse v1.7 schemas/RBAC, and Grafana
bash scripts/infra/up.sh

# 2. Load inventory & verify stack health
python3 scripts/storage/manage.py load-inventory dev ./data/dev/cell_inventory.csv
bash scripts/infra/health.sh
```
