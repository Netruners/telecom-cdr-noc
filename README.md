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
| `scripts/` & `docs/` | Bash automation scripts, Port/DNS docs, RCA & acceptance test reports | All Team |

## Quick Start

```bash
chmod +x scripts/setup.sh
./scripts/setup.sh
docker compose up -d
docker compose ps
```
