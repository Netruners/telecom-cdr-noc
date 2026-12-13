# Telecom CDR NOC — Real-Time & Batch Network Quality Monitoring

[![CI Pipeline](https://github.com/Netruners/telecom-cdr-noc/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/Netruners/telecom-cdr-noc/actions/workflows/ci.yml)
[![Deploy Production](https://github.com/Netruners/telecom-cdr-noc/actions/workflows/deploy.yml/badge.svg)](https://github.com/Netruners/telecom-cdr-noc/actions/workflows/deploy.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)
[![Data Contract](https://img.shields.io/badge/Data%20Contract-v1.7-brightgreen.svg)](docs/contracts/batch-contract-1.7.md)
[![Wiki](https://img.shields.io/badge/Docs-GitHub%20Wiki-blueviolet.svg)](https://github.com/Netruners/telecom-cdr-noc/wiki)

Production-grade **Telecom CDR Network Operations Center (NOC)** platform built by the **NetRunners** team (Hamrah-e Aval Academy — Data Engineering Bootcamp 2). Detects per-cell call drop-rate incidents in real time via Kafka & Spark Structured Streaming, reconciles late/open windows via Spark Batch + HDFS Silver Parquet, and serves OLAP KPIs, alerts, REST APIs, and infrastructure observability over ClickHouse `v1.7`, Grafana, FastAPI, Prometheus, and Apache Airflow.

---

## Live Production Endpoints

All backend services bind strictly to `127.0.0.1` behind Nginx Reverse Proxy + Let's Encrypt TLS (`ufw` allows only `22`, `80`, `443`):

| Service | Live URL | Access / Security |
| :--- | :--- | :--- |
| **Grafana NOC Dashboards** | https://noc.netruners.ir | Grafana `13.3.1`, 8 provisioned dashboards (`[Dev 10k]` & `[Standard 1M]`, Business Charts `7.3.0`) |
| **FastAPI NOC REST API** | https://api.netruners.ir/docs | Read-only ClickHouse (`grafana_reader`), OpenAPI/Swagger UI, `/metrics` blocked externally (`403`) |
| **Prometheus Monitoring** | https://prom.netruners.ir | Nginx Basic Auth (`htpasswd`), scraping `node-exporter`, `cadvisor`, and FastAPI `/metrics` |
| **Apache Airflow** | https://airflow.netruners.ir | `LocalExecutor` + isolated PostgreSQL 16, live `cdr_noc_audit_and_health` DAG |

---

## Architecture & Data Flow

```mermaid
flowchart LR
    RAW["Raw CDR Archive (JSONL.gz)"] --> PROD["01_ingestion: Python Producer"]
    PROD --> KAFKA["Kafka KRaft (4 partitions, key=cell_id)"]
    KAFKA --> STREAM["02_streaming: Spark Structured Streaming"]
    STREAM --> CH[("04_storage: ClickHouse 26.8")]

    RAW --> BATCH["03_batch_reconcile: Spark Batch"]
    BATCH --> HDFS[("HDFS Silver Parquet (/cdr/silver)")]
    BATCH --> CH
    CH --> RECON["manage.py reconcile (EXCHANGE TABLES)"]

    CH --> GRAFANA["Grafana 13.3.1 (noc.netruners.ir)"]
    CH --> API["FastAPI REST API (api.netruners.ir)"]
    API --> PROM["Prometheus + Exporters (prom.netruners.ir)"]
    PROM --> GRAFANA
    AIRFLOW["Apache Airflow (airflow.netruners.ir)"] --> CH
    AIRFLOW --> API
    AIRFLOW --> GRAFANA
    AIRFLOW --> PROM
```

---

## Repository Structure & Ownership

| Path | Service / Responsibility | Owner |
| :--- | :--- | :--- |
| [`01_ingestion/`](01_ingestion/README.md) | Kafka KRaft (`7.6.0`) & rate-controlled Python CDR Producer (`cell_id` key) | Nikan Mafakheri |
| [`02_streaming/`](02_streaming/README.md) | Spark Structured Streaming (`3.5.1`), `ClosedWindowBuffer`, `committed.py`, pre-watermark `StreamAuditStore`, `toLocalIterator()` ClickHouse sink | Nikan Mafakheri, Mehrdad Saljoughi & Amin Khademi |
| [`03_batch_reconcile/`](03_batch_reconcile/README.md) | Spark Batch pipeline, Quality Reporting, HDFS Silver layer (`compose.hdfs.yml`), ClickHouse JDBC stage | Amir Masoudi |
| [`04_storage/`](04_storage/README.md) | ClickHouse `26.8` schema (`init.sql`, 3 isolated DBs: `dev`/`standard`/`fixture`), 4-role RBAC, `manage.py` & `reference.py` oracle | Mehrdad Saljoughi |
| [`05_api_grafana/`](05_api_grafana/README.md) | FastAPI REST API (`/health`, `/api/v1/kpis`, `/api/v1/alerts`, `/api/v1/pipeline-metrics`, `/metrics`), Grafana provisioning (8 dashboards), Prometheus & Nginx configs | Amin Khademi, Mehrdad Saljoughi & Amir Rafat |
| [`06_orchestration/`](06_orchestration/README.md) | Apache Airflow (`LocalExecutor`) DAGs (`cdr_batch_reconcile_pipeline`, live `cdr_noc_audit_and_health`) | Amin Khademi |
| [`scripts/`](scripts/) | Categorized ops launchers (`infra/`, `storage/`, `batch/`, `hdfs/`) | All Team |
| [`tests/`](tests/) | Unified automated `pytest` suite (`streaming/`, `batch/`, `api/`, `orchestration/`) | All Team |
| [`docs/`](docs/) | Data contracts, Nginx/HDFS deployment guides, benchmarks, watermark/backup policy & RCA | All Team |

---

## Quick Start

```bash
# 1. Generate .env secrets, initialize ClickHouse v1.7 schemas/RBAC, load inventory, and start core stack
make up

# 2. Verify ClickHouse views, Grafana, API, and container health
bash scripts/infra/health.sh

# 3. Run a managed Streaming job (registers run_id, isolated topic/checkpoint, produces, freezes broker offsets)
make stream DATASET=dev RUN_ID=dev-run-001 PUBLICATION_MODE=demo WINDOW_PUBLISH_INTERVAL_SECONDS=10
make finish-streaming DATASET=dev RUN_ID=dev-run-001

# 4. Run official Batch + HDFS Silver + atomic Reconciliation (v_final_diff = 0)
CDR_SILVER_ROOT=hdfs://namenode:9000/cdr/silver make batch DATASET=dev RUN_ID=dev-batch-001
python3 scripts/storage/manage.py reconcile dev \
  --run-id dev-reconcile-001 --yes \
  --stream-summary evidence/dev/dev-run-001/stream_summary.json

# 5. Start optional Apache Airflow orchestration profile & run full test suite
make up-airflow
make test
```

---

## Verified Highlights & Benchmarks

- **Production Reconciliation (`dev`, 10k events on VPS):** `10,000` events → `400` KPI rows, **`v_final_diff = 0`**, **`2` incidents detected** (`CELL0002`, `CELL0004`, `8` alert minutes).
- **1M `standard` Dataset Throughput:** Kafka ingestion **`109,513 rec/s`** (`9.1 s` for 1M records on 4-vCPU VPS; `225,683 rec/s` local); `20,000` cell-minute windows; exact detection of both injected incidents (`CELL0002` & `CELL0004`).
- **Format Benchmark (1M rows):** `JSONL.gz` (`21 MB`, `4.21 s` read) vs `Parquet` (`15 MB`, `0.20 s` read — **`21×` faster**, `-28.6%` disk).
- **Reliability & Security:** Verified Kill + Replay idempotency, late-data watermark recovery (`tests/streaming/test_late_data.py`), ClickHouse native Backup/Restore (`exact_diff = 0`), fail-closed Compose secrets in CI, and live 4-stage Airflow audit DAG (`4/4` green in `4 s`).

---

## Documentation

- **Full Technical Wiki:** [GitHub Wiki](https://github.com/Netruners/telecom-cdr-noc/wiki)
- **Deployment & Subdomain Guides:** [docs/deployment/api-nginx.md](docs/deployment/api-nginx.md) | [docs/deployment/prometheus-nginx.md](docs/deployment/prometheus-nginx.md) | [docs/deployment/airflow-nginx.md](docs/deployment/airflow-nginx.md)
- **Benchmarks & RCA:** [docs/benchmark/local-1m-benchmark.md](docs/benchmark/local-1m-benchmark.md) | [docs/ops/rca-and-network-table.md](docs/ops/rca-and-network-table.md)
- **Release History:** [CHANGELOG.md](CHANGELOG.md)
