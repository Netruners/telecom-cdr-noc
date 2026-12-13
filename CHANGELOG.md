# Changelog

All notable changes to this project are documented in this file in reverse chronological order (newest at the top).

---

## `docs/update-root-readme`
- **Date:** `2026-12-13 22:03 +03:30`
- **Author:** `amin-khademi`
### Documentation
- **Root `README.md`:** Rewrote root README with live CI/CD & Wiki badges, all 4 HTTPS production endpoints (`noc`, `api`, `prom`, `airflow`), Mermaid architecture diagram, full 6-service monorepo & team ownership table, official `Makefile` Quick Start, and verified benchmarks (`17/17` local links validated).
- **GitHub Wiki:** Published 8 structured Wiki pages (`_Sidebar`, `Home`, `Architecture-and-Data-Contract`, `Streaming-and-Ingestion`, `Batch-HDFS-and-Reconciliation`, `ClickHouse-Grafana-and-API`, `Infrastructure-CI-CD-and-Security`, `Benchmarks-Acceptance-Tests-and-RCA`) to `telecom-cdr-noc.wiki.git`.

---

## `feat/airflow-live-noc-audit-dag`
- **Date:** `2026-12-13 20:22 +03:30`
- **Author:** `amin-khademi`
### Added
- **Live `noc_net` Airflow Audit DAG (`06_orchestration/dags/cdr_noc_audit_and_health_dag.py`, `docker-compose.yml`, `tests/orchestration/test_airflow_dag.py`):** Added 4-stage live DAG (`check_clickhouse_health -> audit_reconciliation_parity -> verify_noc_api_and_alerts -> verify_observability_stack`) running natively over `noc_net` with read-only `grafana_reader` ClickHouse credentials.

---

## `feat/grafana-standard-v2-dashboards`
- **Date:** `2026-12-13 19:52 +03:30`
- **Author:** `amin-khademi` & `mehrdad-saljoughi`
### Added & Updated
- **Standard 1M V2 Dashboards (`05_api_grafana/grafana/dashboards/`):** Added `cdr-noc-live-standard-v2.json` (`NOC Live Monitoring [Standard 1M] — CDR v1.7`) and `cdr-management-standard-v2.json` (`Telecom Network Management [Standard 1M] — CDR v1.7`) targeting `telecom_standard` (`2026-01-01 00:00`–`01:40 UTC`).
- **Dev 10k Dashboard Labels:** Renamed `cdr-noc-live-v2.json` and `cdr-management-v2.json` titles to `[Dev 10k]` with default `2026-01-01 00:00`–`00:20 UTC` window and extended `tests/api/test_grafana_dashboards.py` to enforce dataset isolation.

---

## `fix/68-streaming-grafana-fixes` — Issue `#68`
- **Date:** `2026-12-13 16:57 +03:30`
- **Author:** `mehrdad-saljoughi` & `amin-khademi`
### Fixed
- **Streaming Live Committed-Window Publication (`02_streaming/streaming/{buffer,committed,job}.py`, `scripts/infra/stream_run.py`, `tests/streaming/`):** Decoupled staging and publication, added conservative committed-checkpoint watermark reader (`committed.py`), ensured only committed batches publish live before `finish-streaming`, preserved `demo` pacing across publications and finish, decoupled `publication_id` from Spark `batch_id`, and added `tests/streaming/test_live_publication.py`.
- **Grafana SQLite Lock Contention & Plugin Pinning (`docker-compose.yml`, `.env.example`):** Increased default `GRAFANA_RAM` to `1g`, enabled `GF_DATABASE_WAL=true`, `GF_DATABASE_QUERY_RETRIES=5`, `GF_DATABASE_TRANSACTION_RETRIES=10`, disabled `GF_PLUGINS_PREINSTALL_AUTO_UPDATE`, and switched to pinned `GF_PLUGINS_PREINSTALL_SYNC` (`grafana-clickhouse-datasource@4.25.0`, `volkovlabs-echarts-panel@7.3.0`).

---

## `feat/52-grafana-dashboards-deploy` — Issue `#52`
- **Date:** `2026-12-13 01:01 +03:30`
- **Author:** `amin-khademi` & `mehrdad-saljoughi`
### Added & Verified
- **Provisioned Grafana v2 Dashboards (`05_api_grafana/grafana/dashboards/`):** Normalized and provisioned `cdr-management-v2.json` (`Telecom Network Management — CDR v1.7`, with `volkovlabs-echarts-panel 7.3.0` Business Charts) and `cdr-noc-live-v2.json` (`NOC Live Monitoring — CDR v1.7`), remapping all datasource UIDs to `ch-telecom` and removing `- TEST` suffixes.
- **Live Grafana 13.3.1 Verification:** Confirmed all 6 dashboards load cleanly under `Telecom NOC`, both datasources (`ClickHouse-Telecom` `uid: ch-telecom` health HTTP `200 OK` and `Prometheus-NOC` `uid: prometheus`) are provisioned, and both plugins (`grafana-clickhouse-datasource 4.25.0`, `volkovlabs-echarts-panel 7.3.0`) are enabled.
- **Automated Dashboard Validation (`tests/api/test_grafana_dashboards.py`):** Added unit test enforcing valid JSON, unique UIDs, clean titles, and provisioned datasource UIDs (`ch-telecom`, `prometheus`).

---

## `feat/56-api-nginx-ssl` — Issue `#56`
- **Date:** `2026-12-13 00:43 +03:30`
- **Author:** `amin-khademi`
### Added
- **FastAPI & Grafana Nginx Configs (`05_api_grafana/nginx/api.netruners.ir.conf`, `05_api_grafana/nginx/noc.netruners.ir.conf`):** Added reverse proxy config for `https://api.netruners.ir` (`proxy_pass http://127.0.0.1:8000`, public `/metrics` blocked with `403`, security headers) and versioned reference config for `https://noc.netruners.ir` (with Grafana Live WebSocket support).
- **Unified Subdomain Deployment Guide (`docs/deployment/api-nginx.md`):** Documented DNS (`A` record, DNS-only), one-shot Nginx + `htpasswd` + Certbot TLS setup for all 4 subdomains (`noc`, `api`, `prom`, `airflow`), and post-deploy `curl`/`ufw` verification.

---

## `feat/54-airflow-orchestration` — Issue `#54`
- **Date:** `2026-12-13 00:23 +03:30`
- **Author:** `amin-khademi`
### Added
- **Apache Airflow (`docker-compose.yml`, `.env.example`, `Makefile`):** Added `airflow-postgres` (`postgres:16-alpine`), `airflow-init`, `airflow-webserver` (`127.0.0.1:8080:8080`), and `airflow-scheduler` (`LocalExecutor`) under `profiles: ["airflow"]` on `noc_net` with `AIRFLOW__WEBSERVER__BASE_URL=https://airflow.netruners.ir`, `AIRFLOW__WEBSERVER__ENABLE_PROXY_FIX=True`, and `AIRFLOW__CORE__LOAD_EXAMPLES=False`.
- **Batch/Reconcile DAG (`06_orchestration/dags/cdr_batch_reconcile_dag.py`, `tests/orchestration/test_airflow_dag.py`, `06_orchestration/README.md`):** Implemented 4-stage DAG (`check_clickhouse_readiness -> run_batch_and_hdfs -> run_reconciliation -> verify_stack_health`) with unit tests.
- **Nginx & SSL (`05_api_grafana/nginx/airflow.netruners.ir.conf`, `docs/deployment/airflow-nginx.md`):** Added Nginx reverse proxy config and DNS (`A` record, DNS-only) + Certbot SSL deployment guide for `https://airflow.netruners.ir`.

---

## `feat/53-prometheus-monitoring` — Issue `#53`
- **Date:** `2026-12-13 00:02 +03:30`
- **Author:** `amin-khademi`
### Added
- **Prometheus & Exporters (`docker-compose.yml`, `05_api_grafana/prometheus/prometheus.yml`, `.env.example`):** Added `prometheus` (`127.0.0.1:9090:9090`, `--storage.tsdb.retention.time=7d`), `node-exporter`, and `cadvisor` on `noc_net`.
- **FastAPI `/metrics` (`05_api_grafana/api/app.py`, `05_api_grafana/requirements.txt`, `tests/api/test_api.py`):** Exposed `noc_api_http_requests_total` and `noc_api_http_request_duration_seconds` on `/metrics` for Prometheus scraping.
- **Grafana Datasource & Dashboard (`05_api_grafana/grafana/`):** Provisioned `Prometheus-NOC` datasource (`http://prometheus:9090`) and `infra-monitoring.json` dashboard.
- **Nginx & SSL (`05_api_grafana/nginx/prom.netruners.ir.conf`, `docs/deployment/prometheus-nginx.md`):** Added `htpasswd`-protected reverse proxy config and Certbot/DNS deployment guide for `https://prom.netruners.ir`.

---

## `fix/61-integration-review-fixes` — Issue `#61`
- **Date:** `2026-12-12 22:59 +03:30`
- **Author:** `mehrdad-saljoughi` & `amin-khademi`
### Fixed & Changed
- **Streaming Closed-Window Publication, Pre-Watermark Audit & Memory Safety (`02_streaming/streaming/`):** Added SQLite-backed `ClosedWindowBuffer` (`buffer.py`) to publish only closed 1-minute windows (`window_end <= watermark`) with stable `publication_id` and configurable `demo`/`performance` pacing (`I-01`, `I-11`, `I-12`); added idempotent pre-watermark `StreamAuditStore` (`audit.py`) and independent `cdr_audit` query (`I-07`); replaced `toPandas()` with `toLocalIterator()` + 2,000-row chunked inserts (`I-09`); enabled `KAFKA_FAIL_ON_DATA_LOSS=true` (`I-05`), auto-computed snapshot SHA-256 fallbacks in `stream_summary.json` (`I-02`), delegated `pipeline_metrics` writes to `manage.py reconcile` (`I-08`), and enforced `DATASET`/`CLICKHOUSE_DATABASE` consistency (`I-16`).
- **Managed Streaming & Batch/HDFS Lifecycle Launchers (`scripts/infra/stream_run.py`, `scripts/infra/run_batch.sh`, `scripts/batch/run_batch_container.sh`, `Makefile`):** Added `make stream` / `make finish-streaming` to register runs via `manage.py new-stream`, isolate per-run Kafka topics and Spark checkpoints, freeze final broker end-offsets, and gracefully drain/stop before emitting `stream_summary.json` (`I-03`, `I-04`, `I-06`, `I-17`); removed parallel `batch` service from root `docker-compose.yml` and added `make batch` routing strictly through HDFS readiness + `manage.py batch` + `03_batch_reconcile/compose.batch.yml` (`I-13`, `I-14`, `I-15`).
- **Ordered Initialization, Fail-Closed Secrets & CI/CD (`scripts/infra/up.sh`, `docker-compose.yml`, `.github/workflows/{ci,deploy}.yml`):** Replaced insecure `:-change_me_in_env` password defaults with required `${VAR:?...}` variables (`I-20`); updated `make up` / `scripts/infra/up.sh` and `deploy.yml` to enforce ClickHouse authenticated SQL ping, `manage.py init`, and dataset inventory loading before starting dependent services (`I-18`, `I-19`).
- **API Filters & Alert Counts (`05_api_grafana/api/app.py`, `tests/api/test_api.py`):** Defaulted `dataset` from `DATASET_SCALE` (`I-16`), applied `cell_id` filter to `region_summary` (`I-22`), and fixed `active_count` vs `returned_cell_count` in `/api/v1/alerts` (`I-23`).
- **Health Script, Business Charts & Docs (`scripts/infra/health.sh`, `.env.example`, `README.md`, `docs/storage/README.md`):** Replaced `source .env` in `health.sh` with safe Python dotenv parsing (`I-21`), defaulted `SINK=clickhouse` (`I-10`), added `volkovlabs-echarts-panel 7.3.0` auto-install to Grafana (`I-24`), updated root `README.md` (`I-25`), and added `docs/storage/README.md` index (`I-26`).

---

## `perf/51-standard-1m-benchmark-rca` — Issue `#51`
- **Date:** `2026-12-12 02:19 +03:30`
- **Author:** `amin-khademi` & `mehrdad-saljoughi`
### Verified & Added
- **1M `standard` Acceptance Execution:** Verified SHA-256 integrity (`1,000,000` rows, `200` cells, `100` minutes), streamed all `1,000,000` events into `telecom_standard.cdr_clean_stream` (`55.66 s`, `20,000` windows, `954,615` completed, `20,053` dropped, `25,332` failed), and confirmed exact detection of both injected incidents (`CELL0002` at `00:25–00:28` and `CELL0004` at `01:15–01:18`).
- **Benchmark & Format Comparison (`docs/benchmark/local-1m-benchmark.md`):** Recorded local workstation (`dev-server`, i7-12650H / 16 GiB RAM) benchmark metrics: Kafka (`225,683.6 rec/s`), Spark Streaming (`17,967 events/s`, peak `2.361 GiB / 2.5 GiB` RAM), ClickHouse (`401.1 MiB`), and `JSONL.gz` (`21 MB`, `4.21 s` read) vs `Parquet` (`15 MB`, `0.20 s` read — `21×` faster).
- **Controlled Fault RCA & Network Inventory (`docs/ops/rca-and-network-table.md`):** Documented production/local port, DNS, and RBAC table plus full `Symptom -> Log -> Root Cause -> Remediation -> Retest` RCA.

---

## `test/49-late-data-backup-restore` — Issue `#49`
- **Date:** `2026-12-12 01:51 +03:30`
- **Author:** `amin-khademi`
### Added & Verified
- **Late-Data Watermark & Batch Recovery Test (`tests/streaming/test_late_data.py`):** Added Spark Structured Streaming test proving events arriving later than the 5-minute `end_ts` watermark are dropped in Streaming while retained by the Batch pipeline for Lambda reconciliation (`7 passed` in `tests/streaming/`).
- **ClickHouse Backup/Restore Verification (`scripts/storage/manage.py backup`):** Executed live Native backup, `SHA256.txt` verification (`6561b4b6ec0d5460433715c0d4cadd29510c9cc2bc92ec51027e6c2843ef06c6`), and full symmetric restore check (`exact_diff: 0`) on `telecom_fixture`.
- **Reliability Documentation (`docs/reliability/watermark-and-backup-policy.md`):** Documented the 5-minute Watermark policy, Lambda reconciliation (`v_reconciliation_diff` / `source='reconciled'`), and Native backup/restore verification procedure.

---

## `test/48-e2e-compose-verify` — Issue `#48`
- **Date:** `2026-12-12 01:32 +03:30`
- **Author:** `amin-khademi` & `Amir Masoudi`
### Added & Changed
- **Batch & HDFS Compose Integration (`docker-compose.yml`, `03_batch_reconcile/`):** Added `batch` service (`profiles: ["batch"]`) to root `docker-compose.yml` on `noc_net` (`batch_writer`), integrated Amir's HDFS cluster compose (`compose.hdfs.yml`, `hdfs/`, `config/hadoop/`), updated `compose.batch.yml`, and verified Acceptance Test 5 (`Kill + Replay` from `earliest`: `10000` deduped rows in `cdr_clean_stream FINAL`, `400` windows, `10000` attempts — zero double-counting).
- **Monorepo Standardization (`01_ingestion/`, `02_streaming/`, `03_batch_reconcile/`, `04_storage/`, `05_api_grafana/`):** Packaged services uniformly (`ingestion/`, `streaming/`, `batch/`, `api/`), added `02_streaming/requirements.txt`, standardized English `README.md` across all 5 services, and added `.github/CODEOWNERS`.
- **Unified `tests/`, `scripts/`, `docs/`, and Root Config:** Consolidated all unit tests into `tests/{streaming,batch,api}/` (`230 passed`), categorized all scripts into `scripts/{storage,infra,batch,hdfs}/` (removed obsolete `deploy_prod.sh`), centralized cross-service docs under `docs/{contracts,deployment}/`, unified `.env.example`/`.gitignore`, and updated `Makefile` and `.github/workflows/ci.yml`.

---

## `feat/47-fastapi-rest-service` — Issue `#47`
- **Date:** `2026-12-12 00:13 +03:30`
- **Author:** `amin-khademi` & `nikanmafaheri`
### Added
- **FastAPI REST Service (`05_api_grafana/`):** Added `app.py`, `requirements.txt`, and non-root `Dockerfile` with `HEALTHCHECK` exposing `GET /health`, `GET /api/v1/kpis` (`region_id`, `cell_id`, `start`, `end`, `dataset`, `view`, `limit`), `GET /api/v1/alerts` (`v_active_alerts` & `v_alert_history`), and `GET /api/v1/pipeline-metrics` (`pipeline_metrics` & `v_alert_run_state`) with strict dataset/type allowlists and parameterized ClickHouse queries.
- **Compose & CI Integration (`docker-compose.yml`, `.github/workflows/ci.yml`):** Added `api` service (`127.0.0.1:8000:8000`) on `noc_net` using read-only `grafana_reader` (`depends_on: clickhouse` healthy) and added `05_api_grafana/tests/test_api.py` (5 unit tests) to CI `pytest`.

---

## `fix/46-streaming-clickhouse-v17` — Issue `#46`
- **Date:** `2026-12-11 23:45 +03:30`
- **Author:** `amin-khademi` & `nikanmafaheri`
### Fixed & Changed
- **Streaming v1.7 ClickHouse Alignment (`02_streaming/`):** Updated `schema.py`, `sink.py`, and `job.py` to write 11-column clean events to `<db>.cdr_clean_stream`, advance `<db>.stream_progress` only after successful inserts with exponential-backoff retry, and record run summaries in `<db>.pipeline_metrics` using `stream_writer`.
- **Validation, Real Counters & Reconciliation Handoff (`02_streaming/job.py`, `test_validation.py`):** Added non-empty `subscriber_id` validation (`missing_subscriber_id`), fixed `malformed_json` detection and batch-mode deduplication guard, updated `PipelineStatsListener` to track real `input_rows`/`valid_rows`/`rejected_rows`/`duplicate_rows` counts, and generated atomic `stream_summary.json` compatible with `scripts/manage.py reconcile`.
- **Compose & Version Alignment (`docker-compose.yml`, `.env.example`, `02_streaming/Dockerfile`):** Configured `spark-streaming` with `CLICKHOUSE_USER=stream_writer`, `STREAM_CH_PASSWORD`, `CDR_RUN_ID`, `STREAM_SUMMARY_PATH`, and `depends_on: clickhouse (service_healthy)`; aligned `GRAFANA_IMAGE` (`grafana/grafana:13.3.1-ubuntu`) and `CH_RAM=4g`.
- **CI Pytest Automation (`.github/workflows/ci.yml`):** Added Java 17 setup and automated `pytest` execution for `02_streaming/test_validation.py` and `03_batch_reconcile/tests/` (`225 passed`).

---

## `feat/13-spark-batch-processing` — Issue `#13`
- **Date:** `2026-12-11 14:38 +03:30`
- **Author:** `Amir Masoudi` (dev sync & review by `amin-khademi`)
### Added
- **Spark Batch Pipeline (`03_batch_reconcile/`):** Added validated Spark Batch ingestion, timestamp normalization, quarantine storage, deduplication, profiling, Silver Parquet publication, and reference validation (`batch/`).
- **ClickHouse v1.7 Integration (`03_batch_reconcile/`):** Added `clickhouse_sink.py` and `integration.py` writing 9-column clean events to `cdr_clean_batch_stage` for ClickHouse aggregation and reconciliation.
- **HDFS Lab & Containerization:** Added `03_batch_reconcile/Dockerfile`, `compose.batch.yml` (connected to `noc_net`), HDFS analysis scripts (`scripts/analyze_silver_hdfs.py`, `run_silver_hdfs_lab.sh`), acceptance verifiers, docs, and unit tests (`tests/`).

---

## `feat/30-init-clickhouse-db` — Issue `#30`
- **Date:** `2026-12-11 01:03 +03:30`
- **Author:** `Mehrdad Saljoughi` (merge & dev alignment by `amin-khademi`)
### Added
- **ClickHouse Storage (`04_storage/`):** Added `04_storage/init.sql` (v1.7 schema across `telecom_dev`, `telecom_standard`, `telecom_fixture` with 8 tables and 7 views per DB), `04_storage/config.xml` (UTC timezone), integration examples, reference manifests, and `04_storage/README.md`.
- **Grafana Provisioning & Dashboards (`05_api_grafana/`):** Added `clickhouse.yml` datasource (`uid: ch-telecom`), updated `dashboards.yml`, added 3 NOC dashboards (`cdr-noc-live.json`, `cdr-noc-final.json`, `cdr-pipeline-quality.json`), and `api_queries.sql`.
- **Storage Scripts (`scripts/`):** Added `manage.py` (init/RBAC/reconcile), `ch.py`, `create_env.py`, `generate_sql.py`, `generate_dashboards.py`, `reference.py`, `up.sh`, `health.sh`, and `install-docker.sh`.
### Changed
- **Docker Compose & Env (`docker-compose.yml`, `.env.example`):** Added `clickhouse` service on `noc_net` (`127.0.0.1:8123`), wired `grafana` dashboards volume and `depends_on: clickhouse`, preserved `kafka`/`kafka-init`/`producer`/`spark-streaming` and production `noc.netruners.ir` defaults with CI-safe env fallbacks.
- **Gitignore (`.gitignore`):** Added local storage artifact patterns alongside `.obsidian/`.

---

## `feat/kafka-spark-streaming` — Issue `#41`
- **Date:** `2026-12-11 00:09 +03:30`
- **Author:** `nikan` (review & alignment fixes by `amin-khademi`)
### Added
- **Kafka KRaft Single-Node (`docker-compose.yml`):** Added `confluentinc/cp-kafka:7.6.0` single-node KRaft broker + `kafka-init` (`4` partitions, `RF=1`) on `noc_net` bound to `127.0.0.1:9092`.
- **Ingestion (`01_ingestion/`):** Added rate-configurable CDR Kafka producer (`producer.py`, `Dockerfile`, `requirements.txt`) supporting `.jsonl.gz` and `.jsonl` with backpressure handling and quarantine forwarding.
- **Streaming (`02_streaming/`):** Added Spark Structured Streaming job (`job.py`, `schema.py`, `sink.py`, `Dockerfile`, `test_validation.py`) with stateful 1-minute UTC window aggregation, watermark deduplication, quarantine validation, and ClickHouse/Parquet/Console sinks.
- **Developer Tooling:** Added `Makefile` and `.dockerignore`, and added `.obsidian/` to `.gitignore`.

---

## `fix/36-cd-ssh-exit` — Issue `#36`
- **Date:** `2026-12-10 16:25 +03:30`
- **Author:** `amin-khademi`
### Fixed
- **CD Pipeline (`.github/workflows/deploy.yml`):** Executed remote deploy script via `bash -s` with clean healthcheck loop exit so SSH exits with status `0` after `Grafana is healthy!`.

---

## `chore/36-parspack-auto-cd` — Issue `#36`
- **Date:** `2026-12-10 16:01 +03:30`
- **Author:** `amin-khademi`
### Changed
- **CD Pipeline (`.github/workflows/deploy.yml`):** Restored automatic `push` trigger on `main` following migration from Iran VPS to ParsPack EU (Frankfurt) VPS (`195.248.241.53`).

---

## `feat/33-local-cd-script` — Issue `#33` (PR `#34`)
- **Date:** `2026-12-10 13:56 +03:30`
- **Author:** `amin-khademi`
### Added
- **Local Deploy Script (`scripts/deploy_prod.sh`):** Added SSH deployment script for deploying `main` to `/opt/telecom-cdr-noc` on the Dorsa VPS from inside Iran.
### Changed
- **CD Pipeline (`.github/workflows/deploy.yml`):** Switched trigger to manual `workflow_dispatch` while Iran datacenter port 22 was blocked externally.

---

## `fix/28-cd-push-over-ssh` — Issue `#28` (PR `#31`)
- **Date:** `2026-12-10 13:32 +03:30`
- **Author:** `amin-khademi`
### Changed
- **CD Pipeline (`.github/workflows/deploy.yml`):** Updated deployment to sync repository files from the GitHub Actions runner to `/opt/telecom-cdr-noc` over SSH (`tar` over SSH) instead of running `git pull` on the VPS.

---

## `feat/28-grafana-noc-cd` — Issue `#28` (PR `#29`)
- **Date:** `2026-12-10 01:56 +03:30`
- **Author:** `amin-khademi`
### Added
- **Grafana (`docker-compose.yml`):** Added `grafana/grafana-oss:11.3.0` service bound to `127.0.0.1:3000`, `512m` memory limit, `restart: unless-stopped`, persistent `grafana_data` volume, `/api/health` healthcheck, and `grafana-clickhouse-datasource` plugin support.
- **Provisioning (`05_api_grafana/grafana/provisioning/`):** Added `dashboards.yml` and `clickhouse.yml.example`.
- **Environment Template (`.env.example`):** Documented Grafana environment variables.
- **CD Pipeline (`.github/workflows/deploy.yml`):** Added production deployment workflow for `main`.
- **Changelog (`CHANGELOG.md`):** Initialized project changelog.
### Changed
- **CI Pipeline (`.github/workflows/ci.yml`):** Added `docker compose config -q` validation.

---

## `chore/init-monorepo` — PR `#2`
- **Date:** `2026-12-05 00:05 +03:30`
- **Author:** `amin-khademi`
### Added
- **Monorepo Structure:** Initialized `01_ingestion`–`05_api_grafana`, `docs`, `k8s`, `scripts`, base `docker-compose.yml` (`noc_net`), `.env.example`, and `.github/workflows/ci.yml`.
