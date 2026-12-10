# Changelog

All notable changes to this project are documented in this file in reverse chronological order (newest at the top).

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
