# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## [Unreleased]

### Added
- **Grafana (`#28`):** Added `grafana/grafana-oss:11.3.0` service to `docker-compose.yml` bound to `127.0.0.1:3000`, with `512m` memory limit, persistent `grafana_data` volume, `/api/health` healthcheck, and `grafana-clickhouse-datasource` plugin support.
- **Provisioning (`05_api_grafana`):** Added Grafana dashboard provisioning config (`dashboards.yml`) and ClickHouse datasource template (`clickhouse.yml.example`).
- **Environment Template:** Documented Grafana configuration variables in `.env.example`.
- **CD Pipeline:** Added `.github/workflows/deploy.yml` to automatically deploy `main` to `/opt/telecom-cdr-noc` on the production VPS over SSH and verify Grafana health.

### Changed
- **CI Pipeline:** Extended `.github/workflows/ci.yml` to validate `docker compose config -q`.

### Storage integration handoff (v1.7.1)
- Add ClickHouse event-level schema, owner scripts, data contracts, and provisioned Grafana dashboards.
- Retain the tested Grafana curl healthcheck and image settings (13.3.1-ubuntu, plugin 4.25.0); coordinate shared versions with Infra.
- Exclude private development tests, mocks and Spark processing adapters from the handoff; keep external team jobs independent.
- Preserve v1.7 database engines and operational publication checks.
