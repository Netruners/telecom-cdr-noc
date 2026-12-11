# 05_api_grafana — FastAPI NOC API & Grafana Dashboards

Exposes the read-only FastAPI REST service over ClickHouse `v1.7` views (`grafana_reader`, `readonly=1`) alongside provisioned Grafana NOC dashboards and alerting panels.

## Architecture & Responsibilities
- Serves `/health`, `/api/v1/kpis`, `/api/v1/alerts`, `/api/v1/pipeline-metrics`, and interactive OpenAPI/Swagger docs at `/docs`.
- Validates `dataset` (`dev`, `standard`, `fixture`) and `pipeline_type` against strict allowlists and binds all SQL filters using parameterized ClickHouse queries.
- Provisions the ClickHouse Grafana datasource (`uid: ch-telecom`) and 3 NOC dashboards (`cdr-noc-live`, `cdr-noc-final`, `cdr-pipeline-quality`).

## Directory Structure
- `api/` — Core Python package (`app.py`, `__init__.py`)
- `api_queries.sql` — Reference parameterized SQL queries for the API
- `grafana/provisioning/` — Provisioned ClickHouse datasource and dashboard provider configs
- `grafana/dashboards/` — Provisioned JSON dashboards (`cdr-noc-live.json`, `cdr-noc-final.json`, `cdr-pipeline-quality.json`)
- `requirements.txt` — Latest stable Python dependencies (`fastapi`, `uvicorn`, `clickhouse-connect`, `httpx`, `pytest`)
- `Dockerfile` — Non-root (`UID 1000`) FastAPI container image (`uvicorn api.app:app`) with `HEALTHCHECK`
- `README.md` — Service documentation

## Configuration (Environment Variables)
| Variable | Default | Description |
| :--- | :--- | :--- |
| `GRAFANA_IMAGE` | `grafana/grafana:13.3.1-ubuntu` | Grafana container image |
| `GRAFANA_ADMIN_USER` | `admin` | Grafana admin username |
| `GRAFANA_ADMIN_PASSWORD` | `GENERATE` | Grafana admin password |
| `GRAFANA_CH_PASSWORD` | `GENERATE` | ClickHouse `grafana_reader` password |
| `API_HOST_PORT` | `8000` | Localhost port binding for FastAPI (`127.0.0.1:8000`) |
| `GRAFANA_HOST_PORT` | `3000` | Localhost port binding for Grafana (`127.0.0.1:3000`) |

## Quickstart (Root Docker Compose)
```bash
docker compose up -d clickhouse grafana api
curl -fsS http://127.0.0.1:8000/health
# Swagger UI: http://127.0.0.1:8000/docs
# Grafana UI: http://127.0.0.1:3000
```

## Testing & Verification
```bash
docker run --rm --entrypoint pytest -v "$PWD":/work -w /work \
  -e PYTHONPATH=/work:/work/05_api_grafana telecom-cdr-noc-api \
  tests/api/ -v
```
