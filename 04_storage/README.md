# 04_storage — ClickHouse OLAP Storage (v1.7)

Defines the ClickHouse `v1.7` OLAP databases, tables, analytical views, constraints, and least-privilege RBAC roles powering both real-time NOC dashboards and Batch/Stream reconciliation.

## Architecture & Responsibilities
- Isolates workloads into three `Atomic` databases: `telecom_dev`, `telecom_standard`, and `telecom_fixture` (8 tables and 7 `SQL SECURITY DEFINER` views per database).
- Enforces data integrity with `CHECK` constraints (`notEmpty`, `start_ts <= end_ts`, `window_start = toStartOfMinute(end_ts)`, `schema_version = 1`) and `ReplacingMergeTree` deduplication on `cdr_clean_stream`.
- Computes real-time KPIs (`v_kpi_stream`), active 2-minute consecutive alerts (`v_active_alerts`), historical incidents (`v_alert_history`), and Stream-vs-Batch diffs (`v_reconciliation_diff`, `v_final_diff`).
- Enforces RBAC separation: `noc_admin` (owner), `stream_writer`, `batch_writer`, and `grafana_reader` (`readonly=1`).

## Directory Structure
- `init.sql` — Generated `v1.7` DDL for all 3 databases, 24 tables, and 21 views
- `config.xml` — ClickHouse server configuration (enforces `UTC` timezone)
- `reference_data/` — Official SHA-256 manifests (`dev.MANIFEST.json`, `standard.MANIFEST.json`)
- `integration/` — Example handoff JSONs (`stream_summary.example.json`, `batch_summary.example.json`, `compose-network-example.yaml`)
- `README.md` — Service documentation

## Configuration (Environment Variables)
| Variable | Default | Description |
| :--- | :--- | :--- |
| `CLICKHOUSE_IMAGE` | `clickhouse/clickhouse-server:26.8` | ClickHouse server image |
| `CLICKHOUSE_USER` | `noc_admin` | Administrative database owner |
| `CLICKHOUSE_PASSWORD` | `GENERATE` | Admin password (in local `.env` only) |
| `STREAM_CH_PASSWORD` | `GENERATE` | Password for `stream_writer` |
| `BATCH_CH_PASSWORD` | `GENERATE` | Password for `batch_writer` |
| `GRAFANA_CH_PASSWORD` | `GENERATE` | Password for `grafana_reader` (`readonly=1`) |
| `CH_RAM` / `CH_CPUS` | `4g` / `2` | Container resource limits |

## Quickstart (Root Docker Compose)
```bash
# Start ClickHouse, initialize v1.7 schemas/RBAC, and verify health
bash scripts/infra/up.sh
python3 scripts/storage/manage.py load-inventory dev ./data/dev/cell_inventory.csv
```

## Testing & Verification
```bash
python3 scripts/storage/manage.py ping
python3 scripts/storage/manage.py check
```
