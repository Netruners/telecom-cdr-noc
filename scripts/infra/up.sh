#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../.."

# 1. Ensure .env exists with generated secrets (idempotent — never overwrites existing .env)
python3 scripts/storage/create_env.py

# 2. Validate Compose configuration (fails closed if required secrets are missing)
docker compose config -q

DATASET="${DATASET:-$(python3 -c "
import pathlib
val = 'dev'
p = pathlib.Path('.env')
if p.exists():
    for line in p.read_text(encoding='utf-8').splitlines():
        s = line.strip()
        if s.startswith('DATASET_SCALE=') and '=' in s:
            val = s.split('=', 1)[1].strip().strip('\"').strip(\"'\") or 'dev'
print(val)
")}"

# 3. Start ClickHouse first and wait for authenticated SQL readiness (not just open port)
docker compose up -d clickhouse
for _ in $(seq 1 90); do
  if python3 scripts/storage/manage.py ping >/dev/null 2>&1; then
    break
  fi
  sleep 2
done
python3 scripts/storage/manage.py ping

# 4. Initialize schemas, views, and least-privilege roles idempotently
python3 scripts/storage/manage.py init

# 5. Load cell inventory for the target dataset before starting dependent consumers (I-19)
INV_PATH="${DATA_DIR:-./data}/${DATASET}/cell_inventory.csv"
if [[ -f "$INV_PATH" ]]; then
  echo "Loading cell inventory for dataset=${DATASET} from ${INV_PATH}..."
  python3 scripts/storage/manage.py load-inventory "${DATASET}" "${INV_PATH}"
else
  echo "WARNING: Inventory file not found at ${INV_PATH}; skipping load-inventory." >&2
fi

# 6. Start dependent core services (Grafana, Kafka, topic initializer, FastAPI)
docker compose up -d grafana kafka kafka-init api

# 7. Wait for Grafana and FastAPI health checks
for _ in $(seq 1 30); do
  if curl -fsS http://127.0.0.1:${GRAFANA_HOST_PORT:-3000}/api/health >/dev/null 2>&1 \
     && curl -fsS http://127.0.0.1:${API_HOST_PORT:-8000}/health >/dev/null 2>&1; then
    break
  fi
  sleep 2
done

docker compose ps
