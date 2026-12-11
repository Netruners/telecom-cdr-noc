#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../.."
python3 scripts/storage/create_env.py
# Compose creates the shared noc_net bridge; no separate network or stack.
docker compose config -q
docker compose pull clickhouse grafana
docker compose up -d clickhouse
# Wait for authenticated SQL, not merely a listening port.
for _ in $(seq 1 90); do
  if python3 scripts/storage/manage.py ping >/dev/null 2>&1; then break; fi
  sleep 2
done
python3 scripts/storage/manage.py ping
python3 scripts/storage/manage.py init
docker compose up -d grafana
docker compose ps
