#!/usr/bin/env bash
set -uo pipefail
cd "$(dirname "$0")/../.."
rc=0
python3 scripts/storage/manage.py check || rc=1
set -a; source .env; set +a
curl -fsS "http://127.0.0.1:${GRAFANA_HOST_PORT:-3000}/api/health" || rc=1
printf '\n'
docker compose ps || rc=1
exit "$rc"
