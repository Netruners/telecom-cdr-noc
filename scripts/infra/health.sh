#!/usr/bin/env bash
set -uo pipefail
cd "$(dirname "$0")/../.."
rc=0
python3 scripts/storage/manage.py check || rc=1
GRAFANA_PORT=$(python3 -c '
from pathlib import Path
p = Path(".env")
if p.exists():
    for line in p.read_text(encoding="utf-8").splitlines():
        if line.strip() and not line.lstrip().startswith("#") and "=" in line:
            k, v = line.split("=", 1)
            if k.strip() == "GRAFANA_HOST_PORT":
                print(v.strip())
                break
')
curl -fsS "http://127.0.0.1:${GRAFANA_PORT:-3000}/api/health" || rc=1
printf '\n'
docker compose ps || rc=1
exit "$rc"
