#!/usr/bin/env bash
set -euo pipefail

echo "=== NetRuners Telecom CDR NOC - Environment Setup ==="

cd "$(dirname "$0")/../.."
python3 scripts/storage/create_env.py

if ! command -v docker >/dev/null 2>&1; then
    echo "ERROR: Docker is not installed." >&2
    exit 1
fi

echo "Validating docker-compose.yml..."
if docker compose config >/dev/null; then
    echo "SUCCESS: docker-compose.yml is valid."
else
    echo "ERROR: docker-compose.yml validation failed with exit code $?" >&2
    exit 1
fi
