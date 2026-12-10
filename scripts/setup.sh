#!/usr/bin/env bash
set -euo pipefail

echo "=== NetRuners Telecom CDR NOC - Environment Setup ==="

if [ ! -f ".env" ]; then
    echo "Creating .env from .env.example..."
    cp .env.example .env
    echo "WARNING: Please update passwords inside .env before starting production services."
else
    echo ".env already exists. Skipping copy."
fi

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
