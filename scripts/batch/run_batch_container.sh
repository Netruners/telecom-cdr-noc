#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../03_batch_reconcile" && pwd -P)"

# Required environment supplied by Storage Orchestrator.
required_vars=(
    CDR_DATASET
    CDR_DB
    CDR_RUN_ID
    CDR_RAW_PATH
    CDR_INVENTORY_PATH
    CDR_RAW_SHA256
    CDR_INVENTORY_SHA256
    CDR_SCOPE_START
    CDR_SCOPE_END
    CDR_SUMMARY
    CH_HTTP_URL
    CH_USER
    CH_PASSWORD
)

for name in "${required_vars[@]}"; do
    if [[ -z "${!name:-}" ]]; then
        echo "ERROR: Missing environment variable: $name" >&2
        echo "Run this script through Storage manage.py batch." >&2
        exit 1
    fi
done

if [[ ! "$CDR_RUN_ID" =~ ^[A-Za-z0-9][A-Za-z0-9_.-]{0,100}$ ]]; then
    echo "ERROR: Invalid run ID." >&2
    exit 1
fi

if [[ "$CH_USER" != "batch_writer" ]]; then
    echo "ERROR: Expected batch_writer user." >&2
    exit 1
fi

# Resolve host input paths.
RAW_PATH="$(realpath -e -- "$CDR_RAW_PATH")"
INVENTORY_PATH="$(realpath -e -- "$CDR_INVENTORY_PATH")"

if [[ "$(dirname "$RAW_PATH")" != "$(dirname "$INVENTORY_PATH")" ]]; then
    echo "ERROR: Input files must share a snapshot directory." >&2
    exit 1
fi

# Translate host paths to Compose configuration.
export CDR_RAW_HOST_DIR="$(dirname "$RAW_PATH")"
export CDR_RAW_FILENAME="$(basename "$RAW_PATH")"
export CDR_INVENTORY_FILENAME="$(basename "$INVENTORY_PATH")"

# Host summary path must match the container's bind-mounted output.
EXPECTED_SUMMARY="$ROOT/runtime/reports/integration/$CDR_RUN_ID/summary.json"

if [[ "$(realpath -m -- "$CDR_SUMMARY")" != "$EXPECTED_SUMMARY" ]]; then
    echo "ERROR: Unexpected summary path." >&2
    echo "Expected: $EXPECTED_SUMMARY" >&2
    exit 1
fi

if [[ -e "$EXPECTED_SUMMARY" ]]; then
    echo "ERROR: Summary already exists." >&2
    exit 1
fi

mkdir -p "$ROOT/runtime/data"
mkdir -p "$ROOT/runtime/reports"

# Use the ClickHouse service address inside Docker.
export CH_HTTP_URL="${BATCH_CH_HTTP_URL:-http://clickhouse:8123}"
export CDR_SILVER_ROOT="${CDR_SILVER_ROOT:-hdfs://namenode:8020/cdr/silver}"

ENV_FILE="$ROOT/../.env"
if [[ ! -f "$ENV_FILE" ]]; then
    ENV_FILE="$ROOT/../.env.example"
fi

cd "$ROOT"

echo "Starting Docker Batch execution."
echo "Dataset: $CDR_DATASET"
echo "Run ID: $CDR_RUN_ID"
echo "Silver Root: $CDR_SILVER_ROOT"

exec docker compose \
    --project-name cdr-batch \
    --env-file "$ENV_FILE" \
    -f "$ROOT/compose.batch.yml" \
    run --rm -T --no-deps batch
