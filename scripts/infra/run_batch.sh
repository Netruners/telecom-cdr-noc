#!/usr/bin/env bash
# Official Batch & Reconciliation Launcher (I-13, I-14, I-15, I-19)
# Always routes execution through Storage Orchestrator (`manage.py batch`)
# and coordinates HDFS readiness + `/cdr/silver` permissions when using HDFS.
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd -P)"
cd "$REPO_ROOT"

DATASET="${DATASET:-dev}"
RUN_ID="${RUN_ID:-batch-${DATASET}-$(date -u +%Y%m%dT%H%M%SZ)}"
RAW_DIR="${RAW_DIR:-${DATA_DIR:-./data}/${DATASET}}"
RAW_FILE="${RAW_FILE:-}"
PROFILE="${PROFILE:-baseline}"
CDR_SILVER_ROOT="${CDR_SILVER_ROOT:-hdfs://namenode:8020/cdr/silver}"

case "$DATASET" in
  dev)
    SCOPE_START="${SCOPE_START:-2026-01-01T00:00:00Z}"
    SCOPE_END="${SCOPE_END:-2026-01-01T00:20:00Z}"
    ;;
  standard)
    SCOPE_START="${SCOPE_START:-2026-01-01T00:00:00Z}"
    SCOPE_END="${SCOPE_END:-2026-01-01T01:40:00Z}"
    ;;
  fixture)
    SCOPE_START="${SCOPE_START:-2026-01-01T00:00:00Z}"
    SCOPE_END="${SCOPE_END:-2026-01-01T00:20:00Z}"
    PROFILE="${PROFILE:-fixture}"
    ;;
  *)
    echo "ERROR: Unsupported DATASET='$DATASET' (expected dev, standard, or fixture)." >&2
    exit 1
    ;;
esac

if [[ ! -d "$RAW_DIR" ]]; then
  echo "ERROR: RAW_DIR does not exist: $RAW_DIR" >&2
  exit 1
fi

INV_PATH="${RAW_DIR}/cell_inventory.csv"
if [[ ! -f "$INV_PATH" ]]; then
  echo "ERROR: cell_inventory.csv not found in $RAW_DIR" >&2
  exit 1
fi

# 1. Verify ClickHouse authenticated readiness and load dataset inventory (I-19)
python3 scripts/storage/manage.py ping
python3 scripts/storage/manage.py load-inventory "$DATASET" "$INV_PATH"

# 2. If targeting HDFS, build/start HDFS on noc_net, wait for Safe Mode OFF, and prepare /cdr/silver (I-15)
if [[ "$CDR_SILVER_ROOT" == hdfs://* ]]; then
  HDFS_COMPOSE="$REPO_ROOT/03_batch_reconcile/compose.hdfs.yml"
  if ! docker image inspect telecom-cdr-hdfs:3.5.0 >/dev/null 2>&1; then
    echo "Building HDFS image (telecom-cdr-hdfs:3.5.0)..."
    docker build -t telecom-cdr-hdfs:3.5.0 -f "$REPO_ROOT/03_batch_reconcile/hdfs/Dockerfile" "$REPO_ROOT/03_batch_reconcile"
  fi
  echo "Starting HDFS cluster on shared noc_net..."
  docker compose --project-name cdr-hdfs -f "$HDFS_COMPOSE" up -d namenode datanode

  echo "Waiting for HDFS datanode readiness (Safe mode OFF)..."
  HDFS_READY=0
  for _ in $(seq 1 40); do
    if docker compose --project-name cdr-hdfs -f "$HDFS_COMPOSE" exec -T namenode \
        bash -lc "hdfs dfsadmin -safemode get | grep -q 'Safe mode is OFF' && hdfs dfsadmin -report -live | grep -Eq '^Hostname: datanode[[:space:]]*$'" \
        >/dev/null 2>&1; then
      HDFS_READY=1
      break
    fi
    sleep 3
  done

  if [[ "$HDFS_READY" -ne 1 ]]; then
    echo "ERROR: HDFS cluster did not become ready in time." >&2
    docker compose --project-name cdr-hdfs -f "$HDFS_COMPOSE" ps
    exit 1
  fi

  docker compose --project-name cdr-hdfs -f "$HDFS_COMPOSE" exec -T namenode \
    bash -lc "hdfs dfs -mkdir -p /cdr/silver && hdfs dfs -chmod 777 /cdr/silver"
fi

# 3. Export CDR_SILVER_ROOT and delegate strictly to Storage Orchestrator (`manage.py batch`) (I-14)
export CDR_SILVER_ROOT
SUMMARY_PATH="$REPO_ROOT/03_batch_reconcile/runtime/reports/integration/${RUN_ID}/summary.json"
mkdir -p "$(dirname "$SUMMARY_PATH")"

BATCH_CMD=(
  python3 scripts/storage/manage.py batch "$DATASET"
  --run-id "$RUN_ID"
  --yes
  --raw-dir "$RAW_DIR"
  --profile "$PROFILE"
  --scope-start "$SCOPE_START"
  --scope-end "$SCOPE_END"
  --summary "$SUMMARY_PATH"
)
if [[ -n "$RAW_FILE" ]]; then
  BATCH_CMD+=(--raw-file "$RAW_FILE")
fi
BATCH_CMD+=(-- bash "$REPO_ROOT/scripts/batch/run_batch_container.sh")

echo "Launching orchestrated Batch run: dataset=${DATASET}, run_id=${RUN_ID}, silver_root=${CDR_SILVER_ROOT}"
exec "${BATCH_CMD[@]}"
