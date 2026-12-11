#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../03_batch_reconcile" && pwd -P)"
cd "$ROOT"

IMAGE="${BATCH_IMAGE:-telecom-cdr-batch:dev}"
RAW_DIR="$(realpath -e -- "${1:-$ROOT/data/raw/dev}")"

echo "===== BATCH DEPLOYMENT PREFLIGHT ====="

# 1. Batch image
docker image inspect "$IMAGE" >/dev/null
echo "Batch Image: PASS"

# 2. Docker network
docker network inspect noc_net >/dev/null
echo "Docker Network: PASS"

# 3. HDFS service health
for service in namenode datanode; do
    cid="$(docker compose \
        -p cdr-hdfs \
        -f compose.hdfs.yml \
        ps -q "$service")"

    if [[ -z "$cid" ]]; then
        echo "ERROR: $service is not running." >&2
        exit 1
    fi

    status="$(docker inspect \
        --format '{{.State.Health.Status}}' "$cid")"

    if [[ "$status" != "healthy" ]]; then
        echo "ERROR: $service is $status." >&2
        exit 1
    fi

    echo "HDFS $service: PASS"
done

# 4. Silver directory
docker compose \
    -p cdr-hdfs \
    -f compose.hdfs.yml \
    exec -T namenode hdfs dfs -test -d /cdr/silver

echo "HDFS Silver Directory: PASS"

# 5. Runtime directories
mkdir -p runtime/data runtime/reports

# 6. Container-level permissions and connectivity
docker run --rm \
    --network noc_net \
    --mount "type=bind,source=$RAW_DIR,target=/input,readonly" \
    --mount "type=bind,source=$ROOT/config/hadoop,target=/opt/hadoop-conf,readonly" \
    --mount "type=bind,source=$ROOT/runtime/data,target=/opt/cdr-batch/data" \
    --mount "type=bind,source=$ROOT/runtime/reports,target=/opt/cdr-batch/reports" \
    --entrypoint /bin/bash \
    "$IMAGE" -ec '
        test "$(id -u)" -ne 0
        echo "Non-root Execution: PASS"

        test -r /input/MANIFEST.json
        test -r /input/cell_inventory.csv
        echo "Input Snapshot Access: PASS"

        test -r /opt/hadoop-conf/core-site.xml
        test -r /opt/hadoop-conf/hdfs-site.xml
        test -r /opt/hadoop-conf/spark-defaults.conf
        echo "Hadoop Configuration Access: PASS"

        test -w /opt/cdr-batch/data
        test -w /opt/cdr-batch/reports
        echo "Runtime Mount Permissions: PASS"

        test -r "$CLICKHOUSE_JDBC_JAR"
        echo "JDBC Driver: PASS"

        curl -fsS --connect-timeout 5 --max-time 10 \
            http://clickhouse:8123/ping

        echo "ClickHouse Connectivity: PASS"
    '

echo "====================================="
echo "BATCH DEPLOYMENT PREFLIGHT: PASS"
