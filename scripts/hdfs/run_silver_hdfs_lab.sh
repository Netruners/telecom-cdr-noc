#!/usr/bin/env bash
set -euo pipefail

# Run from the CDR project root with a local Hadoop 3.x distribution.
test -f batch/silver.py
hdfs_bin="${HADOOP_HOME:?Set HADOOP_HOME to the Hadoop installation}/bin/hdfs"
test -x "$hdfs_bin"
python_bin="${CDR_PYTHON:-.venv/bin/python}"
"$python_bin" -c 'import pyspark'

lab="$(mktemp -d "${CDR_HDFS_LAB_PARENT:-/tmp}/cdr-hdfs-lab.XXXXXXXX")"
mkdir -p "$lab/conf" "$lab/logs" "$lab/pids"
cp "$HADOOP_HOME/etc/hadoop/hadoop-env.sh" "$lab/conf/"
export HADOOP_LOG_DIR="$lab/logs"
export HADOOP_PID_DIR="$lab/pids"
export HADOOP_IDENT_STRING="cdr-lab-${lab##*.}"
export HADOOP_CONF_DIR="$lab/conf"
hdfs_uri="hdfs://127.0.0.1:19000"

cat > "$lab/conf/core-site.xml" <<EOF
<configuration>
  <property><name>fs.defaultFS</name><value>$hdfs_uri</value></property>
</configuration>
EOF
cat > "$lab/conf/hdfs-site.xml" <<EOF
<configuration>
  <property><name>dfs.replication</name><value>1</value></property>
  <property><name>dfs.namenode.name.dir</name><value>file://$lab/namenode</value></property>
  <property><name>dfs.datanode.data.dir</name><value>file://$lab/datanode</value></property>
  <property><name>dfs.namenode.http-address</name><value>127.0.0.1:19870</value></property>
  <property><name>dfs.datanode.address</name><value>127.0.0.1:19866</value></property>
  <property><name>dfs.datanode.http.address</name><value>127.0.0.1:19864</value></property>
  <property><name>dfs.datanode.ipc.address</name><value>127.0.0.1:19867</value></property>
</configuration>
EOF

lab_hdfs() {
    "$hdfs_bin" --config "$lab/conf" "$@"
}

cleanup() {
    lab_hdfs --daemon stop datanode || true
    lab_hdfs --daemon stop namenode || true
    printf 'Lab configuration and logs: %s\n' "$lab" >&2
}
trap cleanup EXIT
lab_hdfs namenode -format -nonInteractive
lab_hdfs --daemon start namenode
lab_hdfs --daemon start datanode
for ((probe=0; probe<30; probe++)); do
    if lab_hdfs dfsadmin -report -live > "$lab/hdfs-report.log" &&
        grep -q 'Live datanodes (1)' "$lab/hdfs-report.log"; then
        break
    fi
    sleep 1
done
grep -q 'Live datanodes (1)' "$lab/hdfs-report.log"
timeout 60 "$hdfs_bin" --config "$lab/conf" dfsadmin -safemode wait

run_id="silver-hdfs-${lab##*.}"
batch_args=(
    --input-dir data/raw/dev --dataset cdr_dev --run-id "$run_id"
    --scope-start-utc 2026-01-01T00:00:00Z --scope-end-utc 2026-01-01T00:20:00Z
    --silver-root "$hdfs_uri/cdr/silver"
    --report-root "$lab/reports"
    --inventory-quarantine-root "$lab/quarantine/inventory"
    --cdr-quarantine-root "$lab/quarantine/cdr"
)
snapshot="/cdr/silver/dataset=cdr_dev/run_id=$run_id"
run_attempt() {
    env -u HADOOP_CONF_DIR "$python_bin" -m batch.cli "${batch_args[@]}" \
        --attempt-id "attempt-$1" 2> >(tee "$lab/attempt-$1.stderr.log" >&2) \
        | tee "$lab/attempt-$1.json"
}

fingerprint() {
    lab_hdfs dfs -checksum "$snapshot/_silver_manifest.json" "$snapshot/events/*.parquet"
}

run_attempt 001
fingerprint > "$lab/silver-before-retry.checksums"
run_attempt 002
fingerprint > "$lab/silver-after-retry.checksums"
cmp "$lab/silver-before-retry.checksums" "$lab/silver-after-retry.checksums"

"$python_bin" - "$lab" <<'PY'
import json
from pathlib import Path
import sys

logs = Path(sys.argv[1])
first, retry = (
    json.loads((logs / f"attempt-{attempt}.json").read_text())
    for attempt in ("001", "002")
)
for summary, reused in ((first, False), (retry, True)):
    silver = summary["silver"]
    if (
        summary["execution_status"] != "SUCCESS"
        or summary["quality_verdict"] != "PASS"
        or silver["accepted_unique_rows"] != 10_000
        or silver["accepted_unique_rows"] != summary["cdr"]["accepted_unique_rows"]
        or silver["reused_existing"] is not reused
        or not silver["events_path"].startswith("hdfs://")
    ):
        raise SystemExit(f"Unexpected Silver acceptance result: {summary}")
if first["silver"]["events_path"] != retry["silver"]["events_path"]:
    raise SystemExit("Retry returned a different Silver snapshot")
PY

lab_hdfs dfs -ls -R "$snapshot" | tee "$lab/hdfs-silver-files.log"
lab_hdfs dfs -cat "$snapshot/_silver_manifest.json" | tee "$lab/silver-manifest.json"
env -u HADOOP_CONF_DIR "$python_bin" -m scripts.verify_silver_dev_hdfs "$lab" \
    | tee "$lab/spark-readback.log"
printf 'Silver HDFS acceptance: PASS\n'
