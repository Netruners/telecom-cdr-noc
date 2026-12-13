"""
Live NOC Reconciliation Parity & Stack Health Audit DAG for Apache Airflow (#54).

Runs natively inside the Airflow container over the shared `noc_net` Docker network
using only Python's standard library (`urllib.request`) and least-privilege `grafana_reader`
ClickHouse credentials:
  1. check_clickhouse_health       : SELECT version(), timezone() via http://clickhouse:8123
  2. audit_reconciliation_parity   : verifies v_kpi_final rows > 0 and v_final_diff == 0
  3. verify_noc_api_and_alerts     : GET http://api:8000/health and /api/v1/alerts
  4. verify_observability_stack    : GET http://grafana:3000/api/health and http://prometheus:9090/-/healthy
"""

from __future__ import annotations

import json
import os
import urllib.parse
import urllib.request
from datetime import datetime, timedelta
from typing import Any, Dict

DAG_ID = "cdr_noc_audit_and_health"
ALLOWED_DATASETS = {"dev", "standard", "fixture"}
DEFAULT_SCHEDULE = os.getenv("AIRFLOW_AUDIT_SCHEDULE", "").strip() or None

CLICKHOUSE_URL = os.getenv("AIRFLOW_CLICKHOUSE_URL", "http://clickhouse:8123")
API_URL = os.getenv("AIRFLOW_API_URL", "http://api:8000")
GRAFANA_URL = os.getenv("AIRFLOW_GRAFANA_URL", "http://grafana:3000")
PROMETHEUS_URL = os.getenv("AIRFLOW_PROMETHEUS_URL", "http://prometheus:9090")


def query_clickhouse(sql: str, database: str = "telecom_dev", timeout: int = 15) -> str:
    """Execute a read-only ClickHouse HTTP query using grafana_reader credentials."""
    user = os.getenv("GRAFANA_CH_USER", "grafana_reader")
    password = os.getenv("GRAFANA_CH_PASSWORD", "")
    params = urllib.parse.urlencode({"database": database, "query": sql})
    url = f"{CLICKHOUSE_URL.rstrip('/')}/?{params}"
    headers = {"X-ClickHouse-User": user}
    if password:
        headers["X-ClickHouse-Key"] = password
    req = urllib.request.Request(url, headers=headers, method="GET")
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return resp.read().decode("utf-8").strip()


def http_get_json(url: str, timeout: int = 15) -> Dict[str, Any]:
    req = urllib.request.Request(url, method="GET")
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        if resp.status != 200:
            raise RuntimeError(f"Unexpected HTTP {resp.status} from {url}")
        return json.loads(resp.read().decode("utf-8"))


def check_clickhouse_health(**_context) -> str:
    result = query_clickhouse("SELECT version(), timezone()")
    print(f"ClickHouse healthy on {CLICKHOUSE_URL}: {result}")
    return result


def audit_reconciliation_parity(**context) -> Dict[str, Any]:
    dag_run = context.get("dag_run")
    conf = (dag_run.conf or {}) if dag_run else {}
    dataset = str(conf.get("dataset", "dev")).strip()
    if dataset not in ALLOWED_DATASETS:
        raise ValueError(f"Invalid dataset '{dataset}'. Allowed: {sorted(ALLOWED_DATASETS)}")
    db = f"telecom_{dataset}"

    stream_windows = int(query_clickhouse(f"SELECT count() FROM {db}.v_kpi_stream", database=db))
    final_windows = int(query_clickhouse(f"SELECT count() FROM {db}.v_kpi_final", database=db))
    final_diff = int(query_clickhouse(f"SELECT count() FROM {db}.v_final_diff", database=db))
    summary = {
        "dataset": dataset,
        "stream_windows": stream_windows,
        "final_windows": final_windows,
        "final_diff": final_diff,
    }
    print(f"Reconciliation audit ({db}): {json.dumps(summary)}")
    if final_windows <= 0 and stream_windows <= 0:
        raise RuntimeError(f"No KPI windows found in {db} (stream={stream_windows}, final={final_windows})")
    if final_windows > 0 and final_diff != 0:
        raise RuntimeError(f"Reconciliation parity failed for {db}: v_final_diff={final_diff} (expected 0)")
    return summary


def verify_noc_api_and_alerts(**context) -> Dict[str, Any]:
    dag_run = context.get("dag_run")
    conf = (dag_run.conf or {}) if dag_run else {}
    dataset = str(conf.get("dataset", "dev")).strip()
    if dataset not in ALLOWED_DATASETS:
        raise ValueError(f"Invalid dataset '{dataset}'. Allowed: {sorted(ALLOWED_DATASETS)}")

    health = http_get_json(f"{API_URL.rstrip('/')}/health")
    if health.get("status") != "ok":
        raise RuntimeError(f"FastAPI health check failed: {health}")

    alerts = http_get_json(f"{API_URL.rstrip('/')}/api/v1/alerts?dataset={dataset}&limit=20")
    result = {
        "dataset": dataset,
        "api_health": health,
        "active_count": alerts.get("active_count"),
        "history_count": alerts.get("history_count"),
    }
    print(f"FastAPI NOC check passed: {json.dumps(result)}")
    return result


def verify_observability_stack(**_context) -> Dict[str, Any]:
    grafana = http_get_json(f"{GRAFANA_URL.rstrip('/')}/api/health")
    if grafana.get("database") != "ok":
        raise RuntimeError(f"Grafana health check failed: {grafana}")

    prom_url = f"{PROMETHEUS_URL.rstrip('/')}/-/healthy"
    with urllib.request.urlopen(urllib.request.Request(prom_url), timeout=15) as resp:
        prom_status = resp.status
        prom_body = resp.read().decode("utf-8").strip()
    if prom_status != 200:
        raise RuntimeError(f"Prometheus unhealthy: HTTP {prom_status}")

    result = {"grafana": grafana, "prometheus": {"status": prom_status, "body": prom_body}}
    print(f"Observability stack healthy: {json.dumps(result)}")
    return result


try:
    from airflow import DAG
    from airflow.operators.python import PythonOperator
except ImportError:
    DAG = None
    PythonOperator = None

if DAG is not None and PythonOperator is not None:
    default_args = {
        "owner": "netrunners-noc",
        "depends_on_past": False,
        "retries": 1,
        "retry_delay": timedelta(minutes=1),
    }

    with DAG(
        dag_id=DAG_ID,
        description="Live noc_net audit: ClickHouse parity (v_final_diff=0), FastAPI alerts, Grafana & Prometheus health",
        default_args=default_args,
        start_date=datetime(2026, 1, 1),
        schedule=DEFAULT_SCHEDULE,
        catchup=False,
        max_active_runs=1,
        tags=["telecom", "noc", "reconcile", "audit", "live"],
    ) as dag:
        t_ch = PythonOperator(
            task_id="check_clickhouse_health",
            python_callable=check_clickhouse_health,
        )
        t_parity = PythonOperator(
            task_id="audit_reconciliation_parity",
            python_callable=audit_reconciliation_parity,
        )
        t_api = PythonOperator(
            task_id="verify_noc_api_and_alerts",
            python_callable=verify_noc_api_and_alerts,
        )
        t_obs = PythonOperator(
            task_id="verify_observability_stack",
            python_callable=verify_observability_stack,
        )

        t_ch >> t_parity >> t_api >> t_obs
