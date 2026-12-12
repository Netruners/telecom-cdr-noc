"""
Apache Airflow DAG for Telecom CDR NOC Batch & Reconciliation Pipeline (#54).

Orchestrates the official v1.7 Batch -> Reconciliation -> Health verification flow:
  1. check_clickhouse_readiness : authenticated SQL ping via scripts/storage/manage.py
  2. run_batch_and_hdfs         : official launcher scripts/infra/run_batch.sh (HDFS + manage.py batch)
  3. run_reconciliation         : scripts/storage/manage.py reconcile (when stream_summary is present)
  4. verify_stack_health        : scripts/infra/health.sh end-to-end health verification
"""

from __future__ import annotations

import os
from datetime import datetime, timedelta
from typing import Dict

REPO_ROOT = os.getenv("CDR_REPO_ROOT", "/opt/telecom-cdr-noc")
DAG_ID = "cdr_batch_reconcile_pipeline"
DEFAULT_SCHEDULE = os.getenv("AIRFLOW_CDR_SCHEDULE", "").strip() or None


def build_task_commands(repo_root: str = REPO_ROOT) -> Dict[str, str]:
    """Return deterministic shell commands for each DAG stage."""
    return {
        "check_clickhouse_readiness": (
            f"cd {repo_root} && "
            "python3 scripts/storage/manage.py ping"
        ),
        "run_batch_and_hdfs": (
            f"cd {repo_root} && "
            "DATASET=\"{{ dag_run.conf.get('dataset', 'dev') }}\" "
            "RUN_ID=\"{{ dag_run.conf.get('run_id', 'airflow-' ~ ds_nodash ~ '-' ~ ts_nodash) }}\" "
            "bash scripts/infra/run_batch.sh"
        ),
        "run_reconciliation": (
            f"cd {repo_root} && "
            "DS=\"{{ dag_run.conf.get('dataset', 'dev') }}\"; "
            "RID=\"{{ dag_run.conf.get('run_id', 'airflow-' ~ ds_nodash ~ '-' ~ ts_nodash) }}\"; "
            "SUMMARY=\"{{ dag_run.conf.get('stream_summary', '') }}\"; "
            "if [ -z \"$SUMMARY\" ]; then SUMMARY=\"evidence/${DS}/${RID}/stream_summary.json\"; fi; "
            "if [ -f \"$SUMMARY\" ]; then "
            "  python3 scripts/storage/manage.py reconcile \"$DS\" --run-id \"$RID\" --yes --stream-summary \"$SUMMARY\"; "
            "else "
            "  echo \"No stream_summary.json found at $SUMMARY — batch-only run; skipping reconcile.\"; "
            "fi"
        ),
        "verify_stack_health": (
            f"cd {repo_root} && "
            "bash scripts/infra/health.sh"
        ),
    }


try:
    from airflow import DAG
    from airflow.operators.bash import BashOperator
except ImportError:  # Allow lightweight unit testing without installing apache-airflow
    DAG = None
    BashOperator = None

if DAG is not None and BashOperator is not None:
    _cmds = build_task_commands(REPO_ROOT)

    default_args = {
        "owner": "netrunners-noc",
        "depends_on_past": False,
        "retries": 1,
        "retry_delay": timedelta(minutes=2),
    }

    with DAG(
        dag_id=DAG_ID,
        description="Orchestrates CDR Batch/HDFS, Storage Reconciliation, and NOC Health Verification",
        default_args=default_args,
        start_date=datetime(2026, 1, 1),
        schedule=DEFAULT_SCHEDULE,
        catchup=False,
        max_active_runs=1,
        tags=["telecom", "cdr", "batch", "reconcile"],
    ) as dag:
        t_check = BashOperator(
            task_id="check_clickhouse_readiness",
            bash_command=_cmds["check_clickhouse_readiness"],
        )
        t_batch = BashOperator(
            task_id="run_batch_and_hdfs",
            bash_command=_cmds["run_batch_and_hdfs"],
        )
        t_reconcile = BashOperator(
            task_id="run_reconciliation",
            bash_command=_cmds["run_reconciliation"],
        )
        t_health = BashOperator(
            task_id="verify_stack_health",
            bash_command=_cmds["verify_stack_health"],
        )

        t_check >> t_batch >> t_reconcile >> t_health
