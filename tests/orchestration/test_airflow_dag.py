"""Unit tests for 06_orchestration/dags/cdr_batch_reconcile_dag.py (#54)."""

import ast
import importlib.util
from pathlib import Path

DAG_PATH = Path(__file__).resolve().parents[2] / "06_orchestration" / "dags" / "cdr_batch_reconcile_dag.py"


def _load_dag_module():
    spec = importlib.util.spec_from_file_location("cdr_batch_reconcile_dag", DAG_PATH)
    mod = importlib.util.module_from_spec(spec)
    assert spec and spec.loader
    spec.loader.exec_module(mod)
    return mod


def test_dag_file_parses_cleanly():
    source = DAG_PATH.read_text(encoding="utf-8")
    tree = ast.parse(source)
    assert tree is not None
    assert "t_check >> t_batch >> t_reconcile >> t_health" in source


def test_dag_commands_cover_all_pipeline_stages():
    mod = _load_dag_module()
    assert mod.DAG_ID == "cdr_batch_reconcile_pipeline"
    cmds = mod.build_task_commands("/opt/telecom-cdr-noc")
    assert list(cmds.keys()) == [
        "check_clickhouse_readiness",
        "run_batch_and_hdfs",
        "run_reconciliation",
        "verify_stack_health",
    ]
    assert "scripts/storage/manage.py ping" in cmds["check_clickhouse_readiness"]
    assert "scripts/infra/run_batch.sh" in cmds["run_batch_and_hdfs"]
    assert "scripts/storage/manage.py reconcile" in cmds["run_reconciliation"]
    assert "scripts/infra/health.sh" in cmds["verify_stack_health"]


def test_live_noc_audit_dag_parses_and_checks_parity(monkeypatch):
    audit_path = DAG_PATH.parent / "cdr_noc_audit_and_health_dag.py"
    source = audit_path.read_text(encoding="utf-8")
    assert ast.parse(source) is not None
    assert "t_ch >> t_parity >> t_api >> t_obs" in source

    spec = importlib.util.spec_from_file_location("cdr_noc_audit_and_health_dag", audit_path)
    mod = importlib.util.module_from_spec(spec)
    assert spec and spec.loader
    spec.loader.exec_module(mod)

    responses = iter(["280", "400", "0"])
    monkeypatch.setattr(mod, "query_clickhouse", lambda sql, database="telecom_dev": next(responses))
    res = mod.audit_reconciliation_parity()
    assert res == {"dataset": "dev", "stream_windows": 280, "final_windows": 400, "final_diff": 0}
