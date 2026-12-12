"""
FastAPI REST service for Telecom CDR NOC KPIs, alerts, and pipeline metrics.
Queries ClickHouse v1.7 read-only views using the grafana_reader (readonly=1) account.
"""

import logging
import os
from datetime import datetime, timezone
from typing import Any, Dict, List, Literal, Optional

import clickhouse_connect
from fastapi import Depends, FastAPI, HTTPException, Query

logger = logging.getLogger(__name__)

ALLOWED_DATASETS = {"dev", "standard", "fixture"}
ALLOWED_PIPELINE_TYPES = {"streaming", "batch", "reconciliation"}

app = FastAPI(
    title="Telecom CDR NOC API",
    version="1.7.0",
    description="Read-only REST API over ClickHouse v1.7 KPIs, active alerts, and pipeline metrics.",
)


def get_ch_client():
    """Create a ClickHouse client using the configured reader credentials."""
    host = os.getenv("CLICKHOUSE_HOST", "clickhouse")
    port = int(os.getenv("CLICKHOUSE_PORT", "8123"))
    user = os.getenv("CLICKHOUSE_USER", "grafana_reader")
    password = os.getenv("CLICKHOUSE_PASSWORD", "")
    database = os.getenv("CLICKHOUSE_DATABASE", "telecom_dev")

    client = clickhouse_connect.get_client(
        host=host,
        port=port,
        username=user,
        password=password,
        database=database,
        connect_timeout=5,
        send_receive_timeout=20,
    )
    try:
        yield client
    finally:
        client.close()


def _resolve_db(dataset: str) -> str:
    if dataset not in ALLOWED_DATASETS:
        raise HTTPException(
            status_code=400,
            detail=f"Invalid dataset '{dataset}'. Allowed: {sorted(ALLOWED_DATASETS)}",
        )
    return f"telecom_{dataset}"


def _parse_utc(value: Optional[str], default: str) -> datetime:
    raw = (value or default).strip()
    try:
        dt = datetime.fromisoformat(raw.replace("Z", "+00:00"))
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=f"Invalid ISO-8601 timestamp: {raw}") from exc
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc).replace(tzinfo=None)


def _rows_to_dicts(result) -> List[Dict[str, Any]]:
    cols = list(result.column_names)
    rows = []
    for row in result.result_rows:
        item: Dict[str, Any] = {}
        for col, val in zip(cols, row):
            item[col] = val.isoformat() if isinstance(val, datetime) else val
        rows.append(item)
    return rows


@app.get("/health")
def health(client=Depends(get_ch_client)) -> Dict[str, str]:
    """Verify API liveness and ClickHouse connectivity."""
    try:
        res = client.query("SELECT 1 AS health")
        if not res.result_rows or res.result_rows[0][0] != 1:
            raise RuntimeError("Unexpected ClickHouse health query result")
        return {"status": "ok", "clickhouse": "ok"}
    except Exception as exc:
        logger.error("ClickHouse health check failed: %s", exc)
        raise HTTPException(status_code=503, detail=f"ClickHouse unavailable: {exc}") from exc


def _default_dataset() -> str:
    return os.getenv("DATASET_SCALE", "dev").strip() or "dev"


@app.get("/api/v1/kpis")
def get_kpis(
    dataset: Optional[str] = Query(None, description="Dataset allowlist: dev, standard, fixture"),
    region_id: Optional[str] = Query(None, description="Filter by region_id (e.g. R1)"),
    cell_id: Optional[str] = Query(None, description="Filter by cell_id (e.g. CELL0001)"),
    start: Optional[str] = Query(None, description="Inclusive UTC start (ISO-8601)"),
    end: Optional[str] = Query(None, description="Exclusive UTC end (ISO-8601)"),
    view: Literal["final", "stream"] = Query("final", description="Target KPI view"),
    limit: int = Query(500, ge=1, le=10000),
    client=Depends(get_ch_client),
) -> Dict[str, Any]:
    """Query cell-minute KPIs and per-region summary from v_kpi_final or v_kpi_stream."""
    ds = dataset or _default_dataset()
    db = _resolve_db(ds)
    target_view = "v_kpi_final" if view == "final" else "v_kpi_stream"
    start_dt = _parse_utc(start, "2026-01-01T00:00:00Z")
    end_dt = _parse_utc(end, "2026-01-02T00:00:00Z")
    if start_dt >= end_dt:
        raise HTTPException(status_code=400, detail="'start' must be earlier than 'end'")

    params = {
        "from": start_dt,
        "to": end_dt,
        "cell": (cell_id or "").strip(),
        "region": (region_id or "").strip(),
        "limit": limit,
    }
    source_col = ", source" if view == "final" else ""

    kpi_sql = (
        f"SELECT cell_id, window_start, region_id, completed_cnt, dropped_cnt, failed_cnt, "
        f"established_cnt, total_attempts, drop_rate, fail_rate{source_col} "
        f"FROM {db}.{target_view} "
        "WHERE window_start >= {from:DateTime('UTC')} AND window_start < {to:DateTime('UTC')} "
        "AND ({cell:String} = '' OR cell_id = {cell:String}) "
        "AND ({region:String} = '' OR region_id = {region:String}) "
        "ORDER BY window_start, cell_id LIMIT {limit:UInt32}"
    )
    region_sql = (
        f"SELECT region_id, sum(total_attempts) AS attempts, sum(established_cnt) AS established, "
        "100.0 * sum(dropped_cnt) / nullIf(sum(established_cnt), 0) AS drop_pct, "
        "100.0 * sum(failed_cnt) / nullIf(sum(total_attempts), 0) AS fail_pct "
        f"FROM {db}.{target_view} "
        "WHERE window_start >= {from:DateTime('UTC')} AND window_start < {to:DateTime('UTC')} "
        "AND ({cell:String} = '' OR cell_id = {cell:String}) "
        "AND ({region:String} = '' OR region_id = {region:String}) "
        "GROUP BY region_id ORDER BY region_id"
    )

    items = _rows_to_dicts(client.query(kpi_sql, parameters=params))
    region_summary = _rows_to_dicts(client.query(region_sql, parameters=params))
    return {
        "dataset": ds,
        "view": target_view,
        "count": len(items),
        "items": items,
        "region_summary": region_summary,
    }


@app.get("/api/v1/alerts")
def get_alerts(
    dataset: Optional[str] = Query(None, description="Dataset allowlist: dev, standard, fixture"),
    only_firing: bool = Query(False, description="Return only currently firing cells"),
    client=Depends(get_ch_client),
) -> Dict[str, Any]:
    """Query active cell alerts (v_active_alerts) and historical alert incidents (v_alert_history)."""
    ds = dataset or _default_dataset()
    db = _resolve_db(ds)

    active_sql = (
        f"SELECT cell_id, region_id, network_value, data_state, last_observed_window "
        f"FROM {db}.v_active_alerts "
        + ("WHERE network_value = 1 " if only_firing else "")
        + "ORDER BY cell_id"
    )
    history_sql = (
        f"SELECT cell_id, region_id, run_start, max(window_start) AS last_window_start, "
        f"max(run_windows) AS minutes "
        f"FROM {db}.v_alert_history "
        "GROUP BY cell_id, region_id, run_start ORDER BY run_start, cell_id"
    )

    active = _rows_to_dicts(client.query(active_sql))
    history = _rows_to_dicts(client.query(history_sql))
    firing_count = sum(1 for row in active if row.get("network_value") == 1)
    return {
        "dataset": ds,
        "active_count": firing_count,
        "returned_cell_count": len(active),
        "active_alerts": active,
        "history_count": len(history),
        "alert_history": history,
    }


@app.get("/api/v1/pipeline-metrics")
def get_pipeline_metrics(
    dataset: Optional[str] = Query(None, description="Dataset allowlist: dev, standard, fixture"),
    pipeline_type: Optional[str] = Query(None, description="Filter: streaming, batch, reconciliation"),
    limit: int = Query(50, ge=1, le=500),
    client=Depends(get_ch_client),
) -> Dict[str, Any]:
    """Query pipeline execution metrics and current stream progress state."""
    ds = dataset or _default_dataset()
    db = _resolve_db(ds)
    ptype = (pipeline_type or "").strip()
    if ptype and ptype not in ALLOWED_PIPELINE_TYPES:
        raise HTTPException(
            status_code=400,
            detail=f"Invalid pipeline_type '{ptype}'. Allowed: {sorted(ALLOWED_PIPELINE_TYPES)}",
        )

    metrics_sql = (
        f"SELECT run_id, pipeline_type, input_rows, valid_rows, duplicate_rows, rejected_rows, "
        f"duration_sec, status, kafka_lag, recorded_at "
        f"FROM {db}.pipeline_metrics "
        "WHERE ({ptype:String} = '' OR pipeline_type = {ptype:String}) "
        "ORDER BY recorded_at DESC LIMIT {limit:UInt32}"
    )
    state_sql = f"SELECT run_id, published_batch_id, published_at FROM {db}.v_alert_run_state"

    runs = _rows_to_dicts(client.query(metrics_sql, parameters={"ptype": ptype, "limit": limit}))
    stream_state = _rows_to_dicts(client.query(state_sql))
    return {
        "dataset": ds,
        "stream_state": stream_state,
        "count": len(runs),
        "runs": runs,
    }
