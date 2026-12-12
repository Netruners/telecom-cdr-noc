"""Unit tests for FastAPI REST endpoints (/health, /api/v1/kpis, /api/v1/alerts, /api/v1/pipeline-metrics)."""

from datetime import datetime, timezone
from types import SimpleNamespace

from fastapi.testclient import TestClient

from api.app import app, get_ch_client


class FakeClickHouseClient:
    """In-memory mock of clickhouse_connect client for deterministic API tests."""

    def __init__(self, fail_health: bool = False):
        self.fail_health = fail_health
        self.queries = []

    def query(self, sql: str, parameters=None):
        self.queries.append((sql, parameters))
        if "SELECT 1 AS health" in sql:
            if self.fail_health:
                raise ConnectionError("ClickHouse down")
            return SimpleNamespace(column_names=["health"], result_rows=[(1,)])

        if "GROUP BY region_id" in sql:
            return SimpleNamespace(
                column_names=["region_id", "attempts", "established", "drop_pct", "fail_pct"],
                result_rows=[("R1", 25, 25, 4.0, 0.0)],
            )

        if "v_kpi_final" in sql or "v_kpi_stream" in sql:
            return SimpleNamespace(
                column_names=[
                    "cell_id", "window_start", "region_id", "completed_cnt",
                    "dropped_cnt", "failed_cnt", "established_cnt", "total_attempts",
                    "drop_rate", "fail_rate", "source",
                ],
                result_rows=[(
                    "CELL0001", datetime(2026, 1, 1, 0, 0, tzinfo=timezone.utc),
                    "R1", 24, 1, 0, 25, 25, 4.0, 0.0, "streaming",
                )],
            )

        if "v_active_alerts" in sql:
            rows = [
                ("CELL0001", "R1", 0.0, "KNOWN", datetime(2026, 1, 1, 0, 8, tzinfo=timezone.utc)),
                ("CELL0002", "R2", 1.0, "KNOWN", datetime(2026, 1, 1, 0, 8, tzinfo=timezone.utc)),
                ("CELL0003", "R3", None, "UNKNOWN", None),
            ]
            if "WHERE network_value = 1" in sql:
                rows = [r for r in rows if r[2] == 1.0]
            return SimpleNamespace(
                column_names=["cell_id", "region_id", "network_value", "data_state", "last_observed_window"],
                result_rows=rows,
            )

        if "v_alert_history" in sql:
            return SimpleNamespace(
                column_names=["cell_id", "region_id", "run_start", "last_window_start", "minutes"],
                result_rows=[("CELL0002", "R2", datetime(2026, 1, 1, 0, 5), datetime(2026, 1, 1, 0, 8), 4)],
            )

        if "pipeline_metrics" in sql:
            return SimpleNamespace(
                column_names=[
                    "run_id", "pipeline_type", "input_rows", "valid_rows",
                    "duplicate_rows", "rejected_rows", "duration_sec", "status", "kafka_lag", "recorded_at",
                ],
                result_rows=[(
                    "dev-run-1", "streaming", 10000, 9996, 1, 3, 3.1, "SUCCESS", 0,
                    datetime(2026, 1, 1, 0, 20, tzinfo=timezone.utc),
                )],
            )

        if "v_alert_run_state" in sql:
            return SimpleNamespace(
                column_names=["run_id", "published_batch_id", "published_at"],
                result_rows=[("dev-run-1", 1, datetime(2026, 1, 1, 0, 20, tzinfo=timezone.utc))],
            )

        return SimpleNamespace(column_names=[], result_rows=[])


def _with_client(fake: FakeClickHouseClient):
    def _override():
        yield fake
    app.dependency_overrides[get_ch_client] = _override
    return TestClient(app)


def test_health_ok():
    client = _with_client(FakeClickHouseClient())
    resp = client.get("/health")
    assert resp.status_code == 200
    assert resp.json() == {"status": "ok", "clickhouse": "ok"}
    app.dependency_overrides.clear()


def test_health_unavailable():
    client = _with_client(FakeClickHouseClient(fail_health=True))
    resp = client.get("/health")
    assert resp.status_code == 503
    app.dependency_overrides.clear()


def test_kpis_filtering_and_allowlist():
    fake = FakeClickHouseClient()
    client = _with_client(fake)

    resp = client.get("/api/v1/kpis?dataset=dev&region_id=R1&cell_id=CELL0001")
    assert resp.status_code == 200
    body = resp.json()
    assert body["dataset"] == "dev"
    assert body["count"] == 1
    assert body["items"][0]["cell_id"] == "CELL0001"
    assert body["region_summary"][0]["region_id"] == "R1"
    region_queries = [q for q, _ in fake.queries if "GROUP BY region_id" in q]
    assert len(region_queries) == 1
    assert "cell_id = {cell:String}" in region_queries[0]

    bad = client.get("/api/v1/kpis?dataset=evil_db")
    assert bad.status_code == 400
    app.dependency_overrides.clear()


def test_alerts_endpoint():
    client = _with_client(FakeClickHouseClient())
    resp_all = client.get("/api/v1/alerts?dataset=dev")
    assert resp_all.status_code == 200
    body_all = resp_all.json()
    assert body_all["active_count"] == 1
    assert body_all["returned_cell_count"] == 3

    resp_firing = client.get("/api/v1/alerts?dataset=dev&only_firing=true")
    assert resp_firing.status_code == 200
    body_firing = resp_firing.json()
    assert body_firing["active_count"] == 1
    assert body_firing["returned_cell_count"] == 1
    assert body_firing["history_count"] == 1
    assert body_firing["active_alerts"][0]["network_value"] == 1.0
    app.dependency_overrides.clear()


def test_pipeline_metrics_endpoint():
    client = _with_client(FakeClickHouseClient())
    resp = client.get("/api/v1/pipeline-metrics?dataset=dev&pipeline_type=streaming")
    assert resp.status_code == 200
    body = resp.json()
    assert body["count"] == 1
    assert body["runs"][0]["run_id"] == "dev-run-1"
    assert body["stream_state"][0]["published_batch_id"] == 1

    bad = client.get("/api/v1/pipeline-metrics?pipeline_type=invalid")
    assert bad.status_code == 400
    app.dependency_overrides.clear()


def test_metrics_endpoint():
    client = _with_client(FakeClickHouseClient())
    assert client.get("/health").status_code == 200
    resp = client.get("/metrics")
    assert resp.status_code == 200
    assert "noc_api_http_requests_total" in resp.text
    app.dependency_overrides.clear()
