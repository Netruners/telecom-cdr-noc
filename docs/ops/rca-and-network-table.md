# Network Ports, DNS Inventory & Controlled Fault RCA Report

## 1. Production & Local Network / Port / DNS Table

| Service | Host / Container | Internal Port (Docker `noc_net`) | Host / Localhost Bind | Public Domain / TLS | Access Role / Protection |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **Grafana NOC** | `cdr-grafana` | `3000` | `127.0.0.1:3000` | `https://noc.netruners.ir` | Nginx + Let's Encrypt SSL; RBAC (`Admin`, `Editor`, `Viewer`); `SIGN_UP=false` |
| **FastAPI REST API** | `cdr-api` | `8000` | `127.0.0.1:8000` | `https://api.netruners.ir` (`#56`) | ClickHouse `grafana_reader` (`readonly=1`) |
| **ClickHouse OLAP** | `cdr-clickhouse` | `8123` (HTTP), `9000` (Native) | `127.0.0.1:8123` | None (internal only) | `noc_admin`, `stream_writer`, `batch_writer`, `grafana_reader` |
| **Kafka KRaft** | `cdr-kafka` | `9092` (Broker), `9093` (Controller) | `127.0.0.1:9092` | None (internal only) | `noc_net` bridge (`telecom.cdr.raw`, `telecom.cdr.standard`) |
| **Spark Streaming** | `cdr-spark-streaming` | `4040` (Spark UI) | None | None (internal only) | Writes `cdr_clean_stream` via `stream_writer` |
| **Spark Batch** | `cdr-batch` (`profile: batch`) | — | None | None (internal only) | Writes `cdr_clean_batch_stage` via `batch_writer` |
| **SSH / Firewall** | VPS `195.248.241.53` | `22`, `80`, `443` | `ufw` active | `netruners.ir` | Only `22/tcp`, `80/tcp`, `443/tcp` open externally |

---

## 2. Controlled Fault RCA (Root Cause Analysis)

### Scenario: Spark Streaming `malformed_json` Quarantine Classification & CI Python Version Mismatch

1. **Symptom (علامت):**
   - During automated test execution (`pytest tests/streaming/test_validation.py`), `test_validation_edge_cases` failed with `AssertionError: assert 'malformed_json' in [...]` even though `"{not-valid-json"` was injected into the raw stream.
   - Separately, in GitHub Actions CI (`ci.yml`), `pip install fastapi==0.167.0` exited with code `1`.

2. **Log Evidence (لاگ):**
   - Streaming pytest output:
     `AssertionError: assert 'malformed_json' in ['missing_event_id', 'missing_cell_id', 'invalid_start_ts', ...]`
   - CI output:
     `ERROR: Ignored the following versions that require a different python version: 0.167.0 Requires-Python >=3.11`
     `ERROR: Could not find a version that satisfies the requirement fastapi==0.167.0`

3. **Root Cause (علت ریشه‌ای):**
   - In PySpark 3.5.1 `PERMISSIVE` mode, `F.from_json(col, StructType(...))` with all nullable fields returns a **non-null struct with all fields set to `None`** on unparseable JSON rather than a `NULL` struct, so `F.col("data").isNull()` evaluated to `False` and misclassified malformed JSON as `missing_event_id`.
   - In `.github/workflows/ci.yml`, `actions/setup-python@v5` was pinned to `3.10` while all service `Dockerfile`s and `fastapi==0.167.0` require Python `>=3.11`.

4. **Remediation (اصلاح):**
   - Added `F.from_json(F.col("value").cast("string"), "MAP<STRING, STRING>").isNull().alias("_malformed_json")` in `02_streaming/streaming/job.py` (Spark returns `NULL` for a `MAP` on invalid JSON syntax while returning an actual map for valid JSON with null fields).
   - Updated `.github/workflows/ci.yml` `python-version` to `"3.11"` to match the container runtime (`python:3.11-slim-bookworm`).

5. **Retest & Verification (تست مجدد):**
   - Re-ran `pytest tests/streaming/ -v` (`7 passed in 13.60s`) and `pytest tests/api/ -v` (`5 passed in 0.26s`).
   - Re-ran GitHub Actions CI (`230 passed` + `compileall` + `docker compose config -q` green).
