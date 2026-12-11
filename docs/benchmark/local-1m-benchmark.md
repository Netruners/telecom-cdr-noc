# Benchmark & Acceptance Report — `dev` (10k) vs `standard` (1M)

> **Execution Environment:** Local developer workstation (`dev-server`, 12th Gen Intel i7-12650H, 15.3 GiB RAM, Docker Compose) — **not** the Frankfurt production VPS (`195.248.241.53`).

## 1. Acceptance Verification Summary (`standard` — 1,000,000 Events)

- **Acceptance Test 1 (Integrity & SHA-256):**
  - `verify_integrity.py` on `standard/` passed all 4 files (`cdr.jsonl.gz`, `cell_inventory.csv`, `quality_fixture.jsonl`, `telemetry_optional.csv.gz`) against `MANIFEST.json`:
    `primary_rows = 1,000,000`, `cells = 200`, `minutes = 100`, `telemetry_rows = 20,000`.
- **Acceptance Test 3 (2 Injected Incidents — `CELL0002` & `CELL0004`):**
  - `telecom_standard.v_kpi_stream` produced **`20,000`** cell-minute windows totaling **`1,000,000`** attempts (`954,615` completed, `20,053` dropped, `25,332` failed) — exact match with `BASE['standard']`.
  - Both 4-minute incidents (`drop_rate > 20%`, `established_cnt >= 15`) were detected cleanly:
    - `CELL0002`: `00:25` (`38.30%`), `00:26` (`36.00%`), `00:27` (`51.06%`), `00:28` (`50.00%`)
    - `CELL0004`: `01:15` (`32.65%`), `01:16` (`40.82%`), `01:17` (`58.00%`), `01:18` (`43.75%`)

---

## 2. Pipeline Throughput & Resource Usage (`docker stats`)

| Stage | `dev` (10,000 events) | `standard` (1,000,000 events) | Peak Container Resources (`standard`) |
| :--- | :--- | :--- | :--- |
| **Kafka Producer (`rate=0`)** | `1.1 s` (`8,834.5 rec/s`) | **`4.4 s` (`225,683.6 rec/s`)** | `cdr-kafka`: `1.06% CPU`, `512.6 MiB / 1.5 GiB` |
| **Spark Streaming → ClickHouse** | `3.11 s` (`3,211 events/s`) | **`55.66 s` (`17,967 events/s`)** | `cdr-spark-streaming`: `100.82% CPU`, `2.361 GiB / 2.5 GiB (94.45%)` |
| **ClickHouse OLAP (`26.8`)** | `400` windows (`0.03 s` query) | `20,000` windows | `cdr-clickhouse`: `25.43–34.78% CPU`, `401.1 MiB / 4 GiB` |

> **Operational Finding:** Processing 1,000,000 events in a single `Batch 0` micro-batch pushed `cdr-spark-streaming` to **94.45% (`2.361 GiB / 2.5 GiB`)** of its memory limit. For production `standard` runs, either set `maxOffsetsPerTrigger` (e.g., `100000`) or provision `16 GB` host RAM.

---

## 3. Storage Format Comparison (`JSONL.gz` vs `Parquet` on 1,000,000 Rows)

| Format | Disk Size | Spark Read + Count Time | Speedup |
| :--- | :--- | :--- | :--- |
| **`JSONL.gz` (`cdr.jsonl.gz`)** | `21 MB` | `4.21 s` (`~237,530 rows/s`) | Baseline (`1×`) |
| **Silver `Parquet` (Snappy)** | **`15 MB` (`-28.6%`)** | **`0.20 s` (`~5,000,000 rows/s`)** | **`21.05×` faster read** |

Parquet write time for 1,000,000 rows: `2.95 s`.
