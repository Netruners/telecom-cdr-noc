# 02_streaming — Spark Structured Streaming Processor

Consumes raw CDR events from Kafka, validates and quarantines malformed/invalid rows, deduplicates within event-time watermark, and writes 11-column clean events to ClickHouse (`v1.7`).

## Architecture & Responsibilities
- Parses raw Kafka JSON payloads against an explicit schema (`CDR_RAW_SCHEMA`) and validates `event_id`, `subscriber_id`, `cell_id`, UTC timestamps (`start_ts <= end_ts`), `outcome`, `schema_version == 1`, and active `cell_inventory.csv`.
- Routes invalid records to JSON quarantine storage and deduplicates valid events on `event_id` within `WATERMARK_DELAY` on `end_ts`.
- Computes UTC minute floor `window_start` and writes 11-column events to `<db>.cdr_clean_stream`, advancing `<db>.stream_progress` only after successful inserts with exponential-backoff retry.
- Tracks real `input_rows`, `valid_rows`, `rejected_rows`, and `duplicate_rows` counters and atomically emits `stream_summary.json` + `<db>.pipeline_metrics` on shutdown.

## Directory Structure
- `streaming/` — Core Python package (`job.py`, `schema.py`, `sink.py`, `__init__.py`)
- `requirements.txt` — Python dependencies (`pyspark`, `clickhouse-connect`, `pandas`, `pytest`)
- `Dockerfile` — Non-root (`UID 1000`, Java 17) container image (`python -m streaming.job`)
- `README.md` — Service documentation

## Configuration (Environment Variables)
| Variable | Default | Description |
| :--- | :--- | :--- |
| `SINK` | `parquet` (`clickhouse` in prod/E2E) | Target sink (`clickhouse`, `parquet`, `console`) |
| `DATASET` | `dev` | Active dataset (`dev`, `standard`, `fixture`) |
| `CDR_RUN_ID` | `dev-stream` | Unique streaming run identifier |
| `WATERMARK_DELAY` | `5 minutes` | Event-time watermark delay on `end_ts` |
| `TRIGGER_INTERVAL` | `10 seconds` | Micro-batch processing interval |
| `CLICKHOUSE_USER` | `stream_writer` | Least-privilege ClickHouse writer account |
| `CLICKHOUSE_DATABASE` | `telecom_dev` | Target ClickHouse database |
| `STREAM_SUMMARY_PATH` | `/data/output/stream_summary.json` | Handoff JSON path for `manage.py reconcile` |

## Quickstart (Root Docker Compose)
```bash
SINK=clickhouse docker compose --profile streaming up -d clickhouse kafka kafka-init spark-streaming
docker compose --profile streaming logs -f spark-streaming
```

## Testing & Verification
```bash
docker run --rm --entrypoint pytest -v "$PWD":/work -w /work \
  -e PYTHONPATH=/work:/work/02_streaming telecom-cdr-noc-spark-streaming \
  tests/streaming/ -v
```
Auther : NikanMafakheri
