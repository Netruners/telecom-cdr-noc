# 01_ingestion — Kafka CDR Producer

Publishes Telecom CDR JSONL/GZIP datasets into Kafka (`telecom.cdr.raw`) with `cell_id` partitioning and idempotent delivery.

## Architecture & Responsibilities
- Streams `.jsonl.gz` or `.jsonl` CDR records into Kafka without loading full files into memory.
- Keys messages by `cell_id` to preserve per-cell ordering across the 4 topic partitions.
- Enables producer idempotence (`enable.idempotence=true`, `acks=all`) and optional rate limiting (`--rate`) for load simulation.

## Directory Structure
- `ingestion/` — Core Python package (`producer.py`, `__init__.py`)
- `requirements.txt` — Python dependencies (`confluent-kafka`)
- `Dockerfile` — Non-root (`UID 1000`) container image (`python -m ingestion.producer`)
- `README.md` — Service documentation

## Configuration (Environment Variables)
| Variable | Default | Description |
| :--- | :--- | :--- |
| `KAFKA_BOOTSTRAP_SERVERS` | `kafka:9092` | Kafka broker address on `noc_net` |
| `KAFKA_TOPIC` | `telecom.cdr.raw` | Target Kafka topic |
| `DATA_DIR` | `./data` | Host directory mounted read-only at `/data` |

## Quickstart (Root Docker Compose)
```bash
# Produce the dev dataset (10,000 records) at full speed
docker compose --profile streaming run --rm producer \
  --file /data/dev/cdr.jsonl.gz --rate 0

# Produce with rate limiting (1,000 rec/s)
docker compose --profile streaming run --rm producer \
  --file /data/dev/cdr.jsonl.gz --rate 1000
```

## Testing & Verification
```bash
python3 -m compileall -q 01_ingestion/
docker compose --profile streaming build producer
```
