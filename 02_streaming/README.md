# CDR Quality Monitoring Pipeline

Real-time telecom Call Detail Record (CDR) quality monitoring using Kafka + Spark Structured Streaming.

## Architecture

```mermaid
graph LR
    A[cdr.jsonl.gz] --> B[Python Producer]
    B --> C[Kafka KRaft\ntelecom.cdr.raw\n4 partitions]
    C --> D[Spark Structured Streaming\nlocal[2]]
    D --> E[Parse + Validate]
    E --> F[Valid Records]
    E --> G[Quarantine\n/data/quarantine]
    F --> H[Dedup by event_id\nWatermark 5min]
    H --> I[1-min Tumbling Window\non end_ts UTC]
    I --> J[Aggregate\ncompleted/dropped/failed]
    J --> K[Sink Interface]
    K --> L[ClickHouse\ncdr_metrics_1m]
    K --> M[Parquet\nLocal testing]
    K --> N[Console\nDebugging]
    D --> O[Pipeline Stats\nListener]
    O --> L
```

## Quick Start

### Prerequisites
- Docker & Docker Compose v2
- 8 GB RAM minimum (Kafka 1.5 GB, Spark 4 GB)

### Development (Parquet Sink)
```bash
# Start core services
make up

# Produce data to Kafka
make produce

# View streaming logs
make logs

# Stop everything
make down
```

### Production (ClickHouse Sink)
```bash
# Start with embedded ClickHouse for testing
make dev-sink-up

# Produce data
make dev-sink-produce

# Run streaming with ClickHouse sink
make dev-sink-stream
```

### Standard Dataset
```bash
DATASET=standard make produce
DATASET=standard make up
```

## Configuration

All settings via `.env` (copy from `.env.example`):

| Variable | Default | Description |
|----------|---------|-------------|
| `KAFKA_BOOTSTRAP_SERVERS` | `kafka:9092` | Kafka broker |
| `KAFKA_TOPIC` | `telecom.cdr.raw` | Input topic |
| `SINK` | `parquet` | `clickhouse`, `parquet`, `console` |
| `DATASET` | `dev` | `dev` (10K) or `standard` (1M) |
| `WATERMARK_DELAY` | `5 minutes` | Event-time watermark |
| `TRIGGER_INTERVAL` | `10 seconds` | Micro-batch interval |
| `SPARK_SQL_SHUFFLE_PARTITIONS` | `8` | Shuffle partitions |
| `CHECKPOINT_LOCATION` | `/data/checkpoints` | Checkpoint directory |
| `QUARANTINE_PATH` | `/data/quarantine` | Invalid records |
| `CLICKHOUSE_HOST` | `clickhouse` | ClickHouse host |
| `CLICKHOUSE_PORT` | `8123` | ClickHouse HTTP port |

## Data Flow

### Input Format (cdr.jsonl.gz)
```json
{
  "event_id": "C000000001",
  "subscriber_id": "S000000051",
  "cell_id": "CELL0001",
  "start_ts": "2025-12-31T23:58:49Z",
  "end_ts": "2026-01-01T00:00:00Z",
  "outcome": "COMPLETED",
  "schema_version": 1
}
```

### Validation Rules
Records are rejected (sent to quarantine) for:
- Parse failure (invalid JSON)
- Missing required fields (`event_id`, `cell_id`, `start_ts`, `end_ts`, `outcome`)
- Invalid timestamp format
- `end_ts` < `start_ts`
- `outcome` not in {COMPLETED, DROPPED, FAILED}
- Unknown or inactive `cell_id` (not in `cell_inventory.csv`)

### Windowing
- **1-minute tumbling windows** on `end_ts` (event time, UTC)
- `start_window = date_trunc('minute', end_ts)`
- Key: `(cell_id, start_window)`
- Output mode: `update` (full counts per window)

### Deduplication
- `dropDuplicatesWithinWatermark(["event_id"])` with 5-minute watermark
- Falls back to `dropDuplicates(["event_id"])` if unavailable

### Overwrite Semantics
Each micro-batch emits **complete current counts** for touched windows.
Sink does `INSERT` — `ReplacingMergeTree(version)` keeps latest version.
Version = `epoch_millis * 1000 + batch_id` (monotonic with tiebreaker).

**Never use incremental updates** — would double-count on replay.

## ClickHouse Contract

Tables written by streaming job:

### `cdr_metrics_1m`
```sql
CREATE TABLE cdr_metrics_1m (
    cell_id        String,
    start_window   DateTime('UTC'),
    region_id      String,
    completed      UInt32,
    dropped        UInt32,
    failed         UInt32,
    version        UInt64
) ENGINE = ReplacingMergeTree(version)
ORDER BY (cell_id, start_window);
```

### `pipeline_stats`
```sql
CREATE TABLE pipeline_stats (
    ts             DateTime('UTC'),
    batch_id       UInt64,
    input_rows     UInt64,
    valid_rows     UInt64,
    rejected_rows  UInt64,
    duplicate_rows UInt64,
    batch_ms       UInt64,
    lag_records    UInt64,
    watermark      Nullable(DateTime('UTC'))
) ENGINE = MergeTree()
ORDER BY (ts, batch_id);
```

**Reading:** Always use `FINAL` to see deduplicated state:
```sql
SELECT * FROM cdr_metrics_1m FINAL WHERE cell_id = 'CELL0001';
```

Derived columns (rates, totals) are computed by teammate.

## Replay Correctness

Three replay scenarios verified by `scripts/check_replay.sh`:

| Scenario | Description |
|----------|-------------|
| (a) Full run | Process all data, record totals |
| (b) Kill & restart | Kill mid-run, restart with same checkpoint |
| (c) Full replay | Delete checkpoint, replay from earliest |

**All three must produce identical totals** (completed, dropped, failed).

## Late Data Handling

- Watermark: 5 minutes (configurable)
- Data within watermark: processed by streaming
- Data beyond watermark: dropped by streaming, recovered by batch job
- Measure lateness: `python3 scripts/measure_lateness.py dev/cdr.jsonl.gz`

## Tests

```bash
# Unit tests (validation logic)
make test

# Replay correctness check
make check-replay

# Late data injection test (manual)
# 1. Produce data
# 2. Kill streaming
# 3. Inject late record to Kafka
# 4. Restart streaming
# 5. Verify ~1 min late accepted, ~10 min late dropped
```

## VPS Deployment

```bash
# 1. Install Docker & Compose
curl -fsSL https://get.docker.com | sh
docker compose version

# 2. Clone repo
git clone <repo> && cd <repo>

# 3. Configure UFW (allow SSH only)
ufw allow 22
ufw enable

# 4. Copy env and edit
cp .env.example .env
# Edit CLICKHOUSE_HOST to teammate's instance

# 5. Start
make up
make produce

# 6. Monitor
make logs
```

**Never expose** Kafka (9092) or Spark UI (4040) publicly. Bind to 127.0.0.1 only.

## Project Structure

```
cdr-monitoring/
├── docker-compose.yml          # Core services
├── .env.example                # Configuration template
├── Makefile                    # Commands
├── producer/                   # Python Kafka producer
│   ├── Dockerfile
│   ├── producer.py
│   └── requirements.txt
├── streaming/                  # Spark Structured Streaming
│   ├── Dockerfile
│   ├── job.py                  # Main streaming job
│   ├── schema.py               # Explicit schemas
│   ├── sink.py                 # Sink interface
│   └── test_validation.py      # Unit tests
├── sql/
│   └── clickhouse_contract.sql # ClickHouse DDL
├── docs/
│   └── clickhouse_contract.md  # Contract documentation
├── scripts/
│   ├── measure_lateness.py     # Watermark tuning
│   └── check_replay.sh         # Replay verification
└── dev/ /standard/             # Data (gitignored)
```

## Troubleshooting

| Issue | Solution |
|-------|----------|
| `Unknown topic` | Run `docker compose up -d kafka kafka-init` |
| `Mkdirs failed` | Check volume permissions, rebuild image |
| `TimestampType cannot accept str` | Ensure watermark parsing handles ISO strings |
| High memory | Reduce `SPARK_EXECUTOR_MEMORY`, increase shuffle partitions |
| No data in ClickHouse | Check `SINK=clickhouse`, verify `CLICKHOUSE_HOST` |

## License

MCI Academy Capstone Project 1