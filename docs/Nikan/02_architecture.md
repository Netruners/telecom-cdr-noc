# 02 Architecture - Technical Design & Decisions

## System Context Diagram

```
┌─────────────────┐     ┌──────────────┐     ┌─────────────────────┐
│  cdr.jsonl.gz   │────▶│  Producer    │────▶│  Kafka              │
│  (immutable)    │     │  (Member 1)  │     │  telecom.cdr.raw    │
└─────────────────┘     └──────────────┘     │  4 partitions       │
                                              │  key=cell_id        │
                                              └──────────┬──────────┘
                                                         │
                                                         ▼
┌─────────────────┐     ┌──────────────┐     ┌─────────────────────┐
│  Batch Job      │     │  Spark       │     │  PostgreSQL 16      │
│  (Member 3)     │     │  Streaming   │     │  cdr_metrics_1m     │
│  Recompute from │     │  (ME)        │     │  cdr_alerts         │
│  raw file       │     │              │     │  pipeline_stats     │
└─────────────────┘     └──────────────┘     └──────────┬──────────┘
                                                         │
                              ┌──────────────────────────┼──────────────────────────┐
                              ▼                          ▼                          ▼
                       ┌─────────────┐            ┌─────────────┐            ┌─────────────┐
                       │   FastAPI   │            │  Grafana    │            │   Zabbix    │
                       │   (ME)      │            │  (Member 4) │            │  (Member 5) │
                       │ /health     │            │ 3 charts    │            │ HTTP agent  │
                       │ /metrics    │            │ PostgreSQL  │            │ /pipeline-  │
                       │ /alerts     │            │ datasource  │            │ stats       │
                       │ /pipeline-  │            │             │            │             │
                       │ stats       │            │             │            │             │
                       └─────────────┘            └─────────────┘            └─────────────┘
```

---

## Kafka Design

### Topic Configuration
```yaml
Topic: telecom.cdr.raw
Partitions: 4
Replication Factor: 1
Min In-sync Replicas: 1
Partition Key: cell_id (string)
Retention: 7 days (or until batch reconcile complete)
Cleanup Policy: delete
```

### Why Single Broker KRaft?
- Roadmap: "Spark runs in `local[2..4]`, so 8 buys nothing" → 4 partitions on 1 broker is sufficient
- PDF doesn't require Kafka HA
- Saves 2 containers + ~2 GB RAM
- VPS hardware is single host anyway (no true HA possible)

### Producer Contract (with Member 1)
```json
// Message Value (JSON)
{
  "event_id": "string",
  "subscriber_id": "string",
  "cell_id": "string",          // Partition key
  "start_ts": "2026-12-07T10:00:00Z",
  "end_ts": "2026-12-07T10:00:30Z",
  "outcome": "completed|dropped|failed",
  "schema_version": "1.0"
}

// Producer Config
bootstrap.servers=kafka:9092
acks=all
key.serializer=StringSerializer
value.serializer=StringSerializer
```

### Fixture Isolation
```
Topic: telecom.cdr.fixture
Separate schema (no cell_inventory join)
Separate consumer group
Isolated PostgreSQL schema for test runs
```

---

## Spark Streaming Design

### Processing Pipeline

```
Kafka Source (Structured Streaming)
         │
         ▼
┌─────────────────────────────────────┐
│ 1. PARSE & VALIDATE                 │
│    - from_json(value, CDR_SCHEMA)   │
│    - Invalid → Quarantine (reason)  │
└─────────────────────────────────────┘
         │
         ▼
┌─────────────────────────────────────┐
│ 2. CELL INVENTORY JOIN              │
│    - Broadcast join (small table)   │
│    - Unknown cell_id → Quarantine   │
│    - Inactive (active=false) → Quarantine │
└─────────────────────────────────────┘
         │
         ▼
┌─────────────────────────────────────┐
│ 3. DEDUPLICATE                      │
│    - dropDuplicates(["event_id"])   │
│    - With watermark on end_ts       │
└─────────────────────────────────────┘
         │
         ▼
┌─────────────────────────────────────┐
│ 4. WINDOWED AGGREGATION             │
│    - 1-min tumbling window          │
│    - Group by: cell_id, start_window│
│    - start_window = date_trunc('minute', end_ts) UTC │
│    - Count: completed, dropped, failed per group   │
└─────────────────────────────────────┘
         │
         ▼
┌─────────────────────────────────────┐
│ 5. OVERWRITE UPSET (foreachBatch)   │
│    - Each micro-batch = FULL counts │
│    - INSERT ... ON CONFLICT DO UPDATE│
│    - NOT APPEND (would double-count)│
└─────────────────────────────────────┘
         │
         ▼
┌─────────────────────────────────────┐
│ 6. PROGRESS LISTENER                │
│    - onQueryProgress event          │
│    - Write to pipeline_stats table  │
│    - Metrics: input/valid/rejected/ │
│      duplicate rows, batch_ms, lag, │
│      watermark                      │
└─────────────────────────────────────┘
```

### Critical: Overwrite Upsert Pattern

```python
# WRONG - Additive (double-counts on replay):
# df.write.mode("append").jdbc(...)

# CORRECT - Overwrite (full current counts per window):
def upsert_batch(batch_df, batch_id):
    batch_df.write \
        .format("jdbc") \
        .option("url", jdbc_url) \
        .option("dbtable", "cdr_metrics_1m") \
        .option("user", user) \
        .option("password", password) \
        .option("driver", "org.postgresql.Driver") \
        .mode("append") \
        .option("query", """
            INSERT INTO cdr_metrics_1m 
            (cell_id, start_window, region_id, completed, dropped, failed, source, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, 'stream', now())
            ON CONFLICT (cell_id, start_window) DO UPDATE SET
                completed = EXCLUDED.completed,
                dropped = EXCLUDED.dropped,
                failed = EXCLUDED.failed,
                source = EXCLUDED.source,
                updated_at = now()
        """) \
        .save()
```

**Why this works:**
- Spark Structured Streaming in `update` mode emits **full current aggregates** for each touched window per micro-batch
- Overwrite replaces the previous partial aggregate with the new complete one
- On replay (same checkpoint or earliest), same windows get recomputed and overwritten → **idempotent**

### Watermark Strategy

```
File is FULLY SHUFFLED (deliberate per PDF)
→ Records arrive out of order by event time
→ Must measure actual lateness before setting watermark

Day 1 Calibration:
1. Read dev dataset in file order
2. For each record: lateness = max_end_ts_seen_so_far - record.end_ts
3. Find max_lateness (e.g., 3 minutes)
4. Set watermark = max_lateness + buffer (e.g., 5 minutes)

Trade-off:
- Too tight → valid data dropped (streaming loses, batch recovers)
- Too loose → state grows, memory pressure
- Target: 99%+ of valid data within watermark
```

### Spark Configuration

```python
spark = SparkSession.builder \
    .appName("CDR-Streaming") \
    .master("local[2]") \              # Start with 2, tune to 4
    .config("spark.sql.shuffle.partitions", "8") \  # NOT 200!
    .config("spark.driver.memory", "2g") \
    .config("spark.executor.memory", "2g") \
    .config("spark.sql.streaming.checkpointLocation", "/checkpoint/streaming") \
    .config("spark.kafka.bootstrap.servers", "kafka:9092") \
    .config("spark.streaming.stopGracefullyOnShutdown", "true") \
    .getOrCreate()
```

### Checkpoint Management

| Scenario | Checkpoint Action |
|----------|-------------------|
| Normal restart | Resume from existing checkpoint |
| AT5: Crash & Replay (same checkpoint) | Keep checkpoint, restart job |
| AT5: Crash & Replay (reset) | Delete checkpoint, `startingOffsets=earliest` |
| Schema change | Delete checkpoint, restart from earliest |
| New deployment | Fresh checkpoint directory |

---

## PostgreSQL Schema (My Tables)

### cdr_metrics_1m (Primary KPI Table)
```sql
CREATE TABLE cdr_metrics_1m (
  cell_id       text        NOT NULL,
  start_window  timestamptz NOT NULL,
  region_id     text,
  completed     int NOT NULL,
  dropped       int NOT NULL,
  failed        int NOT NULL,
  total_attempts     int GENERATED ALWAYS AS (completed + dropped + failed) STORED,
  established_calls  int GENERATED ALWAYS AS (completed + dropped) STORED,
  drop_rate numeric GENERATED ALWAYS AS (
    CASE WHEN completed + dropped = 0 THEN NULL
         ELSE 100.0 * dropped / (completed + dropped) END) STORED,
  fail_rate numeric GENERATED ALWAYS AS (
    CASE WHEN completed + dropped + failed = 0 THEN NULL
         ELSE 100.0 * failed / (completed + dropped + failed) END) STORED,
  source     text NOT NULL,            -- 'stream' | 'batch'
  updated_at timestamptz DEFAULT now(),
  PRIMARY KEY (cell_id, start_window)
);

-- Index for time-range queries
CREATE INDEX idx_cdr_metrics_time ON cdr_metrics_1m (start_window DESC);
CREATE INDEX idx_cdr_metrics_region ON cdr_metrics_1m (region_id, start_window DESC);
```

### pipeline_stats (Per Micro-batch Telemetry)
```sql
CREATE TABLE pipeline_stats (
  ts timestamptz DEFAULT now(),
  batch_id bigint,
  input_rows int,
  valid_rows int,
  rejected_rows int,
  duplicate_rows int,
  batch_ms int,
  lag_records bigint,
  watermark timestamptz,
  PRIMARY KEY (batch_id)
);

-- Index for Zabbix polling (latest)
CREATE INDEX idx_pipeline_stats_ts ON pipeline_stats (ts DESC);
```

### cdr_alerts (Computed by SQL, Not Spark)
```sql
CREATE TABLE cdr_alerts (
  cell_id text,
  start_window timestamptz,        -- First of the two consecutive windows
  drop_rate_1 numeric,
  drop_rate_2 numeric,
  PRIMARY KEY (cell_id, start_window)
);

-- Alert Rule (run as cron or after batch reconcile):
-- drop_rate > 20 AND established_calls >= 15 in TWO CONSECUTIVE 1-min windows
```

---

## FastAPI Design

### Endpoint Architecture

```
Request → FastAPI → asyncpg Pool → PostgreSQL
                ↓
         Pydantic Validation
                ↓
         JSON Response
```

### Query Patterns

#### /metrics (Filtered, Paginated)
```sql
-- Uses generated columns (drop_rate, fail_rate) - no computation in API!
SELECT 
    cell_id, start_window, region_id,
    completed, dropped, failed,
    total_attempts, established_calls,
    drop_rate, fail_rate,
    source, updated_at
FROM cdr_metrics_1m
WHERE ($1::text IS NULL OR region_id = $1)
  AND ($2::text IS NULL OR cell_id = $2)
  AND ($3::timestamptz IS NULL OR start_window >= $3)
  AND ($4::timestamptz IS NULL OR start_window <= $4)
ORDER BY start_window DESC
LIMIT $5 OFFSET $6;
```

#### /pipeline-stats (Zabbix Polling Target)
```sql
-- Latest micro-batch stats
SELECT 
    ts, batch_id, input_rows, valid_rows,
    rejected_rows, duplicate_rows, batch_ms,
    lag_records, watermark
FROM pipeline_stats
ORDER BY ts DESC
LIMIT 1;
```

**Derived fields computed in API:**
- `rows_per_sec = input_rows / (batch_ms / 1000)`
- `rejected_ratio = rejected_rows / input_rows`
- `seconds_since_last_batch = now() - ts`

---

## Data Flow Invariants

| Invariant | Enforced By |
|-----------|-------------|
| `cell_id` stored as TEXT (not int) | Schema definition, consistent everywhere |
| `start_window` = `date_trunc('minute', end_ts)` UTC | Spark window definition |
| No double-count on replay | Overwrite upsert + idempotent checkpoint |
| Rates computed once in DB | `GENERATED ALWAYS AS STORED` columns |
| Region rollups = sum numerators/denominators | SQL queries, not avg of percentages |
| Fixture never leaks to main KPI | Separate topic + separate DB schema |
| Streaming stops before batch/HDFS/k8s | Bash orchestration, resource limits |

---

## Failure Modes & Mitigations

| Failure | Detection | Mitigation |
|---------|-----------|------------|
| Kafka broker down | Zabbix Docker plugin + producer errors | Single broker - restart container; producer `acks=all` buffers |
| Spark OOM | Zabbix host RAM + Spark UI | Shuffle partitions=8, local[2], monitor |
| PostgreSQL connection exhaustion | Zabbix PG plugin + API 500s | asyncpg pool (min=2, max=10), timeouts |
| Watermark too tight → data loss | AT6 late data test | Calibrate on Day 1, monitor rejected ratio |
| Schema drift in CDR JSON | Rejected rows spike | Schema validation in Spark, quarantine reasons |
| Checkpoint corruption | AT5 crash test fails | Backup checkpoint volume, test restore |

---

## Scaling Considerations (Future)

| Bottleneck | Current Limit | Scale Path |
|------------|---------------|------------|
| Kafka partitions | 4 | Increase to 8-16, add brokers |
| Spark parallelism | local[4] | Switch to cluster mode (YARN/K8s) |
| PostgreSQL writes | Single writer | Batch upserts, connection pooling |
| FastAPI throughput | 2 workers | More workers, read replicas |
| State size | Watermark window | Tune watermark, RocksDB state store |