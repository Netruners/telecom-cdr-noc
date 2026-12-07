# 03 Setup & Runbook - Commands, Docker, Debugging

## Prerequisites

```bash
# System
Ubuntu 22.04+ (VPS)
Docker 24+ & Docker Compose v2
Python 3.11+
Git

# Ports (UFW - ONLY these open)
ufw allow 22/tcp      # SSH
ufw allow 80/tcp      # HTTP (Grafana, Zabbix web)
ufw allow 443/tcp     # HTTPS
ufw allow 3000/tcp    # Grafana (if direct)
ufw allow 8080/tcp    # Zabbix web (if direct)
ufw allow 8000/tcp    # FastAPI (if direct, else via proxy)
# BLOCK: 5432 (Postgres), 9092 (Kafka), 8123/9000 (ClickHouse - not used)
```

---

## Repository Setup

```bash
cd /home/nikan/Documents/mcifinalproject
git clone <repo-url> cdr-monitoring
cd cdr-monitoring

# Create .env from example
cp .env.example .env
# Edit .env with actual passwords

# Create data directories (gitignored)
mkdir -p data/dev data/standard data/fixture
# Place cdr.jsonl.gz, cell_inventory.csv in data/dev/ and data/standard/

# Verify integrity
python verify_integrity.py dev
python verify_integrity.py standard
```

---

## Docker Compose (Core Services)

### `docker-compose.yml` (Root)

```yaml
version: '3.8'

services:
  # ============ KAFKA (My Responsibility) ============
  kafka:
    image: confluentinc/cp-kafka:7.5.0
    container_name: cdr-kafka
    environment:
      KAFKA_NODE_ID: 1
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
      KAFKA_LISTENERS: PLAINTEXT://0.0.0.0:9092,CONTROLLER://0.0.0.0:9093
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://kafka:9092
      KAFKA_CONTROLLER_QUORUM_VOTERS: 1@kafka:9093
      KAFKA_PROCESS_ROLES: broker,controller
      KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 1
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 1
      KAFKA_LOG_DIRS: /var/lib/kafka/data
      KAFKA_AUTO_CREATE_TOPICS_ENABLE: "true"
      KAFKA_NUM_PARTITIONS: 4
      KAFKA_HEAP_OPTS: "-Xms1g -Xmx1g"
    volumes:
      - kafka_data:/var/lib/kafka/data
    healthcheck:
      test: ["CMD-SHELL", "/etc/confluent/docker/healthcheck"]
      interval: 10s
      timeout: 10s
      retries: 5
    networks:
      - cdr-network
    mem_limit: 1.5g
    deploy:
      resources:
        limits:
          cpus: '1.0'

  # ============ POSTGRESQL (Shared) ============
  postgres:
    image: postgres:16
    container_name: cdr-postgres
    environment:
      POSTGRES_DB: cdr_dev
      POSTGRES_USER: ${POSTGRES_USER}
      POSTGRES_PASSWORD: ${POSTGRES_PASSWORD}
      POSTGRES_INITDB_ARGS: "--auth-host=scram-sha-256"
    volumes:
      - postgres_data:/var/lib/postgresql/data
      - ./sql/01_schema.sql:/docker-entrypoint-initdb.d/01_schema.sql:ro
      - ./sql/02_alerts.sql:/docker-entrypoint-initdb.d/02_alerts.sql:ro
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U ${POSTGRES_USER} -d cdr_dev"]
      interval: 10s
      timeout: 5s
      retries: 5
    networks:
      - cdr-network
    mem_limit: 2g
    # Port NOT published (UFW blocks 5432)

  # ============ SPARK STREAMING (My Responsibility) ============
  spark-streaming:
    build:
      context: ./streaming
      dockerfile: Dockerfile
    container_name: cdr-spark-streaming
    environment:
      KAFKA_BOOTSTRAP_SERVERS: kafka:9092
      POSTGRES_JDBC_URL: jdbc:postgresql://postgres:5432/cdr_dev
      POSTGRES_USER: ${POSTGRES_USER}
      POSTGRES_PASSWORD: ${POSTGRES_PASSWORD}
      CHECKPOINT_DIR: /checkpoint
      WATERMARK_MINUTES: ${WATERMARK_MINUTES:-5}
      SPARK_SHUFFLE_PARTITIONS: 8
      SPARK_DRIVER_MEMORY: 2g
      SPARK_EXECUTOR_MEMORY: 2g
    volumes:
      - spark_checkpoint:/checkpoint
      - ./data:/data:ro
    depends_on:
      kafka:
        condition: service_healthy
      postgres:
        condition: service_healthy
    networks:
      - cdr-network
    mem_limit: 4g
    deploy:
      resources:
        limits:
          cpus: '4.0'

  # ============ FASTAPI (My Responsibility) ============
  api:
    build:
      context: ./api
      dockerfile: Dockerfile
    container_name: cdr-api
    environment:
      DATABASE_URL: postgresql://${POSTGRES_USER}:${POSTGRES_PASSWORD}@postgres:5432/cdr_dev
    depends_on:
      postgres:
        condition: service_healthy
    networks:
      - cdr-network
    mem_limit: 512m
    healthcheck:
      test: ["CMD", "curl", "-f", "http://localhost:8000/health"]
      interval: 30s
      timeout: 10s
      retries: 3

  # ============ GRAFANA (Member 4) ============
  grafana:
    image: grafana/grafana:10.2.0
    container_name: cdr-grafana
    environment:
      GF_SECURITY_ADMIN_USER: ${GRAFANA_USER}
      GF_SECURITY_ADMIN_PASSWORD: ${GRAFANA_PASSWORD}
      GF_INSTALL_PLUGINS: grafana-postgresql-datasource
    volumes:
      - grafana_data:/var/lib/grafana
      - ./grafana/provisioning:/etc/grafana/provisioning:ro
    depends_on:
      postgres:
        condition: service_healthy
    networks:
      - cdr-network
    mem_limit: 512m

  # ============ ZABBIX (Member 5) ============
  zabbix-server:
    image: zabbix/zabbix-server-pgsql:7.0
    container_name: cdr-zabbix-server
    environment:
      DB_SERVER_HOST: postgres
      DB_SERVER_PORT: 5432
      POSTGRES_USER: ${ZABBIX_DB_USER}
      POSTGRES_PASSWORD: ${ZABBIX_DB_PASSWORD}
      POSTGRES_DB: zabbix
      ZBX_CACHESIZE: 128M
      ZBX_HISTORYCACHESIZE: 64M
      ZBX_TRENDCACHESIZE: 32M
    volumes:
      - ./zabbix/export:/zabbix_export:ro
    depends_on:
      postgres:
        condition: service_healthy
    networks:
      - cdr-network
    mem_limit: 1g

  zabbix-web:
    image: zabbix/zabbix-web-nginx-pgsql:7.0
    container_name: cdr-zabbix-web
    environment:
      DB_SERVER_HOST: postgres
      DB_SERVER_PORT: 5432
      POSTGRES_USER: ${ZABBIX_DB_USER}
      POSTGRES_PASSWORD: ${ZABBIX_DB_PASSWORD}
      POSTGRES_DB: zabbix
      ZBX_SERVER_HOST: zabbix-server
      PHP_TZ: UTC
    depends_on:
      zabbix-server:
        condition: service_started
    networks:
      - cdr-network
    mem_limit: 512m

volumes:
  kafka_data:
  postgres_data:
  spark_checkpoint:
  grafana_data:

networks:
  cdr-network:
    driver: bridge
```

### `.env.example`

```bash
# Postgres (App)
POSTGRES_USER=cdr_user
POSTGRES_PASSWORD=changeme_strong_password

# Postgres (Zabbix - separate DB)
ZABBIX_DB_USER=zbx_monitor
ZABBIX_DB_PASSWORD=changeme_zbx_password

# Grafana
GRAFANA_USER=admin
GRAFANA_PASSWORD=changeme_grafana_password

# Spark Streaming
WATERMARK_MINUTES=5

# Kafka (auto-create topics)
KAFKA_AUTO_CREATE_TOPICS=true
```

---

## Service Management Commands

### Start Everything
```bash
# First time - pull images
docker compose pull

# Start core (Kafka + Postgres)
docker compose up -d kafka postgres

# Wait for health
docker compose ps
docker compose logs -f kafka postgres

# Start streaming + API
docker compose up -d spark-streaming api

# Start monitoring (Member 4/5)
docker compose up -d grafana zabbix-server zabbix-web
```

### Stop/Restart Individual Services
```bash
# Stop streaming before batch/HDFS/k8s!
docker compose stop spark-streaming

# Restart streaming (keeps checkpoint)
docker compose restart spark-streaming

# Full restart streaming (NEW checkpoint - deletes old)
docker compose down spark-streaming
docker volume rm cdr-monitoring_spark_checkpoint
docker compose up -d spark-streaming

# View logs
docker compose logs -f spark-streaming --tail 100
docker compose logs -f api --tail 100
docker compose logs -f kafka --tail 100
```

### Check Service Health
```bash
# All services
docker compose ps

# Kafka
docker compose exec kafka kafka-broker-api-versions --bootstrap-server localhost:9092

# Postgres
docker compose exec postgres psql -U cdr_user -d cdr_dev -c "SELECT count(*) FROM cdr_metrics_1m;"

# Spark Streaming (check Spark UI if exposed, or logs)
docker compose logs spark-streaming | grep -E "(Batch|Processing|watermark)"

# FastAPI
curl http://localhost:8000/health
curl "http://localhost:8000/metrics?limit=5"
curl http://localhost:8000/pipeline-stats
```

---

## Spark Streaming Debugging

### Enter Container
```bash
docker compose exec spark-streaming bash
```

### Check Checkpoint
```bash
ls -la /checkpoint/
# Should see: offsets/, commits/, sources/, sinks/
```

### Manual Spark Submit (for testing)
```bash
# Inside container
spark-submit \
  --master local[2] \
  --conf spark.sql.shuffle.partitions=8 \
  --conf spark.driver.memory=2g \
  --conf spark.executor.memory=2g \
  --jars /opt/bitnami/spark/jars/postgresql-42.7.0.jar,/opt/bitnami/spark/jars/kafka-clients-3.5.0.jar \
  job.py
```

### Monitor Micro-batches
```bash
# In logs, look for:
# "Batch: <id>, Input: <rows>, Valid: <rows>, Rejected: <rows>, Dup: <rows>, Duration: <ms>, Lag: <records>, Watermark: <ts>"
```

### Common Issues & Fixes

| Issue | Symptom | Fix |
|-------|---------|-----|
| OOM | Container killed, "Container killed by signal 9" | Reduce `local[2]`, check shuffle partitions=8 |
| Checkpoint corruption | Streaming fails on start | Delete checkpoint volume, restart |
| Kafka connection refused | "Connection to node -1 failed" | Wait for Kafka healthcheck, check network |
| Postgres connection pool exhausted | API 500, "too many connections" | Check asyncpg pool size, increase Postgres max_connections |
| Watermark not advancing | Lag grows, no output | Check event time parsing, watermark config |
| Duplicate counts | AT5 fails | Verify overwrite upsert (not append) |

---

## FastAPI Debugging

### Test Endpoints
```bash
# Health
curl -v http://localhost:8000/health

# Metrics (with filters)
curl "http://localhost:8000/metrics?region_id=REGION1&limit=10"
curl "http://localhost:8000/metrics?start_time=2026-12-07T00:00:00Z&end_time=2026-12-07T23:59:59Z"

# Alerts
curl "http://localhost:8000/alerts?active_only=true"

# Pipeline stats (Zabbix format)
curl http://localhost:8000/pipeline-stats | jq .
```

### View API Logs
```bash
docker compose logs -f api --tail 50
```

### Database Queries (Direct)
```bash
# Connect to Postgres
docker compose exec postgres psql -U cdr_user -d cdr_dev

# Useful queries
\dt
SELECT count(*) FROM cdr_metrics_1m;
SELECT * FROM cdr_metrics_1m ORDER BY start_window DESC LIMIT 10;
SELECT * FROM pipeline_stats ORDER BY ts DESC LIMIT 5;
SELECT * FROM cdr_alerts;
```

---

## Kafka Debugging

### Topic Info
```bash
docker compose exec kafka kafka-topics.sh --describe --topic telecom.cdr.raw --bootstrap-server localhost:9092
```

### Consumer Lag (Spark doesn't commit consumer group offsets!)
```bash
# This WON'T work for Spark (uses checkpoint, not consumer group)
# docker compose exec kafka kafka-consumer-groups.sh --bootstrap-server localhost:9092 --group spark-streaming --describe

# Instead, check Spark progress listener → pipeline_stats.lag_records
```

### Produce Test Message
```bash
docker compose exec kafka kafka-console-producer.sh --topic telecom.cdr.raw --bootstrap-server localhost:9092 --property parse.key=true --property key.separator=:
# Type: CELL001:{"event_id":"test-1","cell_id":"CELL001","start_ts":"2026-12-07T10:00:00Z","end_ts":"2026-12-07T10:00:30Z","outcome":"completed","schema_version":"1.0"}
```

### Consume Test
```bash
docker compose exec kafka kafka-console-consumer.sh --topic telecom.cdr.raw --from-beginning --bootstrap-server localhost:9092 --max-messages 5
```

### Partition Balance Check
```bash
# Run Python script to verify distribution
python test-partition-balance.py
```

---

## Acceptance Test Scripts

### AT2: Fixture (Run in Isolation)
```bash
# 1. Create isolated schema
docker compose exec postgres psql -U cdr_user -d cdr_dev -c "CREATE SCHEMA fixture;"

# 2. Run fixture producer (Member 1) → telecom.cdr.fixture topic

# 3. Run streaming with fixture config
docker compose run --rm -e KAFKA_TOPIC=telecom.cdr.fixture -e POSTGRES_SCHEMA=fixture spark-streaming

# 4. Verify counts
docker compose exec postgres psql -U cdr_user -d cdr_dev -c "
  SELECT source, count(*) as windows,
         sum(completed) as completed,
         sum(dropped) as dropped,
         sum(failed) as failed
  FROM fixture.cdr_metrics_1m
  GROUP BY source;
"
# Expect: 1 valid window, 1 duplicate, 3 rejected (in quarantine)
```

### AT5: Crash & Replay
```bash
# 1. Start streaming, let it run for a few batches
docker compose up -d spark-streaming

# 2. Kill mid-run
docker compose kill -s SIGKILL spark-streaming

# 3. Restart with SAME checkpoint (should resume, no double count)
docker compose up -d spark-streaming

# 4. Verify counts match expected
# 5. FULL REPLAY: Stop, delete checkpoint, restart from earliest
docker compose down spark-streaming
docker volume rm cdr-monitoring_spark_checkpoint
docker compose up -d spark-streaming
# 6. Verify counts still match
```

### AT6: Late Data
```bash
# Inject ~1 min late record (should be accepted)
# Inject ~10 min late record (should be dropped by streaming)
# Run batch reconcile → 10 min late record should appear
# Verify before/after reconcile rows
```

---

## Backup & Restore (PostgreSQL)

### Backup
```bash
# App DB
docker compose exec postgres pg_dump -U cdr_user -d cdr_dev -Fc > backup_cdr_dev_$(date +%Y%m%d).dump

# Zabbix DB
docker compose exec postgres pg_dump -U zbx_monitor -d zabbix -Fc > backup_zabbix_$(date +%Y%m%d).dump
```

### Restore
```bash
# Stop services using DB
docker compose stop spark-streaming api grafana zabbix-server zabbix-web

# Drop & recreate
docker compose exec postgres psql -U postgres -c "DROP DATABASE cdr_dev;"
docker compose exec postgres psql -U postgres -c "CREATE DATABASE cdr_dev OWNER cdr_user;"

# Restore
cat backup_cdr_dev_20261207.dump | docker compose exec -T postgres pg_restore -U cdr_user -d cdr_dev

# Restart services
docker compose up -d spark-streaming api grafana zabbix-server zabbix-web
```

---

## Performance Tuning Knobs

| Component | Parameter | Current | Adjust If |
|-----------|-----------|---------|-----------|
| Kafka | `KAFKA_HEAP_OPTS` | 1g/1g | GC pauses > 100ms |
| Spark | `spark.sql.shuffle.partitions` | 8 | Shuffle spill, skew |
| Spark | `local[N]` | 2-4 | CPU utilization low/high |
| Spark | Watermark | 5 min | AT6 late data results |
| Postgres | `shared_buffers` | 512MB | Cache hit ratio < 90% |
| Postgres | `max_connections` | 100 | Pool exhaustion |
| FastAPI | Uvicorn workers | 2 | Request latency high |
| Zabbix | Poll interval | 30s | Dashboard freshness |

---

## Useful Aliases (Add to ~/.bashrc)

```bash
alias cdr='cd /home/nikan/Documents/mcifinalproject/cdr-monitoring'
alias cdr-up='cdr && docker compose up -d'
alias cdr-down='cdr && docker compose down'
alias cdr-logs='cdr && docker compose logs -f'
alias cdr-ps='cdr && docker compose ps'
alias cdr-pg='cdr && docker compose exec postgres psql -U cdr_user -d cdr_dev'
alias cdr-kafka='cdr && docker compose exec kafka bash'
alias cdr-spark='cdr && docker compose exec spark-streaming bash'
alias cdr-api='cdr && docker compose exec api bash'
```