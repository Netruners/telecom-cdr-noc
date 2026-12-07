# 01 Overview - Nikan's Responsibilities

## Role Summary
**Member 2: Streaming** + **Kafka Infrastructure** + **FastAPI Serving Layer**

I own the **real-time processing pipeline** from Kafka ingestion through Spark Structured Streaming to the REST API that serves metrics, alerts, and pipeline telemetry.

---

## Scope of Ownership

### 🔴 Kafka (Message Broker)
- Single-broker KRaft mode deployment
- Topic: `telecom.cdr.raw` (4 partitions, RF=1, key=`cell_id`)
- Fixture isolation: separate topic `telecom.cdr.fixture`
- Producer config coordination with Member 1
- No external port exposure (UFW block 9092)

### 🟠 Spark Structured Streaming (Core Pipeline)
- **Parse & Validate** CDR JSON from Kafka
- **Quarantine** bad rows with reason codes → `/data/quarantine`
- **Join** with `cell_inventory` (broadcast) - quarantine unknown/inactive cells
- **Deduplicate** on `event_id` with watermark
- **1-minute Tumbling Window** on `end_ts` (UTC): `date_trunc('minute', end_ts)`
- **Overwrite Upsert** to PostgreSQL `cdr_metrics_1m` (CRITICAL: not additive!)
- **Progress Listener** → writes `pipeline_stats` per micro-batch

### 🟢 FastAPI (Serving Layer)
- `GET /health` - liveness/readiness (unauthenticated)
- `GET /metrics` - filtered CDR metrics (unauthenticated)
- `GET /alerts` - active alerts (unauthenticated)
- `GET /pipeline-stats` - telemetry for Zabbix (unauthenticated)
- PostgreSQL async connection pool (asyncpg)
- No authentication (Keycloak cut per roadmap)

---

## Key Technical Decisions (My Calls)

| Decision | Rationale |
|----------|-----------|
| **Overwrite Upsert** (`ON CONFLICT DO UPDATE`) | Prevents double-count on replay; each micro-batch emits FULL window counts |
| **Watermark from Data** | Measure max lateness in `dev` first, add buffer; don't guess |
| **Shuffle Partitions = 8** | Not default 200; saves memory/CPU on small box |
| **Event Time Windows** | `end_ts` (UTC), not arrival time; PDF requires this |
| **Generated Columns for Rates** | `drop_rate`, `fail_rate` computed in PostgreSQL, not Spark/FastAPI |
| **No Auth on FastAPI** | PDF only requires `/health` + filter endpoint; Keycloak cut |
| **Single Kafka Broker** | Roadmap: 3-broker cluster not needed; saves 2 GB RAM |

---

## Acceptance Tests I Own

| Test | Description | Success Criteria |
|------|-------------|------------------|
| **AT2** | Fixture isolation | 1 valid / 1 duplicate / 3 rejected in isolated env |
| **AT3** | Incident detection | Both injected incidents detected with correct windows |
| **AT5** | Crash & Replay | Kill mid-run → restart same checkpoint (no double count) → reset checkpoint + replay earliest (no double count) |
| **AT6** | Late Data | ~1 min late accepted by streaming; ~10 min late dropped by streaming, recovered by batch |

---

## Interfaces I Must Agree On (Day 1)

| Interface | Counterpart | Status |
|-----------|-------------|--------|
| Kafka message format (JSON, key=`cell_id`) | Member 1 (Producer) | ⏳ Pending |
| PostgreSQL DDL (exact columns, types) | Member 3 (Batch/Storage) | ⏳ Pending |
| `/pipeline-stats` JSON shape | Member 4 (API/BI) + Member 5 (DevOps) | ⏳ Pending |
| Spark checkpoint path / volume | Member 5 (DevOps) | ⏳ Pending |
| Watermark value (calibrated) | Self - measured from data | ⏳ Day 1 Task |

---

## Resource Allocation (My Containers)

| Container | Memory | CPU | Notes |
|-----------|--------|-----|-------|
| Kafka | 1.5 GB | 1 vCPU | `KAFKA_HEAP_OPTS=-Xms1g -Xmx1g` |
| Spark Streaming | 4 GB | `local[2..4]` | Driver 2g, shuffle partitions=8 |
| FastAPI | 512 MB | 2 workers | Shared 1 GB with Grafana |

---

## Deliverables Checklist

### Kafka
- [ ] `docker-compose.kafka.yml` with healthcheck
- [ ] Topic creation script / auto-create config
- [ ] Producer config doc for Member 1
- [ ] Partition balance verification script

### Spark Streaming
- [ ] `job.py` - main streaming job
- [ ] `schema.py` - CDR + cell_inventory schemas
- [ ] `listener.py` - progress listener → `pipeline_stats`
- [ ] `watermark-calibration.py` - measure lateness from data
- [ ] `Dockerfile` - bitnami/spark base
- [ ] AT2, AT3, AT5, AT6 test scripts

### FastAPI
- [ ] `main.py` - 4 endpoints
- [ ] `db.py` - asyncpg connection pool
- [ ] `schemas.py` - Pydantic models
- [ ] `Dockerfile` - python:3.11-slim + uvicorn
- [ ] Unit/integration tests

### Documentation
- [ ] This overview (01_overview.md)
- [ ] Architecture decisions (02_architecture.md)
- [ ] Setup/runbook (03_setup_runbook.md)
- [ ] Issues/notes (04_issues_notes.md)

---

## Daily Standup Template

```
Date: YYYY-MM-DD

YESTERDAY:
- Kafka: ...
- Spark Streaming: ...
- FastAPI: ...

TODAY:
- Kafka: ...
- Spark Streaming: ...
- FastAPI: ...

BLOCKERS:
- Need from Member 1: ...
- Need from Member 3: ...
- Need from Member 5: ...
- Infra: ...
```