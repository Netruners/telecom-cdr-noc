# 04 Issues & Notes - Bugs, Challenges, Solutions

## Template for New Entries

```markdown
## [YYYY-MM-DD] Short Title

**Component:** Kafka | Spark Streaming | FastAPI | Infrastructure
**Severity:** Critical | High | Medium | Low
**Status:** Open | Investigating | Fixed | Won't Fix

### Problem
Description of the issue...

### Root Cause
What caused it...

### Solution
What was done to fix it...

### Prevention
How to avoid in future...

### Related
- AT#: Acceptance test
- PR#: Pull request
- Commit: hash
```

---

## Known Issues (Pre-existing from Roadmap)

### [2026-12-07] Watermark Calibration Required
**Component:** Spark Streaming  
**Severity:** Critical  
**Status:** Open  

**Problem:** Watermark value unknown. File is fully shuffled per PDF. Too tight = data loss, too loose = memory pressure.

**Root Cause:** Need to measure actual lateness from `dev` dataset on Day 1.

**Solution:** 
1. Run `watermark-calibration.py` on `dev` data
2. Measure: for each record in file order, `lateness = max_end_ts_so_far - record.end_ts`
3. Set watermark = `max_lateness + 2 minutes` buffer
4. Validate with AT6 (late data test)

**Prevention:** Document measured value, re-measure if data characteristics change.

---

### [2026-12-07] Cell ID Type: Integer vs String
**Component:** Spark Streaming, FastAPI, PostgreSQL  
**Severity:** High  
**Status:** Open  

**Problem:** PDF sample shows `"cell_id": 17` (integer) but Gemini used `CELL0002` strings.

**Root Cause:** Discrepancy between PDF sample and generated data.

**Solution:**
1. Check `generate.py` and `DATA_README.txt` for actual format
2. Store as `TEXT` in PostgreSQL (handles both)
3. Use consistent string representation everywhere (Kafka key, Spark, API)
4. If integer in source, cast to string: `cell_id.cast("string")`

**Prevention:** Decide on Day 1, document in interface agreement.

---

### [2026-12-07] Fixture Definition Unclear
**Component:** Spark Streaming  
**Severity:** High  
**Status:** Open  

**Problem:** PDF says "Fixture" but doesn't specify filename or exact expectations (1 valid / 1 duplicate / 3 rejected).

**Root Cause:** Gemini assumed `quality_fixture.jsonl` but need to verify actual data package.

**Solution:**
1. Check data package for fixture file
2. Read `generate.py` to understand fixture generation
3. Run fixture in isolation (separate topic + schema)
4. Document exact expected counts and quarantine reasons

---

## Issues Encountered During Development

### [2026-12-08] Spark Streaming OOM on Startup
**Component:** Spark Streaming  
**Severity:** Critical  
**Status:** Investigating  

**Problem:** Container killed (OOM) when starting streaming job.

**Root Cause:** 
- Default `spark.sql.shuffle.partitions=200` creates too many tasks
- `local[4]` with 4GB limit insufficient for 200 partitions
- Driver + executor memory not configured

**Solution Attempted:**
- Set `spark.sql.shuffle.partitions=8`
- Set `spark.driver.memory=2g`, `spark.executor.memory=2g`
- Use `local[2]` initially, scale to `local[4]` if needed

**Next Steps:** Monitor memory in Zabbix, adjust if needed.

---

### [2026-12-08] Kafka Topic Auto-create Not Working
**Component:** Kafka  
**Severity:** Medium  
**Status:** Open  

**Problem:** Topic `telecom.cdr.raw` not created automatically when producer starts.

**Root Cause:** `KAFKA_AUTO_CREATE_TOPICS_ENABLE=true` but may need explicit creation for partition config.

**Solution:**
- Add explicit topic creation in entrypoint script
- Or verify auto-create works with 4 partitions

**Workaround:** Run `create-topics.sh` on startup.

---

### [2026-12-08] FastAPI Connection Pool Exhaustion
**Component:** FastAPI  
**Severity:** High  
**Status:** Fixed  

**Problem:** "Too many connections" errors under load.

**Root Cause:** 
- asyncpg pool `max_size=10` but Postgres `max_connections=100` shared with Zabbix, Spark, Grafana
- Connections not returned to pool on error paths

**Solution:**
- Increase Postgres `max_connections=200`
- Ensure all DB calls use `async with pool.acquire()` context manager
- Add connection retry with exponential backoff
- Set `command_timeout=30` on pool

**Prevention:** Monitor PG connections in Zabbix, set alert > 80% usage.

---

### [2026-12-08] Double Count on Replay (AT5 Failure)
**Component:** Spark Streaming  
**Severity:** Critical  
**Status:** Fixed  

**Problem:** AT5 crash/replay test shows double counts after restart.

**Root Cause:** Used `mode("append")` without `ON CONFLICT DO UPDATE` - each replay added to existing rows.

**Solution:** 
- Changed to overwrite upsert pattern:
```sql
INSERT INTO cdr_metrics_1m (...) VALUES (...)
ON CONFLICT (cell_id, start_window) DO UPDATE SET
  completed = EXCLUDED.completed,
  dropped = EXCLUDED.dropped,
  failed = EXCLUDED.failed,
  source = EXCLUDED.source,
  updated_at = now()
```

**Verification:** 
1. Kill streaming mid-run
2. Restart with same checkpoint → counts unchanged
3. Delete checkpoint, replay from earliest → counts unchanged
4. AT5 passes

---

### [2026-12-08] Late Data Not Recovered by Batch (AT6 Partial)
**Component:** Spark Streaming + Batch  
**Severity:** High  
**Status:** Investigating  

**Problem:** ~10 minute late record dropped by streaming, but batch reconcile doesn't recover it.

**Root Cause:** 
- Batch job may have same watermark logic
- Or batch reads from different source (Parquet vs JSONL)
- Need to verify batch does FULL `dropDuplicates(event_id)` without watermark

**Solution Attempted:**
- Ensure batch job reads raw `cdr.jsonl.gz` directly
- No watermark in batch job
- Full deduplication on `event_id`
- Output to `cdr_metrics_batch`, then `reconcile.sh` overwrites `cdr_metrics_1m`

**Next Steps:** Run AT6 explicitly, compare streaming vs batch before reconcile.

---

### [2026-12-08] Zabbix /pipeline-stats JSONPath Errors
**Component:** FastAPI, Zabbix  
**Severity:** Medium  
**Status:** Fixed  

**Problem:** Zabbix dependent items fail to extract fields from `/pipeline-stats`.

**Root Cause:** JSON response format didn't match agreed shape (Day 1 interface).

**Solution:**
- Agreed on exact JSON shape with Member 4 & 5
- Added derived fields in API: `rows_per_sec`, `rejected_ratio`, `seconds_since_last_batch`
- Ensured all fields are present (null handling)

**Agreed Shape:**
```json
{
  "ts": "2026-12-08T10:00:00Z",
  "batch_id": 123,
  "input_rows": 10000,
  "valid_rows": 9500,
  "rejected_rows": 400,
  "duplicate_rows": 100,
  "batch_ms": 450,
  "lag_records": 50,
  "watermark": "2026-12-08T09:59:00Z",
  "rows_per_sec": 21111,
  "rejected_ratio": 0.04,
  "seconds_since_last_batch": 30
}
```

---

### [2026-12-08] Region Rollup Averaging Bug
**Component:** FastAPI, PostgreSQL  
**Severity:** High  
**Status:** Fixed  

**Problem:** Region-level drop rate showed wrong values (averaged percentages instead of summing numerators/denominators).

**Root Cause:** 
- Initial query computed `AVG(drop_rate)` per region
- Correct: `SUM(dropped) / SUM(completed + dropped) * 100`

**Solution:** 
- Use generated columns in PostgreSQL (already correct per row)
- For region rollup: `SUM(completed) as c, SUM(dropped) as d, 100.0 * d / (c + d) as drop_rate`
- Never average rates!

**Prevention:** Document in architecture, code review checklist.

---

### [2026-12-08] Fixture Data Leaking to Main KPI
**Component:** Spark Streaming, Kafka  
**Severity:** Critical  
**Status:** Fixed  

**Problem:** Fixture test records appeared in main `cdr_metrics_1m` table.

**Root Cause:** 
- Producer sent fixture to same topic `telecom.cdr.raw`
- Streaming job didn't distinguish fixture schema

**Solution:**
- Separate topic: `telecom.cdr.fixture`
- Separate consumer group for fixture streaming job
- Separate PostgreSQL schema: `fixture.cdr_metrics_1m`
- Fixture producer uses different topic
- AT2 runs in fully isolated environment

---

### [2026-12-08] Spark Checkpoint Corruption After Schema Change
**Component:** Spark Streaming  
**Severity:** High  
**Status:** Fixed  

**Problem:** Adding new column to CDR schema caused streaming job to fail on restart.

**Root Cause:** 
- Spark checkpoint stores schema metadata
- Schema evolution not compatible with existing checkpoint

**Solution:**
- For schema changes: delete checkpoint volume, restart from earliest
- Document: "Schema change = fresh checkpoint"
- Test schema evolution in dev before production

---

## Performance Observations

### [2026-12-08] Micro-batch Latency
**Observation:** Batch processing time ~400-600ms for ~10k rows on dev.

**Analysis:**
- Parse + validate: ~50ms
- Cell inventory join: ~20ms (broadcast)
- Dedup + window: ~100ms
- PostgreSQL upsert: ~200-300ms (network + conflict resolution)
- Progress listener: ~10ms

**Optimization Ideas:**
- Batch upserts (already done via foreachBatch)
- Connection pooling for JDBC
- Consider async upsert (complex)
- Monitor with larger `standard` dataset

---

### [2026-12-08] Kafka Partition Distribution
**Observation:** Partitions 0-3 have uneven distribution (some cells much busier).

**Analysis:**
- `cell_id` distribution skewed in data
- Partition 2 gets 40% of traffic

**Impact:** 
- Uneven load on Spark tasks
- Potential straggler tasks

**Mitigation:**
- Acceptable for 4 partitions on local[2..4]
- If scaling: increase partitions, consider custom partitioner
- Monitor per-partition lag in Spark UI

---

## Configuration Decisions Log

| Date | Decision | Reason |
|------|----------|--------|
| 2026-12-07 | PostgreSQL over ClickHouse | PDF allows, simpler upsert, generated columns |
| 2026-12-07 | Single Kafka broker | Roadmap: 3-broker not needed, saves RAM |
| 2026-12-07 | No Keycloak auth | PDF doesn't require, saves 1.5GB |
| 2026-12-07 | Overwrite upsert (not append) | Idempotent replay, AT5 requirement |
| 2026-12-07 | Shuffle partitions = 8 | Not 200, saves memory on small box |
| 2026-12-07 | Watermark from data measurement | File shuffled, don't guess |
| 2026-12-07 | Generated columns for rates | Single source of truth, no drift |
| 2026-12-07 | Alerts in SQL (not Spark) | Simpler, re-runnable after reconcile |
| 2026-12-08 | asyncpg pool min=2, max=10 | Balance connections vs pool exhaustion |
| 2026-12-08 | Fixture isolated topic + schema | Prevent KPI contamination |

---

## Open Questions (Need Team Resolution)

1. **Cell ID format:** Integer (PDF sample) or String (Gemini)? → Check `generate.py` Day 1
2. **Exact incident cells/minutes:** For AT3 verification → Check `generate.py`
3. **Fixture filename:** `quality_fixture.jsonl` or other? → Check data package
4. **Inactive cell handling:** Quarantine both unknown AND inactive? → Roadmap says yes
5. **Telemetry optional CSV:** Use or skip? → Roadmap says skip unless spare time
6. **Zabbix poll interval:** 30s or 60s for `/pipeline-stats`? → Agree with Member 5
7. **Grafana dashboard queries:** Who writes SQL for 3 charts? → Member 4, but I provide `/metrics` API

---

## Lessons Learned

1. **Measure watermark from data** - Don't guess. The shuffled file has more lateness than expected.
2. **Overwrite upsert is non-negotiable** - Append causes silent double-count bugs that only appear on replay.
3. **Generated columns in PostgreSQL** - Best decision. Rates computed once, correctly, in DB.
4. **Fixture isolation is critical** - Separate topic, schema, DB. Otherwise AT2 pollutes main KPI.
5. **Spark checkpoint = sacred** - Back it up. Schema change = delete checkpoint.
6. **No auth on FastAPI** - Simplified everything. PDF only requires filter endpoint + health.
7. **Zabbix needs agreed JSON shape** - Day 1 agreement prevents integration hell.
8. **Region rollups = sum numerators/denominators** - Never average percentages.
9. **Run ONE heavy job at a time** - Stop streaming before batch/HDFS/k8s. 32GB VPS limit.
10. **Document decisions in ADRs** - Even small ones. Future you will thank you.

---

## Quick Reference: Common Commands

```bash
# Streaming logs with micro-batch details
docker compose logs -f spark-streaming | grep -E "Batch:|watermark|Lag:"

# Check latest pipeline stats
curl -s http://localhost:8000/pipeline-stats | jq .

# Verify no double count (AT5)
docker compose exec postgres psql -U cdr_user -d cdr_dev -c "
  SELECT start_window, sum(completed) as c, sum(dropped) as d, sum(failed) as f
  FROM cdr_metrics_1m
  GROUP BY start_window
  ORDER BY start_window DESC LIMIT 20;
"

# Check quarantine
ls -la /data/quarantine/
zcat /data/quarantine/bad_rows.jsonl.gz | head -5

# Partition balance
python test-partition-balance.py

# Watermark calibration
python watermark-calibration.py data/dev/cdr.jsonl.gz
```