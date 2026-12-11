# Production VPS Benchmark & Acceptance Report — `standard` (1M)

> **Execution Environment:** Frankfurt Production VPS (`195.248.241.53`, Ubuntu 22.04, Docker Compose) — **Pending execution after final `dev -> main` deployment.**

## 1. Server Hardware Profile
- **Host:** `cdr-noc-prod-01` (`195.248.241.53`)
- **CPU / RAM / Disk:** `4 vCPU`, `8 GB RAM` (upgradeable to `16 GB` for `standard` 1M run), `80 GB Disk`, `8 GB Swap`

---

## 2. Pipeline Throughput & Resource Usage (`btop` / `docker stats`)

| Stage | `dev` (10,000 events) | `standard` (1,000,000 events) | Peak Container Resources (`standard`) |
| :--- | :--- | :--- | :--- |
| **Kafka Producer (`rate=0`)** | _TBD on server_ | _TBD on server_ | _TBD_ |
| **Spark Streaming → ClickHouse** | _TBD on server_ | _TBD on server_ | _TBD_ |
| **Spark Batch → `cdr_clean_batch_stage`** | _TBD on server_ | _TBD on server_ | _TBD_ |
| **ClickHouse OLAP (`26.8`)** | _TBD on server_ | _TBD on server_ | _TBD_ |

---

## 3. Acceptance Checklist on Production VPS
- [ ] `verify_integrity.py` SHA-256 (`1,000,000` rows)
- [ ] Both incidents (`CELL0002`, `CELL0004`) visible on `https://noc.netruners.ir` and `https://api.netruners.ir`
- [ ] `manage.py reconcile` (`v_final_diff = 0`)
- [ ] `manage.py backup` (`SHA256.txt` + `exact_diff: 0`)
