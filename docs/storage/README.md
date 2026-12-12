# Storage Documentation Index (v1.7 / I-26)

> **Operational Precedence:** Always use the root [README.md](../../README.md), [Makefile](../../Makefile), and `scripts/infra/` launchers (`up.sh`, `stream_run.py`, `run_batch.sh`) for current executable commands.

## Core Storage Artifacts in This Repository
- **Storage Service Overview:** [04_storage/README.md](../../04_storage/README.md)
- **ClickHouse DDL & Views (`v1.7`):** [04_storage/init.sql](../../04_storage/init.sql)
- **Storage Orchestrator CLI:** [scripts/storage/manage.py](../../scripts/storage/manage.py) (`ping`, `init`, `check`, `load-inventory`, `new-stream`, `batch`, `reconcile`, `backup`)
- **SQL Generator:** [scripts/storage/generate_sql.py](../../scripts/storage/generate_sql.py)
- **Reference Manifests:** [04_storage/reference_data/](../../04_storage/reference_data/)
- **Data & Architecture Contracts:** [docs/contracts/](../contracts/)
- **Watermark, Late Data & Backup Policy:** [docs/reliability/watermark-and-backup-policy.md](../reliability/watermark-and-backup-policy.md)

## Historical Handoff Bundle Note
If the original 9 historical v1.7.1 handoff documents from `CDR_v1_7_1_Integration_Ready.zip` are provided, place them in this directory (`docs/storage/`) as reference-only contract documentation (treating their historical command examples as superseded by the root `Makefile`).
