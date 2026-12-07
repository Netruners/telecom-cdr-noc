# Batch, Reconciliation & Backfill — Engineering Notes and Issues

- **Engineer:** Amir Masoudi
- **Team:** NetRuners
- **Last Updated:** 2026-12-07
- **Status:** Active Engineering Log

## 1. Purpose

This document tracks engineering activities, technical decisions, implementation challenges, root cause analyses, and unresolved issues throughout the development of the Batch, Reconciliation, and Backfill pipeline.

Expected results must be distinguished from actual execution results. Issues are marked as resolved only after verification.

## 2. Technical Decision Log

### DEC-001 — Independent Batch Processing

**Status:** Design baseline

**Decision:** Calculate historical KPIs directly from the raw archive rather than from Streaming outputs.

**Rationale:**

- Maintain an independent reference for reconciliation.
- Recover valid events excluded by Streaming watermark behavior.
- Detect processing errors and incomplete windows.
- Avoid reproducing potential Streaming errors in the Batch reference.

### DEC-002 — Bronze, Silver, and Gold Data Layers

**Status:** Planned implementation

**Decision:** Organize Batch processing into three logical data layers.

- Bronze: immutable raw datasets.
- Silver: validated, deduplicated, and enriched events.
- Gold: aggregated cell-minute KPIs.

**Rationale:** Improve traceability, reusability, debugging, and historical reprocessing.

### DEC-003 — Dataset Isolation

**Status:** Contract requirement

**Decision:** Keep Dev, Standard, and Quality Fixture datasets isolated.

**Rationale:** Different datasets may contain overlapping event IDs and cell IDs. Combining them could cause incorrect deduplication and aggregation.

### DEC-004 — Validation Before Deduplication

**Status:** Contract requirement

**Decision:** Validate CDR records before event-level deduplication.

Identical valid events are counted once. Conflicting payloads sharing the same event ID require investigation and must not be resolved through arbitrary record selection.

### DEC-005 — Batch Processing Without Watermark

**Status:** Contract requirement

**Decision:** Process all valid unique events within the selected raw snapshot without applying a Streaming watermark.

**Rationale:** Batch must produce a complete historical reference, including valid late events.

### DEC-006 — ClickHouse Staging and Publication

**Status:** Defined in Batch Data Contract v1.4; runtime validation pending

**Decision:** Write validated Batch KPI snapshots to the designated staging table.

The ClickHouse owner manages staging preparation, validation, and atomic publication.

Spark sends only the eight contracted KPI columns. Rates and threshold flags are calculated by ClickHouse.

**Rationale:**

- Prevent publication of incomplete results.
- Preserve the previous valid snapshot during processing failures.
- Reduce duplicate and partial-write risks.
- Maintain clear ownership boundaries.

### DEC-007 — Airflow Orchestration

**Status:** Planned

**Decision:** Implement Apache Airflow orchestration in Phase 09, consistent with the responsibility defined in the team repository README.

The final DAG structure, deployment model, retry policies, and scheduling strategy remain subject to integration decisions.

### DEC-008 — Feature Branch Development

**Status:** Agreed local development workflow; team branch policy pending confirmation

**Decision:** Complete Phase 02 in the original local project directory, then migrate reviewed source code and tests into the shared repository.

Subsequent development will take place on feature branches under the team repository.

### DEC-009 — Separate Documentation Worktree

**Status:** Implemented and verified locally

**Decision:** Use Git Worktree to maintain separate working directories for code and team documentation.

- Code: `~/projects/telecom-cdr-noc/`
- Documentation: `~/projects/telecom-cdr-wiki/`
- Documentation branch: `docs/team-wiki-draft`

Personal educational notes remain outside the shared repository.

## 3. Issue Register

| Issue ID | Description | Status |
|---|---|---|
| ISS-001 | Incorrect GitHub repository organization name | Resolved |
| ISS-002 | Initial Batch project not tracked by Git | Migration planned |
| ISS-003 | Spark runtime and dependency compatibility | Pending verification |
| ISS-004 | Batch and Streaming validation alignment | Pending integration |
| ISS-005 | Conflicting event ID handling | Pending implementation and testing |
| ISS-006 | Streaming reconciliation cutoff and pending tail | Pending integration |
| ISS-007 | ClickHouse staging permissions and retry behavior | Pending integration |
| ISS-008 | Documentation branch write permissions | Pending verification |
| ISS-009 | Phase 01 profiling module ImportError | Resolved |

## 4. Root Cause Analysis

### ISS-001 — GitHub Repository Not Found

**Date:** 2026-12-07

**Symptom:**

```text
ERROR: Repository not found.
fatal: Could not read from remote repository.
```

**Investigation:**

SSH authentication to GitHub was successful, but repository access failed when using the initial repository URL.

**Root cause:**

The GitHub organization name was incorrectly written as `Netrunners` instead of `Netruners`.

**Resolution:**

Use the correct SSH repository URL:

```text
git@github.com:Netruners/telecom-cdr-noc.git
```

**Verification:**

- Remote branch listing succeeded.
- Repository cloning succeeded.
- The default `dev` branch was identified.
- The documentation branch was successfully checked out through Git Worktree.

**Status:** Resolved.

Repository write access has not yet been verified.

### ISS-009 — Phase 01 Profiling ImportError

**Date:** 2026-12-07

**Phase:** 01 — Data Integrity and Profiling

**Symptom:** Unit tests failed to import required profiling functions.

**Root cause:** The local profiling module was incomplete.

**Resolution:** Replaced the incomplete implementation
of `batch/profiling.py`.

**Verification:**

- All five unittest tests passed.
- All twenty automated acceptance checks passed.
- Two consecutive profiling executions produced
  identical report checksums.

**Preventive action:** Run module-level unit tests
before accepting implementation changes.

**Status:** Resolved.

## 5. Open Engineering Risks

| Risk | Mitigation |
|---|---|
| Duplicate events | Dataset-level event ID deduplication |
| Conflicting event payloads | Explicit conflict detection and failure policy |
| Invalid cell references | Inventory validation and quarantine |
| Incorrect regional rates | Aggregate numerators and denominators |
| Missing late events | Independent Batch reconciliation |
| Pending Streaming windows | Record watermark and reconciliation cutoff |
| Partial ClickHouse writes | Staging validation before publication |
| Duplicate writes during retries | Controlled staging cleanup and run isolation |
| Inconsistent code versions | Feature branches and pull requests |
| Accidental dataset mixing | Dataset-specific paths and database targets |

These mitigations represent design requirements or planned controls. Their effectiveness must be verified through execution and failure tests.

## 6. Daily Engineering Log

### 2026-12-07 — Repository and Documentation Setup

**Objective:** Establish the team development and documentation workflow.

**Completed activities:**

- Verified Git installation.
- Verified existing ED25519 SSH key availability.
- Verified GitHub SSH authentication.
- Identified and corrected the repository URL.
- Cloned the shared team repository.
- Inspected repository structure and module ownership.
- Identified `03_batch_reconcile/` as the Batch module.
- Confirmed `dev` as the default branch.
- Created the documentation worktree.
- Created the personal team documentation directory.
- Prepared the initial overview, architecture, runbook, and engineering notes.

**Technical decisions:**

- Preserve the original Batch development directory until Phase 02 is completed.
- Perform a controlled migration after Phase 02.
- Use feature branches for subsequent development.
- Maintain team documentation separately from personal educational notes.

**Verification status:**

| Check | Result |
|---|---|
| Git installation | Passed |
| GitHub SSH authentication | Passed |
| Remote repository read access | Passed |
| Repository clone | Passed |
| Documentation worktree | Passed |
| Documentation files created | Passed |
| Documentation content review | Pending |
| Documentation commit and push | Pending |
| Repository write access | Pending |

**Next steps:**

- Review and publish the initial team documentation.
- Complete Phase 02 locally.
- Execute quality fixture and regression tests.
- Prepare the controlled Batch repository migration.
- Revalidate the pipeline after migration.

## 7. Daily Log Template

### YYYY-MM-DD — Activity Title

**Phase:**

**Objective:**

**Completed activities:**

**Files created or modified:**

**Technical decisions:**

**Issues and resolutions:**

**Actual test results:**

**Outstanding risks or blockers:**

**Git branch and commit reference:**

**Next steps:**

## 8. Issue / RCA Template

### ISS-XXX — Issue Title

**Date:**

**Phase:**

**Status:** Open / Investigating / Resolved

**Symptom:**

**Investigation:**

**Root cause:**

**Resolution:**

**Verification evidence:**

**Preventive action:**

## 9. Decision Record Template

### DEC-XXX — Decision Title

**Date:**

**Status:** Proposed / Accepted / Implemented / Superseded

**Context:**

**Alternatives considered:**

**Decision:**

**Rationale:**

**Trade-offs:**

**Integration impact:**

**Verification requirements:**

---

This document is maintained incrementally throughout the project lifecycle.
