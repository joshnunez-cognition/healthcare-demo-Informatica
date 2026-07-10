# EHRP → BIIS core flow (PySpark migration)

This pipeline migrates the recoverable business logic of the legacy EHRP-to-BIIS
integration from Informatica PowerCenter + Oracle SQL to PySpark.

## Legacy sources

| Legacy artefact | Role | Migrated into |
| --- | --- | --- |
| `XML/EHRP2BIIS_UPDATE` | Informatica mapping (`step01`) that stages EHRP job rows into the `NWK_ACTION_*` / `EHRP_RECS_TRACKING_TBL` tables via ~13 `PS_GVT_*` lookups and ~200 per-field expressions. | `staging.py` (representative subset) |
| `ehrp2biis_preload` | ksh wrapper: runs `step01` under SQL\*Plus, emails success/failure. | orchestration entry point (staging load) |
| `ehrp2biis_afterload.sql` | Post-load cleanup, WIP start-date selection, historical promotion, cancelled-action replacement, run counts. | `transformations.py` + `orchestration.py` |
| `actstage_load` | ksh wrapper: runs the `action_stage_load` proc. | external (stored-proc adapter) |

## Package layout (`src/healthcare_etl/pipelines/ehrp2biis/`)

- `config.py` — `Ehrp2BiisConfig` and the literal business constants
  (`NON_900_THRESHOLD = 9_000_000_000`, `RETAINED_STEP_SENTINEL = '0.0000000000000'`,
  `DEFAULT_STARTDT_OFFSET_DAYS = 10_000`).
- `write_plan.py` — `WritePlan` / `WriteMode`: explicit, side-effect-free
  descriptions of intended `INSERT` / `DELETE` / `OVERWRITE` / `TRUNCATE` writes.
- `adapters.py` — the `StoredProcedureAdapter` and `TableWriter` protocols plus
  in-memory recording doubles used by the tests.
- `staging.py` — pure staging transformations.
- `transformations.py` — pure afterload transformations.
- `orchestration.py` — sequences the pure functions, stored-procedure calls and
  write plans in the exact order of the legacy afterload.

### Design constraints

- **Pure transformation layer.** Every transformation takes PySpark `DataFrame`
  inputs plus explicit dates/config and returns a `DataFrame` or a `WritePlan`. No
  transformation opens a connection, reads the clock, or mutates global state.
- **Effects behind protocols.** Opaque Oracle stored procedures and transactional
  writes are injected via `StoredProcedureAdapter` and `TableWriter`. The
  Oracle-backed implementations belong to the foundation/integration workstream and
  are intentionally absent here, so this package has no Oracle or network dependency.
- **No pretending.** We do **not** attempt to reproduce opaque stored-procedure
  bodies in Spark. They are documented as external compatibility dependencies below.

## Business semantics preserved

### 1. Staging (`staging.py`)
- `join_new_actions_to_job` — inner join of `NWK_NEW_EHRP_ACTIONS_TBL` to
  `PS_GVT_JOB` on the natural key `(emplid, empl_rcd, effdt, effseq)`.
- `assign_event_ids` — reproduces the mapping's stateful per-year sequence:
  `event_id = SEQUENCE_NUM_TBL.ehrp_seq_number(year) + rank_within_year`, i.e.
  `IIF(year == prev_year, v_EVENT_ID + 1, EHRP_SEQ_NUMBER + 1)`.
- `derive_representative_fields` — the fully-specified scalar derivations
  (`LOAD_DATE`, `LOAD_ID = 'NK'||YYYYMMDD`, `AGCY_ASSIGN_CD = COMPANY||GVT_SUB_AGENCY`,
  `PERMANENT_TEMP_POSITION_CD`, `EVENT_SUBMITTED_DTE = NVL(GVT_DATE_WRK, ACTION_DT)`).

### 2. 900-series records
`with_series_flag` / `split_by_series` classify records by
`event_id >= NON_900_THRESHOLD (9,000,000,000)`. This drives the branch between the
non-900 formatting procedures (`UPDATE_ERP2BIIS_NO900S01_p`,
`UPDT_ERP2BIIS_CRE8_REMARKS01_P`) and the 900-series ones
(`UPDATE_ERP2BIIS_900SONLY01_P`, `ERP2BIIS_CRE8_REMARKS_900s01`), and scopes the
retained-step cleanup to non-900 events only.

### 3. Retained-step cleanup (`nullify_retained_steps`, afterload Step 04)
Sets `retnd1_step_cd = NULL` on `nwk_action_secondary_tbl` rows whose `event_id`
belongs to **today's** primary load **and** is a non-900 event **and** whose
`retnd1_step_cd` equals the sentinel `'0.0000000000000'`. All other rows/values are
untouched and original column order is preserved.

### 4. WIP start-date selection / default (`compute_wip_start_date`)
Selects the earliest `effdt` where the tracked WIP status differs from the current
`PS_GVT_JOB` WIP status and `changed_wip_status IS NULL` (ordered by
`effdt, biis_event_id`). When no WIP change qualifies, returns
`run_date + 10000 days` — the legacy default that makes the downstream WIP check a
no-op. The orchestrator writes this into `PROCESS_TABLE.P_STARTDT` before invoking
`chk_ehrp2biis_wip_status_p`.

### 5. Daily historical promotion (`promote_daily_history`)
Appends today's records into the cumulative `*_ALL` history tables:
- `action_primary_all` ← primary rows with `load_date = run_date`;
- `action_secondary_all` / `action_remarks_all` ← rows whose `event_id` is in
  today's primary set.

### 6. Cancelled-action replacement (`replace_cancelled_actions`)
For events whose `EHRP_RECS_TRACKING_TBL.biis_wip_status_changed_dt = run_date`,
emits three `DELETE_BY_KEYS` plans (secondary, remarks, primary — legacy delete
order) followed by three `APPEND` plans (primary, secondary, remarks — legacy insert
order) that reinsert the current `nwk_*` rows for those events.

### 7. Run counts
`GATHER_EHRP2BIIS_RUNCOUNTS_P(NULL)` is an opaque procedure; the orchestrator calls
`adapter.gather_run_counts(None)` at the same point in the sequence (`NULL` argument
preserved).

## Orchestration order (`run_afterload`)

Mirrors `ehrp2biis_afterload.sql` exactly:

1. Retained-step cleanup (transform + `OVERWRITE` write of `nwk_action_secondary_tbl`).
2. `update_sequence_number_tbl_p`.
3. `UPDT_ERP2BIIS_CRE8_REMARKS01_P`, `UPDATE_ERP2BIIS_NO900S01_p`,
   `ERP2BIIS_CRE8_REMARKS_900s01`, `UPDATE_ERP2BIIS_900SONLY01_P`.
4. `UPDT_ORIG_CANCELLED_TRANS01_P`.
5. Compute `P_STARTDT`; `OVERWRITE` `PROCESS_TABLE`.
6. `chk_ehrp2biis_wip_status_p`.
7. Daily historical promotion (three `APPEND` plans).
8. `GATHER_EHRP2BIIS_RUNCOUNTS_P(NULL)`.
9. Cancelled-action replacement (three deletes + three appends).
10. `TRUNCATE nknight.nwk_new_ehrp_actions_tbl`.

## External compatibility dependencies (opaque stored procedures)

These are invoked, not re-implemented. Their bodies are **not** in the migrated
sources, so a faithful Spark reproduction is impossible; the pipeline depends on the
real Oracle procedures through `StoredProcedureAdapter`.

| Procedure | Adapter method | Notes |
| --- | --- | --- |
| `update_sequence_number_tbl_p` | `update_sequence_number_tbl` | Advances per-year event-id sequences in `SEQUENCE_NUM_TBL`. |
| `HISTDBA.UPDT_ERP2BIIS_CRE8_REMARKS01_P` | `create_remarks_non_900` | Builds remarks for non-900s. |
| `HISTDBA.UPDATE_ERP2BIIS_NO900S01_p` | `update_non_900` | Formats non-900-series records. |
| `HISTDBA.ERP2BIIS_CRE8_REMARKS_900s01` | `create_remarks_900` | Builds remarks for 900-series. |
| `HISTDBA.UPDATE_ERP2BIIS_900SONLY01_P` | `update_900_only` | Formats 900-series records. |
| `HISTDBA.UPDT_ORIG_CANCELLED_TRANS01_P` | `update_original_cancelled_transactions` | Flags original cancelled transactions. |
| `chk_ehrp2biis_wip_status_p` | `check_wip_status` | Reconciles WIP status using `PROCESS_TABLE.P_STARTDT`. |
| `HISTDBA.GATHER_EHRP2BIIS_RUNCOUNTS_P` | `gather_run_counts` | Records run counts; legacy passes `NULL`. |
| `action_stage_load` (`actstage_load`) | *(separate wrapper)* | Action-staging load; not part of the afterload sequence. |

The `PS_GVT_*` / `PS_JPM_JP_ITEMS` lookups from the staging mapping
(`lkp_PS_GVT_EMPLOYMENT`, `lkp_PS_GVT_PERS_DATA`, `lkp_PS_GVT_AWD_DATA`, …) are the
same kind of external dependency for the full staging enrichment; the migrated
staging layer implements the recoverable join/derivation logic and leaves those
enrichment lookups to the integration layer.

## Known semantic gaps

- **Full staging field mapping is representative, not exhaustive.** Only the
  self-contained derivations are migrated; the ~200 lookup-dependent output columns
  (comp/leave/award/personnel fields) require the `PS_GVT_*` lookups and are left to
  the foundation I/O + integration layer.
- **`event_id` seeding depends on `SEQUENCE_NUM_TBL`.** The within-year increment is
  reproduced deterministically, but the authoritative per-year seed is owned by
  `update_sequence_number_tbl_p` (opaque). Spark cannot guarantee identical ids
  without that seed and the same input ordering.
- **Stored-procedure bodies are opaque.** The 900/non-900 formatting, remarks
  creation, cancelled-original flagging, WIP reconciliation and run-count logic are
  compatibility dependencies, not migrations.
- **`action_stage_load` proc** referenced by `actstage_load` is not in the sources;
  treated as an external dependency.
- **Transactional guarantees.** The legacy script commits between steps; equivalent
  atomicity/rollback is delegated to the `TableWriter` implementation.

## Running the tests

```bash
pip install pyspark==3.5.1 pytest
python -m pytest tests/ehrp2biis -q
```

Tests use synthetic in-memory DataFrames and recording adapter/writer doubles — no
Oracle, no network.
