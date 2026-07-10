# FDA Leave pipeline (migrated from `XML/FDA_Leave`)

This pipeline is a PySpark re-implementation of the Informatica PowerCenter
workflow **`Dom_dev`** exported in `XML/FDA_Leave`. The workflow extracts
biweekly leave balances from the ITAS/TATRAN feed, enriches them from the CPM
reference tables (MER / PAD / YTD / paymaster), builds the fixed-width FDA
"12/200" output file, maintains the CPM cycle table, and emails a run summary.

All transformation code lives under
`src/healthcare_etl/pipelines/fda_leave/` and is **pure** (no I/O). Every
persistent effect is declared in [`write_plan.py`](../../src/healthcare_etl/pipelines/fda_leave/write_plan.py)
and email/transfer are modelled behind the adapters in
[`adapters.py`](../../src/healthcare_etl/pipelines/fda_leave/adapters.py).

## Workflow ordering

Sessions run sequentially; each link is guarded by `Status = Succeeded`
(`s_0010` runs unconditionally from `Start`):

| # | Session | Mapping | Module |
|---|---------|---------|--------|
| 1 | `s_0010_PM_FDA_Verify_File` | `m_0010` | `verify_file` |
| 2 | `s_0020_PM_FDA_Set_CPM_Calendar` | `m_0020` | `calendar` |
| 3 | `s_0025_PM_FDA_Set_Pay_Calendar` | `m_0025` | `calendar` |
| 4 | `s_0050_PM_FDA_Update_CPM_CYCLE_TBL_FDA` | `m_0050` | `cycle` |
| 5 | `s_0100_PM_FDA_Load_TATRAN_To_DB` | `m_0100` | `load_tatran` |
| 6 | `s_0150_PM_FDA_Error_Counter` | `m_0150` | `error_counter` |
| 7 | `s_0200_PM_FDA_Create_200_Rows` | `m_0200` | `insert_200` |
| 8 | `s_0300_PM_FDA_Create_Output_File` | `m_0300` | `output_file` |
| 9 | `s_0500_PM_FDA_IO_Counter` | `m_0500` | `counters` |
| 10 | `s_1100_PM_FDA_Send_Email` | `m_1100` | `adapters` |

`write_plan.SESSION_ORDER` encodes this order for any runner.

## Flat-file layouts

Both TATRAN files are fixed-width, line-sequential ASCII
(`layouts.py`). Header layout is shared; the output `FDA_DATA` field is 4 bytes
shorter than the staged value.

**Inbound `HI_PM_FDA_TATRAN_FLAT` (140 bytes):**

| Field | Offset | Len |
|-------|-------:|----:|
| `FDA_TK_NO` | 0 | 5 |
| `FDA_EMP_ID` | 5 | 9 |
| `FDA_PP_YEAR` | 14 | 4 |
| `FDA_PP_NUM` | 18 | 2 |
| `FDA_REC_TYPE` | 20 | 2 |
| `FDA_DATA` | 22 | 118 |

**Outbound FDA file:** identical header, `FDA_DATA` = 114 bytes (136 total).

Record types: `01` header, `02` leave detail, `99` trailer, `12` for
generated 200-series rows.

## Mapping-by-mapping

### `m_0010` — Verify file (`verify_file.py`)
Lists inbound `tatran*` files and ABORTs unless exactly one file exists whose
embedded pay-period token (`YPP` = last digit of year + 2-digit PP, parsed from
the file name after the last `P`) matches the current pay period.
`verify_input_files` returns the abort decision + message.

### `m_0020` / `m_0025` — Calendar (`calendar.py`)
`resolve_pay_period` reproduces `exp_Set_Parameters`: blank params ⇒ current PP;
otherwise the supplied PP if it exists in `PAY_PERIOD`. Emits the `YYYY-PP`
token written to the pay-period files. `m_0025` also aborts when no paymaster
rows exist for the resolved period (`validate_cpm_records_exist`).

### `m_0050` — Cycle table (`cycle.py`)
`compute_cycle_update` joins `CPM_CYCLE_TBL` (`PROCESS_NAME='FDA'`) to the
`PAY_PERIOD` `PP_END_DTE` lookup and recomputes `CYCLE_ID`: `0` when the pay
period changed, otherwise `CYCLE_ID + 1`. Written with an **UPDATE** strategy
(`DD_UPDATE`). `next_cycle_id` is the scalar equivalent used for `$$MAP_CYCLE_ID`.

### `m_0100` — Load TATRAN (`load_tatran.py`)
Drops `01`/`99` records, assigns a 1-based `FDA_SEQ` and a `FDA_BATCH_SEQ` that
increments whenever the batch key
(`FDA_TK_NO|FDA_EMP_ID|FDA_PP_YEAR|FDA_PP_NUM`) changes, then sorts by
`FDA_BATCH_SEQ`.

### `m_0150` — Error counter (`error_counter.py`)
For every leave employee, left-joins each reference lookup (YTD `DYD_SSN_1`,
PAD `PAD_SOC_SEC_NO`, MER `MER_SSN`, paymaster `SOC_SEC_NO`) and routes the
misses to `ERROR_TBL` with the source's `ERR_DESC` literals.

### `m_0200` — Insert-200 rows (`insert_200.py`)
`exp_Format_200_Records` formats each balance with `signed_amount` (signed,
zero-padded fixed width; null ⇒ `+000.00`/`+00000.00`) and concatenates them
into pipe-delimited `2NN` records. `nrm_Normalize_200_Records` explodes the wide
row into 14 output rows (`200`–`215`, sans `210`/`213`), each stamped
`FDA_REC_TYPE='12'` with a fixed `FDA_SEQ` (`1001000`+). Field membership,
order, widths and the `212` `|+000|+000|` suffix are taken verbatim from the XML.

### `m_0300` — Output file (`output_file.py`)
Orders rows by `FDA_BATCH_ID, FDA_TK_NO, FDA_EMP_ID, FDA_PP_YEAR, FDA_PP_NUM,
FDA_REC_TYPE, FDA_SEQ`, applies the `REPLACESTR` minute conversion
(`.25→.15`, `.50→.30`, `.75→.45`) to every record except `215`, and serialises
to the fixed-width output layout.

### `m_0500` — I/O counter (`counters.py`)
Aggregates four counters (TATRAN read, leave read, errors, new rows written),
writes them to `COUNTER_TBL`, builds the `fda_extract_message_file` summary and
the environment-prefixed success subject (`$$MAP_SUBJECT`).

### `m_1100` — Send email (`adapters.py`)
Modelled as an adapter only. `build_email_message` assembles the completion
email (to `$$WF_CPM_EMAIL_LIST`, subject `$$WF_SUBJECT`, body = message-file
contents). `RecordingEmailAdapter` / `RecordingFileTransferAdapter` support
dry-run/testing.

## Side-effect / write plan

`write_plan.WRITE_PLAN` declares each persistent target with its kind
(Oracle table / flat file), write mode (insert / update / overwrite) and the
producing function. Nothing in the transformation layer performs writes — a
runner (or the packaging workstream) consumes the plan to execute loads.

## Testing

`tests/fda_leave/` uses synthetic DataFrames (local Spark session in
`conftest.py`) and covers: file/header verification, TATRAN parsing &
record-type filtering, lookup/error routing, insert-200 generation & layout,
output ordering + minute conversion + fixed-width layout, counters, and
calendar/cycle metadata.

## Unresolved semantic gaps

1. **`FDA_BATCH_ID`**: the staged table's PK includes `FDA_BATCH_ID`, but the
   XML only computes `FDA_BATCH_SEQ`/`FDA_SEQ` within the mapping — the batch id
   itself is assigned by an Oracle sequence/session variable outside the
   transformation. We expose `FDA_BATCH_SEQ` and leave `FDA_BATCH_ID` assignment
   to the runner. Output ordering uses `FDA_BATCH_ID` when present.
2. **`MER_TOFF_AWRD_AUTHHRS_YTD` default mask**: the source null-default is
   `+00000.00` (8-wide) while the non-null branch uses `LPAD(..., 6, '0')`
   (6-wide) — an inconsistency in the original expression. We use the operative
   6-wide format for both; the 8-wide null literal is not reproduced.
3. **Lookup connection semantics**: `route_missing` joins on the SSN/emp-id key
   only and assumes the reference DataFrames are already scoped to the resolved
   pay period (as the PowerCenter lookup condition does via `PP_END_YEAR`/
   `PP_NUM`). A runner must pre-filter the lookups accordingly.
4. **`m_0500` joiner/normalizer detail**: the original combines counts via a
   Joiner + Normalizer with lookup-driven `CURR_PP_FLAG`; we compute the four
   counts directly from the run DataFrames, which is equivalent for the emitted
   `COUNTER_TBL`/message rows but does not reproduce the intermediate join shape.
5. **Minute conversion boundary**: replacements are anchored on `.NN|`
   substrings (matching the source `REPLACESTR` literals). Values without the
   trailing `|` delimiter are intentionally not converted, mirroring the XML.
