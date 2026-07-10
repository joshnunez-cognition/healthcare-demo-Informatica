# LES pipeline (`wf_LES` → PySpark)

PySpark migration of the Informatica PowerCenter workflow `wf_LES`
(`XML/LES`), which processes the biweekly **Leave & Earnings Statement**
federal-payroll file. The implementation lives under
`src/healthcare_etl/pipelines/les/` and is exercised by `tests/les/`.

All transformations are **pure**: they take and return Spark DataFrames and never
touch a database or the filesystem. Every target load is described by a
[`WritePlan`](../../src/healthcare_etl/pipelines/les/write_plan.py) and executed
by an injected adapter (`pipeline.execute_write_plans`), so the logic is fully
unit-testable against synthetic fixtures.

## Input format

The LES employee-detail file is a stream of **115-byte fixed-width records**.
The first 1–2 bytes are a *record-type marker*:

| Marker | Meaning                              |
|--------|--------------------------------------|
| `0`    | File header (pay-period end date)    |
| `2`    | File trailer (declared LES count)    |
| `*E`   | Employee master record               |
| `*1`–`*6` | Employee detail record types      |
| `*C` / `*R` | Current / retro earnings (repeating groups) |
| `*L` / `*M` / `*D` / `*T` / `*U` | Leave, messages, deductions, totals, misc |

The same physical bytes are interpreted with a different COBOL copybook per
marker. Those copybooks (physical offsets/lengths + PICTURE clauses) were
extracted from the export into
[`record_layouts.py`](../../src/healthcare_etl/pipelines/les/record_layouts.py)
and wrapped by typed helpers in `schema.py`.

## Module map

| Module | Responsibility | Legacy mapping(s) |
|--------|----------------|-------------------|
| `record_layouts.py` / `schema.py` | Fixed-width copybook layouts + typed access | source copybooks |
| `functions.py` | Informatica expression helpers (`IIF`, `DECODE`, `IS_NUMBER`, COBOL numeric decode) | (shared) |
| `dates.py` | `YYYYMMDD` / `MMDDYY` → `date` parsing | date `SUBSTR`/`TO_DATE` idioms |
| `parser.py` | Schema-driven fixed-width parse + record-type routing | Source Qualifiers |
| `validation.py` | Header date / current-PP check, trailer vs. `*E` count check (`ABORT`) | `m_LES_Verify_Header`, `m_LES_Verify_Record_Count` |
| `lookups.py` | `PAY_PERIOD` / `PSEUDOSSN_TBL` lookup joins | Lookup transforms |
| `routing.py` | Good/bad router (all rows good; `ERROR_FLAG` rows also bad) | `rtr_GOOD_BAD_RECORDS` |
| `normalize.py` | Repeating-group unpivot + generated key | Normalizer transforms |
| `keys.py` | Deterministic generated / surrogate / per-master `SEQ` keys | Normalizer GK, report keys |
| `loads.py` | Employee master detail load, `LES_NUMBER` carry-forward, primary-data join | `m_LES_Load_LES_EMP_DETAIL*`, `m_LES_Load_LES_PRIMARY_DATA_TBL` |
| `earnings.py` | Current/retro earnings + leave normalization | `..._CURR_EARN`, `..._RETRO_EARN`, `..._LEAVE` |
| `reports.py` | Report-table loads (key seed + `SEQ` reset + projection) | `m_LESRPT_Load_LES{L,T,M,D,S,U,C,R}` |
| `nih.py` | NIH block flagging + detail file / summary table | `m_LES_NIH_FILE` |
| `counters.py` | Counter aggregation + completion message | `m_LES_Build_Message_Counters` |
| `pipeline.py` | Workflow DAG order + `WriteAdapter` seam | `wf_LES` workflow links |

## Key semantics reproduced

- **Header / count validation** — header pay-period end date (`YYYYMMDD`) is
  reformatted and validated, then matched to the current pay period
  (`CURR_PP_FLAG = 'Y'`); the trailer's declared count is compared to the number
  of `*E` records per file. Failures raise `ValidationError` (the `ABORT`
  equivalent) — computed by pure functions, raised only in the orchestrator.
- **`LES_NUMBER` carry-forward** — the master number set on each `*E` record is
  forward-filled (window `last(..., ignorenulls=True)` over the file `seq`) onto
  its child detail records (`loads.carry_les_number`).
- **Repeating-group normalization** — fixed-occurrence earnings/leave groups are
  unpivoted with `posexplode`, blank occurrences dropped, and a **deterministic**
  generated key assigned (`row_number` over a stable order).
- **Good/bad routing** — an Informatica router evaluates each group
  independently, so every row is written to the primary target and errored rows
  are *also* written to the error target.
- **Report keys** — `LESx_KEY = MAX(existing key) + running row`, with a
  per-master `SEQ` that resets when `LES_NUMBER` changes.
- **NIH flagging** — a block's NIH membership is decided by the `*E` master's
  `BUSINESS_UNIT = 'NIH00'` and propagated to the following records in the block.

## Determinism

Sequence/keys are assigned with `row_number()` over an explicit ordering column
(`seq` = file order, or the sort keys used by the legacy `ORDER BY`), so keys are
reproducible across runs — the tests assert exact key values.

## Running the tests

```bash
PYTHONPATH=src python -m pytest tests/les -q
```

The tests use a local `SparkSession` (`tests/les/conftest.py`) and build
synthetic fixed-width fixtures with `build_record`; no real data files or
database connections are used.

## Known semantic gaps / assumptions

See the PR description for the current list of open items (e.g. exact COBOL
signed-numeric zoned/overpunch encoding, the full 90-column primary-data
projection, and the concrete lookup-table sources supplied by shared packaging).
