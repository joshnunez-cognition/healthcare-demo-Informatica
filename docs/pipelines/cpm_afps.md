# CPM_AFPS — PySpark migration

PySpark migration of the Informatica PowerCenter workflow `wf_CPM_AFPS`
(exported in [`XML/CPM_AFPS`](../../XML/CPM_AFPS)). The workflow produces the AFPS
accounting **feeder** file, the **crossfoot** discrepancy report, and the
**counts/totals** message, then delivers them.

Package: `src/healthcare_etl/pipelines/cpm_afps/`
Tests: `tests/cpm_afps/`

## Design

- **Pure transforms.** Every mapping's business logic is a pure function
  (DataFrame in → DataFrame out / value out). No transform touches the network
  or filesystem.
- **Injectable side effects.** File writes, file concatenation, and report
  delivery go through the adapter protocols in `adapters.py`
  (`WriteAdapter`, `ConcatAdapter`, `DeliveryAdapter`). In-memory
  implementations are provided for tests/dry-runs; production wiring supplies
  real ones. **No adapter performs real SMTP/SFTP/network I/O.**
- **Explicit orchestration.** `orchestration.run_pipeline` reproduces the linear
  session chain and routes all artifacts/metadata to the adapters.

## Workflow order (from `WORKFLOWLINK`)

The workflow is strictly linear — each session is gated on
`$<prev>.Status = Succeeded`:

```
Start
 → 0010 Set_CPM_Calendar      calendar.py   (resolve_pay_period)
 → 0025 Set_Pay_Calendar      calendar.py
 → 0050 Update_CPM_CYCLE_TBL   cycle.py      (compute/apply_cycle_update)
 → 0100 Data_Seperate         data_separate.py (filter_division / separate_data)
 → 0200 Debridge_To_FEEDER    debridge.py   (debridge_to_flat)
 → 0300 Gross_Exp_Report      gross_expenditure.py (compute_gross_expenditure)
 → 0400 Crossfoot_Errors      crossfoot.py  (detect_crossfoot_errors)
 → 0500 Crossfoot_Msg_Header  messages.py   (build_crossfoot_header)
 → 0600 Crossfoot_Msg_Details messages.py   (build_crossfoot_details, SSN mask)
 → 0700 Msg_Summary_Counts    counts.py     (summary_counts / build_counts_report)
 → 0720 Msg_Gross_Expend      counts.py     (gross_expend_total)
 → 0760 Concatenate_Crossfoot ConcatAdapter
 → 0800 Build_Message_Counters counts.py
 → 0820 Build_Message_Totals   counts.py
 → 0860 Concatenate_Counts     ConcatAdapter
 → 0900 Build_Message         messages.py   (build_success_message)
 → 1000 Send_Report           DeliveryAdapter (metadata only)
```

## Mapping notes (extracted expressions)

- **Calendar (0010/0025).** When `$$MAP_PP_END_YEAR` / `$$MAP_PP_NUM` are blank,
  default to the `PAY_PERIOD` row with `CURR_PP_FLAG='Y'`; otherwise use the
  supplied values, aborting (`PayPeriodAbort`) when they are non-numeric
  (Informatica `ABORT`). Output `CPM_PAY_PERIOD = YEAR || '-' || LPAD(NUM,2,'0')`.
- **Cycle (0050).** `v_NEW_PP_FLAG = PP_END_DTE ^= lkp_PP_END_DTE`;
  `CYCLE_ID = IIF(new, 0, CYCLE_ID+1)`; applied with `DD_UPDATE`.
- **Data separation (0100).** SQ filter keeps the run's pay period **and**
  `MP_POOL_DES ^= ' '` (paymaster-pool assignment = division separation).
  `FPAYROLL_CODE = DECODE(RTRIM(MP_POOL_DES), 'REG','R','CASH','M','SUPPL','S','X')`;
  `FFEEDER_SORT` = pseudo-SSN + payment-type rank + line type; rows sorted by it.
  `FSOC_SEC_NO = SUBSTR(LPAD(TO_CHAR(SOC_SEC_NO),11,'0'),1,9)` (source SSN field
  is 11 digits: 9-digit SSN + 2-digit appointment code).
- **Debridge (0200).** Serialises the relational feeder columns into their
  fixed-width positional slots (numeric → zero-filled/right-justified, text →
  space-filled/left-justified) to build `FEEDER_RECORD`.
- **Gross expenditure (0300).** `CHECK_TOT_ADD` (earnings) − `CHECK_TOT_SUBTRACT`
  (deductions) = `TEST_NET`; `DIFF = FNET_PAY − (FEARNED_INCOME_PAY + TEST_NET)`.
  The add/subtract column sets live in `schemas.py`.
- **Crossfoot errors (0400).** Keep `DIFF <> 0`, attribute to the PM3 pay-detail
  row (`PYF_REC_NO_PDT3='3'`) whose `PYF_ACTUAL_AMT IN (DIFF, -DIFF, DIFF/2,
  -DIFF/2)`, taking `MIN(PYF_GEN_SEQ_ID)`. `ERROR_CODE` = code + description from
  the 278-entry `pay_detail_codes.py` (`** NOT FOUND **` otherwise). Unmatched
  discrepancies still emit an error (full-outer semantics).
- **Details / masking (0600).** `o_ERROR_MESSAGE = REPLACESTR(0, ERROR_MESSAGE,
  EMPL_ID, 'XXX-XX-' || SUBSTR(EMPL_ID,6,4))`.
- **Counts (0700/0720).** `nrm_Counters` pivots (description, value) pairs into
  report rows interleaved with blank spacers: FEEDER RECORDS READ, CROSS FOOT
  ERROR RECORDS, GROSS-EXPEND RECORD COUNT, plus the GROSS-EXPEND TOTAL row from
  `SUM(...)` over the earnings/contribution columns.

## Running the tests

```bash
pip install pyspark==3.5.1 pytest
python -m pytest tests/cpm_afps -q
```

All assertions use synthetic in-memory DataFrames; no external services are
required. `tests/cpm_afps/conftest.py` provides the local Spark session and adds
`src/` to `sys.path` (the package resolves as an implicit namespace package).

## Unresolved semantic gaps

1. **Full feeder layout is abbreviated.** `data_separate.separate_data` and the
   `FEEDER_FLAT_LAYOUT` in `schemas.py` implement the representative
   identity/CAN block and the separation codes, not all ~200 columns / exact
   positional widths of the production `HI_AFPS_FEEDER_TBL` / `FEEDER_RECORD`.
   The transform is parametric on the layout so the full spec can be dropped in.
2. **Money column completeness.** The `GROSS_EXP_ADD/SUBTRACT_COLUMNS` and
   `GROSS_EXPEND_TOTAL_COLUMNS` were transcribed from the 0300/0720 expressions;
   they should be reconciled against the authoritative DFAS field dictionary,
   and the `+`/`−` classification of a few dual-purpose fields (e.g.
   `FANNUITY_GROSS` appears on both sides) confirmed.
3. **Environment prefix.** The subject-line environment tag (`Test:`/`Prod:`)
   comes from `$PMRepositoryServiceName` via a `DECODE` in the header/message
   mappings; here it is an injected `environment` config value.
4. **`ERROR_DATE` "today" filter.** 0700's SQ restricts to
   `ERROR_DATE >= TRUNC(SYSDATE)`; `latest_crossfoot_errors` scopes by
   period/cycle and max `ERROR_DATE` but omits the calendar-day predicate.
5. **PM3 amount matching precision.** `PYF_ACTUAL_AMT IN (DIFF, -DIFF, DIFF/2,
   -DIFF/2)` uses exact double comparison; production data may need a rounding
   tolerance.
6. **Concatenation ordering / headers.** 0760/0860 are modelled as ordered
   row concatenation; any fixed banner/trailer records the original flat-file
   sessions add are not reproduced.
```
