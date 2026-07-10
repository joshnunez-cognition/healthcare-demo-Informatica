# Pseudossn PySpark pipeline

This package migrates the ten mappings in the Informatica PowerCenter
`wf_Pseudossn` workflow to side-effect-free PySpark transformations. The entry
point is `build_pipeline_plan`; it validates both input files, transforms all
outputs, and returns ordered table/file operation contracts. The caller owns
the database transaction and file moves.

## Sensitive-data handling

`SSN` and `PSEUDOSSN` are sensitive. Production values must never be logged,
included in exceptions/metrics, or copied into operational metadata.

- Transformations never log rows or identifiers.
- Error `SOURCE_KEY` is `source-row:<input row id>`, not an identifier.
- The legacy duplicate message embedded `SSN` and `CAN_CD`; the PySpark message
  is intentionally redacted while retaining duplicate routing and counting.
- Tests use deliberately invalid, synthetic values with reserved all-zero
  prefixes. They are not production identifiers.
- Spark event logs, DataFrame `show()`, query-plan debug output, and database
  reject files must be configured so protected columns are not emitted.
- Access to the main, SDA staging, and archive tables must follow the same
  controls as the source files.

## Workflow and write ordering

PowerCenter links the sessions in this order:

1. Verify main header date against the current pay period.
2. Verify main trailer count.
3. Verify SDA header date against the current pay period.
4. Resolve current pay period (`CURR_PP_FLAG = 'Y'`).
5. Append the current main table to the archive table.
6. Truncate/load the main file; route bad rows to `ERROR_TBL`.
7. Truncate/load the SDA file to staging.
8. Update blank main-table timekeeper numbers from SDA staging.
9. Insert SDA staging rows not already present in main.
10. Write counters/message metadata.
11. Move both input files to the archive directory.

`PseudossnPipelinePlan.table_writes` makes the same ordering explicit:

| Order | Plan | Table | Mode | Dependency / semantics |
|---:|---|---|---|---|
| 10 | `archive_snapshot` | `HI_ARCH_PSEUDOSSN_TBL` | append | Snapshot current `PSEUDOSSN_TBL` before replacement |
| 20 | `replace_main` | `PSEUDOSSN_TBL` | replace | Depends on archive; legacy target truncation |
| 21 | `append_main_errors` | `ERROR_TBL` | append | Normalized errors from the main load |
| 30 | `replace_sda_stage` | `PSEUDOSSN_FROM_SDA_TBL` | replace | Legacy target truncation |
| 40 | `update_timekeepers` | `PSEUDOSSN_TBL` | update | Key `PSEUDOSSN`; update `TK_NUM` only |
| 50 | `append_sda_only_rows` | `PSEUDOSSN_TBL` | append | Anti-join on `PSEUDOSSN` |
| 60 | `append_counters` | `COUNTER_TBL` | append | Three normalized counter rows |

`file_moves` contains the two post-counter operations:
`PSEUDO_P<YYYYPP>.txt` and `bkup.pseudssn.P<YYYYPP>.txt`.

## Flat-file layouts

Offsets are zero-based. Spark `substring` calls add one because Spark uses
one-based positions. The main file is 500 characters; the SDA/backup variant
is 505 characters with `TK_NUM` appended at offset 500.

| Field | Offset | Length | Field | Offset | Length |
|---|---:|---:|---|---:|---:|
| SSN | 0 | 9 | CAN_CD | 9 | 8 |
| PSEUDO_SSN | 17 | 9 | EIN | 26 | 8 |
| EMP_REC_NO | 34 | 2 | LEGACY_APPT_NO | 36 | 2 |
| FIRST_NAME | 38 | 11 | MIDDLE_INIT | 49 | 1 |
| LAST_NAME | 50 | 16 | SEX | 66 | 1 |
| VET_PREF | 67 | 1 | TENURE_CD | 68 | 1 |
| POSITION_CD | 69 | 1 | CITIZENSHIP_STATUS | 70 | 1 |
| APPT_TYPE_CD | 71 | 2 | HIRE_DATE | 73 | 8 |
| HANDICAP_CODE | 81 | 2 | UNIF_ALLOW_CODE | 83 | 3 |
| UNIF_ALLOW_DATE | 86 | 8 | UNIF_ALLOW_AMT | 94 | 6 |
| RSSSDP | 100 | 4 | CEILING_CODE | 104 | 1 |
| FUNCTION_CODE | 105 | 1 | EMPLOYEE_STATUS | 106 | 1 |
| MANAGER_STATUS | 107 | 1 | POSITION_SENS_CODE | 108 | 1 |
| CAREER_START_DATE | 109 | 8 | CAREER_CONV_DATE | 117 | 8 |
| PROBATION_DATE | 125 | 8 | ABNORMAL_RATE_CODE | 133 | 1 |
| APPT_LIMIT_HRS | 134 | 7 | APPT_LIMIT_PAY | 141 | 8 |
| LAST_PAY_CHANGE | 149 | 8 | CHARITY_AREA_CODE | 157 | 3 |
| CHARITY_EFF_DATE | 160 | 8 | CHARITY_DED_AMT | 168 | 6 |
| LAST_NOA | 174 | 4 | FILLER_1 | 178 | 4 |
| QUARTERS_DEDUCTION | 182 | 8 | SUBSIST_DEDUCTION | 190 | 8 |
| PAY_BASIS | 198 | 2 | WORK_SCHEDULE | 200 | 1 |
| OCCUPATION_CODE | 201 | 4 | FILLER_2 | 205 | 3 |
| GEO_LOCATION | 208 | 9 | JOB_INDICATOR | 217 | 1 |
| REG_TEMP | 218 | 1 | SEPARATION_DATE | 219 | 8 |
| FILLER_3 | 227 | 1 | PCA_CONTR_EFF_START_DATE | 228 | 8 |
| PCA_CONTR_EFF_END_DATE | 236 | 8 | MAX_ANNUAL_PAY | 244 | 8 |
| PCA_BIWEEKLY_AMOUNT | 252 | 8 | FILLER_4 | 260 | 33 |
| PAY_PLAN_CD | 293 | 2 | APP_LIMIT_DATE | 295 | 8 |
| SPO_CD | 303 | 4 | TERM_ID | 307 | 2 |
| EFFECTIVE_DATE | 309 | 8 | EFFECTIVE_SEQ | 317 | 3 |
| FILLER_5 | 320 | 9 | PAY_TABL_NO | 329 | 4 |
| BUSINESS_UNIT | 333 | 5 | DEPTID | 338 | 10 |
| PCA_CONTR_YEAR | 348 | 2 | FILLER_6 | 350 | 150 |
| TK_NUM (SDA only) | 500 | 5 |  |  |  |

## Record typing and validation

### Record type

`SUBSTR(SSN,1,6) = 'HEADER'` produces `H`;
`SUBSTR(SSN,1,7) = 'TRAILER'` produces `T`; all others produce `D`. A detail
with blank `SSN` is the legacy `R`/rejected-record case and is excluded from
detail loads/counts.

### Header date

- Main: `SUBSTR(CAN_CD,1,8) || SUBSTR(PSEUDO_SSN,1,2)`.
- SDA: `SUBSTR(SSN,8,2) || SUBSTR(CAN_CD,1,8)`.
- Both must parse as `YYYY-MM-DD`.
- The lookup uses current pay-period rows only and requires
  `PP_START_DTE <= header_date <= PP_END_DTE`.
- Invalid/out-of-period dates raise `HeaderDateError`, replacing Informatica
  `ABORT()`. The successful value is returned as `YYYYMMDD`.

### Trailer count

The trailer count is numeric `SUBSTR(CAN_CD,1,6)`. It must equal `COUNT(SSN)`
over nonblank detail rows. A mismatch raises `RecordCountMismatchError`.

## Main and SDA normalization

`COLUMN_MAP` in `layouts.py` is the complete ordered 60-column source/target
mapping; `TK_NUM`, `PP_NUM`, and `PP_END_YEAR` complete the 63-column target.
Important renames include:

| Source | Target | Source | Target |
|---|---|---|---|
| PSEUDO_SSN | PSEUDOSSN | EIN | EMPLID |
| EMP_REC_NO | EMPL_RCD | LEGACY_APPT_NO | APPT_NUM |
| FIRST_NAME | EMP_FIRST_NAME | MIDDLE_INIT | EMP_MID_INIT |
| LAST_NAME | EMP_LAST_NAME | VET_PREF | VETERANS_PREFERENCE_CD |
| POSITION_CD | POSITION_NUM | CITIZENSHIP_STATUS | US_CITIZENSHIP_CD |
| HANDICAP_CODE | HANDICAP_CD | UNIF_ALLOW_CODE | UNF_ALLOW_CD |
| CEILING_CODE | CEIL_REPORTING_CD | FUNCTION_CODE | FUNCTNL_CLASSFCTN_CD |
| EMPLOYEE_STATUS | EMP_STATUS | POSITION_SENS_CODE | POSITION_SENSITIVITY_CD |
| ABNORMAL_RATE_CODE | ABNORMAL_RATE_CD | LAST_NOA | LAST_NOA_CD |
| QUARTERS_DEDUCTION | QUARTERS_DED_AMT | SUBSIST_DEDUCTION | SUBSIST_DED_AMT |
| GEO_LOCATION | DUTY_STATION | SEPARATION_DATE | SEPERATION_DATE |
| PCA_BIWEEKLY_AMOUNT | PCA_BIWEEKLY_AMT | APP_LIMIT_DATE | APPT_NTE_DTE |
| SPO_CD | SPECIAL_PROGRAM_CD | PCA_CONTR_YEAR | PCA_CONTR_LEN_YEAR |

Conversions:

- `MMDDYYYY` dates: hire, career start/conversion, probation, last pay change.
- `YYYYMMDD` dates: uniform allowance, charity effective, separation, PCA
  start/end, appointment limit, and effective date.
- Amounts use an implied two-digit decimal plus a final sign character:
  `UNIF_ALLOW_AMT`/`CHARITY_DED_AMT` are `3.2+sign`;
  `APPT_LIMIT_HRS` is `4.2+sign`; the remaining amounts are `5.2+sign`.
  Non-numeric amounts become zero.
- `EFFECTIVE_SEQ` and `PCA_CONTR_YEAR` become integers, or zero if nonnumeric.
- Main rows receive null `TK_NUM`; SDA rows retain the trailing field.
- The legacy subsistence expression is preserved: it validates/signs
  `SUBSIST_DEDUCTION` but uses the `QUARTERS_DEDUCTION` magnitude.

The SDA filter additionally requires numeric `SSN`. Both loads sort by
`PSEUDOSSN` ascending, employee status ascending, and effective date
descending. The SDA staging table is replaced on each run.

## Duplicate/error routing

Main records are sorted as above and compared to the prior `PSEUDO_SSN`.
The first row for a key is good; later rows are duplicates. Additional checks
cover missing `CAN_CD`, `PSEUDO_SSN`, `EFFECTIVE_DATE`, and invalid effective
date. The router sends `ERROR_FLAG = false` to the main target and
`ERROR_FLAG = true` to the error normalizer. The normalizer produces one
`ERROR_TBL` row per nonblank error message.

The error output includes the process name, session start time, current
pay-period year/number, null cycle/error code, and a non-sensitive source-row
key.

## Lookup, join, and update semantics

- Current pay period: filter `PAY_PERIOD.CURR_PP_FLAG = 'Y'`.
- Header lookup: current pay-period date-range match.
- Archive: unfiltered snapshot of current `PSEUDOSSN_TBL`, appended before
  target replacement.
- Timekeeper lookup: `PSEUDOSSN_TBL.PSEUDOSSN =
  PSEUDOSSN_FROM_SDA_TBL.PSEUDOSSN`; use any matching SDA value, retain only
  nonblank `TK_NUM`, and emit `DD_UPDATE` keyed by `PSEUDOSSN`.
- SDA insert lookup: anti-join staging against main on `PSEUDOSSN`.
- Record-count join: legacy constant `1 = 1` join between the trailer row and
  aggregated detail count.

## Counters and messages

The three `COUNTER_TBL` rows are:

1. Number of valued detail rows in the main file.
2. Number of rows in the final main table (accepted main + SDA-only inserts).
3. Legacy “duplicate” lookup count: if the latest load contains a duplicate,
   count every normalized error row at that load timestamp; otherwise zero.
   With duplicate-only errors this equals the number of duplicate rows.

Each row carries run timestamp, process name, current pay-period year/number,
and null cycle id. Metadata also contains the `Dev:`, `Test:`, or `Prod:`
success subject and the legacy three-line count message.

## Known semantic gaps / executor responsibilities

- Privacy intentionally changes the legacy duplicate message and source key:
  identifier values are redacted instead of copied to `ERROR_TBL`.
- PowerCenter's `Use Any Value` policy for multiple SDA lookup matches is
  inherently nondeterministic; PySpark `dropDuplicates(PSEUDOSSN)` preserves
  that “any” contract. Upstream uniqueness is preferable.
- `RSSSDP` is four characters in the source but `VARCHAR2(3)` in the target.
  The XML does not state whether the Oracle writer truncates or rejects it;
  this transform preserves all four source characters for the writer to
  enforce its configured policy.
- The returned plan does not choose a JDBC/Delta/Iceberg transaction strategy.
  The executor must ensure archive succeeds before main replacement and honor
  the update/append dependencies.
- Input/archive directories remain deployment parameters. Only the legacy
  destination filenames are resolved in the file-move plan.
