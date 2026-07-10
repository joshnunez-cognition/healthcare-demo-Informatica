# CPM PySpark pipeline

## Scope

This package migrates the recoverable behavior of `wf_CPM` from `XML/CPM`.
Transformations accept and return Spark DataFrames; database reads, writes, file
transport, PowerExchange decoding, transactions, and notifications remain
adapter concerns.

## Workflow order

`wf_CPM` is a success-gated linear workflow:

1. `m_CPM_Current_Pay_Period`
2. `m_CPM_Load_CPM_MER_Staging_Tables`
3. `m_CPM_Load_CPM_PAD_Staging_Tables`
4. `m_CPM_Load_CPM_YTD_Staging_Tables`
5. `m_CPM_Load_CPM_PMR_Staging_Tables`
6. `m_CPM_Load_CPM_NEWPAY_STG_YTD_STATE_TBL`
7. `m_CPM_Load_CPM_NEWPAY_STG_ALT_TBL`
8. `m_CPM_Load_CPM_NEWPAY_STG_DETAIL_TBL`
9. `m_CPM_Load_CPM_NEWPAY_STG_TYPE_1_2_TBL`
10. `m_CPM_Load_CPM_NEWPAY_STG_TYPE_3_FDR_TBL`
11. `m_CPM_Load_CPM_NEWPAY_STG_TYPE_3_TBL`
12. `m_CPM_Load_FDR_CPM_NEWPAY_TBL`
13. `m_CPM_Load_PMR_To_CPM_NEWPAY_TBL`
14. `m_CPM_Build_Message_Counters`
15. `m_CPM_Send_Counts`

The final email session has no DataFrame transformation. `run_cpm` returns its
counter inputs so an orchestration adapter can render and send the message.

## Public model

- `CpmInputs` contains normalized YTD, MER, PAYMASTER, PAD, and pseudonym
  crosswalk DataFrames.
- `run_cpm(inputs, pp_end_year, pp_num)` executes the transformation order.
- `CpmOutputs` exposes each staging result, soft errors, PMR/FDR final rows, the
  combined `CPM_NEWPAY` DataFrame, and counters.
- Every transformation is independently callable from
  `healthcare_etl.pipelines.cpm`.

The Informatica mapping variables `$$MAP_PP_END_YEAR` and `$$MAP_PP_NUM` are
explicit function arguments. This removes repository-persisted mutable state.

## Fixed-width and PowerExchange boundary

`contracts.py` mechanically captures every VSAM `SOURCEFIELD` from `XML/CPM`,
including:

- logical group and source names;
- physical byte offset and physical length;
- record length and `REDEFINES`;
- datatype, precision, scale, COBOL `PICTURETEXT`, usage, flags, and occurs.

Always slice by `PHYSICALOFFSET` and `PHYSICALLENGTH`. Logical offsets differ
for signed fields.

| Source | File metadata | Layouts | Record discriminator |
| --- | --- | --- | --- |
| `YTD_FILE` | `PC_DOEYTD_RDF.TXT` | `DFAS_YTD_HEADER`, `DFAS_YTD_DETAIL`, `DFAS_YTD_STATE` | byte 0: `0`, `1`, `2` |
| `MER_FILE` | `PC_DOEMER_RDF.TXT` | `MER_LV_HDR_RECORD`, `MER_LV_DETAIL_RECORD` | byte 0: `1`, `3` |
| `PAYMASTER_FILE` | `PC_DOE_EXP_PMR_RDF.TXT` | header and records 1/2/3 | byte 0 / parsed record number |
| `PAYMASTER_THREE` | `PC_DOE_EXP_PMR3.TXT` | `WS_PAY_DETAIL_RECORD` | type-3 detail |
| `PAD_FILE` | `PC_DOEPAD_RDF.TXT` | `PAD_RECORD_HEADER`, `PAD_RECORD_DETAIL` | `H`, detail/default |

The PowerCenter sessions read local sequential files through a Normalizer, not
a live VSAM connection. CPM numeric fields are display numerics, including
separate leading signs such as `+9(7)V9(2)`. `parse_fixed_width` performs
byte-exact slicing and intentionally leaves numeric decoding to the input
adapter. The adapter must:

1. decode the configured file code page;
2. preserve the source row number as `_source_row_number`;
3. decode display signs and implied decimal scales from the contract;
4. materialize redefined groups without inventing missing records;
5. reject or quarantine records shorter than the selected layout.

Original data files and COBOL copybooks are absent, so decoder behavior cannot
be validated against production bytes in this repository.

## Staging rules

### Current pay period

Rows are filtered to `CURR_PP_FLAG = 'Y'`. `PAY_PERIOD` is
`PP_END_YEAR || LPAD(PP_NUM, 2, '0')`.

### Routers and date validation

- YTD: `0` header, `1` detail, `2` state.
- MER: `1` header, `3` detail.
- PMR: blank record number plus a valid `yyyyMMdd` header date is header;
  otherwise record numbers `1`, `2`, and `3` route to their staging tables.
- PAD: a valid header requires `PAD_RECORD_TYPE='H'` and
  `PAD_FILE_ID='P6331X01'`; nonblank non-header/trailer records are details,
  while blanks route to `N` and are rejected with trailers from detail staging.
- Header dates use the formats present in the XML (`yyyyMMdd` for YTD/PMR and
  `yyMMdd` for MER/PAD).

The legacy mappings abort if a header date is invalid or outside the current
pay-period range. Date parsing is implemented; the orchestration adapter should
compare parsed header dates with the selected `PAY_PERIOD` row before writes.

### Stateful counters

PowerCenter relied on file/database input order without Sorter transformations.
PySpark requires `_source_row_number` and uses explicit windows:

- PMR type-3 source sequence;
- YTD state ordering;
- employee allotment slot ordering;
- per-employee/per-pool line numbering.

This makes sequencing deterministic while preserving the discovered file-order
contract.

## NEWPAY transformations

### YTD state

Rows group by `(PP_END_YEAR, PP_NUM, DYD_SSN_2)`. The first four state rows
become `YTD_STATE_1..4`, state codes, deductions, and taxable gross fields.
State codes use the XML mapping, including VA `51`, MD `24`, PR `72`, and
unknown `99`.

### Allotments

PMR type-3 rows are limited to pay detail `WL`, accepted reason codes
`(' ', 'I', 'G', NULL)`, and adjustment codes
`(' ', 'A', 'C', 'D', 'E', 'N', NULL)`. The pseudonym lookup condition is
`PSEUDOSSN = PYF_EYE_ID_PDT3`; its `SSN` is the staging key when found.

Ordered rows pivot to the legacy allotment slots. The eighth row is represented
internally as slot 9 and folded into allotment 4, including a summed deduction.
It emits the legacy soft error:

`Out of Allotments for <SSN>. Amounts added to Allotment 4.`

### Detail

The detail staging mapping groups by pay period and employee. It retains the
last value by input sequence for mapped codes including `UO`, `WD`, `WE`,
`WF`, `WG`, `P3`, `PS`, `XA`, `XB`, `JF`, `JG`, and `JH`.

### Type 1/2 master

The source qualifier:

- inner-joins PM1 to PM2 on current pay period and employee ID;
- left-joins `PSEUDOSSN_TBL` on `PYF_EYE_ID_1 = PSEUDOSSN`;
- detail-outer/left-joins YTD on pay period and employee ID;
- looks up MER, PAD, and state staging on pay period and employee ID.

The DataFrame result preserves the discovered identifiers and derives:

- `DFAS_PSEUDO_SSN = PYF_EYE_ID_1`;
- `SOC_SEC_NO = SSN || two-digit EMPL_RCD`, or
  `PYF_EYE_ID_1 || '99'` if the lookup is absent;
- split name fields, EFT routing fields, and formatted date of birth.

Missing PAD, MER, and pseudonym lookups are soft errors; the master row remains
in the output.

### Type 3 FDR amount engine

`rules.py` mechanically retains all 223 aggregator outputs and their original
Informatica expressions. `aggregate_from_rules` executes the recoverable
`SUM`, `COUNT`, `FIRST`, and `LAST` conditional forms. Representative rules
include:

- `UO` -> `CPP_REF_DED_AMT`, multiplied by `-1`;
- `UH` -> `CPP_HLTH_EMPLR`;
- `JO` -> prepaid premium collections and `OC_1217_TOT`;
- `WD` -> federal withholding, with `PYF_ADJ_RSN_IDC='N'` also contributing
  to adjusted withholding;
- hours-based rules from `PYF_HRS_SCD_AMT`;
- `QA` debt counts and amounts.

Pool derivation follows the expression mapping:

- null/space pay action type -> `REG`;
- leading `Y`/`Z` -> `CASH`;
- leading `C`/`D` -> `SUPPL`;
- otherwise `OTHER`.

Aggregation is per pay period, employee, pool, and pay-action line. `LINE_TYPE`
is the pool initial plus a four-digit deterministic sequence.

### Type 3 re-consolidation

The second extracted rule set groups FDR rows to one master amount row per
employee. Numeric CPM/adjustment fields are summed and descriptor fields use
the `REG` row as specified by the XML. Allotment and detail lookups are then
applied.

### Final PMR/FDR consolidation

Both mappings inner-join Type 1/2 and their Type 3 input on
`(PP_END_YEAR, PP_NUM, DFAS_PSEUDO_SSN)`.

- PMR produces the master line with `LINE_TYPE='T0001'`.
- FDR preserves pay-line pool and line type.
- For common amount fields, Type 3 non-null values override Type 1/2 values.

The legacy workflow appends both loads to `CPM_NEWPAY_TBL` and does not truncate
it. Storage adapters must scope reads/writes by pay period and define rerun
deduplication behavior.

## Counters

`build_message_counters` preserves the XML count rules for:

- input records read and type 1/2/3 counts;
- eligible type-3 records processed;
- adjustments, master rows, cash, supplemental, and multiple pay lines;
- MER/PAD/YTD/pseudonym found and not-found counts;
- manual payments and CDC/NIH/OIG buckets;
- allotment overflow errors.

The adapter may normalize the one-row counter result into `COUNTER_TBL` rows
and render the email subject/body.

## Known semantic gaps

1. Original VSAM/sequential data and COBOL copybooks are unavailable.
2. Signed-display numeric decoding is contract-defined but not production-data
   validated.
3. The legacy workflow assumes source grouping without Sorters. This migration
   requires a deterministic source row number.
4. Allotment overflow is intentionally folded into allotment 4 because that is
   the explicit XML behavior; business confirmation is still advisable.
5. The full pay-code/sign table is preserved from XML and implemented for
   supported aggregate forms, but should be reconciled with the authoritative
   DFAS pay-code specification.
6. PowerCenter `FIRST`/`LAST` had implicit source-order behavior. Rules without
   an available source sequence retain Spark aggregate semantics.
7. The original table accumulates rows and does not define same-period rerun
   deletion in this workflow.
8. Email delivery, Oracle transaction boundaries, ABORT behavior, and
   PowerCenter repository variable persistence remain orchestration concerns.
