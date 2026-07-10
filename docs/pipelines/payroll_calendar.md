# Payroll calendar and Comp Time

This PySpark workstream migrates `XML/Pay_Calendar` and `XML/COMPTIME`.
Transformations return DataFrames and never write directly. Each workflow exposes
ordered `DataFrameWritePlan` values so an orchestration layer can apply table
updates, appends, and file overwrites explicitly.

## Pay Calendar

### Source and target fields

`PAY_PERIOD` is keyed by `(PP_NUM, PP_END_YEAR)`. The source additionally
contains `PP_START_DTE`, `PP_END_DTE`, `LV_NUM`, `LV_YEAR`, `PAY_DTE`,
`CURR_PP_FLAG`, `HOLIDAY_1`, and `HOLIDAY_2`. The legacy update target excludes
the holiday fields and updates only `CURR_PP_FLAG`.

The migrated workflow:

1. Builds update rows that set every existing `CURR_PP_FLAG = 'Y'` to null.
2. Resolves the replacement period.
   - An explicit override requires both `PP_NUM` and `PP_END_YEAR` and must
     match exactly one row.
   - Without an override, the processing date must fall inclusively between
     `PP_START_DTE` and `PP_END_DTE` for exactly one row.
3. Sets the selected row to `Y`, clears any other `Y`, and verifies that exactly
   one current row remains.
4. Builds the verification record and success-email metadata.

The legacy XML parsed nonnumeric/blank override parameters as zero, looked up
`(PP_NUM, PP_END_YEAR)`, routed a successful lookup to the parameter path, and
otherwise fell back to the session date. The migration rejects partial or
nonmatching explicit overrides rather than silently ignoring operator input.

Verification preserves the legacy outcomes:

- one current row: `!!!! Current flag has been properly set`
- zero current rows: failure
- multiple current rows: failure

Notification metadata preserves the repository-service prefixes (`Dev:`,
`Test:`, or `Prod:`), subject `Pay Calendar Process Completed Successfully for:
YYYY-PP`, and message fields for pay-period number, begin date, and end date.

### Write order

| Plan | Target | Operation | Dependency |
| --- | --- | --- | --- |
| `reset_current_pay_period` | `PAY_PERIOD` | keyed update | none |
| `set_current_pay_period` | `PAY_PERIOD` | keyed update | reset |
| `verify_current_pay_period` | `PAY_PERIOD_VERIFY_FILE` | overwrite | set |
| `write_pay_calendar_notification` | `PAY_PERIOD_MESSAGE_FILE` | overwrite | verify |

This matches `wf_Pay_Calendar`: reset, set, verify, build message, then email.
The mapping parameters `$$PP_NUM` and `$$PP_END_YEAR` originated from workflow
variables `$$WF_PP_NUM` and `$$WF_PP_END_YEAR`.

## COMPTIME

### Deterministic input parsing

`U0287D01` is parsed as Windows-1252, comma-delimited, double-quoted data with
the following fixed schema:

| Field | Spark type |
| --- | --- |
| `SSN` | string |
| `NAME` | string |
| `CURRENT_ACCT` | string |
| `CURRENT_ORG` | string |
| `FLSA_STATUS` | string |
| `COMP_TIME_CUR_BAL` | decimal(8,2) |
| `COMP_TIME_YEAR_EARNED` | decimal(4,0) |
| `PP_END_DATE` | string |
| `DAILY_DATE_EARNED` | string |
| `COMP_TIME_RATE` | decimal(6,2) |
| `COMP_TIME_HOURS` | decimal(8,2) |
| `COMP_TIME_UNDEF` | decimal(6,0) |

Parsing is permissive because the legacy file contains nondetail rows that do
not satisfy the numeric source ports. Detail rows are exactly rows whose
trimmed `SSN` contains only digits, preserving the Informatica
`IS_NUMBER(SSN)` routing intent.

### Current period and daily rows

The default period is the sole `PAY_PERIOD` row with `CURR_PP_FLAG = 'Y'`.
Explicit `(PP_NUM, PP_END_YEAR)` or processing-date selection is also
supported, with the same exactly-one validation as Pay Calendar.

`COMP_TIME_DAILY_TBL` receives:

`PP_END_YEAR`, `PP_NUM`, `PP_YEAR_NUM`, `SSN`, `NAME`, `CURRENT_ACCT`,
`CURRENT_ORG`, `FLSA_STATUS`, `COMP_TIME_CUR_BAL`,
`COMP_TIME_YEAR_EARNED`, `PP_END_DATE`, `DAILY_DATE_EARNED`,
`COMP_TIME_RATE`, `COMP_TIME_HOURS`, and `COMP_TIME_UNDEF`.

`PP_YEAR_NUM` is decimal `YYYYPP`. Dates are parsed only when valid
`yyyyMMdd`; invalid dates become null, matching the legacy `IIF(IS_DATE(...),
TO_DATE(...))` expressions.

### Counters and messages

The detail counter is `COUNT(SSN)` with description
`Number of detail records from the COMP TIME file.` and process name
`m_COMPTIME_Build_Message_Counters`. The message is
`Number of Detail Records from Comp Time file<TAB>= N`; the subject is
`<environment>Comp Time File loaded successfully for Pay Period:  YYYY-PP`.

The XML target defines `PP_END_YEAR`, `PP_NUM`, and `CYCLE_ID` on
`COUNTER_TBL`, and the mapping carries the current period into
`exp_Counters`, but no connectors populate those three target ports. The
migration therefore writes them as null instead of inventing a rule.

### Write order and workflow dependencies

| Plan | Target | Operation | Dependency |
| --- | --- | --- | --- |
| `write_current_pay_period` | `COMP_TIME_DATE_FILE` | overwrite | none |
| `load_comp_time_daily` | `COMP_TIME_DAILY_TBL` | append | current period |
| `append_comptime_counter` | `COUNTER_TBL` | append | daily load |
| `write_comptime_notification` | `COMPTIME_MESSAGE_FILE` | overwrite | counter |

This matches `wf_COMPTIME`: resolve current period, load daily rows, build
counters/messages, then email. After a successful daily load, the legacy
session moves the input file to
`data/archive/COMPTIME/u0827d01_P<YYYYPP>.txt`; that external file move remains
an orchestration dependency rather than a DataFrame write.
