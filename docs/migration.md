# EHRP2BIIS Migration: Informatica/KornShell → PySpark

This document inventories the legacy assets in this repository, describes the
target PySpark layout used across the parallel migration, and records the
behavioral-parity, Oracle/JDBC, and cutover/rollback strategies.

## 1. Scope of this workstream

This workstream owns only the **shared runtime foundation** (packaging, typed
configuration, IO helpers, SparkSession/job runner, the local Spark test
fixture, and top-level docs). Individual domain pipelines are migrated by
separate parallel workstreams under `src/healthcare_etl/pipelines/` and are not
implemented here. The legacy files are **not modified**; they remain as the
source of truth and reference during cutover.

## 2. Legacy asset inventory

### 2.1 KornShell orchestration wrappers

| File | Role | Notes |
| --- | --- | --- |
| `ehrp2biis_preload` | Runs SQL*Plus against `@ $homedir/step01` to stage EHRP→BIIS data | Sources `SETENV`; reads creds from `$HOME/.use1`/`$HOME/.pw1`; greps log for `ERROR`, emails on failure via `mailx` |
| `actstage_load` | Runs SQL*Plus against `@ $homedir/action_stage_load` (Action Staging records) | Same env/cred/log/mail pattern; success detected via `grep -c "SUCCESS!!!"` |

Both wrappers set `INFA_HOME=/informatica/PowerCenter9.6.1` and extend
`PATH`/`LD_LIBRARY_PATH` to invoke Informatica server binaries, purge a
`xyztemp` scratch file, and set `umask 022`.

### 2.2 Oracle SQL / PL/SQL

| File | Role |
| --- | --- |
| `ehrp2biis_afterload.sql` | Post-load steps: null out `retnd1_step_cd` for primary events loaded today with `event_id < 9000000000` ("900-series" boundary); recompile/execute `update_sequence_number_tbl_p`; run `HISTDBA.UPDT_ERP2BIIS_CRE8_REMARKS01_P` and related remark/formatting procedures; spools timestamped logs. |

Referenced-but-not-in-repo SQL (invoked by the wrappers, live on the server):
`step01` (preload staging) and `action_stage_load`.

### 2.3 Informatica PowerCenter exports (`XML/`, ~117k lines total)

PowerMart XML exports (`powrmart.dtd`, repository version 187.96). Each defines
sources/targets/mappings for one exchange:

| Export | Exchange |
| --- | --- |
| `XML/Pseudossn`, `Pseudossn` (root) | Pseudo-SSN masking (synthetic identifiers) |
| `XML/CPM`, `CPM_AFPS`, `CPM_CDC`, `CPM_NIH`, `CPM_OIG` | CPM feeds to AFPS/CDC/NIH/OIG |
| `XML/LES` | Leave & Earnings Statement exchange |
| `XML/FDA_Leave` | FDA leave data |
| `XML/COMPTIME` | Comp-time exchange |
| `XML/Pay_Calendar` | Pay-calendar / active financial window flags |
| `XML/EHRP2BIIS_UPDATE` | EHRP→BIIS update mapping |

These exports carry the authoritative fixed-width/delimited field layouts
(`PHYSICALOFFSET`, `PHYSICALLENGTH`, datatypes) that domain workstreams port
into `FixedWidthField` definitions and Spark schemas.

### 2.4 File transfer scripts (`Transfer Scripts/`)

KornShell SFTP wrappers that push generated `/data/BIISINT/data/int/out/...`
files to downstream servers and email status: `afps_transfer`, `cdc_transfer`,
`fda_transfer`, `nih_cpm_transfer`, `nih_les_transfer`, `nih_transfer_les`,
`oig_transfer`.

### 2.5 Maintenance scripts (`Maintenance Scripts/`)

| File | Role |
| --- | --- |
| `archive_files` | Move files to a destination, renaming with `_P<pay_period>` suffix |
| `remove_file` | Delete a named file from an input directory |

### 2.6 Other

`README.md` (one-line legacy description, rewritten by this workstream) and
`LICENSE`.

## 3. Target PySpark layout (parallel domains)

```
src/healthcare_etl/
  config.py            # AppConfig / JdbcConfig / SparkConfig (env-driven)
  io.py                # read_jdbc/write_jdbc, read/write_delimited, read_fixed_width
  runtime.py           # build_spark_session(), run_job(), JobError
  pipelines/
    __init__.py        # namespace only (this workstream)
    pseudossn.py       # }
    cpm.py             # }  one module per legacy exchange,
    les.py             # }  owned by SEPARATE workstreams
    pay_calendar.py    # }
    ...                # }
tests/
  conftest.py          # shared local Spark fixture (this workstream)
  test_config.py       # }
  test_io.py           # }  foundation tests (this workstream)
  test_<domain>.py     #    domain tests (other workstreams)
```

Each domain module exposes `run(spark, config)` and keeps pure `transform(...)`
functions separate from IO, composing the shared helpers. Because domains only
depend on the stable `healthcare_etl.{config,io,runtime}` interfaces, the
workstreams can proceed independently and merge without touching each other's
directories.

## 4. Behavioral-parity strategy

- **Field-level parity.** Port fixed-width/delimited layouts directly from the
  Informatica `PHYSICALOFFSET`/`PHYSICALLENGTH` attributes into `FixedWidthField`
  lists / explicit Spark schemas. Read raw columns as strings first (as the
  legacy flat-file sources did) and apply typing in the pure transform layer.
- **Preserve business boundaries.** Keep domain rules such as the 900-series
  `event_id < 9000000000` boundary, WIP-status handling, "ALL"-table historical
  promotion, staging cleanup (nulling invalid codes), and the pay-calendar
  active-window flag. These live in `transform(...)` functions and are covered
  by unit tests with representative synthetic rows.
- **Golden-dataset comparison.** For each exchange, capture anonymized/synthetic
  input extracts and the corresponding legacy Informatica output, then assert
  the PySpark job produces byte-/row-equivalent output (allowing for documented
  ordering and formatting normalization).
- **SQL parity.** Re-express `ehrp2biis_afterload.sql` / `step01` /
  `action_stage_load` logic either as Spark transformations or as explicitly
  invoked Oracle statements, matching commit boundaries and sequence-number
  update semantics.
- **Deterministic runs.** `local[1]`, fixed shuffle partitions, and string-first
  reads keep test output reproducible.

## 5. Oracle / JDBC assumptions

- Connectivity is via the Oracle JDBC thin driver
  (`jdbc:oracle:thin:@//host:1521/SERVICE`), driver class
  `oracle.jdbc.OracleDriver`. The `ojdbc8`/`ojdbc11` jar must be on the Spark
  classpath (`--jars` / `spark.jars`); it is intentionally **not** a Python
  dependency and is not vendored here.
- Credentials come from environment variables
  (`HEALTHCARE_ETL_JDBC_USER` / `HEALTHCARE_ETL_JDBC_PASSWORD`), replacing the
  legacy `$HOME/.use*` / `$HOME/.pw*` files. `JdbcConfig` excludes the password
  from `repr()` and never persists it.
- Schema/object references from the legacy SQL (`nknight.*`, `HISTDBA.*`,
  `NKNIGHT.SEQUENCE_NUM_TBL`, stored procedures) are preserved as
  fully-qualified names; the migration does not rename database objects.
- A configurable `fetchsize` (default `10000`) is applied to JDBC reads; large
  reads should additionally use partitioned reads
  (`partitionColumn`/`lowerBound`/`upperBound`/`numPartitions`) per domain.
- Unit tests never contact Oracle; JDBC helpers are covered by argument-
  validation tests only.

## 6. Cutover & rollback

**Cutover (per exchange, incremental):**

1. Migrate one exchange; validate against golden datasets (section 4) in a
   non-production Spark environment with a read-only Oracle account.
2. Run legacy and PySpark jobs **in parallel** for one or more pay periods,
   writing PySpark output to a shadow directory/table and diffing against the
   Informatica output. No downstream SFTP transfers from the new path yet.
3. Once diffs are clean for the agreed window, flip the scheduler/cron entry for
   that exchange to the PySpark job and point the existing transfer scripts (or
   their migrated equivalents) at the new output path. Other exchanges continue
   on the legacy path until individually cut over.

**Rollback:**

- Cutover is per-exchange, so rollback is scoped to a single exchange: re-enable
  the legacy KornShell/Informatica scheduler entry and revert the transfer path.
  The legacy assets remain untouched in this repository specifically to keep
  rollback a configuration change rather than a code restoration.
- Because the PySpark job writes to a shadow location during parallel-run and
  reads Oracle read-only until cutover, aborting mid-migration has no effect on
  production data.
- Keep the parallel-run diff reports and job logs (via `run_job` structured
  logging) as the audit trail for each cutover/rollback decision.
