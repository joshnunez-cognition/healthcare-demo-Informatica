# healthcare-etl

PySpark runtime foundation for the **EHRP2BIIS** data exchanges, migrated from
the legacy Informatica PowerCenter 9.6.1 mappings and KornShell orchestration.

This repository is being migrated in parallel. This package provides the shared,
domain-agnostic runtime (configuration, IO, SparkSession/job runner) that the
individual domain pipelines compose. Domain pipelines (e.g. Pseudossn, CPM, LES,
Pay Calendar) live under `src/healthcare_etl/pipelines/` and are owned by
separate workstreams. The original Informatica XML exports and KornShell/SQL
scripts remain in the repository root as reference artifacts during cutover; see
[`docs/migration.md`](docs/migration.md).

## Requirements

- Python **3.11**
- Java 8/11/17 (required by PySpark 3.5.x)
- An Oracle JDBC driver (e.g. `ojdbc8.jar`/`ojdbc11.jar`) on the Spark classpath
  for jobs that talk to Oracle (not required for the unit tests)

## Setup

```bash
python3.11 -m venv .venv
source .venv/bin/activate
pip install --upgrade pip
pip install -e ".[dev,sftp]"
```

## Test & lint

```bash
# Lint (and auto-fix)
ruff check .
ruff check --fix .
ruff format .

# Unit tests (no Oracle / Informatica / SFTP / production files needed)
pytest
```

The test suite spins up a local `SparkSession` via the `spark` fixture in
`tests/conftest.py`. Tests that need Spark are marked `@pytest.mark.spark`; run
only those (or skip them) with `pytest -m spark` / `pytest -m "not spark"`.

## Architecture

```
src/healthcare_etl/
  config.py      # typed dataclasses; env-driven; credentials never hard-coded
  io.py          # side-effecting IO: JDBC + delimited/fixed-width read/write
  runtime.py     # build_spark_session() + run_job() with clear error propagation
  pipelines/     # one module per legacy exchange (owned by other workstreams)
tests/
  conftest.py    # session-scoped local[1] Spark fixture
  test_config.py # pure config tests
  test_io.py     # IO helpers against temp files + JDBC arg validation
```

Design principles:

- **Configuration is typed and env-driven.** `AppConfig`, `JdbcConfig`, and
  `SparkConfig` are frozen dataclasses loaded from environment variables. The
  JDBC password is excluded from `repr()` and never written to disk, replacing
  the legacy `$HOME/.use` / `$HOME/.pw` credential files.
- **IO is isolated from business logic.** All reads/writes live in `io.py`.
  Domain modules keep transformations pure (DataFrame in → DataFrame out) and
  push side effects to these helpers, which makes them unit-testable without a
  database.
- **The job runner propagates failures clearly.** `run_job()` logs start/finish
  and re-raises any failure wrapped in `JobError` (preserving `__cause__`),
  replacing the legacy "grep the log for ERROR and email" pattern.

## Configuration (environment variables)

| Variable | Required | Description |
| --- | --- | --- |
| `HEALTHCARE_ETL_JDBC_URL` | yes | Oracle JDBC URL, e.g. `jdbc:oracle:thin:@//host:1521/BIIS` |
| `HEALTHCARE_ETL_JDBC_USER` | yes | Database user |
| `HEALTHCARE_ETL_JDBC_PASSWORD` | yes | Database password (supply via secrets manager) |
| `HEALTHCARE_ETL_JDBC_DRIVER` | no | JDBC driver class (default `oracle.jdbc.OracleDriver`) |
| `HEALTHCARE_ETL_JDBC_FETCHSIZE` | no | JDBC fetch size (default `10000`) |
| `HEALTHCARE_ETL_SPARK_APP_NAME` | no | Spark application name (default `healthcare_etl`) |
| `HEALTHCARE_ETL_SPARK_MASTER` | no | Spark master (unset → cluster-provided) |
| `HEALTHCARE_ETL_INPUT_DIR` | yes | Base input directory for file extracts |
| `HEALTHCARE_ETL_OUTPUT_DIR` | yes | Base output directory for generated files |

No credentials are stored in this repository or baked into config objects.

## Running a domain module

Domain modules expose a `run(spark, config)` entry point that composes the
shared helpers. A module owned by another workstream looks roughly like:

```python
# src/healthcare_etl/pipelines/pseudossn.py  (owned by another workstream)
from pyspark.sql import DataFrame, SparkSession

from healthcare_etl.config import AppConfig
from healthcare_etl.io import FixedWidthField, read_fixed_width, write_jdbc


def transform(df: DataFrame) -> DataFrame:
    # pure business logic here (no IO)
    ...


def run(spark: SparkSession, config: AppConfig) -> None:
    fields = [FixedWidthField("ssn", 0, 9), FixedWidthField("name", 9, 30)]
    src = read_fixed_width(spark, f"{config.input_dir}/pseudossn.dat", fields)
    write_jdbc(transform(src), config.jdbc, table="NKNIGHT.PSEUDOSSN_TBL")
```

Driving it from the shared runtime:

```python
from healthcare_etl.config import load_app_config
from healthcare_etl.runtime import build_spark_session, run_job
from healthcare_etl.pipelines import pseudossn  # provided by another workstream

config = load_app_config()                      # reads env, validates
spark = build_spark_session(config.spark)
try:
    run_job(lambda s: pseudossn.run(s, config), spark=spark, job_name="pseudossn")
finally:
    spark.stop()
```

## License

See [LICENSE](LICENSE).
