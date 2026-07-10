"""healthcare_etl: shared PySpark runtime foundation for the EHRP2BIIS exchanges.

This package provides the reusable, domain-agnostic building blocks that
individual pipeline modules (owned by other workstreams) compose:

* :mod:`healthcare_etl.config` - typed, environment-driven configuration that
  never embeds credentials.
* :mod:`healthcare_etl.io` - JDBC and delimited/fixed-width read/write helpers.
* :mod:`healthcare_etl.runtime` - SparkSession construction and a small job
  runner with explicit error propagation.

Domain pipelines live under :mod:`healthcare_etl.pipelines` and are owned by
separate workstreams.
"""

from healthcare_etl.config import (
    AppConfig,
    JdbcConfig,
    SparkConfig,
    load_app_config,
)
from healthcare_etl.io import (
    FixedWidthField,
    read_delimited,
    read_fixed_width,
    read_jdbc,
    write_delimited,
    write_jdbc,
)
from healthcare_etl.runtime import (
    JobError,
    build_spark_session,
    run_job,
)

__version__ = "0.1.0"

__all__ = [
    "AppConfig",
    "JdbcConfig",
    "SparkConfig",
    "load_app_config",
    "FixedWidthField",
    "read_fixed_width",
    "read_jdbc",
    "read_delimited",
    "write_delimited",
    "write_jdbc",
    "JobError",
    "build_spark_session",
    "run_job",
    "__version__",
]
