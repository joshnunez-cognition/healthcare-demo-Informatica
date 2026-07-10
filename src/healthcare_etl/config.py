"""Typed configuration for the healthcare_etl runtime.

Configuration is loaded from environment variables so that secrets (database
passwords in particular) never live in source control or in serialized config
objects. The legacy KornShell orchestration read credentials from files such as
``$HOME/.use`` / ``$HOME/.pw``; the migrated runtime instead relies on the
process environment (populated by a secrets manager, container runtime, or the
scheduler), keeping this module free of any hard-coded credentials.
"""

from __future__ import annotations

import os
from collections.abc import Mapping
from dataclasses import dataclass, field

# Environment variable names. Centralized so tests and docs can reference them.
ENV_JDBC_URL = "HEALTHCARE_ETL_JDBC_URL"
ENV_JDBC_USER = "HEALTHCARE_ETL_JDBC_USER"
ENV_JDBC_PASSWORD = "HEALTHCARE_ETL_JDBC_PASSWORD"  # noqa: S105 - name, not a secret
ENV_JDBC_DRIVER = "HEALTHCARE_ETL_JDBC_DRIVER"
ENV_JDBC_FETCHSIZE = "HEALTHCARE_ETL_JDBC_FETCHSIZE"

ENV_SPARK_APP_NAME = "HEALTHCARE_ETL_SPARK_APP_NAME"
ENV_SPARK_MASTER = "HEALTHCARE_ETL_SPARK_MASTER"

ENV_INPUT_DIR = "HEALTHCARE_ETL_INPUT_DIR"
ENV_OUTPUT_DIR = "HEALTHCARE_ETL_OUTPUT_DIR"

DEFAULT_ORACLE_DRIVER = "oracle.jdbc.OracleDriver"
DEFAULT_APP_NAME = "healthcare_etl"
DEFAULT_FETCHSIZE = 10_000


class ConfigError(ValueError):
    """Raised when required configuration is missing or invalid."""


def _require(env: Mapping[str, str], key: str) -> str:
    value = env.get(key)
    if value is None or value.strip() == "":
        raise ConfigError(f"Required environment variable {key!r} is not set")
    return value


@dataclass(frozen=True)
class JdbcConfig:
    """Connection details for an Oracle-backed JDBC source/target.

    ``password`` is stored but deliberately excluded from ``repr`` so it is not
    accidentally logged. Prefer :meth:`connection_properties` when handing
    options to Spark's JDBC reader/writer.
    """

    url: str
    user: str
    password: str = field(repr=False)
    driver: str = DEFAULT_ORACLE_DRIVER
    fetchsize: int = DEFAULT_FETCHSIZE

    def connection_properties(self) -> dict[str, str]:
        """Return properties for ``DataFrameReader.jdbc`` / ``DataFrameWriter.jdbc``."""
        return {
            "user": self.user,
            "password": self.password,
            "driver": self.driver,
            "fetchsize": str(self.fetchsize),
        }

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> JdbcConfig:
        env = os.environ if env is None else env
        fetchsize_raw = env.get(ENV_JDBC_FETCHSIZE)
        try:
            fetchsize = int(fetchsize_raw) if fetchsize_raw else DEFAULT_FETCHSIZE
        except ValueError as exc:
            raise ConfigError(
                f"{ENV_JDBC_FETCHSIZE} must be an integer, got {fetchsize_raw!r}"
            ) from exc
        return cls(
            url=_require(env, ENV_JDBC_URL),
            user=_require(env, ENV_JDBC_USER),
            password=_require(env, ENV_JDBC_PASSWORD),
            driver=env.get(ENV_JDBC_DRIVER) or DEFAULT_ORACLE_DRIVER,
            fetchsize=fetchsize,
        )


@dataclass(frozen=True)
class SparkConfig:
    """Spark session configuration."""

    app_name: str = DEFAULT_APP_NAME
    master: str | None = None
    extra_options: Mapping[str, str] = field(default_factory=dict)

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> SparkConfig:
        env = os.environ if env is None else env
        return cls(
            app_name=env.get(ENV_SPARK_APP_NAME) or DEFAULT_APP_NAME,
            master=env.get(ENV_SPARK_MASTER) or None,
        )


@dataclass(frozen=True)
class AppConfig:
    """Top-level application configuration for a domain job run."""

    spark: SparkConfig
    jdbc: JdbcConfig
    input_dir: str
    output_dir: str

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> AppConfig:
        env = os.environ if env is None else env
        return cls(
            spark=SparkConfig.from_env(env),
            jdbc=JdbcConfig.from_env(env),
            input_dir=_require(env, ENV_INPUT_DIR),
            output_dir=_require(env, ENV_OUTPUT_DIR),
        )


def load_app_config(env: Mapping[str, str] | None = None) -> AppConfig:
    """Load and validate the full :class:`AppConfig` from the environment."""
    return AppConfig.from_env(env)
