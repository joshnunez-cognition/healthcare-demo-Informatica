"""Tests for healthcare_etl.config.

These are pure unit tests: no Spark, Oracle, or filesystem dependency.
"""

from __future__ import annotations

import pytest

from healthcare_etl.config import (
    DEFAULT_FETCHSIZE,
    DEFAULT_ORACLE_DRIVER,
    ENV_INPUT_DIR,
    ENV_JDBC_FETCHSIZE,
    ENV_JDBC_PASSWORD,
    ENV_JDBC_URL,
    ENV_JDBC_USER,
    ENV_OUTPUT_DIR,
    AppConfig,
    ConfigError,
    JdbcConfig,
    SparkConfig,
    load_app_config,
)


def _full_env() -> dict[str, str]:
    return {
        ENV_JDBC_URL: "jdbc:oracle:thin:@//db.example.gov:1521/BIIS",
        ENV_JDBC_USER: "svc_biisint",
        ENV_JDBC_PASSWORD: "s3cret",
        ENV_INPUT_DIR: "/data/in",
        ENV_OUTPUT_DIR: "/data/out",
    }


def test_jdbc_config_from_env_defaults() -> None:
    cfg = JdbcConfig.from_env(_full_env())
    assert cfg.url.endswith("/BIIS")
    assert cfg.user == "svc_biisint"
    assert cfg.driver == DEFAULT_ORACLE_DRIVER
    assert cfg.fetchsize == DEFAULT_FETCHSIZE


def test_jdbc_config_missing_required_raises() -> None:
    env = _full_env()
    del env[ENV_JDBC_PASSWORD]
    with pytest.raises(ConfigError, match=ENV_JDBC_PASSWORD):
        JdbcConfig.from_env(env)


def test_jdbc_config_blank_value_is_treated_as_missing() -> None:
    env = _full_env()
    env[ENV_JDBC_USER] = "   "
    with pytest.raises(ConfigError, match=ENV_JDBC_USER):
        JdbcConfig.from_env(env)


def test_jdbc_config_invalid_fetchsize_raises() -> None:
    env = _full_env()
    env[ENV_JDBC_FETCHSIZE] = "not-an-int"
    with pytest.raises(ConfigError, match=ENV_JDBC_FETCHSIZE):
        JdbcConfig.from_env(env)


def test_jdbc_password_not_in_repr_but_in_properties() -> None:
    cfg = JdbcConfig.from_env(_full_env())
    assert "s3cret" not in repr(cfg)
    props = cfg.connection_properties()
    assert props["password"] == "s3cret"
    assert props["driver"] == DEFAULT_ORACLE_DRIVER
    assert props["fetchsize"] == str(DEFAULT_FETCHSIZE)


def test_spark_config_defaults_and_overrides() -> None:
    assert SparkConfig.from_env({}).app_name == "healthcare_etl"
    assert SparkConfig.from_env({}).master is None
    cfg = SparkConfig.from_env(
        {"HEALTHCARE_ETL_SPARK_APP_NAME": "cpm", "HEALTHCARE_ETL_SPARK_MASTER": "local[2]"}
    )
    assert cfg.app_name == "cpm"
    assert cfg.master == "local[2]"


def test_load_app_config_full() -> None:
    cfg = load_app_config(_full_env())
    assert isinstance(cfg, AppConfig)
    assert cfg.input_dir == "/data/in"
    assert cfg.output_dir == "/data/out"
    assert cfg.jdbc.user == "svc_biisint"
    assert cfg.spark.app_name == "healthcare_etl"


def test_load_app_config_missing_dir_raises() -> None:
    env = _full_env()
    del env[ENV_OUTPUT_DIR]
    with pytest.raises(ConfigError, match=ENV_OUTPUT_DIR):
        load_app_config(env)
