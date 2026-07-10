"""Local pytest fixtures for the CPM_AFPS pipeline tests.

Common packaging / fixtures are owned by another workstream; this conftest only
provides what the ``tests/cpm_afps`` suite needs: a session-scoped local Spark
session and small synthetic-row builders.  The repository ``src`` directory is
added to ``sys.path`` so ``healthcare_etl.pipelines.cpm_afps`` resolves as an
implicit namespace package without touching shared package files.
"""

from __future__ import annotations

import sys
from datetime import datetime
from pathlib import Path

import pytest

_SRC = Path(__file__).resolve().parents[2] / "src"
if str(_SRC) not in sys.path:
    sys.path.insert(0, str(_SRC))

from pyspark.sql import SparkSession  # noqa: E402


@pytest.fixture(scope="session")
def spark():
    session = (
        SparkSession.builder.master("local[1]")
        .appName("cpm_afps-tests")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()


def _row(**overrides):
    return overrides


@pytest.fixture
def feeder_row_factory():
    """Factory for a HI_AFPS_FEEDER_TBL row with sensible zero-money defaults."""

    def make(**overrides):
        base = {
            "FFISCAL_YEAR": "9",
            "FAGY": "1",
            "FACCT_PT": "02",
            "FSERIAL": "0003",
            "FSOC_SEC_NO": "123456789",
            "FTIME_KEEPER_NO": "00042",
            "FEARNED_INCOME_PAY": 0.0,
            "FNET_PAY": 0.0,
        }
        base.update(overrides)
        return base

    return make


@pytest.fixture
def run_datetime():
    return datetime(2019, 6, 27, 19, 5, 56)
