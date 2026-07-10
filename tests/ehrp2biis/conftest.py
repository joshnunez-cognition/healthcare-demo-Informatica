"""Pytest fixtures local to the ehrp2biis pipeline tests.

Provides a lightweight local Spark session and puts the repo ``src`` directory on
``sys.path`` so ``healthcare_etl`` imports resolve without an installed package.
This is intentionally self-contained (no Oracle, no network) so the suite runs
before the foundation workstream lands its shared Spark fixture. If a shared
``spark`` fixture is later provided at a higher-scoped conftest, this local one
takes precedence for these tests, which is fine.
"""

from __future__ import annotations

import os
import sys
from pathlib import Path

import pytest

_REPO_ROOT = Path(__file__).resolve().parents[2]
_SRC = _REPO_ROOT / "src"
if str(_SRC) not in sys.path:
    sys.path.insert(0, str(_SRC))


@pytest.fixture(scope="session")
def spark():
    """Session-scoped local Spark session for synthetic-DataFrame tests."""
    from pyspark.sql import SparkSession

    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

    session = (
        SparkSession.builder.master("local[1]")
        .appName("ehrp2biis-tests")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()
