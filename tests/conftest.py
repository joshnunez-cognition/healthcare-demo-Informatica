"""Shared pytest fixtures.

Provides a session-scoped local SparkSession so IO/transform tests can run
without any Oracle, Informatica, SFTP, or production file dependency.
"""

from __future__ import annotations

import os
import sys
from collections.abc import Iterator

import pytest
from pyspark.sql import SparkSession

# Ensure PySpark uses the same interpreter for the driver and workers.
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)


@pytest.fixture(scope="session")
def spark() -> Iterator[SparkSession]:
    """Session-scoped local[1] SparkSession for tests."""
    session = (
        SparkSession.builder.appName("healthcare_etl_tests")
        .master("local[1]")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.default.parallelism", "1")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    try:
        yield session
    finally:
        session.stop()
