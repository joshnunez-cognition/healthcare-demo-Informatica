"""SparkSession construction and a small job runner.

The legacy KornShell wrappers (e.g. ``ehrp2biis_preload``, ``actstage_load``)
established an environment, invoked SQL*Plus, grepped the log for ``ERROR`` /
``SUCCESS!!!`` and emailed on failure. The migrated runtime keeps that
"run one unit of work, propagate failures clearly" shape but expresses it as an
ordinary Python callable with structured logging and exception propagation.
"""

from __future__ import annotations

import logging
from collections.abc import Callable
from typing import TypeVar

from pyspark.sql import SparkSession

from healthcare_etl.config import SparkConfig

logger = logging.getLogger("healthcare_etl.runtime")

T = TypeVar("T")


class JobError(RuntimeError):
    """Raised when a job callable fails.

    Wraps the original exception (available via ``__cause__``) so callers get a
    single, well-typed failure signal while retaining the full traceback.
    """


def build_spark_session(config: SparkConfig) -> SparkSession:
    """Construct (or fetch) a SparkSession from a :class:`SparkConfig`."""
    builder = SparkSession.builder.appName(config.app_name)
    if config.master:
        builder = builder.master(config.master)
    for key, value in config.extra_options.items():
        builder = builder.config(key, value)
    return builder.getOrCreate()


def run_job(
    job: Callable[[SparkSession], T],
    *,
    spark: SparkSession,
    job_name: str | None = None,
) -> T:
    """Run ``job`` against ``spark`` with logging and clear error propagation.

    Any exception raised by ``job`` is logged and re-raised wrapped in
    :class:`JobError`. The SparkSession lifecycle is intentionally *not* managed
    here so a caller can run several jobs against one session; use
    :func:`build_spark_session` to create it and ``spark.stop()`` when done.
    """
    name = job_name or getattr(job, "__name__", "job")
    logger.info("Starting job %s", name)
    try:
        result = job(spark)
    except Exception as exc:  # noqa: BLE001 - re-raised as JobError below
        logger.exception("Job %s failed", name)
        raise JobError(f"Job {name!r} failed: {exc}") from exc
    logger.info("Job %s completed successfully", name)
    return result
