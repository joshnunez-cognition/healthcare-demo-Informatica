"""Report-table loads (``LESL``/``LEST``/``LESM``/``LESD``/``LESS``/``LESU``/
``LESC``/``LESR``).

Each ``m_LESRPT_Load_LESx`` mapping reads a detail table for the current pay
period, assigns a surrogate key ``LESx_KEY = MAX(existing key) + running row``,
a per-master ``SEQ`` number (resets when ``LES_NUMBER`` changes), stamps
``LOAD_NBR`` and ``CREATE_DT``, and projects into the report layout.
"""
from __future__ import annotations

from typing import Mapping, Optional, Sequence

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from healthcare_etl.pipelines.les.keys import sequence_within, surrogate_key
from healthcare_etl.pipelines.les.write_plan import WritePlan, WritePlanSet


def build_report_load(
    source_df: DataFrame,
    target: str,
    key_col: str,
    master_col: str = "LES_NUMBER",
    order_cols: Optional[Sequence[str]] = None,
    max_existing_key: int = 0,
    projection: Optional[Mapping[str, str]] = None,
    load_nbr: int = 1,
    create_ts: Optional[Column] = None,
) -> WritePlanSet:
    """Assign report keys and project ``source_df`` into a report table.

    ``key_col``          - surrogate key column (``LESx_KEY``).
    ``master_col``       - master id used for the per-master ``SEQ`` reset.
    ``order_cols``       - deterministic ordering for key assignment (defaults to
                           ``master_col`` then all other columns).
    ``max_existing_key`` - seed = current ``MAX(key)`` in the report table.
    ``projection``       - optional ``{target_col: source_col}`` rename map applied
                           after keys are assigned.
    """
    if order_cols is None:
        rest = [c for c in source_df.columns if c != master_col]
        order_cols = [master_col, *rest]

    keyed = surrogate_key(source_df, key_col, order_cols, max_existing=max_existing_key)
    keyed = sequence_within(keyed, "SEQ", master_col, order_cols)

    create_ts = create_ts if create_ts is not None else F.current_timestamp()
    keyed = keyed.withColumn("LOAD_NBR", F.lit(load_nbr).cast("long")).withColumn(
        "CREATE_DT", create_ts
    )

    if projection:
        for tgt, src in projection.items():
            if src != tgt:
                keyed = keyed.withColumn(tgt, F.col(src))

    return WritePlanSet().add(WritePlan(target, keyed))


def max_key(report_df: Optional[DataFrame], key_col: str) -> int:
    """Return ``MAX(key_col)`` from an existing report frame (0 when empty)."""
    if report_df is None:
        return 0
    row = report_df.agg(F.max(F.col(key_col)).alias("m")).collect()[0]
    return int(row["m"]) if row["m"] is not None else 0


__all__ = ["build_report_load", "max_key"]
