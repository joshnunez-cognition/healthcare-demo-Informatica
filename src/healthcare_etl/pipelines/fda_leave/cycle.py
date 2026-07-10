"""``m_0050_PM_FDA_Update_CPM_CYCLE_TBL_FDA`` -- cycle-id maintenance.

The mapping reads ``CPM_CYCLE_TBL`` (``PROCESS_NAME = 'FDA'``), looks up the
resolved pay period's ``PP_END_DTE`` in ``PAY_PERIOD`` and recomputes the
cycle id::

    v_NEW_PP_FLAG = (PP_END_DTE != lkp_PP_END_DTE)
    v_CYCLE_ID    = IIF(v_NEW_PP_FLAG, 0, CYCLE_ID + 1)

The resulting row is written back with an ``UPDATE`` strategy (``DD_UPDATE``).
``v_CYCLE_ID`` is also pushed into ``$$MAP_CYCLE_ID`` for downstream mappings.
"""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def compute_cycle_update(cycle_df: DataFrame, lookup_pp_end_dte: DataFrame) -> DataFrame:
    """Return the updated CPM_CYCLE_TBL row(s) with the recomputed ``CYCLE_ID``.

    Parameters
    ----------
    cycle_df:
        Current ``CPM_CYCLE_TBL`` rows for ``PROCESS_NAME='FDA'`` with columns
        ``PROCESS_NAME, PP_END_YEAR, PP_NUM, PP_END_DTE, CYCLE_ID``.
    lookup_pp_end_dte:
        ``PAY_PERIOD`` lookup result for the resolved period, columns
        ``PP_END_YEAR, PP_NUM, LKP_PP_END_DTE``.
    """
    joined = cycle_df.alias("c").join(
        lookup_pp_end_dte.alias("p"),
        on=["PP_END_YEAR", "PP_NUM"],
        how="left",
    )
    new_pp_flag = F.col("c.PP_END_DTE") != F.col("p.LKP_PP_END_DTE")
    return joined.select(
        F.col("PROCESS_NAME"),
        F.col("PP_END_YEAR"),
        F.col("PP_NUM"),
        F.col("p.LKP_PP_END_DTE").alias("PP_END_DTE"),
        F.when(new_pp_flag, F.lit(0))
        .otherwise(F.col("c.CYCLE_ID") + 1)
        .alias("CYCLE_ID"),
        new_pp_flag.alias("NEW_PP_FLAG"),
        F.date_format(F.col("p.LKP_PP_END_DTE"), "yyMMdd").alias("PP_END_DTE_YYMMDD"),
    )


def next_cycle_id(current_cycle_id: int, pp_end_dte: str, lookup_pp_end_dte: str) -> int:
    """Scalar mirror of the cycle-id rule (handy for ``$$MAP_CYCLE_ID``/tests)."""
    return 0 if pp_end_dte != lookup_pp_end_dte else current_cycle_id + 1
