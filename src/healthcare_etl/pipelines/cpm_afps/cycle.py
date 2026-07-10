"""Cycle-table update.

Covers ``m_CPM_AFPS_0050_Update_CPM_CYCLE_TBL``.

The mapping reads the ``AFPS`` row of ``CPM_CYCLE_TBL`` (``Source Filter =
CPM_CYCLE_TBL.PROCESS_NAME = 'AFPS'``), looks up the requested pay period in
``PAY_PERIOD`` for its ``PP_END_DTE``, and decides the cycle number
(``exp_Increment_Cycle_ID``):

    v_NEW_PP_FLAG = PP_END_DTE ^= lkp_PP_END_DTE
    v_CYCLE_ID    = IIF(v_NEW_PP_FLAG, 0, CYCLE_ID + 1)

i.e. the cycle counter resets to ``0`` on a brand-new pay period and otherwise
increments.  The result is applied to ``CPM_CYCLE_TBL`` with a ``DD_UPDATE``
strategy, carrying the looked-up pay period's year / number / end date.
"""

from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql import DataFrame, Row
from pyspark.sql import functions as F

PROCESS_NAME = "AFPS"


@dataclass(frozen=True)
class CycleUpdate:
    """The ``DD_UPDATE`` payload applied to ``CPM_CYCLE_TBL``."""

    process_name: str
    pp_end_year: int
    pp_num: int
    pp_end_dte: object
    cycle_id: int


def compute_cycle_update(
    cpm_cycle_tbl: DataFrame,
    pay_period: DataFrame,
    pp_end_year: int,
    pp_num: int,
) -> CycleUpdate:
    """Return the new AFPS cycle row (does not perform the write itself)."""
    current = (
        cpm_cycle_tbl.filter(F.col("PROCESS_NAME") == F.lit(PROCESS_NAME))
        .select("PROCESS_NAME", "PP_END_DTE", "CYCLE_ID")
        .head(1)
    )
    if not current:
        raise ValueError("No AFPS row found in CPM_CYCLE_TBL")
    cur: Row = current[0]

    lookup = (
        pay_period.filter(
            (F.col("PP_END_YEAR") == F.lit(pp_end_year))
            & (F.col("PP_NUM") == F.lit(pp_num))
        )
        .select("PP_END_YEAR", "PP_NUM", "PP_END_DTE")
        .head(1)
    )
    if not lookup:
        raise ValueError(
            f"Pay period {pp_end_year}-{pp_num:02d} not found in PAY_PERIOD"
        )
    lkp: Row = lookup[0]

    new_pp = cur["PP_END_DTE"] != lkp["PP_END_DTE"]
    new_cycle = 0 if new_pp else int(cur["CYCLE_ID"]) + 1

    return CycleUpdate(
        process_name=PROCESS_NAME,
        pp_end_year=int(lkp["PP_END_YEAR"]),
        pp_num=int(lkp["PP_NUM"]),
        pp_end_dte=lkp["PP_END_DTE"],
        cycle_id=new_cycle,
    )


def apply_cycle_update(cpm_cycle_tbl: DataFrame, update: CycleUpdate) -> DataFrame:
    """Return ``CPM_CYCLE_TBL`` with the AFPS row replaced by ``update``.

    Emulates the ``DD_UPDATE`` target write against an in-memory table so the
    result is inspectable in tests / dry runs.
    """
    others = cpm_cycle_tbl.filter(F.col("PROCESS_NAME") != F.lit(update.process_name))
    updated_row = cpm_cycle_tbl.sparkSession.createDataFrame(
        [
            Row(
                PROCESS_NAME=update.process_name,
                PP_END_YEAR=update.pp_end_year,
                PP_NUM=update.pp_num,
                PP_END_DTE=update.pp_end_dte,
                CYCLE_ID=update.cycle_id,
            )
        ]
    )
    select_cols = [c for c in cpm_cycle_tbl.columns]
    return others.select(*select_cols).unionByName(
        updated_row.select(*select_cols), allowMissingColumns=True
    )
