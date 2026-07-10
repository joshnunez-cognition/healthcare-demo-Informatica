"""Per-record gross expenditure / crossfoot computation.

Covers ``m_CPM_AFPS_0300_Gross_Exp_Report`` (``exp_Compute_Main`` ->
``HI_GROSS_EXP_TBL``).

For every feeder record the mapping crossfoots the paycheck:

    CHECK_TOT_ADD      = FBASE_PAY_AMOUNT + FANNUITY_GROSS + ...       (earnings)
    CHECK_TOT_SUBTRACT = FANNUITY_GROSS + FMILITARY_COLA + ...        (deductions)
    TEST_NET           = CHECK_TOT_ADD - CHECK_TOT_SUBTRACT
    TEST_NET_TOT       = FEARNED_INCOME_PAY + TEST_NET
    DIFF               = FNET_PAY - TEST_NET_TOT

``DIFF <> 0`` is what downstream ``m_CPM_AFPS_0400_Crossfoot_Errors`` treats as a
crossfoot discrepancy.  Identity columns are also emitted:

    CAN     = FFISCAL_YEAR || FAGY || FACCT_PT || FSERIAL
    EMPL_ID = LPAD(TO_CHAR(FSOC_SEC_NO), 9, '0')
"""

from __future__ import annotations

from collections.abc import Sequence

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from . import expressions as X
from .schemas import GROSS_EXP_ADD_COLUMNS, GROSS_EXP_SUBTRACT_COLUMNS


def compute_gross_expenditure(
    feeder: DataFrame,
    pp_end_year: int,
    pp_num: int,
    add_columns: Sequence[str] = GROSS_EXP_ADD_COLUMNS,
    subtract_columns: Sequence[str] = GROSS_EXP_SUBTRACT_COLUMNS,
) -> DataFrame:
    """Return one ``HI_GROSS_EXP_TBL`` row per input feeder record."""
    present_add = [c for c in add_columns if c in feeder.columns]
    present_sub = [c for c in subtract_columns if c in feeder.columns]

    can = F.concat(
        F.col("FFISCAL_YEAR"), F.col("FAGY"), F.col("FACCT_PT"), F.col("FSERIAL")
    )

    check_add = X.sum_columns(present_add)
    check_sub = X.sum_columns(present_sub)
    test_net = check_add - check_sub
    earned = F.coalesce(F.col("FEARNED_INCOME_PAY"), F.lit(0.0)).cast("double")
    test_net_tot = earned + test_net
    net_pay = F.coalesce(F.col("FNET_PAY"), F.lit(0.0)).cast("double")

    return feeder.select(
        F.lit(pp_end_year).alias("PP_END_YEAR"),
        F.lit(pp_num).alias("PP_NUM"),
        X.lpad_num(F.col("FSOC_SEC_NO"), 9).alias("EMPL_ID"),
        can.alias("CAN"),
        F.col("FTIME_KEEPER_NO").cast("string").alias("TK_NO"),
        F.round(check_add, 2).alias("CHECK_TOT_ADD"),
        F.round(check_sub, 2).alias("CHECK_TOT_SUBTRACT"),
        F.round(test_net, 2).alias("TEST_NET"),
        F.round(earned, 2).alias("FEARNED_INCOME_PAY"),
        F.round(test_net_tot, 2).alias("TEST_NET_TOT"),
        F.round(net_pay, 2).alias("FNET_PAY"),
        F.round(net_pay - test_net_tot, 2).alias("DIFF"),
    )
