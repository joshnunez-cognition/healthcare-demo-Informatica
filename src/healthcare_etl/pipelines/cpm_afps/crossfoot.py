"""Crossfoot discrepancy detection and error-record generation.

Covers ``m_CPM_AFPS_0400_Crossfoot_Errors``.

Records whose ``DIFF <> 0`` in ``HI_GROSS_EXP_TBL`` are joined to the PM3 pay
detail staging table (``CPM_PM3_STG_TBL``) to attribute the discrepancy to a
pay-detail code.  The join keeps the ``MIN(PYF_GEN_SEQ_ID)`` PM3 row whose
``PYF_ACTUAL_AMT`` matches the discrepancy at full or half value, either sign::

    PYF_ACTUAL_AMT IN (DIFF, -DIFF, DIFF/2, -DIFF/2)

For each discrepancy an ``ERROR_TBL`` row is produced (``exp_Format_Message``)::

    ERROR_MESSAGE = 'CROSSFOOT ERROR FOR SSN ' || EMPL_ID || ' CAN ' || CAN ||
                    ' TK ' || LPAD(TK_NO,5,'0') || ' AMOUNT IS ' || TO_CHAR(DIFF)
    ERROR_CODE    = PYF_PAY_DET_CD || '  ' || <pay-detail description>

The PM3 attribution uses a left outer join so records that crossfoot but have no
matching PM3 detail (the full-outer "records not in CPM3" check) still emit an
error, with a null pay-detail code -> ``** NOT FOUND **`` description.
"""

from __future__ import annotations

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from . import expressions as X
from .pay_detail_codes import NOT_FOUND, PAY_DETAIL_CODE_DESCRIPTIONS

CROSSFOOT_PROCESS_NAME = "m_CPM_AFPS_0400_Crossfoot_Errors"


def find_discrepancies(gross_exp: DataFrame) -> DataFrame:
    """``SQ_HI_GROSS_EXP_TBL`` filter: keep records where ``DIFF <> 0``."""
    return gross_exp.filter(F.col("DIFF") != F.lit(0))


def _pay_detail_description(code: Column) -> Column:
    return X.decode(code, PAY_DETAIL_CODE_DESCRIPTIONS, NOT_FOUND)


def attribute_pm3(discrepancies: DataFrame, pm3: DataFrame) -> DataFrame:
    """Attach the matching PM3 pay-detail code (``MIN(PYF_GEN_SEQ_ID)``) to each row."""
    pm3_type3 = pm3.filter(F.col("PYF_REC_NO_PDT3") == F.lit("3"))

    join_cond = (
        (pm3_type3["PP_END_YEAR"] == discrepancies["PP_END_YEAR"])
        & (pm3_type3["PP_NUM"] == discrepancies["PP_NUM"])
        & (pm3_type3["PYF_EYE_ID_PDT3"] == discrepancies["EMPL_ID"])
        & (
            pm3_type3["PYF_ACTUAL_AMT"].isin(
                discrepancies["DIFF"],
                -discrepancies["DIFF"],
                discrepancies["DIFF"] / F.lit(2),
                -discrepancies["DIFF"] / F.lit(2),
            )
        )
    )

    joined = discrepancies.join(pm3_type3, join_cond, "left")

    key_cols = ["PP_END_YEAR", "PP_NUM", "EMPL_ID", "CAN", "TK_NO", "DIFF"]
    agg = joined.groupBy(*[discrepancies[c] for c in key_cols]).agg(
        F.min(pm3_type3["PYF_GEN_SEQ_ID"]).alias("PYF_GEN_SEQ_ID"),
        F.first(pm3_type3["PYF_PAY_DET_CD"], ignorenulls=True).alias("PYF_PAY_DET_CD"),
        F.first(pm3_type3["PYF_ADJ_DATE_EFF"], ignorenulls=True).alias(
            "PYF_ADJ_DATE_EFF"
        ),
    )
    return agg


def build_error_records(
    attributed: DataFrame,
    run_date_time,
    cycle_id: int,
) -> DataFrame:
    """Build the ``ERROR_TBL`` rows (``exp_Format_Message``)."""
    diff_text = F.format_number(F.col("DIFF"), 2)
    error_message = F.concat(
        F.lit("CROSSFOOT ERROR FOR SSN "),
        F.col("EMPL_ID"),
        F.lit(" CAN "),
        F.col("CAN"),
        F.lit(" TK "),
        F.lpad(F.col("TK_NO"), 5, "0"),
        F.lit(" AMOUNT IS "),
        diff_text,
    )
    code = F.coalesce(F.col("PYF_PAY_DET_CD"), F.lit(""))
    error_code = F.concat(code, F.lit("  "), _pay_detail_description(code))

    return attributed.select(
        F.lit(CROSSFOOT_PROCESS_NAME).alias("PROCESS_NAME"),
        error_message.alias("ERROR_MESSAGE"),
        F.col("EMPL_ID").alias("SOURCE_KEY"),
        F.lit(run_date_time).cast("timestamp").alias("ERROR_DATE"),
        F.col("PP_END_YEAR"),
        F.col("PP_NUM"),
        F.lit(cycle_id).alias("CYCLE_ID"),
        error_code.alias("ERROR_CODE"),
    )


def detect_crossfoot_errors(
    gross_exp: DataFrame,
    pm3: DataFrame,
    run_date_time,
    cycle_id: int,
) -> DataFrame:
    """Full 0400 transform: discrepancies -> PM3 attribution -> ``ERROR_TBL`` rows."""
    discrepancies = find_discrepancies(gross_exp)
    attributed = attribute_pm3(discrepancies, pm3)
    return build_error_records(attributed, run_date_time, cycle_id).orderBy(
        "PP_END_YEAR", "PP_NUM", "SOURCE_KEY"
    )
