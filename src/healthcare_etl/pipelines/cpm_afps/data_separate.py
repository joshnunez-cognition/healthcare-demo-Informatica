"""Division filtering / data separation and AFPS feeder formatting.

Covers ``m_CPM_AFPS_0100_Data_Seperate`` (``SQ_CPM_NEWPAY_TBL`` ->
``exp_Format_AFPS_Feeder`` -> ``srt_Sort_By_Payment_Type`` -> ...).

The source qualifier applies the run's pay-period filter plus the *data
separation* predicate ``MP_POOL_DES ^= ' '`` (only records assigned to a
paymaster pool flow through).  ``exp_Format_AFPS_Feeder`` then derives the
feeder identity block and the two codes that separate the payment stream:

    FPAYROLL_CODE = DECODE(RTRIM(MP_POOL_DES), 'REG','R','CASH','M','SUPPL','S','X')
    FFEEDER_SORT  = DECODE(SUBSTR(LINE_TYPE,1,1),
                           'R', DFAS_PSEUDO_SSN || '1' || LINE_TYPE,
                           'C', DFAS_PSEUDO_SSN || '2' || LINE_TYPE,
                           'S', DFAS_PSEUDO_SSN || '3' || LINE_TYPE)

Rows are finally ordered by ``FFEEDER_SORT`` (``srt_Sort_By_Payment_Type``).
"""

from __future__ import annotations

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from . import expressions as X
from .schemas import (
    FEEDER_SORT_RANK_BY_LINE_TYPE,
    PAYROLL_CODE_BY_POOL,
    PAYROLL_CODE_DEFAULT,
)


def filter_division(cpm_newpay: DataFrame, pp_end_year: int, pp_num: int) -> DataFrame:
    """Apply the ``SQ_CPM_NEWPAY_TBL`` pay-period + paymaster-pool filter.

    ``MP_POOL_DES ^= ' '`` keeps only records that belong to a paymaster pool;
    blank / null pool designators are dropped (they are not separated out to a
    feeder).
    """
    pool = F.trim(F.coalesce(F.col("MP_POOL_DES"), F.lit("")))
    return cpm_newpay.filter(
        (F.col("PP_END_YEAR") == F.lit(pp_end_year))
        & (F.col("PP_NUM") == F.lit(pp_num))
        & (pool != F.lit(""))
    )


def payroll_code() -> Column:
    """``FPAYROLL_CODE`` derived from the (trimmed) paymaster pool designator."""
    return X.decode(
        F.rtrim(F.col("MP_POOL_DES")), PAYROLL_CODE_BY_POOL, PAYROLL_CODE_DEFAULT
    )


def feeder_sort_key() -> Column:
    """``FFEEDER_SORT`` = pseudo-SSN + payment-type rank + line type."""
    line_prefix = F.substring(F.col("LINE_TYPE"), 1, 1)
    rank = X.decode(line_prefix, FEEDER_SORT_RANK_BY_LINE_TYPE, "")
    return F.when(
        rank != F.lit(""),
        F.concat(F.col("DFAS_PSEUDO_SSN"), rank, F.col("LINE_TYPE")),
    ).otherwise(F.lit(None).cast("string"))


def separate_data(cpm_newpay: DataFrame, pp_end_year: int, pp_num: int) -> DataFrame:
    """Full 0100 transform: filter, format the feeder identity block, sort.

    Produces the representative feeder identity layout (the CAN / SSN / name
    block that downstream systems key on) plus the payment-separation codes.
    The full ~200-column money layout is intentionally abbreviated - see the
    semantic-gaps section of ``docs/pipelines/cpm_afps.md``.
    """
    filtered = filter_division(cpm_newpay, pp_end_year, pp_num)
    formatted = filtered.select(
        payroll_code().alias("FPAYROLL_CODE"),
        F.col("PP_NUM").alias("FPAY_PERIOD_CODE"),
        F.col("CAN_FY").alias("FFISCAL_YEAR"),
        F.col("CAN_AGCY").alias("FAGY"),
        F.col("CAN_AP").alias("FACCT_PT"),
        F.col("CAN_AGCY_ACCT_CDE").alias("FSERIAL"),
        F.lit(" ").alias("FINVALID_CODE"),
        F.substring(X.lpad_num(F.col("SOC_SEC_NO"), 11), 1, 9).alias("FSOC_SEC_NO"),
        F.col("TK_NO").alias("FTIME_KEEPER_NO"),
        F.col("FIR_NAME_1").alias("FFIRST_INT"),
        F.col("MID_INIT").alias("FMIDDLE_INT"),
        F.col("SURNAME_3").alias("FLST"),
        F.col("SURNAME_OTHER").alias("FLST_FILL"),
        feeder_sort_key().alias("FFEEDER_SORT"),
        F.col("DFAS_PSEUDO_SSN"),
        F.col("LINE_TYPE"),
    )
    return formatted.orderBy(F.col("FFEEDER_SORT").asc_nulls_last())
