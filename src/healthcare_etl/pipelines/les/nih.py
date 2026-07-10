"""NIH extract (``m_LES_NIH_FILE``).

An employee "block" starts with an ``*E`` master record followed by its child
records up to the next ``*E``.  The master's ``BUSINESS_UNIT`` (from the
PSEUDOSSN lookup) decides whether the whole block belongs to NIH (``NIH00``).
The flag set on the ``*E`` row is propagated to every following record in the
same block; header (``0``) and trailer (``2``) records are excluded.

All NIH-flagged records go to the ``LES_NIH_EMPLOYEE_DETAIL`` file; the ``*E``
rows also go to the ``LES_NIH_EMPLOYEE_SUMMARY_TBL`` (with the current pay
period).
"""
from __future__ import annotations


from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

from healthcare_etl.pipelines.les import functions as fn
from healthcare_etl.pipelines.les.lookups import lookup_join
from healthcare_etl.pipelines.les.parser import SEQ_COL
from healthcare_etl.pipelines.les.write_plan import WritePlan, WritePlanSet

NIH_DETAIL_TARGET = "LES_NIH_EMPLOYEE_DETAIL"
NIH_SUMMARY_TARGET = "LES_NIH_EMPLOYEE_SUMMARY_TBL"
NIH_BUSINESS_UNIT = "NIH00"


def flag_nih_records(
    df: DataFrame,
    pseudossn_df: DataFrame,
    seq_col: str = SEQ_COL,
    record_type_col: str = "RECORD_TYPE",
    ssn_col: str = "SOCIAL_SECURITY_NUMBER",
) -> DataFrame:
    """Add ``NIH_RECORD_FLAG`` propagated from each ``*E`` master's business unit.

    Excludes header (``0``) and trailer (``2``) rows before flagging, matching
    ``fil_Header_Trailer``.
    """
    first_char = F.substring(F.col(record_type_col), 1, 1)
    body = df.filter(~first_char.isin("0", "2"))

    looked = lookup_join(
        body,
        pseudossn_df,
        on_left=ssn_col,
        on_right="PSEUDOSSN",
        select_cols=["SSN", "BUSINESS_UNIT"],
        prefix="lkp_",
    )

    is_master = F.col(record_type_col) == F.lit("*E")
    master_flag = F.when(
        is_master, (F.col("lkp_BUSINESS_UNIT") == F.lit(NIH_BUSINESS_UNIT))
    )

    w = Window.orderBy(seq_col).rowsBetween(
        Window.unboundedPreceding, Window.currentRow
    )
    block_flag = F.last(master_flag, ignorenulls=True).over(w)

    return looked.withColumn(
        "NIH_RECORD_FLAG", F.coalesce(block_flag, F.lit(False))
    ).withColumn(
        ssn_col,
        fn.iif(F.col("lkp_SSN").isNotNull(), F.col("lkp_SSN"), F.col(ssn_col)),
    )


def build_nih_extract(
    df: DataFrame,
    pseudossn_df: DataFrame,
    current_pp_year: Column,
    current_pp_num: Column,
    seq_col: str = SEQ_COL,
    record_type_col: str = "RECORD_TYPE",
    ssn_col: str = "SOCIAL_SECURITY_NUMBER",
    les_number_col: str = "LES_NUMBER",
) -> WritePlanSet:
    """Produce the NIH detail file and summary table write plans."""
    flagged = flag_nih_records(
        df,
        pseudossn_df,
        seq_col=seq_col,
        record_type_col=record_type_col,
        ssn_col=ssn_col,
    )
    nih = flagged.filter(F.col("NIH_RECORD_FLAG"))

    detail = nih.select(
        F.col(record_type_col).alias("RECORD_TYPE"),
        F.col(ssn_col).alias("SSN"),
        F.col(les_number_col).alias("LES_NUMBER"),
    )

    summary = (
        nih.filter(F.col(record_type_col) == F.lit("*E"))
        .select(
            F.col(les_number_col).alias("LES_NUMBER"),
            F.col(ssn_col).alias("SSN"),
        )
        .withColumn("PP_END_YEAR", current_pp_year)
        .withColumn("PP_NUM", current_pp_num)
    )

    return (
        WritePlanSet()
        .add(WritePlan(NIH_DETAIL_TARGET, detail, kind="file"))
        .add(WritePlan(NIH_SUMMARY_TARGET, summary))
    )


__all__ = [
    "NIH_DETAIL_TARGET",
    "NIH_SUMMARY_TARGET",
    "NIH_BUSINESS_UNIT",
    "flag_nih_records",
    "build_nih_extract",
]
