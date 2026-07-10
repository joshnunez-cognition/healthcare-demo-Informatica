"""Primary / header / detail load transformations.

Covers the ``m_LES_Load_LES_EMP_DETAIL_TBL`` employee-master load (with the
PSEUDOSSN lookup, error flagging and good/bad router), the record-type detail
loads (which forward-fill the ``LES_NUMBER`` from the preceding ``*E`` master
record before normalizing their own record type), and the primary-data join that
fans the record-type tables back together keyed on ``LES_NUMBER``.
"""
from __future__ import annotations

from typing import Optional, Sequence

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

from healthcare_etl.pipelines.les import functions as fn
from healthcare_etl.pipelines.les.lookups import lookup_join
from healthcare_etl.pipelines.les.parser import SEQ_COL
from healthcare_etl.pipelines.les.routing import route_good_bad
from healthcare_etl.pipelines.les.write_plan import WritePlan, WritePlanSet

EMP_DETAIL_TARGET = "LES_EMP_DETAIL_TBL"
EMP_DETAIL_ERROR_TARGET = "LES_EMP_DETAIL_ERROR_TBL"
PRIMARY_TARGET = "LES_PRIMARY_DATA_TBL"


def reconstruct_ssn(ssn3: Column, ssn2: Column, ssn4: Column) -> Column:
    """Rebuild the DFAS pseudo-SSN from its scrambled byte groups.

    Mirrors ``o_SSN = WS_SSN3 || WS_SSN2 || WS_SSN4``.
    """
    return F.concat(ssn3, ssn2, ssn4)


def forward_fill(
    df: DataFrame,
    value_col: str,
    seq_col: str = SEQ_COL,
    out_col: Optional[str] = None,
) -> DataFrame:
    """Forward-fill ``value_col`` over file order (last non-null wins).

    Re-expresses the stateful ``v_X = IIF(<set here>, new, v_X)`` carry-forward
    used to propagate the master ``LES_NUMBER`` onto its child detail records.
    """
    out_col = out_col or value_col
    w = Window.orderBy(seq_col).rowsBetween(Window.unboundedPreceding, Window.currentRow)
    return df.withColumn(out_col, F.last(F.col(value_col), ignorenulls=True).over(w))


def carry_les_number(
    df: DataFrame,
    les_number_on_master: Column,
    is_master: Column,
    seq_col: str = SEQ_COL,
    out_col: str = "LES_NUMBER",
) -> DataFrame:
    """Attach the LES number of the most recent preceding master (``*E``) record.

    ``les_number_on_master`` is evaluated on master rows only (null elsewhere)
    then forward-filled onto the following child rows.
    """
    staged = df.withColumn(
        "_les_master", F.when(is_master, les_number_on_master)
    )
    filled = forward_fill(staged, "_les_master", seq_col=seq_col, out_col=out_col)
    return filled.drop("_les_master")


def build_emp_detail(
    emp_e_df: DataFrame,
    header_df: DataFrame,
    pseudossn_df: DataFrame,
    mapping_name: str = "m_LES_Load_LES_EMP_DETAIL_TBL",
) -> WritePlanSet:
    """Load the employee-master detail table with good/bad routing.

    ``emp_e_df`` is the parsed ``*E`` record stream (columns ``WS_SSN3``,
    ``WS_SSN2``, ``WS_SSN4``, ``WS_EMP_LES_NUM``).  ``header_df`` carries the
    single-file header pay period (``PP_END_YEAR``, ``PP_NUM``).  The PSEUDOSSN
    lookup recovers the real SSN; rows with no match are flagged ``ERROR_FLAG``
    and routed to the error target while all rows flow to the detail target.
    """
    staged = emp_e_df.select(
        "*",
        reconstruct_ssn(
            F.col("WS_SSN3"), F.col("WS_SSN2"), F.col("WS_SSN4")
        ).alias("PSEUDOSSN"),
        fn.to_integer(F.col("WS_EMP_LES_NUM")).alias("LES_NUMBER"),
    ).crossJoin(F.broadcast(header_df.select("PP_END_YEAR", "PP_NUM")))

    looked = lookup_join(
        staged,
        pseudossn_df,
        on_left="PSEUDOSSN",
        on_right="PSEUDOSSN",
        select_cols=["SSN", "BUSINESS_UNIT", "EMPLID", "TK_NUM"],
        prefix="lkp_",
    )

    flagged = (
        looked.withColumn("ERROR_FLAG", F.col("lkp_SSN").isNull())
        .withColumn(
            "ERROR_MESSAGE",
            fn.iif(
                F.col("ERROR_FLAG"),
                F.concat(
                    F.lit("The PSEUDOSSN: "),
                    F.col("PSEUDOSSN"),
                    F.lit(" is not found for this LES Number: "),
                    F.col("WS_EMP_LES_NUM"),
                ),
            ),
        )
        .withColumn(
            "SRC_KEY",
            F.concat_ws(
                " || ",
                F.col("PP_END_YEAR").cast("string"),
                fn.lpad(F.col("PP_NUM").cast("string"), 2),
                F.col("WS_EMP_LES_NUM"),
                F.col("PSEUDOSSN"),
            ),
        )
        .withColumn("MAPPING_NAME", F.lit(mapping_name))
        .withColumn(
            "SSN", fn.iif(F.col("lkp_SSN").isNull(), F.col("PSEUDOSSN"), F.col("lkp_SSN"))
        )
    )

    router = route_good_bad(flagged)
    return (
        WritePlanSet()
        .add(WritePlan(EMP_DETAIL_TARGET, router.good))
        .add(WritePlan(EMP_DETAIL_ERROR_TARGET, router.bad))
    )


def build_primary_data(
    detail_df: DataFrame,
    rectype_dfs: Sequence[DataFrame],
    join_key: str = "LES_NUMBER",
) -> WritePlanSet:
    """Fan the record-type tables back together on ``LES_NUMBER``.

    Left-joins every record-type detail frame onto the employee master; column
    collisions other than the join key are resolved by preferring the master.
    """
    result = detail_df
    for i, rt in enumerate(rectype_dfs):
        overlap = [c for c in rt.columns if c in result.columns and c != join_key]
        rt_renamed = rt
        for c in overlap:
            rt_renamed = rt_renamed.withColumnRenamed(c, f"rt{i}_{c}")
        result = result.join(rt_renamed, on=join_key, how="left")
    return WritePlanSet().add(WritePlan(PRIMARY_TARGET, result))


__all__ = [
    "EMP_DETAIL_TARGET",
    "EMP_DETAIL_ERROR_TARGET",
    "PRIMARY_TARGET",
    "reconstruct_ssn",
    "forward_fill",
    "carry_les_number",
    "build_emp_detail",
    "build_primary_data",
]
