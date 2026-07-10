"""``m_0200_PM_FDA_Create_Insert_200_Rows`` -- build the ``200``-series rows.

For each employee's leave data (enriched from the MER/PAD/YTD/paymaster
lookups) ``exp_Format_200_Records`` formats each balance into a signed
fixed-width amount and concatenates them into pipe-delimited ``2NN`` records.
``nrm_Normalize_200_Records`` then explodes the wide row into one output row
per ``2NN`` record, each stamped ``FDA_REC_TYPE = '12'`` and a fixed
``FDA_SEQ``.
"""

from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from healthcare_etl.pipelines.fda_leave.formatting import signed_amount
from healthcare_etl.pipelines.fda_leave.layouts import REC_TYPE_GENERATED

# Operative width (the ``LPAD`` width used for non-null values) per source field.
FIELD_WIDTHS: dict[str, int] = {
    "MER_ANN_LV_ACCRUAL_RT": 6,
    "MER_ANN_LV_ACCRD_YTD": 8,
    "MER_ANN_LV_ENDBAL": 8,
    "MER_ANN_LV_USED_YTD": 8,
    "MER_ANN_LV_BEGBAL": 8,
    "MER_ANN_LV_CEILING": 8,
    "MER_ANN_LV_USED_PAY_PD": 6,
    "MER_RSTRD_ANN_LV_ENDBAL_1": 6,
    "MER_RSTRD_ANN_LV_ENDBAL_2": 6,
    "MER_RSTRD_ANN_LV_ENDBAL_3": 6,
    "MER_SICK_LV_ACCRUAL_RT": 6,
    "MER_SICK_LV_ACCRUED_YTD": 8,
    "MER_ADVNCD_SICK_LV_BAL": 6,
    "MER_SICK_LV_ENDBAL": 8,
    "MER_SICK_LV_BEGBAL": 8,
    "MER_SICK_LV_USED_YTD": 8,
    "MER_SICK_LV_USED_PAY_PD": 6,
    "MER_COMP_TIME_ENDBAL": 8,
    "MER_COMP_TIME_BEGBAL": 8,
    "MER_COMP_TIME_EARN_YTD": 8,
    "MER_COMP_TIME_USED_YTD": 8,
    "PAD_COMP_TIME_EARNED": 6,
    "PAD_COMP_TIME_USED": 6,
    "MER_RELG_CMPTM_ENDBAL": 8,
    "MER_RELG_CMPTM_BEGBAL": 8,
    "MER_RELG_CMPTM_EARN_YTD": 8,
    "MER_RELG_CMPTM_USED_YTD": 8,
    "PAD_RELIG_COMP_EARNED": 6,
    "PAD_RELIG_COMP_USED": 6,
    "MER_TVL_COMP_END_BAL": 8,
    "MER_TVL_COMP_BEGIN_BAL": 8,
    "MER_TVL_COMP_EARN_YTD": 8,
    "MER_TVL_COMP_USED_YTD": 8,
    "PAD_COMPTIME_TRAVEL_EARNED": 6,
    "PAD_COMPTIME_TRAVEL_USED": 6,
    "PAD_ADMIN_LVE_HOURS": 6,
    "DYD_ADMINISTRATIVE_LEAVE": 8,
    "MER_MIL_LV_ENDBAL": 6,
    "MER_MIL_LV_BEGBAL": 6,
    "MER_MIL_LV_USED_YTD": 6,
    "PAD_MILITARY_LVE_EARNED_YTD": 6,
    "PAD_DONATED_LVE_BAL": 8,
    "PAD_DONATED_LVE_USED": 6,
    "DYD_LWOP_AWOL": 8,
    "MER_CRED_HRS_ENDBAL": 8,
    "MER_CRED_HRS_BEGBAL": 8,
    "MER_CRED_HRS_EARN_YTD": 8,
    "MER_CRED_HRS_USED_YTD": 8,
    "PAD_CREDIT_HOURS_EARNED": 6,
    "PAD_CREDIT_HOURS_USED": 6,
    "MER_TOFF_AWRD_BEG_YRGAL": 8,
    # NOTE: source default mask is '+00000.00' (8) but the operative LPAD width
    # is 6 -- see the semantic-gap note in docs/pipelines/fda_leave.md.
    "MER_TOFF_AWRD_AUTHHRS_YTD": 6,
    "MER_TOFF_AWRD_USED_YTD": 6,
    "MER_TOFF_AWRD_FORF_YTD": 6,
    "MER_TOFF_AWRD_ENDBAL": 6,
    "PAD_OVERTIME_HOURS": 8,
    "PYF_SRY_HR": 6,
    "PYF_BSC_OT_RAT": 6,
}


@dataclass(frozen=True)
class RecordSpec:
    """One ``2NN`` output record: its prefix, ``FDA_SEQ`` and ordered fields."""

    prefix: str
    seq: int
    fields: tuple[str, ...]
    suffix: str = "|"


# Order and membership taken verbatim from the FDA_2NN_DATA expressions.
RECORD_LAYOUT: tuple[RecordSpec, ...] = (
    RecordSpec("200", 1001000, (
        "MER_ANN_LV_ACCRUAL_RT", "MER_ANN_LV_ACCRD_YTD", "MER_ANN_LV_ENDBAL",
        "MER_ANN_LV_USED_YTD", "MER_ANN_LV_BEGBAL", "MER_ANN_LV_CEILING",
        "MER_ANN_LV_USED_PAY_PD",
    )),
    RecordSpec("201", 1001001, (
        "MER_RSTRD_ANN_LV_ENDBAL_1", "MER_RSTRD_ANN_LV_ENDBAL_2",
        "MER_RSTRD_ANN_LV_ENDBAL_3",
    )),
    RecordSpec("202", 1001002, (
        "MER_SICK_LV_ACCRUAL_RT", "MER_SICK_LV_ACCRUED_YTD",
        "MER_ADVNCD_SICK_LV_BAL", "MER_SICK_LV_ENDBAL", "MER_SICK_LV_BEGBAL",
        "MER_SICK_LV_USED_YTD", "MER_SICK_LV_USED_PAY_PD",
    )),
    RecordSpec("203", 1001003, (
        "MER_COMP_TIME_ENDBAL", "MER_COMP_TIME_BEGBAL", "MER_COMP_TIME_EARN_YTD",
        "MER_COMP_TIME_USED_YTD", "PAD_COMP_TIME_EARNED", "PAD_COMP_TIME_USED",
    )),
    RecordSpec("204", 1001004, (
        "MER_RELG_CMPTM_ENDBAL", "MER_RELG_CMPTM_BEGBAL", "MER_RELG_CMPTM_EARN_YTD",
        "MER_RELG_CMPTM_USED_YTD", "PAD_RELIG_COMP_EARNED", "PAD_RELIG_COMP_USED",
    )),
    RecordSpec("205", 1001005, (
        "MER_TVL_COMP_END_BAL", "MER_TVL_COMP_BEGIN_BAL", "MER_TVL_COMP_EARN_YTD",
        "MER_TVL_COMP_USED_YTD", "PAD_COMPTIME_TRAVEL_EARNED",
        "PAD_COMPTIME_TRAVEL_USED",
    )),
    RecordSpec("206", 1001006, ("PAD_ADMIN_LVE_HOURS", "DYD_ADMINISTRATIVE_LEAVE")),
    RecordSpec("207", 1001007, (
        "MER_MIL_LV_ENDBAL", "MER_MIL_LV_BEGBAL", "MER_MIL_LV_USED_YTD",
        "PAD_MILITARY_LVE_EARNED_YTD",
    )),
    RecordSpec("208", 1001008, ("PAD_DONATED_LVE_BAL", "PAD_DONATED_LVE_USED")),
    RecordSpec("209", 1001009, ("DYD_LWOP_AWOL",)),
    RecordSpec("211", 1001011, (
        "MER_CRED_HRS_ENDBAL", "MER_CRED_HRS_BEGBAL", "MER_CRED_HRS_EARN_YTD",
        "MER_CRED_HRS_USED_YTD", "PAD_CREDIT_HOURS_EARNED", "PAD_CREDIT_HOURS_USED",
    )),
    RecordSpec("212", 1001012, (
        "MER_TOFF_AWRD_BEG_YRGAL", "MER_TOFF_AWRD_AUTHHRS_YTD",
        "MER_TOFF_AWRD_USED_YTD", "MER_TOFF_AWRD_FORF_YTD", "MER_TOFF_AWRD_ENDBAL",
    ), suffix="|+000|+000|"),
    RecordSpec("214", 1001014, ("PAD_OVERTIME_HOURS",)),
    RecordSpec("215", 1001015, ("PYF_SRY_HR", "PYF_BSC_OT_RAT")),
)

# Key columns carried from the leave record onto every generated row.
KEY_COLS = ("FDA_TK_NO", "FDA_EMP_ID", "FDA_PP_YEAR", "FDA_PP_NUM")


def record_data_column(spec: RecordSpec) -> Column:
    """Build the ``FDA_DATA`` string for one ``2NN`` record.

    ``'2NN|' + '|'.join(signed_amount(field)) + suffix``
    """
    formatted = [signed_amount(F.col(name), FIELD_WIDTHS[name]) for name in spec.fields]
    parts: list[Column] = [F.lit(f"{spec.prefix}|")]
    for i, value in enumerate(formatted):
        parts.append(value)
        if i < len(formatted) - 1:
            parts.append(F.lit("|"))
    parts.append(F.lit(spec.suffix))
    return F.concat(*parts)


def build_insert_200_rows(enriched: DataFrame) -> DataFrame:
    """Explode the enriched leave DataFrame into ``200``-series output rows.

    ``enriched`` has one row per employee containing the key columns plus every
    balance column referenced in :data:`FIELD_WIDTHS` (missing columns are
    treated as ``NULL`` -> the default mask, exactly like the source lookups).
    Returns rows with ``FDA_TK_NO, FDA_EMP_ID, FDA_PP_YEAR, FDA_PP_NUM,
    FDA_REC_TYPE, FDA_SEQ, FDA_DATA``.
    """
    present = set(enriched.columns)
    df = enriched
    for name in FIELD_WIDTHS:
        if name not in present:
            df = df.withColumn(name, F.lit(None).cast("double"))

    record_structs = [
        F.struct(
            F.lit(spec.seq).alias("FDA_SEQ"),
            record_data_column(spec).alias("FDA_DATA"),
        )
        for spec in RECORD_LAYOUT
    ]
    exploded = df.select(
        *[F.col(c) for c in KEY_COLS],
        F.explode(F.array(*record_structs)).alias("_rec"),
    )
    return exploded.select(
        *[F.col(c) for c in KEY_COLS],
        F.lit(REC_TYPE_GENERATED).alias("FDA_REC_TYPE"),
        F.col("_rec.FDA_SEQ").alias("FDA_SEQ"),
        F.col("_rec.FDA_DATA").alias("FDA_DATA"),
    )


def filter_all_null(enriched: DataFrame) -> DataFrame:
    """``fil_Filter_Out_NULL``: drop rows lacking MER/PAD/YTD/PYF identifiers."""
    key_ids = ["MER_SSN", "PAD_SOC_SEC_NO", "DYD_SSN_1", "PYF_EYE_ID_1"]
    have = [F.col(c).isNotNull() for c in key_ids if c in enriched.columns]
    if not have:
        return enriched
    keep = have[0]
    for cond in have[1:]:
        keep = keep | cond
    return enriched.filter(keep)
