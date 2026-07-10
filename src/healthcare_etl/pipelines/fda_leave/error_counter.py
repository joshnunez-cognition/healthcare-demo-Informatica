"""``m_0150_PM_FDA_Error_Counter`` -- reference-data error routing.

For every leave record (``FDA_REC_TYPE = '02'``) the mapping confirms that a
matching row exists in each reference table.  A missing match is routed to
``ERROR_TBL`` with a specific message.  Each ``fil_Errors_*`` keeps only the
rows where the corresponding lookup key came back ``NULL``.
"""

from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from healthcare_etl.pipelines.fda_leave.layouts import REC_TYPE_LEAVE

PROCESS_NAME = "m_0150_PM_FDA_Error_Counter"

# ``ERR_DESC`` literals from ``exp_Format_*``.
ERR_YTD = "DOES NOT HAVE A YTD RECORD (P6791X01)"
ERR_PAD = "DOES NOT HAVE A PAD RECORD (P6331X01)"
ERR_MER = "DOES NOT HAVE A MER RECORD (P6722D01)"
ERR_CPM = "DOES NOT HAVE A PAYMASTER RECORD"


@dataclass(frozen=True)
class LookupSpec:
    """One reference lookup: its rows and the column that must match the emp id."""

    df: DataFrame
    presence_col: str
    err_desc: str


def leave_records(tatran_tbl: DataFrame) -> DataFrame:
    """``SQ_HI_PM_FDA_TATRAN_TBL11`` source filter ``FDA_REC_TYPE = '02'``."""
    return tatran_tbl.filter(F.col("FDA_REC_TYPE") == REC_TYPE_LEAVE)


def route_missing(
    leave_df: DataFrame,
    spec: LookupSpec,
    pp_end_year: int,
    pp_num: int,
    cycle_id: int,
    err_ts: str,
) -> DataFrame:
    """Emit ``ERROR_TBL`` rows for leave employees absent from ``spec.df``.

    ``leave_df`` must expose ``FDA_EMP_ID``.  The lookup is a left join on
    ``FDA_EMP_ID = spec.presence_col``; rows whose presence column is ``NULL``
    (no reference record) become errors.
    """
    lookup = spec.df.select(F.col(spec.presence_col).alias("_present")).distinct()
    joined = leave_df.join(
        lookup, leave_df["FDA_EMP_ID"] == lookup["_present"], how="left"
    )
    missing = joined.filter(F.col("_present").isNull())
    return missing.select(
        F.lit(PROCESS_NAME).alias("PROCESS_NAME"),
        F.lit(spec.err_desc).alias("ERROR_MESSAGE"),
        F.col("FDA_EMP_ID").alias("SOURCE_KEY"),
        F.lit(err_ts).cast("timestamp").alias("ERROR_DATE"),
        F.lit(pp_end_year).alias("PP_END_YEAR"),
        F.lit(pp_num).alias("PP_NUM"),
        F.lit(cycle_id).alias("CYCLE_ID"),
        F.lit(None).cast("string").alias("ERROR_CODE"),
    )


def build_error_rows(
    tatran_tbl: DataFrame,
    ytd: DataFrame,
    pad: DataFrame,
    mer: DataFrame,
    cpm: DataFrame,
    pp_end_year: int,
    pp_num: int,
    cycle_id: int,
    err_ts: str,
) -> DataFrame:
    """Union of the four ``fil_Errors_*`` error streams (YTD/PAD/MER/CPM)."""
    leave = leave_records(tatran_tbl).select("FDA_EMP_ID").distinct()
    specs = [
        LookupSpec(ytd, "DYD_SSN_1", ERR_YTD),
        LookupSpec(pad, "PAD_SOC_SEC_NO", ERR_PAD),
        LookupSpec(mer, "MER_SSN", ERR_MER),
        LookupSpec(cpm, "SOC_SEC_NO", ERR_CPM),
    ]
    streams = [
        route_missing(leave, spec, pp_end_year, pp_num, cycle_id, err_ts)
        for spec in specs
    ]
    result = streams[0]
    for stream in streams[1:]:
        result = result.unionByName(stream)
    return result
