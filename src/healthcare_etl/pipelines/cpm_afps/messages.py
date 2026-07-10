"""Report message construction and pseudo-SSN masking.

Covers:
  * ``m_CPM_AFPS_0500_Crossfoot_Message_Header``
  * ``m_CPM_AFPS_0600_Crossfoot_Message_Details``
  * ``m_CPM_AFPS_0900_Build_Message``

These mappings assemble the human-readable crossfoot report and the final
success notification.  ``0600`` masks the employee's SSN inside each error
message (``exp_Convert``)::

    v_MASK_EMPLID   = 'XXX-XX-' || SUBSTR(EMPL_ID, 6, 4)
    o_ERROR_MESSAGE = REPLACESTR(0, ERROR_MESSAGE, EMPL_ID, v_MASK_EMPLID)

The subject line is environment-prefixed (``DECODE`` on the repository service
name); the deployment environment is injected here rather than read from
``$PMRepositoryServiceName``.
"""

from __future__ import annotations

from pyspark.sql import DataFrame, Row, SparkSession
from pyspark.sql import functions as F

from . import expressions as X

CRLF = "\r\n"
CROSSFOOT_PROCESS_NAME = "m_CPM_AFPS_0400_Crossfoot_Errors"


def _pp_label(pp_end_year: int, pp_num: int) -> str:
    return f"{pp_end_year}-{pp_num:02d}"


def _subject(pp_end_year: int, pp_num: int, environment: str) -> str:
    return (
        f"{environment}AFPS Process Completed Successfully for: "
        f"{_pp_label(pp_end_year, pp_num)}"
    )


def build_crossfoot_header(
    spark: SparkSession, pp_end_year: int, pp_num: int, environment: str = "Test: "
) -> DataFrame:
    """0500 header row for ``CPM_AFPS_MESSAGE_FILE``."""
    header = (
        "CROSSFOOT ERROR MESSAGE REPORT FOR PAY PERIOD: "
        f"{_pp_label(pp_end_year, pp_num)}" + CRLF + CRLF
    )
    return spark.createDataFrame(
        [
            Row(
                SUBJECT=header,
                MESSAGE=header,
                EMAIL_SUBJECT=_subject(pp_end_year, pp_num, environment),
            )
        ]
    )


def latest_crossfoot_errors(
    error_tbl: DataFrame, pp_end_year: int, pp_num: int, cycle_id: int
) -> DataFrame:
    """``SQ_ERROR_TBL`` selection: the latest crossfoot errors for the run.

    Keeps the ``m_CPM_AFPS_0400_Crossfoot_Errors`` rows for the pay period whose
    ``ERROR_DATE`` equals the max for that period/cycle.
    """
    scoped = error_tbl.filter(
        (F.col("PROCESS_NAME") == F.lit(CROSSFOOT_PROCESS_NAME))
        & (F.col("PP_END_YEAR") == F.lit(pp_end_year))
        & (F.col("PP_NUM") == F.lit(pp_num))
        & (F.col("CYCLE_ID") == F.lit(cycle_id))
    )
    max_date = scoped.agg(F.max("ERROR_DATE").alias("m")).head(1)
    if not max_date or max_date[0]["m"] is None:
        return scoped.limit(0)
    return scoped.filter(F.col("ERROR_DATE") == F.lit(max_date[0]["m"])).orderBy(
        "SOURCE_KEY"
    )


def build_crossfoot_details(error_rows: DataFrame) -> DataFrame:
    """0600 detail rows for ``CPM_AFPS_CROSSFOOT_FILE`` (SSN masked)."""
    masked = X.mask_ssn(F.col("SOURCE_KEY"))
    subject = F.expr(
        "replace(ERROR_MESSAGE, SOURCE_KEY, concat('XXX-XX-', substring(SOURCE_KEY, 6, 4)))"
    )
    return error_rows.select(
        subject.alias("SUBJECT"),
        F.col("ERROR_CODE").alias("MESSAGE"),
        masked.alias("MASKED_EMPL_ID"),
    )


def build_success_message(
    spark: SparkSession, pp_end_year: int, pp_num: int, environment: str = "Test: "
) -> DataFrame:
    """0900 success notification listing the generated feeder / GPRECON files."""
    pp = f"{pp_num:02d}"
    year_last = str(pp_end_year)[-1]
    message = (
        "The accounting feeder/GPRECON files for Pay Period  "
        f"{pp} have been created as:{CRLF}{CRLF}"
        f"AFPS_FLAT_PP{pp}.txt{CRLF}{CRLF}"
        f"P3306D04.GPRECON.P{year_last}{pp}{CRLF}{CRLF}"
        f"P6615X01.P{year_last}{pp}"
    )
    return spark.createDataFrame(
        [Row(SUBJECT=_subject(pp_end_year, pp_num, environment), MESSAGE=message)]
    )
