"""Header and trailer/record-count validation.

Re-implements the ``m_LES_Verify_Header`` and ``m_LES_Verify_Record_Count``
mappings.  The legacy mappings ``ABORT`` the session on a bad header date, a
header outside the current pay period, or a trailer count that does not match
the number of ``*E`` employee records in the file.

These stateful, order-dependent checks are expressed with window functions over
the deterministic ``seq`` column.  The transformation functions only *compute*
the validation frames; turning a failure into an exception (the ``ABORT``
equivalent) is done by :func:`abort_on_errors`, which the orchestrator calls
outside the pure transformation code.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import List

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

from healthcare_etl.pipelines.les import functions as fn
from healthcare_etl.pipelines.les.parser import LINE_COL, SEQ_COL, record_marker

# The trailer ('2') record encodes the LES count in the 7 bytes that follow the
# record-type byte (positions 2..8), reusing the SSN byte positions.
TRAILER_COUNT_START = 2
TRAILER_COUNT_LEN = 7


def header_pp_end_date(ppd_end_date: Column) -> Column:
    """Convert a ``YYYYMMDD`` header date string into a Spark ``date``.

    Mirrors ``SUBSTR(x,5,2) || '/' || SUBSTR(x,7,2) || '/' || SUBSTR(x,1,4)``
    followed by ``TO_DATE(..., 'MM/DD/YYYY')``.
    """
    mmddyyyy = F.concat_ws(
        "/",
        F.substring(ppd_end_date, 5, 2),
        F.substring(ppd_end_date, 7, 2),
        F.substring(ppd_end_date, 1, 4),
    )
    return F.to_date(mmddyyyy, "MM/dd/yyyy")


def _file_id(seq_col: str, is_header: Column) -> Column:
    """Assign a 1-based file id: incremented at every header record."""
    w = Window.orderBy(seq_col).rowsBetween(Window.unboundedPreceding, Window.currentRow)
    return F.sum(is_header.cast("int")).over(w)


def verify_record_counts(
    raw_df: DataFrame,
    line_col: str = LINE_COL,
    seq_col: str = SEQ_COL,
) -> DataFrame:
    """Compute per-file declared vs. actual ``*E`` record counts.

    Returns one row per file with ``declared_count`` (from the trailer),
    ``actual_count`` (number of ``*E`` records) and ``counts_match``.
    """
    marker = record_marker(F.col(line_col))
    is_header = marker == F.lit("0")
    is_emp = marker == F.lit("*E")
    is_trailer = marker == F.lit("2")

    trailer_count_str = F.substring(
        F.col(line_col), TRAILER_COUNT_START, TRAILER_COUNT_LEN
    )
    declared = F.when(
        is_trailer & fn.is_number(trailer_count_str),
        fn.to_integer(trailer_count_str),
    )

    tagged = raw_df.select(
        F.col(seq_col),
        marker.alias("marker"),
        is_header.alias("_is_header"),
        is_emp.alias("_is_emp"),
        is_trailer.alias("_is_trailer"),
        declared.alias("_declared"),
    ).withColumn("file_id", _file_id(seq_col, F.col("_is_header")))

    return (
        tagged.groupBy("file_id")
        .agg(
            F.sum(F.col("_is_emp").cast("int")).alias("actual_count"),
            F.max("_declared").alias("declared_count"),
            F.max(F.col("_is_trailer").cast("int")).cast("boolean").alias("has_trailer"),
        )
        .withColumn(
            "counts_match",
            F.when(
                F.col("declared_count").isNull(), F.lit(None).cast("boolean")
            ).otherwise(F.col("declared_count") == F.col("actual_count")),
        )
        .orderBy("file_id")
    )


def verify_header(
    raw_df: DataFrame,
    pay_period_df: DataFrame,
    line_col: str = LINE_COL,
    seq_col: str = SEQ_COL,
) -> DataFrame:
    """Validate each header record's pay-period end date.

    ``pay_period_df`` is the ``PAY_PERIOD`` lookup with columns ``PP_END_DTE``,
    ``PP_END_YEAR``, ``PP_NUM`` and ``CURR_PP_FLAG``.  Each header ('0') row is
    joined to its own pay period (by end date) and to the current pay period
    (``CURR_PP_FLAG = 'Y'``); ``pp_matches`` is true when they agree.
    """
    marker = record_marker(F.col(line_col))
    headers = raw_df.filter(marker == F.lit("0")).select(
        F.col(seq_col),
        F.substring(F.col(line_col), 2, 8).alias("ppd_end_date_string"),
    )
    headers = headers.withColumn(
        "pp_end_dte", header_pp_end_date(F.col("ppd_end_date_string"))
    ).withColumn("date_valid", F.col("pp_end_dte").isNotNull())

    header_pp = pay_period_df.select(
        F.col("PP_END_DTE").alias("_hp_end_dte"),
        F.col("PP_END_YEAR").alias("header_pp_year"),
        F.col("PP_NUM").alias("header_pp_num"),
    )
    current_pp = (
        pay_period_df.filter(F.col("CURR_PP_FLAG") == F.lit("Y"))
        .select(
            F.col("PP_END_YEAR").alias("current_pp_year"),
            F.col("PP_NUM").alias("current_pp_num"),
        )
        .limit(1)
    )

    joined = headers.join(
        header_pp, headers["pp_end_dte"] == header_pp["_hp_end_dte"], "left"
    ).crossJoin(F.broadcast(current_pp))

    return joined.withColumn(
        "pp_matches",
        (F.col("header_pp_year") == F.col("current_pp_year"))
        & (F.col("header_pp_num") == F.col("current_pp_num")),
    ).select(
        seq_col,
        "ppd_end_date_string",
        "pp_end_dte",
        "date_valid",
        "header_pp_year",
        "header_pp_num",
        "current_pp_year",
        "current_pp_num",
        "pp_matches",
    )


@dataclass
class ValidationError(Exception):
    """Raised (as the ``ABORT`` equivalent) when validation fails."""

    messages: List[str]

    def __str__(self) -> str:  # pragma: no cover - trivial
        return "; ".join(self.messages)


def collect_validation_errors(
    header_check: DataFrame, count_check: DataFrame
) -> List[str]:
    """Return the list of ``ABORT`` messages implied by the validation frames.

    Pure: it only reads the pre-computed frames and formats messages.
    """
    messages: List[str] = []
    for row in header_check.collect():
        if not row["date_valid"]:
            messages.append(
                f"The value : {row['ppd_end_date_string']} is not a valid date"
            )
        elif not row["pp_matches"]:
            messages.append(
                "The date in the Header Record: "
                f"{row['ppd_end_date_string']} is not in the current pay period"
            )
    for row in count_check.collect():
        if row["has_trailer"] and row["counts_match"] is False:
            messages.append(
                f"The count in the Trailer Record: {row['declared_count']} does not "
                f"match the calculated count: {row['actual_count']} "
                f"for file {row['file_id']}"
            )
    return messages


def abort_on_errors(header_check: DataFrame, count_check: DataFrame) -> None:
    """Orchestration helper: raise :class:`ValidationError` if any check fails."""
    messages = collect_validation_errors(header_check, count_check)
    if messages:
        raise ValidationError(messages)


__all__ = [
    "header_pp_end_date",
    "verify_record_counts",
    "verify_header",
    "ValidationError",
    "collect_validation_errors",
    "abort_on_errors",
]
