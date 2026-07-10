"""Counters, totals and the normalized counts report rows.

Covers the message-counter mappings:
  * ``m_CPM_AFPS_0700_Crossfoot_Message_Summary_Counts``
  * ``m_CPM_AFPS_0720_Crossfoot_Message_Gross_Expend``
  * ``m_CPM_AFPS_0800_Build_Message_Counters``
  * ``m_CPM_AFPS_0820_Build_Message_Totals``

The 0700 mapping aggregates the feeder count (``agg_Gross_Expenditures``
``COUNT(*)``), the crossfoot error count (``agg_Crossfoot_Errors`` ``COUNT(*)``)
and the gross-expend record count, then a ``Normalizer`` (``nrm_Counters``)
pivots the ``(description, value)`` pairs into individual report rows -
interleaved with blank spacer rows.  0720 emits the single gross-expend *total*
(``agg_Gross_Expenditures.o_TOTAL_GROSS_EXPEND`` = ``SUM(...)`` over the earnings
and government-contribution columns).
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Optional

from pyspark.sql import DataFrame, Row, SparkSession
from pyspark.sql import functions as F

from . import expressions as X
from .schemas import GROSS_EXPEND_TOTAL_COLUMNS

FEEDER_RECORDS_READ = "FEEDER RECORDS READ"
CROSSFOOT_RECORDS = "CROSS FOOT ERROR RECORDS"
GROSS_EXPEND_RECORD_COUNT = "GROSS-EXPEND RECORD COUNT"
GROSS_EXPEND_TOTAL = "GROSS-EXPEND TOTAL"
BLANK = " "


@dataclass(frozen=True)
class SummaryCounts:
    """The scalar counters feeding ``nrm_Counters``."""

    feeder_records_read: int
    crossfoot_error_records: int
    gross_expend_record_count: int


def summary_counts(feeder: DataFrame, crossfoot_errors: DataFrame) -> SummaryCounts:
    """Compute the 0700 counters."""
    feeders = feeder.count()
    return SummaryCounts(
        feeder_records_read=feeders,
        crossfoot_error_records=crossfoot_errors.count(),
        gross_expend_record_count=feeders,
    )


def build_counts_report(spark: SparkSession, counts: SummaryCounts) -> DataFrame:
    """Normalizer output: ``(COUNT_DESCRIPTION, COUNT_VALUE)`` rows for the counts file.

    Mirrors the seven ``nrm_Counters`` inputs: labelled rows for each counter,
    interleaved with blank spacer rows (``o_COUNT_DESCRIPTION_1 = ' '``).
    """
    rows = [
        Row(COUNT_DESCRIPTION=BLANK, COUNT_VALUE=None),
        Row(COUNT_DESCRIPTION=FEEDER_RECORDS_READ, COUNT_VALUE=float(counts.feeder_records_read)),
        Row(COUNT_DESCRIPTION=BLANK, COUNT_VALUE=None),
        Row(COUNT_DESCRIPTION=CROSSFOOT_RECORDS, COUNT_VALUE=float(counts.crossfoot_error_records)),
        Row(COUNT_DESCRIPTION=BLANK, COUNT_VALUE=None),
        Row(COUNT_DESCRIPTION=GROSS_EXPEND_RECORD_COUNT, COUNT_VALUE=float(counts.gross_expend_record_count)),
        Row(COUNT_DESCRIPTION=BLANK, COUNT_VALUE=None),
    ]
    return spark.createDataFrame(rows)


def gross_expend_total(
    feeder: DataFrame, columns=GROSS_EXPEND_TOTAL_COLUMNS
) -> Optional[float]:
    """``o_TOTAL_GROSS_EXPEND`` = ``SUM(col1) + SUM(col2) + ...``."""
    present = [c for c in columns if c in feeder.columns]
    if not present:
        return 0.0
    result = feeder.agg(F.round(X.sum_agg(present), 2).alias("total")).head(1)
    return None if not result else float(result[0]["total"])


def build_gross_expend_report(spark: SparkSession, total: Optional[float]) -> DataFrame:
    """0720 output row: ``('GROSS-EXPEND TOTAL', total)``."""
    return spark.createDataFrame(
        [Row(COUNT_DESCRIPTION=GROSS_EXPEND_TOTAL, COUNT_VALUE=total)]
    )
