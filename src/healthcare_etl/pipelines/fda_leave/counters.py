"""``m_0500_PM_FDA_IO_Counter`` -- I/O counters, message file and email subject.

Aggregates four counts (TATRAN read, leave read, errors, new rows written),
writes them to ``COUNTER_TBL`` and to the ``fda_extract_message_file`` and
builds the success email subject (``$$MAP_SUBJECT``).
"""

from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from healthcare_etl.pipelines.fda_leave.config import (
    COUNTER_PROCESS_NAME,
    ENVIRONMENT_PREFIXES,
)


@dataclass(frozen=True)
class IoCounts:
    tatran_read: int
    leave_read: int
    error_records: int
    new_tatran_written: int

    def as_labelled(self) -> list[tuple[int, str, int]]:
        """(seq, description, value) tuples in the source's counter order."""
        return [
            (1, "TATRAN Records Read", self.tatran_read),
            (2, "Leave Records Read", self.leave_read),
            (3, "Error Records", self.error_records),
            (4, "New TATRAN Records Written", self.new_tatran_written),
        ]


def _pp_num_display(pp_num: int) -> str:
    """``IIF(PP_NUM < 10, LPAD(PP_NUM,2,'0'), TO_CHAR(PP_NUM))``."""
    return f"{pp_num:02d}" if pp_num < 10 else str(pp_num)


def compute_counts(
    tatran_tbl: DataFrame,
    error_tbl: DataFrame,
    written: DataFrame,
    leave_rec_type: str = "02",
) -> IoCounts:
    """Aggregate the four counters from the run's DataFrames."""
    tatran_read = tatran_tbl.count()
    leave_read = tatran_tbl.filter(F.col("FDA_REC_TYPE") == leave_rec_type).count()
    return IoCounts(
        tatran_read=tatran_read,
        leave_read=leave_read,
        error_records=error_tbl.count(),
        new_tatran_written=written.count(),
    )


def build_counter_rows(
    spark: SparkSession,
    counts: IoCounts,
    pp_end_year: int,
    pp_num: int,
    cycle_id: int,
    run_ts: str,
) -> DataFrame:
    """Rows for ``COUNTER_TBL`` (one per counter)."""
    rows = [
        (run_ts, COUNTER_PROCESS_NAME, desc, value, pp_end_year, pp_num, cycle_id)
        for _seq, desc, value in counts.as_labelled()
    ]
    df = spark.createDataFrame(
        rows,
        [
            "RUN_DATE",
            "PROCESS_NAME",
            "COUNTER_DESCRIPTION",
            "COUNTER_VALUE",
            "PP_END_YEAR",
            "PP_NUM",
            "CYCLE_ID",
        ],
    )
    return df.withColumn("RUN_DATE", F.col("RUN_DATE").cast("timestamp"))


def build_message_file(
    spark: SparkSession,
    counts: IoCounts,
    pp_end_year: int,
    pp_num: int,
) -> DataFrame:
    """Rows for ``FDA_EXTRACT_MESSAGE_FILE`` (COUNT_DESC, COUNT_VALUE).

    Leads with a title row and a blank spacer, mirroring ``o_TITLE_DESCR_1`` /
    ``o_BLANK_DESCR_1`` followed by the four counters.
    """
    title = f"FDA Leave Counts for Pay Period: {pp_end_year}-{_pp_num_display(pp_num)}"
    rows: list[tuple[str, int | None]] = [(title, None), (" ", None)]
    rows.extend((desc, value) for _seq, desc, value in counts.as_labelled())
    return spark.createDataFrame(rows, ["COUNT_DESC", "COUNT_VALUE"])


def build_subject(repository_service_name: str, pp_end_year: int, pp_num: int) -> str:
    """``$$MAP_SUBJECT`` -- environment-prefixed success subject line."""
    env = ENVIRONMENT_PREFIXES.get(repository_service_name[:4], "")
    return (
        f"{env}FDA Extract completed successfully for Pay Period:  "
        f"{pp_end_year}-{_pp_num_display(pp_num)}"
    )
