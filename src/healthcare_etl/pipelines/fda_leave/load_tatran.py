"""``m_0100_PM_FDA_Load_TATRAN_To_DB`` -- stage the TATRAN file into the DB.

Steps mirrored:

* ``fil_Filter_Out_01_99`` -- drop header (``01``) and trailer (``99``) records.
* ``exp_Add_FDA_SEQ`` -- assign a monotonically increasing ``FDA_SEQ`` and a
  ``FDA_BATCH_SEQ`` that increments whenever the batch key
  (``FDA_TK_NO || FDA_EMP_ID || FDA_PP_YEAR || FDA_PP_NUM``) changes.
* ``srt_Sort_By_BATCH_SEQ`` -- final ordering by ``FDA_BATCH_SEQ``.
"""

from __future__ import annotations

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

from healthcare_etl.pipelines.fda_leave.layouts import (
    REC_TYPE_HEADER,
    REC_TYPE_TRAILER,
)

_BATCH_KEY_COLS = ("FDA_TK_NO", "FDA_EMP_ID", "FDA_PP_YEAR", "FDA_PP_NUM")


def filter_header_trailer(df: DataFrame) -> DataFrame:
    """``IIF(FDA_REC_TYPE != '01' AND FDA_REC_TYPE != '99', TRUE)``."""
    return df.filter(
        (F.col("FDA_REC_TYPE") != REC_TYPE_HEADER)
        & (F.col("FDA_REC_TYPE") != REC_TYPE_TRAILER)
    )


def _batch_key() -> Column:
    return F.concat_ws("", *[F.col(c) for c in _BATCH_KEY_COLS])


def add_sequences(df: DataFrame, order_cols: list[str] | None = None) -> DataFrame:
    """Add ``FDA_SEQ`` and ``FDA_BATCH_SEQ`` then sort by ``FDA_BATCH_SEQ``.

    ``order_cols`` fixes the row order that the legacy variable ports depend on
    (defaults to the batch key).  ``FDA_SEQ`` is a 1-based running counter;
    ``FDA_BATCH_SEQ`` is a 1-based counter that bumps on every batch-key change.
    """
    order = order_cols or list(_BATCH_KEY_COLS)
    seq_window = Window.orderBy(*[F.col(c) for c in order])
    key = _batch_key()
    with_key = df.withColumn("_batch_key", key)
    prev_key = F.lag("_batch_key").over(seq_window)
    changed = F.when(prev_key.isNull() | (prev_key != F.col("_batch_key")), 1).otherwise(0)
    result = (
        with_key.withColumn("FDA_SEQ", F.row_number().over(seq_window))
        .withColumn(
            "FDA_BATCH_SEQ",
            F.sum(changed).over(seq_window.rowsBetween(Window.unboundedPreceding, 0)),
        )
        .drop("_batch_key")
    )
    return result.orderBy("FDA_BATCH_SEQ", "FDA_SEQ")


def load_tatran(df: DataFrame, order_cols: list[str] | None = None) -> DataFrame:
    """Full ``m_0100`` transformation: filter then sequence."""
    return add_sequences(filter_header_trailer(df), order_cols)
