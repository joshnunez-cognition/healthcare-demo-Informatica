"""Deterministic key / sequence assignment.

The Informatica mappings assign surrogate keys in two ways:

* **Normalizer generated keys** - a global running counter emitted for each
  normalized row (``GK_*``).
* **Report-load keys** - ``LESx_KEY = MAX(existing key) + running_row_number``
  plus a per-master ``SEQ`` number that resets to 1 whenever the master
  (``LES_NUMBER``) changes.

Both are re-expressed here with ``row_number`` window functions ordered by a
stable key so results are fully deterministic (important for the tests, which
assert exact key values).
"""
from __future__ import annotations

from collections.abc import Sequence

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F


def _order(order_cols: Sequence) -> list[Column]:
    cols: list[Column] = []
    for c in order_cols:
        cols.append(F.col(c) if isinstance(c, str) else c)
    return cols


def generated_key(
    df: DataFrame,
    key_col: str,
    order_cols: Sequence,
    start: int = 1,
) -> DataFrame:
    """Add a global running ``key_col`` (``start``-based) ordered by ``order_cols``."""
    w = Window.orderBy(*_order(order_cols))
    return df.withColumn(key_col, (F.row_number().over(w) + F.lit(start - 1)).cast("long"))


def surrogate_key(
    df: DataFrame,
    key_col: str,
    order_cols: Sequence,
    max_existing: int = 0,
) -> DataFrame:
    """Add ``key_col = max_existing + running_row_number`` (report-load pattern)."""
    w = Window.orderBy(*_order(order_cols))
    return df.withColumn(
        key_col, (F.row_number().over(w) + F.lit(int(max_existing))).cast("long")
    )


def sequence_within(
    df: DataFrame,
    seq_col: str,
    partition_col,
    order_cols: Sequence,
) -> DataFrame:
    """Add a 1-based ``seq_col`` that restarts for each ``partition_col`` value.

    Mirrors the ``v_SEQ_NBR`` reset-on-master-change logic in the report loads.
    """
    part = F.col(partition_col) if isinstance(partition_col, str) else partition_col
    w = Window.partitionBy(part).orderBy(*_order(order_cols))
    return df.withColumn(seq_col, F.row_number().over(w))


__all__ = ["generated_key", "surrogate_key", "sequence_within"]
