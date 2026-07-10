"""Lookup joins (Informatica ``Lookup Procedure`` transforms).

The mappings use two connected lookups:

* ``PAY_PERIOD``   - keyed on ``CURR_PP_FLAG`` or ``PP_END_DTE``.
* ``PSEUDOSSN_TBL`` - keyed on ``PSEUDOSSN`` to recover the real ``SSN`` and
  employee attributes (``BUSINESS_UNIT``, ``EMPLID``, ``TK_NUM`` ...).

All lookups are "Use Any Value" on multiple match and unconnected rows keep the
driving row (left outer join) with null lookup outputs, so they are modelled as
broadcast left joins after de-duplicating the lookup source to one row per key.
"""
from __future__ import annotations

from typing import Optional, Sequence

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F


def _first_per_key(lookup_df: DataFrame, key_cols: Sequence[str]) -> DataFrame:
    """Collapse the lookup source to one deterministic row per key.

    Emulates "Lookup policy on multiple match = Use Any Value" while staying
    deterministic (orders by all columns so the chosen row is stable).
    """
    order_cols = [F.col(c) for c in lookup_df.columns]
    w = Window.partitionBy(*[F.col(c) for c in key_cols]).orderBy(*order_cols)
    return (
        lookup_df.withColumn("_rn", F.row_number().over(w))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )


def lookup_join(
    df: DataFrame,
    lookup_df: DataFrame,
    on_left: str,
    on_right: str,
    select_cols: Optional[Sequence[str]] = None,
    prefix: str = "",
) -> DataFrame:
    """Left-join ``df`` to a de-duplicated ``lookup_df`` on a single key.

    ``select_cols`` limits (and optionally ``prefix``-renames) the lookup output
    columns brought back; by default all non-key lookup columns are returned.
    """
    reduced = _first_per_key(lookup_df, [on_right])
    if select_cols is not None:
        keep = list(dict.fromkeys([on_right, *select_cols]))
        reduced = reduced.select(*[F.col(c) for c in keep])

    if prefix:
        for c in reduced.columns:
            if c != on_right:
                reduced = reduced.withColumnRenamed(c, f"{prefix}{c}")

    # Rename the lookup key to a temp name so it never collides with the driving
    # frame's key column, then drop it after the join.
    tmp_key = "_lkp_join_key"
    reduced = reduced.withColumnRenamed(on_right, tmp_key)
    joined = df.join(
        F.broadcast(reduced),
        df[on_left] == reduced[tmp_key],
        "left",
    )
    return joined.drop(tmp_key)


__all__ = ["lookup_join", "_first_per_key"]
