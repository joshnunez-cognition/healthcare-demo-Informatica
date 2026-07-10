"""Router transform: split records into good and bad (error) streams.

The detail loads route through ``rtr_GOOD_BAD_RECORDS`` whose groups are:

* ``GOOD_RECORDS`` - ``TRUE``  (all rows flow to the primary target), and
* ``BAD_RECORDS``  - ``ERROR_FLAG = TRUE`` (error rows flow to an error target).

An Informatica router evaluates each group independently, so a row flagged as an
error appears in *both* streams (all rows are "good", errored rows are also
"bad").  :func:`route_good_bad` reproduces that semantics.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Optional

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

ERROR_FLAG_COL = "ERROR_FLAG"


@dataclass(frozen=True)
class RouterOutput:
    """Result of a good/bad router split."""

    good: DataFrame
    bad: DataFrame


def route_good_bad(
    df: DataFrame,
    error_condition: Optional[Column] = None,
    error_flag_col: str = ERROR_FLAG_COL,
) -> RouterOutput:
    """Split ``df`` into ``GOOD_RECORDS`` (all rows) and ``BAD_RECORDS``.

    ``error_condition`` selects the bad rows; when omitted, a boolean/flag column
    named ``error_flag_col`` is used (``ERROR_FLAG = TRUE``).
    """
    if error_condition is None:
        if error_flag_col not in df.columns:
            raise ValueError(
                f"no error_condition and column {error_flag_col!r} is absent"
            )
        error_condition = F.col(error_flag_col) == F.lit(True)
    good = df
    bad = df.filter(error_condition)
    return RouterOutput(good=good, bad=bad)


__all__ = ["RouterOutput", "route_good_bad", "ERROR_FLAG_COL"]
