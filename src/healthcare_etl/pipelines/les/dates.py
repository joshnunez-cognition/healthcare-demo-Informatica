"""Date-parsing helpers matching the Informatica ``SUBSTR``/``TO_DATE`` idioms.

The LES record types store dates as fixed-width numeric strings:

* header pay-period end date - ``YYYYMMDD`` (see :mod:`validation`), and
* detail dates - ``MMDDYY`` reformatted to ``MM/DD/RR`` before ``TO_DATE``.

Each helper returns NULL for an unparseable/blank value, mirroring the
``IIF(IS_DATE(...), TO_DATE(...))`` guard used throughout the mappings.
"""
from __future__ import annotations

from pyspark.sql import Column
from pyspark.sql import functions as F


def to_date_mmddrr(field: Column) -> Column:
    """Parse a 6-char ``MMDDYY`` field (2-digit year) into a Spark ``date``.

    Reproduces ``SUBSTR(x,1,2) || '/' || SUBSTR(x,3,2) || '/' || SUBSTR(x,5,2)``
    then ``TO_DATE(..., 'MM/DD/RR')``.
    """
    mmddrr = F.concat_ws(
        "/",
        F.substring(field, 1, 2),
        F.substring(field, 3, 2),
        F.substring(field, 5, 2),
    )
    return F.to_date(mmddrr, "MM/dd/yy")


def to_date_yyyymmdd(field: Column) -> Column:
    """Parse an ``YYYYMMDD`` field into a Spark ``date`` (NULL if invalid)."""
    return F.to_date(F.substring(field, 1, 8), "yyyyMMdd")


__all__ = ["to_date_mmddrr", "to_date_yyyymmdd"]
