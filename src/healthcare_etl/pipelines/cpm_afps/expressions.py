"""Reusable column helpers that mirror Informatica PowerCenter functions.

The CPM_AFPS mappings lean heavily on a handful of Informatica expression
functions (``LPAD``, ``DECODE``, ``IIF``, ``SUBSTR``, ``REPLACESTR`` ...).  These
helpers translate those functions into pure Spark ``Column`` expressions so the
migrated transforms read closely to the original expressions extracted from the
``XML/CPM_AFPS`` PowerCenter export.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence

from pyspark.sql import Column
from pyspark.sql import functions as F


def lpad_num(col: Column, length: int, pad: str = "0") -> Column:
    """Informatica ``LPAD(TO_CHAR(col), length, pad)``.

    Numeric inputs are rendered without a trailing ``.0`` before padding, which
    matches PowerCenter's ``TO_CHAR`` behaviour for integral decimals.
    """
    as_text = F.regexp_replace(col.cast("string"), r"\.0$", "")
    return F.lpad(as_text, length, pad)


def decode(col: Column, mapping: Mapping[str, str], default: str) -> Column:
    """Informatica ``DECODE(col, k1, v1, k2, v2, ..., default)``."""
    expr = F.lit(default)
    # Build from the last pair backwards so earlier pairs take precedence.
    for key, value in reversed(list(mapping.items())):
        expr = F.when(col == F.lit(key), F.lit(value)).otherwise(expr)
    return expr


def iif(condition: Column, true_value: Column, false_value: Column) -> Column:
    """Informatica ``IIF(condition, true_value, false_value)``."""
    return F.when(condition, true_value).otherwise(false_value)


def nvl_space(col: Column) -> Column:
    """Informatica ``IIF(ISNULL(col), ' ', col)`` used for the ORG_* filler fields."""
    return F.when(col.isNull(), F.lit(" ")).otherwise(col)


def mask_ssn(empl_id: Column) -> Column:
    """Informatica ``'XXX-XX-' || SUBSTR(EMPL_ID, 6, 4)`` pseudo-SSN masking."""
    return F.concat(F.lit("XXX-XX-"), F.substring(empl_id, 6, 4))


def sum_columns(columns: Sequence[str]) -> Column:
    """Null-safe additive fold over a set of numeric columns.

    PowerCenter treats a NULL operand in ``a + b`` as NULL, but the CPM_AFPS
    money columns are ``NOT NULL`` with a zero default; ``coalesce(col, 0)`` keeps
    the migrated aggregation robust to sparse synthetic fixtures.
    """
    if not columns:
        return F.lit(0.0)
    total = F.coalesce(F.col(columns[0]), F.lit(0.0)).cast("double")
    for name in columns[1:]:
        total = total + F.coalesce(F.col(name), F.lit(0.0)).cast("double")
    return total


def sum_agg(columns: Sequence[str]) -> Column:
    """Aggregate equivalent of :func:`sum_columns` (``SUM(a)+SUM(b)+...``)."""
    if not columns:
        return F.lit(0.0)
    total = F.sum(F.coalesce(F.col(columns[0]), F.lit(0.0)))
    for name in columns[1:]:
        total = total + F.sum(F.coalesce(F.col(name), F.lit(0.0)))
    return total
