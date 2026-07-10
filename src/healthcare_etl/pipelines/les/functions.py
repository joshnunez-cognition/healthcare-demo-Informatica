"""PySpark column helpers replicating the Informatica expression functions
used across the LES mappings (``IIF``, ``DECODE``, ``IS_NUMBER``, ``LTRIM``/
``RTRIM``, ``LPAD``, ``SUBSTR`` and the COBOL fixed-width numeric decode).

Keeping these in one place means the transformation modules read closely to the
original PowerCenter expressions.
"""
from __future__ import annotations


from pyspark.sql import Column
from pyspark.sql import functions as F


def col(value) -> Column:
    """Coerce a python scalar or column-name/Column into a ``Column``."""
    if isinstance(value, Column):
        return value
    return F.lit(value)


def iif(condition: Column, true_value, false_value=None) -> Column:
    """Informatica ``IIF(cond, a, b)`` (``b`` defaults to NULL)."""
    builder = F.when(condition, col(true_value))
    if false_value is None:
        return builder
    return builder.otherwise(col(false_value))


def decode_true(*pairs, default=None) -> Column:
    """Informatica ``DECODE(TRUE, cond1, v1, cond2, v2, ..., default)``.

    ``pairs`` is a flat sequence ``cond1, v1, cond2, v2, ...``.
    """
    if len(pairs) % 2 != 0:
        raise ValueError("decode_true expects condition/value pairs")
    builder = None
    for i in range(0, len(pairs), 2):
        cond, val = pairs[i], pairs[i + 1]
        builder = F.when(cond, col(val)) if builder is None else builder.when(cond, col(val))
    if builder is None:
        return col(default)
    return builder.otherwise(col(default)) if default is not None else builder


def is_number(column: Column) -> Column:
    """Informatica ``IS_NUMBER`` - true when the (trimmed) string is numeric."""
    trimmed = F.trim(column)
    return trimmed.rlike(r"^[+-]?\d*\.?\d+$")


def rtrim(column: Column) -> Column:
    return F.rtrim(column)


def ltrim(column: Column) -> Column:
    return F.ltrim(column)


def trim(column: Column) -> Column:
    return F.trim(column)


def lpad(column: Column, width: int, pad: str = "0") -> Column:
    return F.lpad(column, width, pad)


def substr(column: Column, start: int, length: int) -> Column:
    """Informatica ``SUBSTR`` (1-based start), mapped to Spark ``substring``."""
    return F.substring(column, start, length)


def concat_str(*cols) -> Column:
    return F.concat(*[col(c) for c in cols])


def to_integer(column: Column) -> Column:
    """Informatica ``TO_INTEGER`` - safe cast of a numeric string to long."""
    return F.trim(column).cast("long")


def coalesce_zero(column: Column) -> Column:
    return F.coalesce(column, F.lit(0))


def decode_cobol_number(raw: Column, scale: int, signed: bool) -> Column:
    """Decode a COBOL DISPLAY numeric fixed-width field into a ``double``.

    Synthetic/real fixtures store the value as (optionally sign-suffixed) digits;
    ``scale`` implied decimals are applied by dividing by ``10**scale``.  A
    trailing or leading ``-`` (or ``+``) sign is honoured.  Blank fields decode
    to NULL.
    """
    cleaned = F.trim(raw)
    is_blank = (cleaned == F.lit("")) | cleaned.isNull()
    sign = F.when(cleaned.rlike(r"[-]"), F.lit(-1)).otherwise(F.lit(1))
    digits = F.regexp_replace(cleaned, r"[^0-9]", "")
    numeric = F.when(digits == F.lit(""), F.lit(None).cast("double")).otherwise(
        digits.cast("double") * sign
    )
    if scale:
        numeric = numeric / F.lit(float(10 ** scale))
    return F.when(is_blank, F.lit(None).cast("double")).otherwise(numeric)


__all__ = [
    "col",
    "iif",
    "decode_true",
    "is_number",
    "rtrim",
    "ltrim",
    "trim",
    "lpad",
    "substr",
    "concat_str",
    "to_integer",
    "coalesce_zero",
    "decode_cobol_number",
]
