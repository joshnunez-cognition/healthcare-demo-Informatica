"""PySpark column helpers translating recurring Informatica expressions.

These mirror PowerCenter transformation-language functions used throughout the
FDA Leave mappings (``LPAD``, ``TO_CHAR``, the signed fixed-width amount
``DECODE`` blocks, the pay-period string builder, etc.).
"""

from __future__ import annotations

from pyspark.sql import Column
from pyspark.sql import functions as F


def lpad_num(col: Column, width: int, pad: str = "0") -> Column:
    """``LPAD(TO_CHAR(col), width, pad)`` for an integer-valued column."""
    return F.lpad(col.cast("string"), width, pad)


def pay_period_string(pp_end_year: Column, pp_num: Column) -> Column:
    """``PARAM_PP_END_YEAR || '-' || LPAD(PARAM_PP_NUM, 2, '0')``.

    Produces the 10-char calendar token written to the pay-period files, e.g.
    ``2019-14``.
    """
    return F.concat(pp_end_year.cast("string"), F.lit("-"), lpad_num(pp_num, 2))


def signed_amount(col: Column, width: int) -> Column:
    """Signed, zero-padded fixed-width money/hours field used by ``m_0200``.

    Reproduces::

        DECODE(TRUE,
          ISNULL(x), '+<zeros>.00',
          x < 0,     '-' || LPAD(TO_DECIMAL(x * -1, 2), width, '0'),
                     '+' || LPAD(TO_DECIMAL(x, 2),      width, '0'))

    ``width`` is the number of characters *after* the sign (6 or 8 in the
    source), always including the ``.`` and two decimals.  See the semantic-gap
    note in ``docs/pipelines/fda_leave.md`` about trailing-zero handling.
    """
    magnitude = F.format_number(F.abs(col.cast("decimal(18,2)")), 2)
    # format_number inserts thousands separators; the fixed-width file has none.
    magnitude = F.regexp_replace(magnitude, ",", "")
    padded = F.lpad(magnitude, width, "0")
    sign = F.when(col < 0, F.lit("-")).otherwise(F.lit("+"))
    default = F.concat(F.lit("+"), F.lpad(F.lit("0.00"), width, "0"))
    return F.when(col.isNull(), default).otherwise(F.concat(sign, padded))


def is_number(col: Column) -> Column:
    """``IS_NUMBER(col)`` -- true when the string is a valid (optionally signed) number."""
    trimmed = F.trim(col.cast("string"))
    return trimmed.rlike(r"^[+-]?(\d+(\.\d*)?|\.\d+)$")


def to_decimal_or_zero(col: Column) -> Column:
    """``IIF(NOT IS_NUMBER(x), 0, TO_DECIMAL(x))`` used by ``exp_Initial``."""
    return F.when(is_number(col), col.cast("decimal(18,0)")).otherwise(F.lit(0))


def current_pp_converted(curr_pp_end_year: Column, curr_pp_num: Column) -> Column:
    """``SUBSTR(TO_CHAR(CURR_PP_END_YEAR), 4, 1) || LPAD(TO_CHAR(CURR_PP_NUM), 2, '0')``.

    The single-digit-year + 2-digit pay-period token (``YPP``) compared against
    the value embedded in the inbound file name by ``exp_Validate_Parameters``.
    """
    year_digit = F.substring(curr_pp_end_year.cast("string"), 4, 1)
    return F.concat(year_digit, lpad_num(curr_pp_num, 2))
