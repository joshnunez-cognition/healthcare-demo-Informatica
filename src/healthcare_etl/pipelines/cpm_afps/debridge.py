"""Debridging the relational feeder table to the fixed-width feeder flat file.

Covers ``m_CPM_AFPS_0200_Debridge_To_FEEDER_FLAT`` (``SQ_HI_AFPS_FEEDER_TBL`` ->
``feeder_FEEDER_RECORD``).

The mapping is a straight column-for-column pass-through from the relational
``HI_AFPS_FEEDER_TBL`` (the "bridged" representation, one column per element)
onto the DFAS ``FEEDER_RECORD`` fixed-width flat file.  Migrating it means
serialising each feeder column into its fixed-width slot and concatenating the
slots into a single positional record - the "debridge" step.

Numeric slots are right-justified and zero-filled; text slots are
left-justified and space-filled, matching the DFAS feeder record convention.
"""

from __future__ import annotations

from typing import List, Sequence, Tuple

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import NumericType

from .schemas import FEEDER_FLAT_LAYOUT


def _fixed_width(df: DataFrame, name: str, width: int) -> Column:
    """Render ``name`` into a fixed ``width`` slot per the DFAS convention."""
    dtype = df.schema[name].dataType
    text = F.coalesce(F.col(name).cast("string"), F.lit(""))
    if isinstance(dtype, NumericType):
        text = F.regexp_replace(text, r"\.0$", "")
        return F.lpad(F.substring(text, 1, width), width, "0")
    return F.rpad(F.substring(text, 1, width), width, " ")


def debridge_to_flat(
    feeder: DataFrame,
    layout: Sequence[Tuple[str, int]] = FEEDER_FLAT_LAYOUT,
    order_by: str = "FFEEDER_SORT",
) -> DataFrame:
    """Serialise ``feeder`` rows into positional ``FEEDER_RECORD`` strings.

    Returns a DataFrame with a single ``FEEDER_RECORD`` column, preserving the
    upstream payment-type ordering when ``order_by`` is present.
    """
    slots: List[Column] = [_fixed_width(feeder, name, width) for name, width in layout]
    record = feeder.withColumn("FEEDER_RECORD", F.concat(*slots))
    if order_by in feeder.columns:
        record = record.orderBy(F.col(order_by).asc_nulls_last())
    return record.select("FEEDER_RECORD")


def feeder_record_length(layout: Sequence[Tuple[str, int]] = FEEDER_FLAT_LAYOUT) -> int:
    """Total positional width of the (representative) feeder record."""
    return sum(width for _, width in layout)
