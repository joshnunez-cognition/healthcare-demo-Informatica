"""Schema-driven fixed-width / record-type parser for the LES input file.

The LES employee-detail file is a stream of 115-byte records.  The first
1-2 bytes are a record-type marker: ``0`` (header), ``2`` (trailer/count) and
``*E``/``*1``..``*6``/``*C``/``*D``/``*L``/``*M``/``*R``/``*T``/``*U`` for the
various employee record types.  The same physical bytes are interpreted with a
different copybook per marker, so parsing is always ``marker -> layout ->
substring extraction``.

Rows are expected to carry a deterministic ``seq`` ordering column (file order);
:func:`with_record_seq` adds one, and :func:`raw_records` builds an input frame
from python strings for tests.
"""
from __future__ import annotations

from typing import Iterable, Optional, Sequence

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from healthcare_etl.pipelines.les import functions as fn
from healthcare_etl.pipelines.les.record_layouts import RECORD_LENGTH
from healthcare_etl.pipelines.les.schema import (
    FieldSpec,
    RecordLayout,
    layout_for_marker,
)

LINE_COL = "line"
SEQ_COL = "seq"
MARKER_COL = "record_marker"


def raw_records(
    spark: SparkSession,
    lines: Sequence[str],
    line_col: str = LINE_COL,
    seq_col: str = SEQ_COL,
) -> DataFrame:
    """Build an input frame from ordered fixed-width ``lines`` (test helper).

    Each line is right-padded to :data:`RECORD_LENGTH` so short synthetic
    fixtures still parse.  The ``seq`` column preserves list order.
    """
    rows = [
        (i, line.ljust(RECORD_LENGTH)[:RECORD_LENGTH]) for i, line in enumerate(lines)
    ]
    schema = T.StructType(
        [
            T.StructField(seq_col, T.LongType(), False),
            T.StructField(line_col, T.StringType(), False),
        ]
    )
    return spark.createDataFrame(rows, schema)


def with_record_seq(df: DataFrame, seq_col: str = SEQ_COL) -> DataFrame:
    """Attach a monotonic file-order sequence if one is not already present."""
    if seq_col in df.columns:
        return df
    return df.withColumn(seq_col, F.monotonically_increasing_id())


def record_marker(line: Column) -> Column:
    """Compute the record-type marker for a raw line.

    Header (``0``) and trailer (``2``) are single-char markers; every other
    record type uses the 2-char ``*X`` marker.
    """
    first = F.substring(line, 1, 1)
    two = F.substring(line, 1, 2)
    return F.when(first.isin("0", "2"), first).otherwise(two)


def add_record_marker(
    df: DataFrame, line_col: str = LINE_COL, marker_col: str = MARKER_COL
) -> DataFrame:
    return df.withColumn(marker_col, record_marker(F.col(line_col)))


def _field_column(line: Column, field: FieldSpec) -> Column:
    raw = F.substring(line, field.offset + 1, field.length)
    if field.is_numeric:
        return fn.decode_cobol_number(raw, field.scale, field.signed).alias(field.name)
    return F.rtrim(raw).alias(field.name)


def parse_record(
    df: DataFrame,
    layout: RecordLayout,
    line_col: str = LINE_COL,
    keep: Optional[Iterable[str]] = None,
    include_redefines: bool = False,
) -> DataFrame:
    """Parse ``line_col`` into typed columns for ``layout``'s fields.

    Non-field columns listed in ``keep`` (e.g. ``seq``) are carried through.
    COBOL ``REDEFINES`` alias fields are excluded unless ``include_redefines``.
    """
    keep_cols = list(keep) if keep is not None else [
        c for c in (SEQ_COL, MARKER_COL) if c in df.columns
    ]
    fields = layout.fields if include_redefines else layout.primary_fields
    projected = [F.col(c) for c in keep_cols] + [
        _field_column(F.col(line_col), f) for f in fields
    ]
    return df.select(*projected)


def filter_marker(
    df: DataFrame, marker: str, line_col: str = LINE_COL
) -> DataFrame:
    """Keep only rows whose record-type marker equals ``marker``."""
    return df.filter(record_marker(F.col(line_col)) == F.lit(marker))


def parse_marker(
    df: DataFrame, marker: str, line_col: str = LINE_COL, **kwargs
) -> DataFrame:
    """Filter to ``marker`` rows and parse them with the matching layout."""
    layout = layout_for_marker(marker)
    if layout is None:
        raise KeyError(f"no layout for record marker {marker!r}")
    filtered = filter_marker(df, marker, line_col=line_col)
    return parse_record(filtered, layout, line_col=line_col, **kwargs)


def route_records(
    df: DataFrame, markers: Sequence[str], line_col: str = LINE_COL
) -> dict:
    """Split a raw frame into ``{marker: parsed_df}`` for the given markers."""
    return {m: parse_marker(df, m, line_col=line_col) for m in markers}


__all__ = [
    "LINE_COL",
    "SEQ_COL",
    "MARKER_COL",
    "raw_records",
    "with_record_seq",
    "record_marker",
    "add_record_marker",
    "parse_record",
    "filter_marker",
    "parse_marker",
    "route_records",
]
