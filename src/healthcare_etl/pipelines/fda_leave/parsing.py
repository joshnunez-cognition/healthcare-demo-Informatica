"""Fixed-width parsing / serialisation for the TATRAN and FDA flat files."""

from __future__ import annotations

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from healthcare_etl.pipelines.fda_leave.layouts import FixedWidthLayout


def parse_fixed_width(df: DataFrame, layout: FixedWidthLayout, raw_col: str = "value") -> DataFrame:
    """Split a single raw-line column into the layout's fields.

    ``df`` must contain ``raw_col`` (one record per row, as read by
    ``spark.read.text``).  Values are ``SUBSTR``'d by 1-based offsets exactly
    like the Informatica flat-file reader and right-trimmed.
    """
    cols = [
        F.rtrim(F.substring(F.col(raw_col), field.offset + 1, field.length)).alias(field.name)
        for field in layout.fields
    ]
    return df.select(*cols)


def serialize_fixed_width(df: DataFrame, layout: FixedWidthLayout, out_col: str = "value") -> DataFrame:
    """Render layout fields back to one right-padded fixed-width line per row."""
    parts: list[Column] = [
        F.rpad(F.coalesce(F.col(field.name).cast("string"), F.lit("")), field.length, " ")
        for field in layout.fields
    ]
    return df.select(F.concat(*parts).alias(out_col))


def verify_header(df: DataFrame, layout: FixedWidthLayout) -> "HeaderCheck":
    """Validate presence/consistency of the ``01`` header and ``99`` trailer.

    ITAS TATRAN files carry a single ``01`` header record and a single ``99``
    trailer record.  Returns a :class:`HeaderCheck` describing what was found;
    callers decide whether to abort (mirrors ``exp_Validate_Parameters``).
    """
    from healthcare_etl.pipelines.fda_leave.layouts import (
        REC_TYPE_HEADER,
        REC_TYPE_TRAILER,
    )

    counts: dict[str, int] = {
        row["FDA_REC_TYPE"]: row["count"]
        for row in df.groupBy("FDA_REC_TYPE").count().collect()
    }
    return HeaderCheck(
        header_count=int(counts.get(REC_TYPE_HEADER, 0)),
        trailer_count=int(counts.get(REC_TYPE_TRAILER, 0)),
        total_rows=int(sum(counts.values())),
    )


class HeaderCheck:
    """Result of :func:`verify_header`."""

    def __init__(self, header_count: int, trailer_count: int, total_rows: int) -> None:
        self.header_count = header_count
        self.trailer_count = trailer_count
        self.total_rows = total_rows

    @property
    def ok(self) -> bool:
        return self.header_count == 1 and self.trailer_count == 1

    @property
    def message(self) -> str | None:
        if self.header_count != 1:
            return f"Expected exactly 1 header (01) record, found {self.header_count}"
        if self.trailer_count != 1:
            return f"Expected exactly 1 trailer (99) record, found {self.trailer_count}"
        return None

    def __repr__(self) -> str:  # pragma: no cover - debugging aid
        return (
            f"HeaderCheck(header={self.header_count}, trailer={self.trailer_count}, "
            f"total={self.total_rows}, ok={self.ok})"
        )
