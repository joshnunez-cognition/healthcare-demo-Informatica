"""Flat-file layouts extracted from ``XML/FDA_Leave``.

Both the inbound TATRAN file and the outbound FDA file are *fixed width*,
line-sequential ASCII files (Informatica ``FLATFILE DELIMITED="NO"
LINESEQUENTIAL="YES"``).  The field boundaries below come directly from the
``SOURCEFIELD``/``TARGETFIELD`` ``PHYSICALOFFSET``/``PHYSICALLENGTH`` and
``PRECISION`` attributes in the repository export.
"""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class Field:
    """A single fixed-width field: ``name`` occupying ``length`` bytes at ``offset``."""

    name: str
    offset: int
    length: int

    @property
    def end(self) -> int:
        return self.offset + self.length


@dataclass(frozen=True)
class FixedWidthLayout:
    """An ordered collection of :class:`Field` describing one record layout."""

    name: str
    fields: tuple[Field, ...]

    @property
    def record_length(self) -> int:
        return max((f.end for f in self.fields), default=0)

    def field(self, name: str) -> Field:
        for f in self.fields:
            if f.name == name:
                return f
        raise KeyError(f"{name!r} not in layout {self.name!r}")

    def names(self) -> list[str]:
        return [f.name for f in self.fields]


# --- Inbound ITAS/TATRAN flat file: SOURCE ``HI_PM_FDA_TATRAN_FLAT`` ---------
# TK_NO(5) EMP_ID(9) PP_YEAR(4) PP_NUM(2) REC_TYPE(2) DATA(118) => 140 bytes.
TATRAN_INPUT_LAYOUT = FixedWidthLayout(
    name="HI_PM_FDA_TATRAN_FLAT",
    fields=(
        Field("FDA_TK_NO", 0, 5),
        Field("FDA_EMP_ID", 5, 9),
        Field("FDA_PP_YEAR", 14, 4),
        Field("FDA_PP_NUM", 18, 2),
        Field("FDA_REC_TYPE", 20, 2),
        Field("FDA_DATA", 22, 118),
    ),
)

# --- Outbound FDA flat file: TARGET ``HI_PM_FDA_TATRAN_FLAT`` -----------------
# Identical header layout; the DATA field is 114 bytes on output (the four
# minutes-converted trailing bytes of the 118-byte staged value are dropped by
# the fixed-width target definition).
FDA_OUTPUT_LAYOUT = FixedWidthLayout(
    name="HI_PM_FDA_TATRAN_FLAT_OUT",
    fields=(
        Field("FDA_TK_NO", 0, 5),
        Field("FDA_EMP_ID", 5, 9),
        Field("FDA_PP_YEAR", 14, 4),
        Field("FDA_PP_NUM", 18, 2),
        Field("FDA_REC_TYPE", 20, 2),
        Field("FDA_DATA", 22, 114),
    ),
)

# Header/detail record-type codes as seen in the TATRAN file.
REC_TYPE_HEADER = "01"
REC_TYPE_LEAVE = "02"
REC_TYPE_TRAILER = "99"
# Record type stamped onto generated 200-series (leave-balance) rows.
REC_TYPE_GENERATED = "12"
