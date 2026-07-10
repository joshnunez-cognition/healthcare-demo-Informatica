"""Typed access to the LES fixed-width record layouts.

Wraps the raw layout data in :data:`record_layouts.RECORD_LAYOUTS` with small
dataclasses and helpers used by the parser.  Each record type shares a common
115-byte physical record; the first field is a 1-2 char *record-type marker*
that selects which copybook layout applies (a COBOL ``REDEFINES`` of the same
bytes).
"""
from __future__ import annotations

from dataclasses import dataclass

from healthcare_etl.pipelines.les.record_layouts import (
    RECORD_LAYOUTS,
    RECORD_LENGTH,
    RECORD_TYPE_MARKERS,
)


@dataclass(frozen=True)
class FieldSpec:
    """A single fixed-width field within a record layout.

    ``kind`` is ``"string"`` or ``"number"``.  For numeric fields ``scale`` is
    the number of implied decimal places (COBOL ``V9(scale)``) and ``signed``
    indicates a COBOL ``S9`` signed field.
    """

    name: str
    offset: int
    length: int
    kind: str
    scale: int = 0
    picture: str | None = None
    signed: bool = False
    redefines: str | None = None

    @property
    def end(self) -> int:
        return self.offset + self.length

    @property
    def is_numeric(self) -> bool:
        return self.kind == "number"


@dataclass(frozen=True)
class RecordLayout:
    """The ordered field layout for one LES record type."""

    name: str
    marker: str
    source: str
    reclen: int
    fields: list[FieldSpec]

    def field(self, name: str) -> FieldSpec:
        for f in self.fields:
            if f.name == name:
                return f
        raise KeyError(f"{name!r} not in layout {self.name!r}")

    @property
    def primary_fields(self) -> list[FieldSpec]:
        """Fields that occupy distinct bytes (drops COBOL ``REDEFINES`` aliases).

        The first field with a given offset is kept; redefine aliases (e.g. the
        ``*_RDF`` string view of a numeric field) are returned separately via
        :attr:`redefine_fields`.
        """
        seen: set[int] = set()
        primary: list[FieldSpec] = []
        for f in self.fields:
            if f.offset in seen and f.redefines:
                continue
            seen.add(f.offset)
            primary.append(f)
        return primary

    @property
    def redefine_fields(self) -> list[FieldSpec]:
        primary_names = {f.name for f in self.primary_fields}
        return [f for f in self.fields if f.name not in primary_names]


def _build() -> dict[str, RecordLayout]:
    marker_by_layout = dict(RECORD_TYPE_MARKERS)
    layouts: dict[str, RecordLayout] = {}
    for name, raw in RECORD_LAYOUTS.items():
        fields = [
            FieldSpec(
                name=f["name"],
                offset=f["offset"],
                length=f["length"],
                kind=f["kind"],
                scale=f.get("scale", 0),
                picture=f.get("picture"),
                signed=f.get("signed", False),
                redefines=f.get("redefines"),
            )
            for f in raw["fields"]
        ]
        layouts[name] = RecordLayout(
            name=name,
            marker=marker_by_layout.get(name, ""),
            source=raw.get("source", ""),
            reclen=raw.get("reclen", RECORD_LENGTH),
            fields=fields,
        )
    return layouts


_LAYOUTS: dict[str, RecordLayout] = _build()
_BY_MARKER: dict[str, RecordLayout] = {
    lay.marker: lay for lay in _LAYOUTS.values() if lay.marker
}


def record_layouts() -> dict[str, RecordLayout]:
    """All record layouts keyed by copybook name (e.g. ``EMP_REC_TYPE_C``)."""
    return dict(_LAYOUTS)


def get_layout(name: str) -> RecordLayout:
    return _LAYOUTS[name]


def layout_for_marker(marker: str) -> RecordLayout | None:
    """Return the layout whose record-type marker matches ``marker``.

    Header (``0``) and trailer/count (``2``) records are matched on their first
    character only; all other record types use the full 2-char ``*X`` marker.
    """
    if marker in _BY_MARKER:
        return _BY_MARKER[marker]
    first = marker[:1]
    if first == "0":
        return _BY_MARKER.get("0")
    return None
