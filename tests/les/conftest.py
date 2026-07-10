"""Shared fixtures for the LES pipeline tests.

Provides a session-scoped local ``SparkSession`` and a small helper for building
synthetic fixed-width records from a record layout so tests never depend on real
data files.  (If the shared packaging layer later supplies its own ``spark``
fixture, this local one is simply overridden by pytest's nearest-conftest rule.)
"""
from __future__ import annotations

from typing import Dict

import pytest

from healthcare_etl.pipelines.les.record_layouts import RECORD_LENGTH
from healthcare_etl.pipelines.les.schema import RecordLayout, get_layout


@pytest.fixture(scope="session")
def spark():
    from pyspark.sql import SparkSession

    session = (
        SparkSession.builder.master("local[1]")
        .appName("les-tests")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


def _encode_field(layout: RecordLayout, name: str, value) -> str:
    field = layout.field(name)
    if value is None:
        return " " * field.length
    if field.is_numeric:
        negative = value < 0
        scaled = int(round(abs(float(value)) * (10 ** field.scale)))
        digits = str(scaled)
        width = field.length - (1 if negative else 0)
        text = ("-" if negative else "") + digits.rjust(width, "0")
        return text[: field.length].rjust(field.length, "0" if not negative else " ")
    return str(value).ljust(field.length)[: field.length]


def build_record(layout_name: str, values: Dict[str, object]) -> str:
    """Assemble a 115-byte fixed-width record for ``layout_name``.

    ``values`` maps field names to python values; unset fields are blank
    (spaces).  Numeric fields are encoded as zero-padded implied-decimal digits
    so they round-trip through the parser.
    """
    layout = get_layout(layout_name)
    buf = [" "] * RECORD_LENGTH
    for field in layout.primary_fields:
        if field.name not in values:
            continue
        encoded = _encode_field(layout, field.name, values[field.name])
        buf[field.offset : field.offset + field.length] = list(encoded)
    return "".join(buf)[:RECORD_LENGTH]


@pytest.fixture
def make_record():
    return build_record
