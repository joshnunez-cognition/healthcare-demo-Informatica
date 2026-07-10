"""Tests for healthcare_etl.io.

Exercises the delimited and fixed-width helpers against a local SparkSession
using temporary files. No Oracle/JDBC connection is required: the JDBC helpers'
argument validation is tested without contacting a database.
"""

from __future__ import annotations

import pytest

from healthcare_etl.config import JdbcConfig
from healthcare_etl.io import (
    FixedWidthField,
    read_delimited,
    read_fixed_width,
    read_jdbc,
    write_delimited,
)

pytestmark = pytest.mark.spark


def test_fixed_width_field_validation() -> None:
    with pytest.raises(ValueError, match="start"):
        FixedWidthField(name="ssn", start=-1, length=9)
    with pytest.raises(ValueError, match="length"):
        FixedWidthField(name="ssn", start=0, length=0)
    fld = FixedWidthField(name="ssn", start=0, length=9)
    assert fld.end == 9


def test_read_delimited_default_string_columns(spark, tmp_path) -> None:
    csv = tmp_path / "extract.csv"
    csv.write_text("ssn,amount\n123456789,100\n987654321,200\n")
    df = read_delimited(spark, str(csv), sep=",", header=True)
    assert df.columns == ["ssn", "amount"]
    assert dict(df.dtypes)["amount"] == "string"
    rows = {r["ssn"]: r["amount"] for r in df.collect()}
    assert rows == {"123456789": "100", "987654321": "200"}


def test_read_delimited_custom_separator(spark, tmp_path) -> None:
    psv = tmp_path / "extract.psv"
    psv.write_text("a|b\n1|2\n")
    df = read_delimited(spark, str(psv), sep="|", header=True)
    assert df.collect()[0].asDict() == {"a": "1", "b": "2"}


def test_write_then_read_delimited_roundtrip(spark, tmp_path) -> None:
    src = tmp_path / "in.csv"
    src.write_text("k,v\nx,1\ny,2\n")
    df = read_delimited(spark, str(src))
    out = tmp_path / "out"
    write_delimited(df, str(out), sep=",", header=True, mode="overwrite")
    reread = read_delimited(spark, str(out))
    rows = {r["k"]: r["v"] for r in reread.collect()}
    assert rows == {"x": "1", "y": "2"}


def test_read_fixed_width_slices_and_trims(spark, tmp_path) -> None:
    # cols: ssn (0-8, len 9), name (9-18, len 10 padded)
    data = tmp_path / "fixed.txt"
    data.write_text("123456789JOHN      \n987654321JANE      \n")
    fields = [
        FixedWidthField(name="ssn", start=0, length=9),
        FixedWidthField(name="name", start=9, length=10),
    ]
    df = read_fixed_width(spark, str(data), fields)
    assert df.columns == ["ssn", "name"]
    rows = {r["ssn"]: r["name"] for r in df.collect()}
    assert rows == {"123456789": "JOHN", "987654321": "JANE"}


def test_read_fixed_width_without_strip_preserves_padding(spark, tmp_path) -> None:
    data = tmp_path / "fixed.txt"
    data.write_text("JOHN  \n")
    fields = [FixedWidthField(name="name", start=0, length=6)]
    df = read_fixed_width(spark, str(data), fields, strip=False)
    assert df.collect()[0]["name"] == "JOHN  "


def test_read_fixed_width_requires_fields(spark, tmp_path) -> None:
    data = tmp_path / "fixed.txt"
    data.write_text("x\n")
    with pytest.raises(ValueError, match="fields must not be empty"):
        read_fixed_width(spark, str(data), [])


def test_read_jdbc_requires_exactly_one_source(spark) -> None:
    jdbc = JdbcConfig(url="jdbc:oracle:thin:@//h:1521/S", user="u", password="p")
    with pytest.raises(ValueError, match="exactly one"):
        read_jdbc(spark, jdbc)
    with pytest.raises(ValueError, match="exactly one"):
        read_jdbc(spark, jdbc, table="t", query="select 1 from dual")
