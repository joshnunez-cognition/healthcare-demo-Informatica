"""Input/output helpers for the healthcare_etl runtime.

These functions isolate all *side effects* (reading from Oracle over JDBC,
reading/writing delimited and fixed-width files) so that domain pipeline modules
can keep their transformation logic pure and easily unit-testable. Nothing in
this module performs business transformations.

The legacy Informatica mappings sourced fixed-width and delimited extracts and
loaded Oracle tables; :func:`read_fixed_width`, :func:`read_delimited`, and
:func:`read_jdbc` are the migrated equivalents of those source/target adapters.
"""

from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from healthcare_etl.config import JdbcConfig


@dataclass(frozen=True)
class FixedWidthField:
    """Describes one field in a fixed-width record.

    ``start`` is the 0-based inclusive character offset and ``length`` the number
    of characters. These mirror the ``PHYSICALOFFSET`` / ``PHYSICALLENGTH``
    attributes found in the legacy Informatica source definitions.
    """

    name: str
    start: int
    length: int

    def __post_init__(self) -> None:
        if self.start < 0:
            raise ValueError(f"field {self.name!r}: start must be >= 0, got {self.start}")
        if self.length <= 0:
            raise ValueError(f"field {self.name!r}: length must be > 0, got {self.length}")

    @property
    def end(self) -> int:
        """0-based exclusive end offset."""
        return self.start + self.length


def read_jdbc(
    spark: SparkSession,
    jdbc: JdbcConfig,
    *,
    table: str | None = None,
    query: str | None = None,
) -> DataFrame:
    """Read an Oracle table or query into a DataFrame over JDBC.

    Exactly one of ``table`` or ``query`` must be provided. ``table`` may be a
    plain table name or a parenthesized subquery alias understood by Oracle.
    """
    if (table is None) == (query is None):
        raise ValueError("Provide exactly one of 'table' or 'query'")

    reader = spark.read.format("jdbc").option("url", jdbc.url)
    for key, value in jdbc.connection_properties().items():
        reader = reader.option(key, value)
    if query is not None:
        reader = reader.option("query", query)
    else:
        reader = reader.option("dbtable", table)
    return reader.load()


def write_jdbc(
    df: DataFrame,
    jdbc: JdbcConfig,
    *,
    table: str,
    mode: str = "append",
) -> None:
    """Write a DataFrame to an Oracle table over JDBC."""
    writer = df.write.format("jdbc").mode(mode).option("url", jdbc.url).option("dbtable", table)
    for key, value in jdbc.connection_properties().items():
        writer = writer.option(key, value)
    writer.save()


def read_delimited(
    spark: SparkSession,
    path: str,
    *,
    sep: str = ",",
    header: bool = True,
    schema: StructType | None = None,
    infer_schema: bool = False,
) -> DataFrame:
    """Read a delimited (CSV/pipe/tab) file into a DataFrame.

    When ``schema`` is omitted and ``infer_schema`` is false, every column is
    read as a string, preserving the raw extract exactly as the legacy flat-file
    sources did (transformation happens downstream).
    """
    reader = spark.read.option("header", str(header).lower()).option("sep", sep)
    if schema is not None:
        reader = reader.schema(schema)
    else:
        reader = reader.option("inferSchema", str(infer_schema).lower())
    return reader.csv(path)


def write_delimited(
    df: DataFrame,
    path: str,
    *,
    sep: str = ",",
    header: bool = True,
    mode: str = "overwrite",
) -> None:
    """Write a DataFrame to delimited files."""
    (df.write.mode(mode).option("header", str(header).lower()).option("sep", sep).csv(path))


def read_fixed_width(
    spark: SparkSession,
    path: str,
    fields: list[FixedWidthField],
    *,
    strip: bool = True,
) -> DataFrame:
    """Read a fixed-width text file into a DataFrame of string columns.

    Each line is loaded as a single ``value`` column and then sliced according
    to ``fields``. All output columns are strings; downstream transformations
    are responsible for typing and cleansing (keeping IO free of business
    logic). ``strip`` trims surrounding whitespace from each extracted value.
    """
    if not fields:
        raise ValueError("fields must not be empty")

    raw_schema = StructType([StructField("value", StringType(), True)])
    lines = spark.read.schema(raw_schema).text(path)

    columns = []
    for fld in fields:
        # Spark substring is 1-based and inclusive of length.
        col = F.substring(F.col("value"), fld.start + 1, fld.length)
        if strip:
            col = F.trim(col)
        columns.append(col.alias(fld.name))
    return lines.select(*columns)
