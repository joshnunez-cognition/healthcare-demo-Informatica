"""Parse fixed-width PseudoSSN flat-file lines into typed DataFrames and
classify header / trailer / detail records.

Record typing mirrors ``exp_Determine_Record_Type``:
    SUBSTR(SSN,1,6) = 'HEADER' -> H
    SUBSTR(SSN,1,7) = 'TRAILER' -> T
    otherwise                   -> D
"""

from __future__ import annotations

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from .layouts import FileKind, FixedField, fields_for

HEADER = "H"
TRAILER = "T"
DETAIL = "D"


def raw_schema() -> StructType:
    return StructType([StructField("_raw", StringType(), True)])


def lines_to_df(spark: SparkSession, lines: list[str]) -> DataFrame:
    """Build a single-column ``_raw`` DataFrame from raw record strings."""
    rows = [(line,) for line in lines]
    return spark.createDataFrame(rows, schema=raw_schema())


def _slice(field: FixedField) -> Column:
    # Spark substring is 1-based; RTRIM only (fixed-width right padding) so a
    # leading-space sentinel is preserved where the legacy code used LTRIM.
    return F.rtrim(F.substring(F.col("_raw"), field.offset + 1, field.length))


def split_fields(df: DataFrame, kind: FileKind) -> DataFrame:
    """Explode the raw record into one trimmed string column per field."""
    cols = [_slice(f).alias(f.name) for f in fields_for(kind)]
    source_row_id = (
        F.col("_source_row_id")
        if "_source_row_id" in df.columns
        else F.monotonically_increasing_id()
    )
    return df.select("_raw", source_row_id.alias("_source_row_id"), *cols)


def record_type_flag() -> Column:
    ssn = F.col("SSN")
    return (
        F.when(F.substring(ssn, 1, 6) == F.lit("HEADER"), F.lit(HEADER))
        .when(F.substring(ssn, 1, 7) == F.lit("TRAILER"), F.lit(TRAILER))
        .otherwise(F.lit(DETAIL))
    )


def with_record_type(df: DataFrame, kind: FileKind) -> DataFrame:
    """Return field columns plus a ``RECORD_TYPE_FLAG`` column."""
    return split_fields(df, kind).withColumn("RECORD_TYPE_FLAG", record_type_flag())


def is_valued_detail() -> Column:
    """Detail record whose SSN field is non-blank (legacy ``'R'`` exclusion)."""
    return (F.col("RECORD_TYPE_FLAG") == DETAIL) & (F.length(F.trim(F.col("SSN"))) > 0)


def header_date_string(kind: FileKind) -> Column:
    """Header date text in ``YYYY-MM-DD`` form.

    Main file: SUBSTR(CAN_CD,1,8) || SUBSTR(PSEUDO_SSN,1,2)
    SDA file:  SUBSTR(SSN,8,2)   || SUBSTR(CAN_CD,1,8)
    """
    if kind == FileKind.SDA:
        return F.concat(
            F.substring(F.col("SSN"), 8, 2), F.substring(F.col("CAN_CD"), 1, 8)
        )
    return F.concat(
        F.substring(F.col("CAN_CD"), 1, 8), F.substring(F.col("PSEUDO_SSN"), 1, 2)
    )


def trailer_count_string() -> Column:
    """Trailer record count text: SUBSTR(CAN_CD,1,6)."""
    return F.substring(F.col("CAN_CD"), 1, 6)
