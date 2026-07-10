"""``m_0300_PM_FDA_Create_Output_File`` -- build the outbound FDA flat file.

* ``SQ_HI_PM_FDA_TATRAN_TBL`` reads the staged rows ordered by
  ``FDA_BATCH_ID, FDA_TK_NO, FDA_EMP_ID, FDA_PP_YEAR, FDA_PP_NUM,
  FDA_REC_TYPE, FDA_SEQ``.
* ``exp_Convert_Minutes_REPLACESTR`` converts decimal-hour fractions to minutes
  for every record *except* ``215``.
* The rows are serialised to the fixed-width :data:`FDA_OUTPUT_LAYOUT`.
"""

from __future__ import annotations

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from healthcare_etl.pipelines.fda_leave.layouts import FDA_OUTPUT_LAYOUT
from healthcare_etl.pipelines.fda_leave.parsing import serialize_fixed_width

OUTPUT_ORDER = (
    "FDA_BATCH_ID",
    "FDA_TK_NO",
    "FDA_EMP_ID",
    "FDA_PP_YEAR",
    "FDA_PP_NUM",
    "FDA_REC_TYPE",
    "FDA_SEQ",
)

# ``.25|`` -> ``.15|``, ``.50|`` -> ``.30|``, ``.75|`` -> ``.45|``.
_MINUTE_REPLACEMENTS = (("0.25|", "0.15|"), ("0.50|", "0.30|"), ("0.75|", "0.45|"))
# The source uses '.25|' etc.; guard with the leading digit boundary via replace.
_MINUTE_PAIRS = ((".25|", ".15|"), (".50|", ".30|"), (".75|", ".45|"))


def convert_minutes(data_col: Column) -> Column:
    """Reproduce the ``REPLACESTR`` chain, skipping ``215`` records.

    ``IIF(SUBSTR(FDA_DATA,1,3) != '215', <replacements>, FDA_DATA)``.  The
    replacements convert quarter-hour decimals to sexagesimal minutes so the
    downstream leave system reads e.g. ``.25`` hours as ``.15`` (15 minutes).
    """
    converted = data_col
    for src, dst in _MINUTE_PAIRS:
        converted = F.replace(converted, F.lit(src), F.lit(dst))
    is_215 = F.substring(data_col, 1, 3) == F.lit("215")
    return F.when(is_215, data_col).otherwise(converted)


def transform_output(df: DataFrame) -> DataFrame:
    """Apply minute conversion and the source-qualifier ordering."""
    order = [c for c in OUTPUT_ORDER if c in df.columns]
    return df.withColumn("FDA_DATA", convert_minutes(F.col("FDA_DATA"))).orderBy(*order)


def render_output_file(df: DataFrame) -> DataFrame:
    """Serialise transformed rows to fixed-width lines (:data:`FDA_OUTPUT_LAYOUT`)."""
    return serialize_fixed_width(transform_output(df), FDA_OUTPUT_LAYOUT)
