from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

from healthcare_etl.pipelines.fda_leave import insert_200
from healthcare_etl.pipelines.fda_leave.formatting import signed_amount


def _fmt(spark, value, width):
    schema = StructType([StructField("x", DoubleType(), True)])
    df = spark.createDataFrame([(value,)], schema)
    return df.select(signed_amount(F.col("x"), width).alias("f")).collect()[0]["f"]


def test_signed_amount_positive_negative_null(spark):
    assert _fmt(spark, 12.5, 6) == "+012.50"
    assert _fmt(spark, -3.25, 6) == "-003.25"
    assert _fmt(spark, None, 6) == "+000.00"
    assert _fmt(spark, None, 8) == "+00000.00"
    assert _fmt(spark, 1234.5, 8) == "+01234.50"


def _enriched(spark):
    return spark.createDataFrame(
        [("TK1", "E1", "2019", "14", 8.0, 100.25)],
        ["FDA_TK_NO", "FDA_EMP_ID", "FDA_PP_YEAR", "FDA_PP_NUM",
         "MER_ANN_LV_ACCRUAL_RT", "MER_ANN_LV_ACCRD_YTD"],
    )


def test_build_insert_200_rows_shape_and_seqs(spark):
    out = insert_200.build_insert_200_rows(_enriched(spark)).collect()
    assert len(out) == len(insert_200.RECORD_LAYOUT)
    assert all(r["FDA_REC_TYPE"] == "12" for r in out)
    assert all(r["FDA_EMP_ID"] == "E1" for r in out)
    seqs = {r["FDA_SEQ"] for r in out}
    assert 1001000 in seqs and 1001015 in seqs and 1001012 in seqs


def test_build_insert_200_rows_200_record_content(spark):
    out = insert_200.build_insert_200_rows(_enriched(spark)).collect()
    rec200 = next(r for r in out if r["FDA_SEQ"] == 1001000)
    # ACCRUAL_RT=8.0 (w6) -> +008.00 ; ACCRD_YTD=100.25 (w8) -> +00100.25 ; rest null.
    assert rec200["FDA_DATA"] == (
        "200|+008.00|+00100.25|+00000.00|+00000.00|+00000.00|+00000.00|+000.00|"
    )


def test_record_212_has_trailing_literal_suffix(spark):
    out = insert_200.build_insert_200_rows(_enriched(spark)).collect()
    rec212 = next(r for r in out if r["FDA_SEQ"] == 1001012)
    assert rec212["FDA_DATA"].endswith("|+000|+000|")


def test_filter_all_null_drops_rows_without_identifiers(spark):
    cols = ["FDA_EMP_ID", "MER_SSN", "PAD_SOC_SEC_NO", "DYD_SSN_1", "PYF_EYE_ID_1"]
    schema = StructType([StructField(c, StringType(), True) for c in cols])
    df = spark.createDataFrame(
        [("E1", "111", None, None, None), ("E2", None, None, None, None)],
        schema,
    )
    kept = insert_200.filter_all_null(df).collect()
    assert {r["FDA_EMP_ID"] for r in kept} == {"E1"}
