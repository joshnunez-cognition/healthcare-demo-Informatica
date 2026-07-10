from pyspark.sql import functions as F

from healthcare_etl.pipelines.fda_leave import output_file
from healthcare_etl.pipelines.fda_leave.layouts import FDA_OUTPUT_LAYOUT


def _conv(spark, data):
    df = spark.createDataFrame([(data,)], ["FDA_DATA"])
    return df.select(output_file.convert_minutes(F.col("FDA_DATA")).alias("d")).collect()[0]["d"]


def test_convert_minutes_replaces_quarter_hours(spark):
    assert _conv(spark, "203|+000.25|+000.50|+000.75|") == "203|+000.15|+000.30|+000.45|"


def test_convert_minutes_skips_215_records(spark):
    assert _conv(spark, "215|+000.25|") == "215|+000.25|"


def test_transform_output_orders_by_source_qualifier(spark):
    cols = [
        "FDA_BATCH_ID", "FDA_TK_NO", "FDA_EMP_ID", "FDA_PP_YEAR",
        "FDA_PP_NUM", "FDA_REC_TYPE", "FDA_SEQ", "FDA_DATA",
    ]
    df = spark.createDataFrame(
        [
            (1, "TK1", "E1", "2019", "14", "12", 1001002, "202|"),
            (1, "TK1", "E1", "2019", "14", "12", 1001000, "200|"),
            (1, "TK1", "E1", "2019", "14", "02", 3, "det"),
        ],
        cols,
    )
    seqs = [r["FDA_SEQ"] for r in output_file.transform_output(df).collect()]
    assert seqs == sorted(seqs)


def test_render_output_file_produces_fixed_width_lines(spark):
    cols = [
        "FDA_BATCH_ID", "FDA_TK_NO", "FDA_EMP_ID", "FDA_PP_YEAR",
        "FDA_PP_NUM", "FDA_REC_TYPE", "FDA_SEQ", "FDA_DATA",
    ]
    df = spark.createDataFrame(
        [(1, "TK1", "E1", "2019", "14", "02", 5, "203|+000.25|")], cols
    )
    line = output_file.render_output_file(df).collect()[0]["value"]
    assert len(line) == FDA_OUTPUT_LAYOUT.record_length
    # minutes converted in the rendered DATA segment.
    assert line[22:].startswith("203|+000.15|")
