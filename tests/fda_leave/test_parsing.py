from healthcare_etl.pipelines.fda_leave import parsing
from healthcare_etl.pipelines.fda_leave.layouts import (
    FDA_OUTPUT_LAYOUT,
    TATRAN_INPUT_LAYOUT,
)


def _line(tk, emp, yr, pp, rt, data):
    return (
        f"{tk:<5}{emp:<9}{yr:<4}{pp:<2}{rt:<2}{data:<118}"
    )


def test_layout_offsets_and_lengths():
    assert TATRAN_INPUT_LAYOUT.record_length == 140
    assert TATRAN_INPUT_LAYOUT.field("FDA_DATA").offset == 22
    assert FDA_OUTPUT_LAYOUT.field("FDA_DATA").length == 114


def test_parse_fixed_width_splits_fields(spark):
    raw = spark.createDataFrame(
        [(_line("TK1", "EMP123456", "2019", "14", "02", "200|+000.00|"),)],
        ["value"],
    )
    parsed = parsing.parse_fixed_width(raw, TATRAN_INPUT_LAYOUT).collect()[0]
    assert parsed["FDA_TK_NO"] == "TK1"
    assert parsed["FDA_EMP_ID"] == "EMP123456"
    assert parsed["FDA_PP_YEAR"] == "2019"
    assert parsed["FDA_PP_NUM"] == "14"
    assert parsed["FDA_REC_TYPE"] == "02"
    assert parsed["FDA_DATA"] == "200|+000.00|"


def test_serialize_fixed_width_pads_to_layout(spark):
    df = spark.createDataFrame(
        [("TK1", "EMP123456", "2019", "14", "12", "200|")],
        ["FDA_TK_NO", "FDA_EMP_ID", "FDA_PP_YEAR", "FDA_PP_NUM", "FDA_REC_TYPE", "FDA_DATA"],
    )
    line = parsing.serialize_fixed_width(df, FDA_OUTPUT_LAYOUT).collect()[0]["value"]
    assert len(line) == FDA_OUTPUT_LAYOUT.record_length == 136
    assert line[0:5] == "TK1  "
    assert line[5:14] == "EMP123456"
    assert line[14:18] == "2019"
    assert line[18:20] == "14"
    assert line[20:22] == "12"
    assert line[22:26] == "200|"


def test_verify_header_ok_and_bad(spark):
    cols = ["FDA_TK_NO", "FDA_EMP_ID", "FDA_PP_YEAR", "FDA_PP_NUM", "FDA_REC_TYPE", "FDA_DATA"]
    good = spark.createDataFrame(
        [
            ("H", "E", "2019", "14", "01", "hdr"),
            ("D", "E", "2019", "14", "02", "det"),
            ("T", "E", "2019", "14", "99", "trl"),
        ],
        cols,
    )
    check = parsing.verify_header(good, TATRAN_INPUT_LAYOUT)
    assert check.ok
    assert check.message is None
    assert check.total_rows == 3

    missing_trailer = good.filter(good.FDA_REC_TYPE != "99")
    bad = parsing.verify_header(missing_trailer, TATRAN_INPUT_LAYOUT)
    assert not bad.ok
    assert "trailer" in bad.message
