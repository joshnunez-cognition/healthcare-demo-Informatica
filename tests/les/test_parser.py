"""Fixed-width parser and record-type routing tests."""
from __future__ import annotations

from healthcare_etl.pipelines.les import parser
from healthcare_etl.pipelines.les.schema import get_layout


def test_record_marker_distinguishes_header_trailer_and_body(spark, make_record):
    header = make_record("EMP_REC_TYPE_0", {"RECORD_TYPE": "0", "PPD_END_DATE": "20240113"})
    emp = make_record("EMP_REC_TYPE_E", {"WS_EMP_REC_TYPE": "*E"})
    trailer = "2" + "000123".rjust(7, "0")  # count 123 in bytes 2..8
    df = parser.raw_records(spark, [header, emp, trailer])
    marked = parser.add_record_marker(df).orderBy("seq").collect()
    assert [r["record_marker"] for r in marked] == ["0", "*E", "2"]


def test_parse_header_fields(spark, make_record):
    header = make_record(
        "EMP_REC_TYPE_0",
        {"RECORD_TYPE": "0", "PPD_END_DATE": "20240113", "HEADER_LOC_ID": "ABC"},
    )
    df = parser.raw_records(spark, [header])
    parsed = parser.parse_marker(df, "0").collect()[0]
    assert parsed["RECORD_TYPE"] == "0"
    assert parsed["PPD_END_DATE"] == "20240113"
    assert parsed["HEADER_LOC_ID"] == "ABC"


def test_parse_numeric_cobol_field_applies_scale(spark, make_record):
    rec = make_record(
        "EMP_REC_TYPE_C",
        {"WS_CURR_REC_TYPE": "*C", "WS_CURR_ERN_NAME1": "REG PAY", "WS_CURR_AMT1": 1234.56},
    )
    df = parser.raw_records(spark, [rec])
    parsed = parser.parse_marker(df, "*C").collect()[0]
    assert parsed["WS_CURR_ERN_NAME1"] == "REG PAY"
    assert abs(parsed["WS_CURR_AMT1"] - 1234.56) < 1e-6


def test_route_records_splits_by_marker(spark, make_record):
    recs = [
        make_record("EMP_REC_TYPE_E", {"WS_EMP_REC_TYPE": "*E", "WS_EMP_LES_NUM": "1000001"}),
        make_record("EMP_REC_TYPE_C", {"WS_CURR_REC_TYPE": "*C", "WS_CURR_ERN_NAME1": "X"}),
        make_record("EMP_REC_TYPE_E", {"WS_EMP_REC_TYPE": "*E", "WS_EMP_LES_NUM": "1000002"}),
    ]
    df = parser.raw_records(spark, recs)
    routed = parser.route_records(df, ["*E", "*C"])
    assert routed["*E"].count() == 2
    assert routed["*C"].count() == 1


def test_primary_fields_exclude_redefines():
    layout = get_layout("EMP_REC_TYPE_C")
    primary_offsets = [f.offset for f in layout.primary_fields]
    assert len(primary_offsets) == len(set(primary_offsets))
