"""Header and trailer/record-count validation tests."""
from __future__ import annotations

import pytest

from healthcare_etl.pipelines.les import parser, validation


def _pay_period_df(spark):
    return spark.createDataFrame(
        [
            ("2024-01-13", 2024, 1, "Y"),
            ("2023-12-30", 2023, 26, "N"),
        ],
        ["PP_END_DTE", "PP_END_YEAR", "PP_NUM", "CURR_PP_FLAG"],
    )


def _trailer(count: int) -> str:
    return "2" + str(count).rjust(7, "0")


def test_record_count_matches(spark, make_record):
    lines = [
        make_record("EMP_REC_TYPE_0", {"RECORD_TYPE": "0", "PPD_END_DATE": "20240113"}),
        make_record("EMP_REC_TYPE_E", {"WS_EMP_REC_TYPE": "*E"}),
        make_record("EMP_REC_TYPE_E", {"WS_EMP_REC_TYPE": "*E"}),
        _trailer(2),
    ]
    df = parser.raw_records(spark, lines)
    result = validation.verify_record_counts(df).collect()[0]
    assert result["actual_count"] == 2
    assert result["declared_count"] == 2
    assert result["counts_match"] is True


def test_record_count_mismatch_is_flagged(spark, make_record):
    lines = [
        make_record("EMP_REC_TYPE_0", {"RECORD_TYPE": "0", "PPD_END_DATE": "20240113"}),
        make_record("EMP_REC_TYPE_E", {"WS_EMP_REC_TYPE": "*E"}),
        _trailer(5),
    ]
    df = parser.raw_records(spark, lines)
    result = validation.verify_record_counts(df).collect()[0]
    assert result["actual_count"] == 1
    assert result["declared_count"] == 5
    assert result["counts_match"] is False


def test_verify_header_current_pay_period(spark, make_record):
    lines = [make_record("EMP_REC_TYPE_0", {"RECORD_TYPE": "0", "PPD_END_DATE": "20240113"})]
    df = parser.raw_records(spark, lines)
    row = validation.verify_header(df, _pay_period_df(spark)).collect()[0]
    assert row["date_valid"] is True
    assert row["pp_matches"] is True


def test_verify_header_out_of_period(spark, make_record):
    lines = [make_record("EMP_REC_TYPE_0", {"RECORD_TYPE": "0", "PPD_END_DATE": "20231230"})]
    df = parser.raw_records(spark, lines)
    row = validation.verify_header(df, _pay_period_df(spark)).collect()[0]
    assert row["date_valid"] is True
    assert row["pp_matches"] is False


def test_abort_on_errors_raises_on_mismatch(spark, make_record):
    lines = [
        make_record("EMP_REC_TYPE_0", {"RECORD_TYPE": "0", "PPD_END_DATE": "20240113"}),
        make_record("EMP_REC_TYPE_E", {"WS_EMP_REC_TYPE": "*E"}),
        _trailer(9),
    ]
    df = parser.raw_records(spark, lines)
    header_check = validation.verify_header(df, _pay_period_df(spark))
    count_check = validation.verify_record_counts(df)
    with pytest.raises(validation.ValidationError):
        validation.abort_on_errors(header_check, count_check)


def test_abort_on_errors_passes_when_valid(spark, make_record):
    lines = [
        make_record("EMP_REC_TYPE_0", {"RECORD_TYPE": "0", "PPD_END_DATE": "20240113"}),
        make_record("EMP_REC_TYPE_E", {"WS_EMP_REC_TYPE": "*E"}),
        _trailer(1),
    ]
    df = parser.raw_records(spark, lines)
    header_check = validation.verify_header(df, _pay_period_df(spark))
    count_check = validation.verify_record_counts(df)
    validation.abort_on_errors(header_check, count_check)  # no raise
