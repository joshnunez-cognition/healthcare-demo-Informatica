from __future__ import annotations

import pytest

from healthcare_etl.pipelines.cpm_afps import counts as C


@pytest.fixture
def feeder(spark):
    return spark.createDataFrame(
        [(100.0, 10.0), (200.0, 20.0)],
        "FBASE_PAY_AMOUNT double, FOT_PAY double",
    )


@pytest.fixture
def errors(spark):
    return spark.createDataFrame([("e1",), ("e2",), ("e3",)], "SOURCE_KEY string")


def test_summary_counts(feeder, errors):
    counts = C.summary_counts(feeder, errors)
    assert counts.feeder_records_read == 2
    assert counts.crossfoot_error_records == 3
    assert counts.gross_expend_record_count == 2


def test_counts_report_rows_and_order(spark, feeder, errors):
    counts = C.summary_counts(feeder, errors)
    rows = C.build_counts_report(spark, counts).collect()
    labelled = [(r["COUNT_DESCRIPTION"], r["COUNT_VALUE"]) for r in rows]
    assert labelled == [
        (" ", None),
        (C.FEEDER_RECORDS_READ, 2.0),
        (" ", None),
        (C.CROSSFOOT_RECORDS, 3.0),
        (" ", None),
        (C.GROSS_EXPEND_RECORD_COUNT, 2.0),
        (" ", None),
    ]


def test_gross_expend_total(feeder):
    assert C.gross_expend_total(feeder) == 330.0


def test_gross_expend_report_row(spark):
    df = C.build_gross_expend_report(spark, 330.0)
    row = df.head(1)[0]
    assert row["COUNT_DESCRIPTION"] == C.GROSS_EXPEND_TOTAL
    assert row["COUNT_VALUE"] == 330.0
