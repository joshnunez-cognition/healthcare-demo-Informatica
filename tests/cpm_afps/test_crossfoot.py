from __future__ import annotations

from datetime import date, datetime

import pytest

from healthcare_etl.pipelines.cpm_afps.crossfoot import (
    detect_crossfoot_errors,
    find_discrepancies,
)

GROSS_SCHEMA = (
    "PP_END_YEAR int, PP_NUM int, EMPL_ID string, CAN string, TK_NO string, DIFF double"
)
PM3_SCHEMA = (
    "PP_END_YEAR int, PP_NUM int, PYF_REC_NO_PDT3 string, PYF_EYE_ID_PDT3 string, "
    "PYF_ACTUAL_AMT double, PYF_GEN_SEQ_ID int, PYF_PAY_DET_CD string, PYF_ADJ_DATE_EFF date"
)


@pytest.fixture
def gross_exp(spark):
    return spark.createDataFrame(
        [
            (2019, 13, "223456789", "91020004", "43", -50.0),  # discrepancy, matched
            (2019, 13, "323456789", "91020005", "44", 80.0),   # discrepancy, unmatched
            (2019, 13, "123456789", "91020003", "42", 0.0),    # balanced -> excluded
        ],
        GROSS_SCHEMA,
    )


@pytest.fixture
def pm3(spark):
    return spark.createDataFrame(
        [
            # matches DIFF (-50) exactly; two rows -> MIN(seq) chosen
            (2019, 13, "3", "223456789", -50.0, 7, "AB", date(2019, 6, 20)),
            (2019, 13, "3", "223456789", -50.0, 3, "AA", date(2019, 6, 21)),
            # wrong record type -> ignored
            (2019, 13, "1", "323456789", 80.0, 1, "ZZ", date(2019, 6, 20)),
        ],
        PM3_SCHEMA,
    )


def test_find_discrepancies_excludes_zero_diff(gross_exp):
    empl = {r["EMPL_ID"] for r in find_discrepancies(gross_exp).collect()}
    assert empl == {"223456789", "323456789"}


def test_matched_error_uses_min_seq_pay_detail_code(gross_exp, pm3):
    rows = {
        r["SOURCE_KEY"]: r
        for r in detect_crossfoot_errors(gross_exp, pm3, datetime(2019, 6, 27), 0).collect()
    }
    matched = rows["223456789"]
    assert matched["ERROR_CODE"].startswith("AA  ")  # MIN(seq)=3 -> AA
    assert "AMOUNT IS -50.00" in matched["ERROR_MESSAGE"]
    assert "223456789" in matched["ERROR_MESSAGE"]
    assert matched["CYCLE_ID"] == 0


def test_unmatched_discrepancy_still_emits_error(gross_exp, pm3):
    rows = {
        r["SOURCE_KEY"]: r
        for r in detect_crossfoot_errors(gross_exp, pm3, datetime(2019, 6, 27), 0).collect()
    }
    assert "323456789" in rows
    assert "NOT FOUND" in rows["323456789"]["ERROR_CODE"]
