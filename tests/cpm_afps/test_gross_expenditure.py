from __future__ import annotations

import pytest

from healthcare_etl.pipelines.cpm_afps.gross_expenditure import (
    compute_gross_expenditure,
)

SCHEMA = (
    "FFISCAL_YEAR string, FAGY string, FACCT_PT string, FSERIAL string, "
    "FSOC_SEC_NO string, FTIME_KEEPER_NO string, "
    "FBASE_PAY_AMOUNT double, FFEDERAL_TAX_DED double, "
    "FEARNED_INCOME_PAY double, FNET_PAY double"
)


@pytest.fixture
def feeder(spark):
    return spark.createDataFrame(
        [
            # balanced: 1000 - 200 = 800 == net -> DIFF 0
            ("9", "1", "02", "0003", "123456789", "42", 1000.0, 200.0, 0.0, 800.0),
            # unbalanced: expected 800 but net is 750 -> DIFF -50
            ("9", "1", "02", "0004", "223456789", "43", 1000.0, 200.0, 0.0, 750.0),
        ],
        SCHEMA,
    )


def test_can_and_empl_id_are_assembled(feeder):
    rows = {r["EMPL_ID"]: r for r in compute_gross_expenditure(feeder, 2019, 13).collect()}
    assert rows["123456789"]["CAN"] == "91020003"
    assert rows["123456789"]["PP_END_YEAR"] == 2019
    assert rows["123456789"]["PP_NUM"] == 13


def test_add_and_subtract_totals(feeder):
    row = compute_gross_expenditure(feeder, 2019, 13).collect()[0]
    assert row["CHECK_TOT_ADD"] == 1000.0
    assert row["CHECK_TOT_SUBTRACT"] == 200.0
    assert row["TEST_NET"] == 800.0


def test_diff_zero_for_balanced_and_nonzero_for_unbalanced(feeder):
    diffs = {r["EMPL_ID"]: r["DIFF"] for r in compute_gross_expenditure(feeder, 2019, 13).collect()}
    assert diffs["123456789"] == 0.0
    assert diffs["223456789"] == -50.0
