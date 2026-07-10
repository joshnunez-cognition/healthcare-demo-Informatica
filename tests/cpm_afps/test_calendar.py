from __future__ import annotations

import pytest

from healthcare_etl.pipelines.cpm_afps.calendar import (
    PayPeriodAbort,
    resolve_pay_period,
)


@pytest.fixture
def pay_period(spark):
    return spark.createDataFrame(
        [
            (2019, 11, "N"),
            (2019, 12, "Y"),
            (2019, 13, "N"),
        ],
        "PP_END_YEAR int, PP_NUM int, CURR_PP_FLAG string",
    )


def test_defaults_to_current_pay_period(pay_period):
    sel = resolve_pay_period(pay_period, None, None)
    assert (sel.pp_end_year, sel.pp_num) == (2019, 12)
    assert sel.defaulted_to_current is True
    assert sel.cpm_pay_period == "2019-12"


def test_uses_supplied_parameters(pay_period):
    sel = resolve_pay_period(pay_period, "2019", "13")
    assert (sel.pp_end_year, sel.pp_num) == (2019, 13)
    assert sel.defaulted_to_current is False
    assert sel.cpm_pay_period == "2019-13"
    assert sel.pp_year_num == "201913"


def test_single_digit_pay_period_is_zero_padded(pay_period):
    sel = resolve_pay_period(pay_period, "2020", "3")
    assert sel.cpm_pay_period == "2020-03"


def test_non_numeric_parameter_aborts(pay_period):
    with pytest.raises(PayPeriodAbort):
        resolve_pay_period(pay_period, "2019", "XX")


def test_missing_current_flag_aborts(spark):
    df = spark.createDataFrame(
        [(2019, 12, "N")], "PP_END_YEAR int, PP_NUM int, CURR_PP_FLAG string"
    )
    with pytest.raises(PayPeriodAbort):
        resolve_pay_period(df, None, None)
