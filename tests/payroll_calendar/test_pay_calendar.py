from datetime import date

import pytest
from pyspark.sql import functions as F

from healthcare_etl.pipelines.payroll_calendar.pay_calendar import (
    CurrentPayPeriodError,
    PeriodSelectionError,
    build_pay_calendar_outputs,
    current_pay_period,
    pay_calendar_write_plans,
    reset_current_period,
    select_pay_period,
    set_current_period,
)


def _pay_periods(spark):
    return spark.createDataFrame(
        [
            (25, 2024, date(2024, 12, 1), date(2024, 12, 14), None),
            (26, 2024, date(2024, 12, 15), date(2024, 12, 28), "Y"),
            (1, 2025, date(2024, 12, 29), date(2025, 1, 11), None),
        ],
        [
            "PP_NUM",
            "PP_END_YEAR",
            "PP_START_DTE",
            "PP_END_DTE",
            "CURR_PP_FLAG",
        ],
    )


def test_reset_clears_only_current_flags(spark):
    rows = {
        row.PP_NUM: row.CURR_PP_FLAG
        for row in reset_current_period(_pay_periods(spark)).collect()
    }

    assert rows == {25: None, 26: None, 1: None}


def test_set_uses_explicit_period_override_and_keeps_one_current(spark):
    updated = set_current_period(
        _pay_periods(spark),
        pp_num=1,
        pp_end_year=2025,
    )

    selected = current_pay_period(updated).first()
    assert (selected.PP_NUM, selected.PP_END_YEAR) == (1, 2025)
    assert updated.filter("CURR_PP_FLAG = 'Y'").count() == 1


def test_set_uses_processing_date_when_no_override_is_supplied(spark):
    updated = set_current_period(
        _pay_periods(spark),
        as_of_date=date(2024, 12, 10),
    )

    selected = current_pay_period(updated).first()
    assert (selected.PP_NUM, selected.PP_END_YEAR) == (25, 2024)


def test_override_requires_both_key_fields(spark):
    with pytest.raises(PeriodSelectionError):
        select_pay_period(_pay_periods(spark), pp_num=1)


def test_override_fails_when_no_period_matches(spark):
    with pytest.raises(CurrentPayPeriodError, match="No overridden"):
        select_pay_period(
            _pay_periods(spark),
            pp_num=2,
            pp_end_year=2025,
        )


def test_date_selection_fails_when_multiple_periods_match(spark):
    periods = _pay_periods(spark).unionByName(
        spark.createDataFrame(
            [(99, 2099, date(2024, 12, 1), date(2024, 12, 31), None)],
            _pay_periods(spark).schema,
        )
    )

    with pytest.raises(CurrentPayPeriodError, match="More than one date-matched"):
        select_pay_period(periods, as_of_date=date(2024, 12, 10))


def test_verify_fails_for_zero_current_periods(spark):
    with pytest.raises(CurrentPayPeriodError, match="No current"):
        current_pay_period(reset_current_period(_pay_periods(spark)))


def test_verify_fails_for_multiple_current_periods(spark):
    periods = _pay_periods(spark).withColumn(
        "CURR_PP_FLAG",
        F.lit("Y"),
    )

    with pytest.raises(CurrentPayPeriodError, match="More than one current"):
        current_pay_period(periods)


def test_outputs_include_verification_notification_and_ordered_write_plans(spark):
    outputs = build_pay_calendar_outputs(
        _pay_periods(spark),
        repository_service_name="Prod_Repo_Srvc",
        pp_num=1,
        pp_end_year=2025,
    )

    assert outputs.reset_updates.collect()[0].CURR_PP_FLAG is None
    assert outputs.set_updates.first().CURR_PP_FLAG == "Y"
    assert outputs.verification.first().SUBJECT == (
        "!!!! Current flag has been properly set"
    )
    notification = outputs.notification.first()
    assert notification.SUBJECT.endswith("2025-01")
    assert notification.MESSAGE == (
        "Current Pay Period = 01\n"
        "Begin Date         = 12/29/2024\n"
        "End Date           = 01/11/2025"
    )
    plans = pay_calendar_write_plans(outputs)
    assert [plan.name for plan in plans] == [
        "reset_current_pay_period",
        "set_current_pay_period",
        "verify_current_pay_period",
        "write_pay_calendar_notification",
    ]
    assert plans[1].depends_on == ("reset_current_pay_period",)
