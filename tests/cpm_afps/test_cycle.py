from __future__ import annotations

from datetime import date

import pytest

from healthcare_etl.pipelines.cpm_afps.cycle import (
    apply_cycle_update,
    compute_cycle_update,
)

CYCLE_SCHEMA = "PROCESS_NAME string, PP_END_YEAR int, PP_NUM int, PP_END_DTE date, CYCLE_ID int"
PP_SCHEMA = "PP_END_YEAR int, PP_NUM int, PP_END_DTE date, CURR_PP_FLAG string"


@pytest.fixture
def pay_period(spark):
    return spark.createDataFrame(
        [
            (2019, 12, date(2019, 6, 15), "N"),
            (2019, 13, date(2019, 6, 29), "Y"),
        ],
        PP_SCHEMA,
    )


def test_new_pay_period_resets_cycle(spark, pay_period):
    cycle_tbl = spark.createDataFrame(
        [("AFPS", 2019, 12, date(2019, 6, 15), 4)], CYCLE_SCHEMA
    )
    update = compute_cycle_update(cycle_tbl, pay_period, 2019, 13)
    assert update.cycle_id == 0
    assert (update.pp_end_year, update.pp_num) == (2019, 13)
    assert update.pp_end_dte == date(2019, 6, 29)


def test_same_pay_period_increments_cycle(spark, pay_period):
    cycle_tbl = spark.createDataFrame(
        [("AFPS", 2019, 12, date(2019, 6, 15), 4)], CYCLE_SCHEMA
    )
    update = compute_cycle_update(cycle_tbl, pay_period, 2019, 12)
    assert update.cycle_id == 5


def test_apply_update_replaces_only_afps_row(spark, pay_period):
    cycle_tbl = spark.createDataFrame(
        [
            ("AFPS", 2019, 12, date(2019, 6, 15), 4),
            ("OTHER", 2019, 12, date(2019, 6, 15), 9),
        ],
        CYCLE_SCHEMA,
    )
    update = compute_cycle_update(cycle_tbl, pay_period, 2019, 13)
    result = {r["PROCESS_NAME"]: r["CYCLE_ID"] for r in apply_cycle_update(cycle_tbl, update).collect()}
    assert result == {"AFPS": 0, "OTHER": 9}
