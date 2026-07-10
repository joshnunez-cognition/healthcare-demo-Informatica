import datetime

from healthcare_etl.pipelines.fda_leave import calendar, cycle


def test_resolve_defaults_to_current_when_params_blank():
    r = calendar.resolve_pay_period(None, "", 2019, 14, param_period_exists=False)
    assert r.default_to_current
    assert (r.pp_end_year, r.pp_num) == (2019, 14)
    assert r.pay_period_token == "2019-14"


def test_resolve_uses_supplied_period_when_it_exists():
    r = calendar.resolve_pay_period("2019", "3", 2019, 14, param_period_exists=True)
    assert not r.default_to_current
    assert r.param_exists
    assert r.pay_period_token == "2019-03"


def test_validate_cpm_records_abort_message():
    r = calendar.resolve_pay_period("2019", "3", 2019, 14, param_period_exists=True)
    assert calendar.validate_cpm_records_exist(True, r) is None
    msg = calendar.validate_cpm_records_exist(False, r)
    assert "no CPM records" in msg and "2019-03" in msg


def test_build_pay_period_file(spark):
    r = calendar.resolve_pay_period(None, None, 2019, 14, param_period_exists=False)
    row = calendar.build_pay_period_file(spark, r).collect()[0]
    assert row["CPM_PAY_PERIOD"] == "2019-14"


def test_next_cycle_id_scalar():
    assert cycle.next_cycle_id(5, "2019-06-15", "2019-06-15") == 6
    assert cycle.next_cycle_id(5, "2019-06-01", "2019-06-15") == 0


def test_compute_cycle_update_new_period_resets(spark):
    cyc = spark.createDataFrame(
        [("FDA", 2019, 14, datetime.date(2019, 6, 1), 5)],
        ["PROCESS_NAME", "PP_END_YEAR", "PP_NUM", "PP_END_DTE", "CYCLE_ID"],
    )
    lkp = spark.createDataFrame(
        [(2019, 14, datetime.date(2019, 6, 15))],
        ["PP_END_YEAR", "PP_NUM", "LKP_PP_END_DTE"],
    )
    out = cycle.compute_cycle_update(cyc, lkp).collect()[0]
    assert out["NEW_PP_FLAG"] is True
    assert out["CYCLE_ID"] == 0
    assert out["PP_END_DTE_YYMMDD"] == "190615"


def test_compute_cycle_update_same_period_increments(spark):
    dte = datetime.date(2019, 6, 15)
    cyc = spark.createDataFrame(
        [("FDA", 2019, 14, dte, 5)],
        ["PROCESS_NAME", "PP_END_YEAR", "PP_NUM", "PP_END_DTE", "CYCLE_ID"],
    )
    lkp = spark.createDataFrame(
        [(2019, 14, dte)], ["PP_END_YEAR", "PP_NUM", "LKP_PP_END_DTE"]
    )
    out = cycle.compute_cycle_update(cyc, lkp).collect()[0]
    assert out["NEW_PP_FLAG"] is False
    assert out["CYCLE_ID"] == 6
