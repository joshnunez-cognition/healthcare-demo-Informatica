from datetime import date, datetime
from decimal import Decimal

from healthcare_etl.pipelines.payroll_calendar.comptime import (
    COUNTER_DESCRIPTION,
    build_comptime_outputs,
    comptime_write_plans,
    filter_detail_records,
    parse_comptime_lines,
    project_daily_rows,
)


def _parsed_records(spark):
    lines = spark.createDataFrame(
        [
            (
                'SSN,NAME,CURRENT_ACCT,CURRENT_ORG,FLSA_STATUS,'
                'COMP_TIME_CUR_BAL,COMP_TIME_YEAR_EARNED,PP_END_DATE,'
                'DAILY_DATE_EARNED,COMP_TIME_RATE,COMP_TIME_HOURS,'
                'COMP_TIME_UNDEF',
            ),
            (
                '001234567,"Doe, Jane",123456,7654321,E,12.50,2024,'
                '20241228,20241220,25.00,3.50,0',
            ),
            (
                'NOT-A-SSN,Trailer,,,,,,,,,,,',
            ),
            (
                '123456789,Invalid Date,123456,7654321,N,2.00,2024,'
                '20241340,invalid,10.00,1.00,0',
            ),
        ],
        ["value"],
    )
    return parse_comptime_lines(lines)


def _pay_periods(spark):
    return spark.createDataFrame(
        [(26, 2024, date(2024, 12, 15), date(2024, 12, 28), "Y")],
        [
            "PP_NUM",
            "PP_END_YEAR",
            "PP_START_DTE",
            "PP_END_DTE",
            "CURR_PP_FLAG",
        ],
    )


def test_parser_uses_deterministic_schema_and_preserves_quoted_commas(spark):
    records = _parsed_records(spark)

    row = records.filter("SSN = '001234567'").first()
    assert row.NAME == "Doe, Jane"
    assert row.COMP_TIME_CUR_BAL == Decimal("12.50")
    assert row.COMP_TIME_HOURS == Decimal("3.50")


def test_detail_filter_keeps_only_numeric_ssn_rows(spark):
    ssns = [
        row.SSN for row in filter_detail_records(_parsed_records(spark)).collect()
    ]

    assert ssns == ["001234567", "123456789"]


def test_daily_projection_adds_period_fields_and_converts_dates(spark):
    details = filter_detail_records(_parsed_records(spark))
    daily = project_daily_rows(details, _pay_periods(spark))
    rows = {row.SSN: row for row in daily.collect()}

    valid = rows["001234567"]
    assert valid.PP_END_YEAR == Decimal("2024")
    assert valid.PP_NUM == Decimal("26")
    assert valid.PP_YEAR_NUM == Decimal("202426")
    assert valid.PP_END_DATE == date(2024, 12, 28)
    assert valid.DAILY_DATE_EARNED == date(2024, 12, 20)
    assert rows["123456789"].PP_END_DATE is None
    assert rows["123456789"].DAILY_DATE_EARNED is None


def test_outputs_build_period_file_counters_and_message_metadata(spark):
    outputs = build_comptime_outputs(
        _parsed_records(spark),
        _pay_periods(spark),
        repository_service_name="Test_Repo_Srvc",
        run_timestamp=datetime(2025, 1, 2, 3, 4, 5),
    )

    assert outputs.current_period_file.first().PAY_PERIOD == "202426"
    counter = outputs.counter_rows.first()
    assert counter.COUNTER_DESCRIPTION == COUNTER_DESCRIPTION
    assert counter.COUNTER_VALUE == Decimal("2")
    assert counter.PROCESS_NAME == "m_COMPTIME_Build_Message_Counters"
    assert counter.PP_END_YEAR is None
    assert counter.PP_NUM is None
    notification = outputs.notification.first()
    assert notification.SUBJECT == (
        "Test: Comp Time File loaded successfully for Pay Period:  2024-26"
    )
    assert notification.MESSAGE == (
        "Number of Detail Records from Comp Time file\t= 2"
    )
    plans = comptime_write_plans(outputs)
    assert [plan.target for plan in plans] == [
        "COMP_TIME_DATE_FILE",
        "COMP_TIME_DAILY_TBL",
        "COUNTER_TBL",
        "COMPTIME_MESSAGE_FILE",
    ]
    assert plans[-1].depends_on == ("append_comptime_counter",)


def test_comptime_supports_explicit_period_override(spark):
    periods = _pay_periods(spark).unionByName(
        spark.createDataFrame(
            [(1, 2025, date(2024, 12, 29), date(2025, 1, 11), None)],
            _pay_periods(spark).schema,
        )
    )
    outputs = build_comptime_outputs(
        _parsed_records(spark),
        periods,
        repository_service_name="Prod_Repo_Srvc",
        pp_num=1,
        pp_end_year=2025,
    )

    assert outputs.current_period_file.first().PAY_PERIOD == "202501"
    assert {row.PP_YEAR_NUM for row in outputs.daily_rows.collect()} == {
        Decimal("202501")
    }
