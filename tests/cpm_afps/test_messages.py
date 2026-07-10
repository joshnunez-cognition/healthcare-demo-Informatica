from __future__ import annotations

from datetime import datetime

from healthcare_etl.pipelines.cpm_afps import messages as M

ERROR_SCHEMA = (
    "PROCESS_NAME string, ERROR_MESSAGE string, SOURCE_KEY string, "
    "ERROR_DATE timestamp, PP_END_YEAR int, PP_NUM int, CYCLE_ID int, ERROR_CODE string"
)


def test_header_contains_pay_period_and_subject(spark):
    row = M.build_crossfoot_header(spark, 2019, 13, "Prod: ").head(1)[0]
    assert "PAY PERIOD: 2019-13" in row["MESSAGE"]
    assert row["EMAIL_SUBJECT"] == "Prod: AFPS Process Completed Successfully for: 2019-13"


def test_details_mask_ssn_in_message(spark):
    err = spark.createDataFrame(
        [
            (
                M.CROSSFOOT_PROCESS_NAME,
                "CROSSFOOT ERROR FOR SSN 223456789 CAN 91020004 TK 00043 AMOUNT IS -50.00",
                "223456789",
                datetime(2019, 6, 27),
                2019,
                13,
                0,
                "AA  GROSS PAY    ",
            )
        ],
        ERROR_SCHEMA,
    )
    row = M.build_crossfoot_details(err).head(1)[0]
    assert "223456789" not in row["SUBJECT"]
    assert "XXX-XX-6789" in row["SUBJECT"]
    assert row["MESSAGE"] == "AA  GROSS PAY    "


def test_latest_crossfoot_errors_filters_scope(spark):
    err = spark.createDataFrame(
        [
            (M.CROSSFOOT_PROCESS_NAME, "m1", "a", datetime(2019, 6, 27), 2019, 13, 0, "AA"),
            (M.CROSSFOOT_PROCESS_NAME, "m2", "b", datetime(2019, 6, 20), 2019, 13, 0, "AB"),
            ("other", "m3", "c", datetime(2019, 6, 27), 2019, 13, 0, "AC"),
        ],
        ERROR_SCHEMA,
    )
    rows = M.latest_crossfoot_errors(err, 2019, 13, 0).collect()
    assert [r["SOURCE_KEY"] for r in rows] == ["a"]


def test_success_message_lists_files(spark):
    row = M.build_success_message(spark, 2019, 13, "Test: ").head(1)[0]
    assert "AFPS_FLAT_PP13.txt" in row["MESSAGE"]
    assert "P3306D04.GPRECON.P913" in row["MESSAGE"]
    assert row["SUBJECT"].startswith("Test: AFPS Process Completed")
