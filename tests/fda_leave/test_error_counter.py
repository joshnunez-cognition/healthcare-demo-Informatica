from healthcare_etl.pipelines.fda_leave import error_counter as ec

TATRAN_COLS = ["FDA_EMP_ID", "FDA_REC_TYPE"]


def _tatran(spark):
    return spark.createDataFrame(
        [
            ("E1", "02"),
            ("E2", "02"),
            ("E3", "02"),
            ("E9", "01"),  # non-leave, ignored
        ],
        TATRAN_COLS,
    )


def test_leave_records_filters_rec_type_02(spark):
    out = ec.leave_records(_tatran(spark)).collect()
    assert {r["FDA_EMP_ID"] for r in out} == {"E1", "E2", "E3"}


def test_route_missing_emits_only_absent_employees(spark):
    leave = ec.leave_records(_tatran(spark)).select("FDA_EMP_ID").distinct()
    ytd = spark.createDataFrame([("E1",), ("E2",)], ["DYD_SSN_1"])
    spec = ec.LookupSpec(ytd, "DYD_SSN_1", ec.ERR_YTD)
    out = ec.route_missing(leave, spec, 2019, 14, 3, "2019-06-15 01:02:03").collect()
    assert len(out) == 1
    row = out[0]
    assert row["SOURCE_KEY"] == "E3"
    assert row["ERROR_MESSAGE"] == ec.ERR_YTD
    assert row["PROCESS_NAME"] == ec.PROCESS_NAME
    assert (row["PP_END_YEAR"], row["PP_NUM"], row["CYCLE_ID"]) == (2019, 14, 3)


def test_build_error_rows_covers_all_four_lookups(spark):
    tatran = _tatran(spark)
    ytd = spark.createDataFrame([("E1",), ("E2",), ("E3",)], ["DYD_SSN_1"])
    pad = spark.createDataFrame([("E1",), ("E2",)], ["PAD_SOC_SEC_NO"])  # E3 missing
    mer = spark.createDataFrame([("E1",), ("E3",)], ["MER_SSN"])  # E2 missing
    cpm = spark.createDataFrame([("E1",)], ["SOC_SEC_NO"])  # E2, E3 missing
    out = ec.build_error_rows(tatran, ytd, pad, mer, cpm, 2019, 14, 3, "2019-06-15 00:00:00")
    pairs = {(r["SOURCE_KEY"], r["ERROR_MESSAGE"]) for r in out.collect()}
    assert ("E3", ec.ERR_PAD) in pairs
    assert ("E2", ec.ERR_MER) in pairs
    assert ("E2", ec.ERR_CPM) in pairs
    assert ("E3", ec.ERR_CPM) in pairs
    # YTD has all employees -> no YTD errors.
    assert not any(msg == ec.ERR_YTD for _key, msg in pairs)
