from healthcare_etl.pipelines.fda_leave import counters
from healthcare_etl.pipelines.fda_leave.adapters import (
    RecordingEmailAdapter,
    build_email_message,
)

TATRAN_COLS = ["FDA_EMP_ID", "FDA_REC_TYPE"]


def _tatran(spark):
    return spark.createDataFrame(
        [("E1", "02"), ("E2", "02"), ("E9", "01"), ("E9", "99")], TATRAN_COLS
    )


def test_compute_counts(spark):
    tatran = _tatran(spark)
    errors = spark.createDataFrame([("E3",)], ["SOURCE_KEY"])
    written = spark.createDataFrame([("a",), ("b",), ("c",)], ["x"])
    counts = counters.compute_counts(tatran, errors, written)
    assert counts.tatran_read == 4
    assert counts.leave_read == 2
    assert counts.error_records == 1
    assert counts.new_tatran_written == 3
    labelled = counts.as_labelled()
    assert labelled[0] == (1, "TATRAN Records Read", 4)
    assert labelled[3] == (4, "New TATRAN Records Written", 3)


def test_build_counter_rows(spark):
    counts = counters.IoCounts(10, 5, 2, 40)
    rows = counters.build_counter_rows(spark, counts, 2019, 14, 3, "2019-06-15 00:00:00").collect()
    assert len(rows) == 4
    assert all(r["PROCESS_NAME"] == "FDA EXTRACT" for r in rows)
    assert all((r["PP_END_YEAR"], r["PP_NUM"], r["CYCLE_ID"]) == (2019, 14, 3) for r in rows)


def test_build_message_file_has_title_and_counters(spark):
    counts = counters.IoCounts(10, 5, 2, 40)
    rows = counters.build_message_file(spark, counts, 2019, 3).collect()
    assert rows[0]["COUNT_DESC"] == "FDA Leave Counts for Pay Period: 2019-03"
    descs = [r["COUNT_DESC"] for r in rows]
    assert "Error Records" in descs


def test_build_subject_environment_prefix():
    assert counters.build_subject("Dev_Repo", 2019, 3).startswith("Dev: FDA Extract completed")
    assert "2019-03" in counters.build_subject("Test_Repo", 2019, 3)
    assert counters.build_subject("Prod_Repo", 2019, 14).endswith("2019-14")


def test_email_adapter_records_message():
    adapter = RecordingEmailAdapter()
    msg = build_email_message("a@b.gov", "subject", "body text")
    adapter.send(msg)
    assert adapter.sent == [msg]
    assert adapter.sent[0].to == "a@b.gov"
