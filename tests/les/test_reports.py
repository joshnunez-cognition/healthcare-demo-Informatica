"""Report-load tests: surrogate key seeding, per-master SEQ reset, projection."""
from __future__ import annotations

from pyspark.sql import functions as F

from healthcare_etl.pipelines.les import reports


def _leave_source(spark):
    return spark.createDataFrame(
        [
            (1000001, "111223333", "ANNUAL", 40.0),
            (1000001, "111223333", "SICK", 20.0),
            (1000002, "444556666", "ANNUAL", 10.0),
        ],
        ["LES_NUMBER", "PSEUDOSSN", "LEAVE_NAME", "LEAVE_CURR_BAL"],
    )


def test_report_key_seeded_from_max_existing(spark):
    plan = reports.build_report_load(
        _leave_source(spark),
        target="LESL",
        key_col="LESL_KEY",
        order_cols=["LES_NUMBER", "LEAVE_NAME"],
        max_existing_key=100,
        create_ts=F.lit(None).cast("timestamp"),
    )
    out = plan.get("LESL").dataframe.orderBy("LESL_KEY").collect()
    assert [r["LESL_KEY"] for r in out] == [101, 102, 103]


def test_seq_resets_per_master(spark):
    plan = reports.build_report_load(
        _leave_source(spark),
        target="LESL",
        key_col="LESL_KEY",
        order_cols=["LES_NUMBER", "LEAVE_NAME"],
        create_ts=F.lit(None).cast("timestamp"),
    )
    out = plan.get("LESL").dataframe
    rows = {
        (r["LES_NUMBER"], r["LEAVE_NAME"]): r["SEQ"] for r in out.collect()
    }
    assert rows[(1000001, "ANNUAL")] == 1
    assert rows[(1000001, "SICK")] == 2
    assert rows[(1000002, "ANNUAL")] == 1


def test_projection_and_load_metadata(spark):
    plan = reports.build_report_load(
        _leave_source(spark),
        target="LESL",
        key_col="LESL_KEY",
        order_cols=["LES_NUMBER", "LEAVE_NAME"],
        projection={"SSN": "PSEUDOSSN", "MASTER_ID": "LES_NUMBER"},
        create_ts=F.lit(None).cast("timestamp"),
    )
    out = plan.get("LESL").dataframe
    row = out.filter(out.LES_NUMBER == 1000002).collect()[0]
    assert row["SSN"] == "444556666"
    assert row["MASTER_ID"] == 1000002
    assert row["LOAD_NBR"] == 1
