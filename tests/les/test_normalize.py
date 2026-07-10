"""Repeating-group normalization, earnings/leave derivations, deterministic keys."""
from __future__ import annotations

from healthcare_etl.pipelines.les import earnings
from healthcare_etl.pipelines.les.normalize import (
    normalize_repeating_groups,
    occurrence_groups,
)


def _curr_earn_frame(spark):
    return spark.createDataFrame(
        [
            (1000001, "REG PAY", 80.0, 2000.0, "OT", 4.0, 150.0, "", 0.0, 0.0),
            (1000002, "REG PAY", 80.0, 2100.0, "", 0.0, 0.0, "", 0.0, 0.0),
        ],
        [
            "LES_NUMBER",
            "CURR_EARN_NAME_in1", "CURR_EARN_HOURS_in1", "CURR_EARN_AMT_in1",
            "CURR_EARN_NAME_in2", "CURR_EARN_HOURS_in2", "CURR_EARN_AMT_in2",
            "CURR_EARN_NAME_in3", "CURR_EARN_HOURS_in3", "CURR_EARN_AMT_in3",
        ],
    )


def test_normalize_drops_blank_occurrences(spark):
    plan = earnings.build_current_earnings(_curr_earn_frame(spark), id_cols=["LES_NUMBER"])
    out = plan.get(earnings.CURR_EARN_TARGET).dataframe
    rows = out.orderBy("CURR_EARN_ID").collect()
    # 2 populated occurrences for master 1, 1 for master 2 -> 3 rows total
    assert out.count() == 3
    names = [r["CURR_EARN_NAME"] for r in rows]
    assert names == ["REG PAY", "OT", "REG PAY"]


def test_generated_key_is_deterministic(spark):
    frame = _curr_earn_frame(spark)
    first = earnings.build_current_earnings(frame, id_cols=["LES_NUMBER"]).get(
        earnings.CURR_EARN_TARGET
    ).dataframe
    second = earnings.build_current_earnings(frame, id_cols=["LES_NUMBER"]).get(
        earnings.CURR_EARN_TARGET
    ).dataframe
    keys1 = [r["CURR_EARN_ID"] for r in first.orderBy("CURR_EARN_ID").collect()]
    keys2 = [r["CURR_EARN_ID"] for r in second.orderBy("CURR_EARN_ID").collect()]
    assert keys1 == [1, 2, 3]
    assert keys1 == keys2


def test_earnings_amount_carried_through(spark):
    plan = earnings.build_current_earnings(_curr_earn_frame(spark), id_cols=["LES_NUMBER"])
    out = plan.get(earnings.CURR_EARN_TARGET).dataframe
    reg = out.filter(out.CURR_EARN_NAME == "OT").collect()[0]
    assert abs(reg["CURR_EARN_AMT"] - 150.0) < 1e-6
    assert abs(reg["CURR_EARN_HOURS"] - 4.0) < 1e-6


def test_occurrence_groups_builder():
    groups = occurrence_groups({"NAME": "N_", "AMT": "A_"}, count=2)
    assert groups == [
        {"NAME": "N_1", "AMT": "A_1"},
        {"NAME": "N_2", "AMT": "A_2"},
    ]


def test_normalize_leave_occurrences(spark):
    frame = spark.createDataFrame(
        [(1000001, "ANNUAL", 40.0, "SICK", 8.0, "", 0.0)],
        ["LES_NUMBER", "LV_NAME1", "LV_BAL1", "LV_NAME2", "LV_BAL2", "LV_NAME3", "LV_BAL3"],
    )
    occ = occurrence_groups({"LEAVE_NAME": "LV_NAME", "LEAVE_BAL": "LV_BAL"}, count=3)
    out = normalize_repeating_groups(
        frame, ["LES_NUMBER"], occ, key_col="LEAVE_ID", drop_blank_field="LEAVE_NAME"
    )
    assert out.count() == 2
    assert [r["LEAVE_NAME"] for r in out.orderBy("LEAVE_ID").collect()] == ["ANNUAL", "SICK"]
