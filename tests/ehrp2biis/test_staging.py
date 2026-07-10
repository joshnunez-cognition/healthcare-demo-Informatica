"""Tests for staging transformations (non-900 vs 900-series branching, event ids)."""

from __future__ import annotations

from datetime import date

from healthcare_etl.pipelines.ehrp2biis import staging
from healthcare_etl.pipelines.ehrp2biis.config import Ehrp2BiisConfig


def _job_row(emplid, effseq, year, extra=None):
    row = {
        "emplid": emplid,
        "empl_rcd": 0,
        "effdt": date(year, 3, 1),
        "effseq": effseq,
        "gvt_wip_status": "P",
    }
    if extra:
        row.update(extra)
    return row


def test_join_new_actions_to_job_keeps_only_matching_keys(spark):
    job = spark.createDataFrame(
        [
            _job_row("A", 0, 2013),
            _job_row("B", 0, 2013),
            _job_row("C", 0, 2013),
        ]
    )
    new_actions = spark.createDataFrame(
        [
            {"emplid": "A", "empl_rcd": 0, "effdt": date(2013, 3, 1), "effseq": 0},
            {"emplid": "B", "empl_rcd": 0, "effdt": date(2013, 3, 1), "effseq": 0},
        ]
    )
    result = staging.join_new_actions_to_job(new_actions, job)
    assert {r["emplid"] for r in result.collect()} == {"A", "B"}


def test_assign_event_ids_increments_within_year_from_seed(spark):
    job = spark.createDataFrame(
        [
            _job_row("A", 0, 2013),
            _job_row("B", 1, 2013),
            _job_row("C", 0, 2014),
        ]
    )
    seed = spark.createDataFrame(
        [
            {"ehrp_year": 2013, "ehrp_seq_number": 100},
            {"ehrp_year": 2014, "ehrp_seq_number": 500},
        ]
    )
    result = staging.assign_event_ids(job, seed).collect()
    by_emplid = {r["emplid"]: r["event_id"] for r in result}
    # 2013 seed 100 -> first row 101, second row 102 (ordered by effdt/effseq).
    assert by_emplid["A"] == 101
    assert by_emplid["B"] == 102
    # 2014 seed 500 -> first row 501.
    assert by_emplid["C"] == 501


def test_assign_event_ids_defaults_seed_to_zero_when_missing(spark):
    job = spark.createDataFrame([_job_row("A", 0, 2020)])
    empty_seed = spark.createDataFrame([], schema="ehrp_year int, ehrp_seq_number long")
    result = staging.assign_event_ids(job, empty_seed).collect()
    assert result[0]["event_id"] == 1


def test_split_by_series_branches_on_threshold(spark):
    cfg = Ehrp2BiisConfig()
    df = spark.createDataFrame(
        [
            {"emplid": "A", "event_id": 42},
            {"emplid": "B", "event_id": cfg.non_900_threshold},
            {"emplid": "C", "event_id": cfg.non_900_threshold + 5},
        ]
    )
    non_900, series_900 = staging.split_by_series(df, cfg)
    assert {r["emplid"] for r in non_900.collect()} == {"A"}
    assert {r["emplid"] for r in series_900.collect()} == {"B", "C"}


def test_with_series_flag_is_inclusive_at_threshold(spark):
    cfg = Ehrp2BiisConfig()
    df = spark.createDataFrame([{"event_id": cfg.non_900_threshold}])
    row = staging.with_series_flag(df, cfg).collect()[0]
    assert row["is_900_series"] is True


def test_derive_representative_fields(spark):
    schema = (
        "emplid string, empl_rcd int, effdt date, effseq int, gvt_wip_status string, "
        "company string, gvt_sub_agency string, reg_temp string, gvt_work_sched string, "
        "gvt_date_wrk date, action_dt date"
    )
    job = spark.createDataFrame(
        [
            _job_row(
                "A",
                0,
                2013,
                extra={
                    "company": "HE",
                    "gvt_sub_agency": "38",
                    "reg_temp": "R",
                    "gvt_work_sched": "F",
                    "gvt_date_wrk": None,
                    "action_dt": date(2013, 2, 20),
                },
            )
        ],
        schema=schema,
    )
    result = staging.derive_representative_fields(job, date(2013, 6, 15)).collect()[0]
    assert result["load_date"] == date(2013, 6, 15)
    assert result["load_id"] == "NK20130615"
    assert result["agcy_assign_cd"] == "HE38"
    assert result["permanent_temp_position_cd"] == "1"
    # GVT_DATE_WRK null -> falls back to ACTION_DT.
    assert result["event_submitted_dte"] == date(2013, 2, 20)


def test_build_staged_actions_end_to_end(spark):
    job = spark.createDataFrame(
        [
            _job_row("A", 0, 2013, extra={"company": "HE", "gvt_sub_agency": "38"}),
            _job_row("B", 1, 2013, extra={"company": "HE", "gvt_sub_agency": "38"}),
        ]
    )
    new_actions = spark.createDataFrame(
        [
            {"emplid": "A", "empl_rcd": 0, "effdt": date(2013, 3, 1), "effseq": 0},
            {"emplid": "B", "empl_rcd": 0, "effdt": date(2013, 3, 1), "effseq": 1},
        ]
    )
    seed = spark.createDataFrame([{"ehrp_year": 2013, "ehrp_seq_number": 10}])
    staged = staging.build_staged_actions(new_actions, job, seed, date(2013, 6, 1))
    rows = {r["emplid"]: r for r in staged.collect()}
    assert rows["A"]["event_id"] == 11
    assert rows["B"]["event_id"] == 12
    assert rows["A"]["is_900_series"] is False
    assert rows["A"]["load_id"] == "NK20130601"
