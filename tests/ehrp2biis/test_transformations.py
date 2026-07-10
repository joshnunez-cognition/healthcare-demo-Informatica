"""Tests for the pure afterload transformations."""

from __future__ import annotations

from datetime import date, timedelta

from healthcare_etl.pipelines.ehrp2biis import transformations as T
from healthcare_etl.pipelines.ehrp2biis.config import Ehrp2BiisConfig
from healthcare_etl.pipelines.ehrp2biis.write_plan import WriteMode

RUN_DATE = date(2013, 6, 20)
SENTINEL = Ehrp2BiisConfig().retained_step_sentinel
THRESHOLD = Ehrp2BiisConfig().non_900_threshold

TRACKING_SCHEMA = (
    "emplid string, empl_rcd int, effdt date, effseq int, gvt_wip_status string, "
    "changed_wip_status string, biis_event_id int"
)


# --------------------------------------------------------------------------- #
# Retained-step nullification (Step 04)                                        #
# --------------------------------------------------------------------------- #


def test_nullify_retained_steps(spark):
    primary = spark.createDataFrame(
        [
            # today's non-900 -> eligible
            {"event_id": 100, "load_date": RUN_DATE},
            # today's 900-series -> NOT eligible (event_id >= threshold)
            {"event_id": THRESHOLD + 1, "load_date": RUN_DATE},
            # non-900 but not today's load -> NOT eligible
            {"event_id": 200, "load_date": RUN_DATE - timedelta(days=1)},
        ]
    )
    secondary = spark.createDataFrame(
        [
            # eligible event + sentinel value -> nullified
            {"event_id": 100, "retnd1_step_cd": SENTINEL},
            # eligible event but different value -> left alone
            {"event_id": 100, "retnd1_step_cd": "0.5"},
            # 900-series event with sentinel -> left alone (excluded by threshold)
            {"event_id": THRESHOLD + 1, "retnd1_step_cd": SENTINEL},
            # not-today event with sentinel -> left alone
            {"event_id": 200, "retnd1_step_cd": SENTINEL},
        ]
    )
    result = T.nullify_retained_steps(secondary, primary, RUN_DATE)
    rows = result.collect()

    nulled = [r for r in rows if r["retnd1_step_cd"] is None]
    assert len(nulled) == 1

    remaining = sorted(
        (r["event_id"], r["retnd1_step_cd"]) for r in rows if r["retnd1_step_cd"] is not None
    )
    assert remaining == [
        (100, "0.5"),
        (200, SENTINEL),
        (THRESHOLD + 1, SENTINEL),
    ]
    # Column order preserved.
    assert result.columns == secondary.columns


# --------------------------------------------------------------------------- #
# WIP start-date selection / default                                           #
# --------------------------------------------------------------------------- #


def _tracking_row(emplid, effseq, effdt, old_status, changed, biis_event_id):
    return {
        "emplid": emplid,
        "empl_rcd": 0,
        "effdt": effdt,
        "effseq": effseq,
        "gvt_wip_status": old_status,
        "changed_wip_status": changed,
        "biis_event_id": biis_event_id,
    }


def _job_row(emplid, effseq, effdt, new_status):
    return {
        "emplid": emplid,
        "empl_rcd": 0,
        "effdt": effdt,
        "effseq": effseq,
        "gvt_wip_status": new_status,
    }


def test_compute_wip_start_date_selects_earliest_changed(spark):
    tracking = spark.createDataFrame(
        [
            _tracking_row("A", 0, date(2013, 5, 10), "P", None, 1),  # changed, later
            _tracking_row("B", 0, date(2013, 4, 1), "P", None, 2),   # changed, earliest
            _tracking_row("C", 0, date(2013, 3, 1), "P", "Y", 3),    # changed_wip set -> skip
            _tracking_row("D", 0, date(2013, 2, 1), "X", None, 4),   # status same -> skip
        ],
        schema=TRACKING_SCHEMA,
    )
    job = spark.createDataFrame(
        [
            _job_row("A", 0, date(2013, 5, 10), "F"),
            _job_row("B", 0, date(2013, 4, 1), "F"),
            _job_row("C", 0, date(2013, 3, 1), "F"),
            _job_row("D", 0, date(2013, 2, 1), "X"),  # equal status
        ]
    )
    result = T.compute_wip_start_date(tracking, job, RUN_DATE)
    assert result == date(2013, 4, 1)


def test_compute_wip_start_date_defaults_when_no_change(spark):
    cfg = Ehrp2BiisConfig()
    tracking = spark.createDataFrame(
        [_tracking_row("A", 0, date(2013, 5, 10), "P", None, 1)],
        schema=TRACKING_SCHEMA,
    )
    job = spark.createDataFrame([_job_row("A", 0, date(2013, 5, 10), "P")])  # same status
    result = T.compute_wip_start_date(tracking, job, RUN_DATE, cfg)
    assert result == RUN_DATE + timedelta(days=cfg.default_startdt_offset_days)


# --------------------------------------------------------------------------- #
# Daily historical promotion                                                   #
# --------------------------------------------------------------------------- #


def test_promote_daily_history(spark):
    cfg = Ehrp2BiisConfig()
    primary = spark.createDataFrame(
        [
            {"event_id": 1, "load_date": RUN_DATE},
            {"event_id": 2, "load_date": RUN_DATE},
            {"event_id": 3, "load_date": RUN_DATE - timedelta(days=1)},  # old
        ]
    )
    secondary = spark.createDataFrame(
        [
            {"event_id": 1, "val": "a"},
            {"event_id": 3, "val": "b"},  # not in today's primary
        ]
    )
    remarks = spark.createDataFrame(
        [
            {"event_id": 2, "note": "x"},
            {"event_id": 99, "note": "y"},  # orphan
        ]
    )
    plans = T.promote_daily_history(primary, secondary, remarks, RUN_DATE, cfg)
    by_target = {p.target: p for p in plans}

    assert all(p.mode is WriteMode.APPEND for p in plans)
    prim_ids = {r["event_id"] for r in by_target[cfg.action_primary_all_table].data.collect()}
    assert prim_ids == {1, 2}
    sec_ids = {r["event_id"] for r in by_target[cfg.action_secondary_all_table].data.collect()}
    assert sec_ids == {1}
    rem_ids = {r["event_id"] for r in by_target[cfg.action_remarks_all_table].data.collect()}
    assert rem_ids == {2}


# --------------------------------------------------------------------------- #
# Cancelled-action replacement                                                 #
# --------------------------------------------------------------------------- #


def test_replace_cancelled_actions(spark):
    cfg = Ehrp2BiisConfig()
    tracking = spark.createDataFrame(
        [
            {"biis_event_id": 10, "biis_wip_status_changed_dt": RUN_DATE},
            {"biis_event_id": 11, "biis_wip_status_changed_dt": RUN_DATE},
            {"biis_event_id": 12, "biis_wip_status_changed_dt": RUN_DATE - timedelta(days=1)},
        ]
    )
    primary = spark.createDataFrame(
        [{"event_id": 10, "v": "p10"}, {"event_id": 11, "v": "p11"}, {"event_id": 99, "v": "px"}]
    )
    secondary = spark.createDataFrame([{"event_id": 10, "v": "s10"}])
    remarks = spark.createDataFrame([{"event_id": 11, "v": "r11"}])

    plans = T.replace_cancelled_actions(
        tracking, primary, secondary, remarks, RUN_DATE, cfg
    )

    # 3 deletes first (secondary, remarks, primary), then 3 appends (primary, secondary, remarks).
    modes = [p.mode for p in plans]
    assert modes == [
        WriteMode.DELETE_BY_KEYS,
        WriteMode.DELETE_BY_KEYS,
        WriteMode.DELETE_BY_KEYS,
        WriteMode.APPEND,
        WriteMode.APPEND,
        WriteMode.APPEND,
    ]
    delete_targets = [p.target for p in plans[:3]]
    assert delete_targets == [
        cfg.action_secondary_all_table,
        cfg.action_remarks_all_table,
        cfg.action_primary_all_table,
    ]
    # Cancelled event ids exclude yesterday's (12).
    del_ids = {r["event_id"] for r in plans[0].keys.collect()}
    assert del_ids == {10, 11}
    # Reinserted primary rows only for cancelled events (not orphan 99).
    reinserted = {r["event_id"] for r in plans[3].data.collect()}
    assert reinserted == {10, 11}


def test_truncate_new_actions_plan(spark):
    cfg = Ehrp2BiisConfig()
    plan = T.truncate_new_actions_plan(cfg)
    assert plan.mode is WriteMode.TRUNCATE
    assert plan.target == cfg.new_actions_table
