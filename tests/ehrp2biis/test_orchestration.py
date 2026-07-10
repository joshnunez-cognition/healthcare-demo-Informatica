"""Tests for the afterload orchestration (ordering + adapter/writer wiring)."""

from __future__ import annotations

from datetime import date, timedelta

from healthcare_etl.pipelines.ehrp2biis.adapters import (
    RecordingStoredProcedureAdapter,
    RecordingTableWriter,
)
from healthcare_etl.pipelines.ehrp2biis.config import Ehrp2BiisConfig
from healthcare_etl.pipelines.ehrp2biis.orchestration import (
    AfterloadInputs,
    run_afterload,
)
from healthcare_etl.pipelines.ehrp2biis.write_plan import WriteMode

RUN_DATE = date(2013, 6, 20)


def _inputs(spark):
    primary = spark.createDataFrame(
        [
            {"event_id": 1, "load_date": RUN_DATE},
            {"event_id": 2, "load_date": RUN_DATE},
        ]
    )
    secondary = spark.createDataFrame(
        [{"event_id": 1, "retnd1_step_cd": Ehrp2BiisConfig().retained_step_sentinel}]
    )
    remarks = spark.createDataFrame([{"event_id": 1, "note": "n"}])
    tracking = spark.createDataFrame(
        [
            {
                "emplid": "A",
                "empl_rcd": 0,
                "effdt": date(2013, 4, 1),
                "effseq": 0,
                "gvt_wip_status": "P",
                "changed_wip_status": None,
                "biis_event_id": 1,
                "biis_wip_status_changed_dt": RUN_DATE,
            }
        ],
        schema=(
            "emplid string, empl_rcd int, effdt date, effseq int, gvt_wip_status string, "
            "changed_wip_status string, biis_event_id int, biis_wip_status_changed_dt date"
        ),
    )
    job = spark.createDataFrame(
        [
            {
                "emplid": "A",
                "empl_rcd": 0,
                "effdt": date(2013, 4, 1),
                "effseq": 0,
                "gvt_wip_status": "F",
            }
        ]
    )
    return AfterloadInputs(
        nwk_action_primary=primary,
        nwk_action_secondary=secondary,
        nwk_action_remarks=remarks,
        ehrp_recs_tracking=tracking,
        ps_gvt_job=job,
    )


def test_run_afterload_procedure_call_order(spark):
    procs = RecordingStoredProcedureAdapter()
    writer = RecordingTableWriter()
    run_afterload(_inputs(spark), RUN_DATE, procs, writer, spark)

    assert procs.call_names == [
        "update_sequence_number_tbl",
        "create_remarks_non_900",
        "update_non_900",
        "create_remarks_900",
        "update_900_only",
        "update_original_cancelled_transactions",
        "check_wip_status",
        "gather_run_counts",
    ]
    # gather_run_counts receives NULL (None), matching the legacy call.
    assert procs.calls[-1] == ("gather_run_counts", None)


def test_run_afterload_computes_wip_start_date(spark):
    procs = RecordingStoredProcedureAdapter()
    writer = RecordingTableWriter()
    result = run_afterload(_inputs(spark), RUN_DATE, procs, writer, spark)
    assert result.wip_start_date == date(2013, 4, 1)


def test_run_afterload_emits_expected_plans(spark):
    cfg = Ehrp2BiisConfig()
    procs = RecordingStoredProcedureAdapter()
    writer = RecordingTableWriter()
    run_afterload(_inputs(spark), RUN_DATE, procs, writer, spark, cfg)

    targets = [(p.target, p.mode) for p in writer.applied]

    # Step 04 overwrite of the secondary table happens first.
    assert targets[0] == ("nknight.nwk_action_secondary_tbl", WriteMode.OVERWRITE)
    # PROCESS_TABLE overwrite present.
    assert (cfg.process_table, WriteMode.OVERWRITE) in targets
    # History promotion appends present.
    assert (cfg.action_primary_all_table, WriteMode.APPEND) in targets
    # Cancelled replacement deletes present.
    assert (cfg.action_secondary_all_table, WriteMode.DELETE_BY_KEYS) in targets
    # Truncate is the final plan.
    assert targets[-1] == (cfg.new_actions_table, WriteMode.TRUNCATE)


def test_run_afterload_default_wip_start_date_when_no_change(spark):
    cfg = Ehrp2BiisConfig()
    inputs = _inputs(spark)
    # Make job status equal tracking so no WIP change qualifies.
    job = spark.createDataFrame(
        [
            {
                "emplid": "A",
                "empl_rcd": 0,
                "effdt": date(2013, 4, 1),
                "effseq": 0,
                "gvt_wip_status": "P",
            }
        ]
    )
    inputs.ps_gvt_job = job
    procs = RecordingStoredProcedureAdapter()
    writer = RecordingTableWriter()
    result = run_afterload(inputs, RUN_DATE, procs, writer, spark, cfg)
    assert result.wip_start_date == RUN_DATE + timedelta(days=cfg.default_startdt_offset_days)
