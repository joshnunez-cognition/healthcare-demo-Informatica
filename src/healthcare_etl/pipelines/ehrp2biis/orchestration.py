"""Orchestration for the EHRP-to-BIIS afterload flow.

Sequences the pure transformations, stored-procedure calls and write plans in the
same order as ``ehrp2biis_afterload.sql``. The orchestrator owns the effectful
boundaries (a :class:`~healthcare_etl.pipelines.ehrp2biis.adapters.StoredProcedureAdapter`
and a :class:`~healthcare_etl.pipelines.ehrp2biis.adapters.TableWriter`) but delegates
all row-level logic to the pure functions so the business rules stay testable
without Oracle.

The intermediate ``nwk_action_secondary_tbl`` update from the retained-step
cleanup is expressed as an ``OVERWRITE`` plan; a Spark/Oracle-backed
``TableWriter`` decides how to physically apply it.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from typing import List, Optional

from pyspark.sql import DataFrame, SparkSession

from . import transformations as T
from .adapters import StoredProcedureAdapter, TableWriter
from .config import Ehrp2BiisConfig
from .write_plan import WriteMode, WritePlan


@dataclass
class AfterloadInputs:
    """The DataFrames the afterload consumes (already staged by ``step01``)."""

    nwk_action_primary: DataFrame
    nwk_action_secondary: DataFrame
    nwk_action_remarks: DataFrame
    ehrp_recs_tracking: DataFrame
    ps_gvt_job: DataFrame


@dataclass
class AfterloadResult:
    """What the afterload produced, for inspection/assertions."""

    wip_start_date: date
    plans: List[WritePlan]
    procedure_calls: List[str]


def build_startdt_plan(
    spark: SparkSession,
    start_date: date,
    config: Ehrp2BiisConfig = Ehrp2BiisConfig(),
) -> WritePlan:
    """Build the single-row ``PROCESS_TABLE.p_startdt`` overwrite plan."""
    df = spark.createDataFrame([(start_date,)], schema="p_startdt date")
    return WritePlan(
        target=config.process_table,
        mode=WriteMode.OVERWRITE,
        data=df,
        description="Set PROCESS_TABLE.P_STARTDT for the WIP status check",
    )


def build_retained_step_plan(
    updated_secondary: DataFrame,
    config: Ehrp2BiisConfig = Ehrp2BiisConfig(),
) -> WritePlan:
    """Wrap the nullified secondary DataFrame as an overwrite of the nwk table."""
    return WritePlan(
        target="nknight.nwk_action_secondary_tbl",
        mode=WriteMode.OVERWRITE,
        data=updated_secondary,
        description="Persist retnd1_step_cd nullification (Step 04)",
    )


def run_afterload(
    inputs: AfterloadInputs,
    run_date: date,
    procedures: StoredProcedureAdapter,
    writer: TableWriter,
    spark: Optional[SparkSession] = None,
    config: Ehrp2BiisConfig = Ehrp2BiisConfig(),
) -> AfterloadResult:
    """Execute the afterload in legacy order, returning the plans that were applied.

    Order mirrors ``ehrp2biis_afterload.sql``:

    1. Step 04 - nullify retained steps for today's non-900 events (transform + write).
    2. ``update_sequence_number_tbl_p``.
    3. Non-900 / 900-series formatting procedures (remarks + record formatting).
    4. ``UPDT_ORIG_CANCELLED_TRANS01_P``.
    5. Compute ``P_STARTDT`` from earliest un-actioned WIP change, write PROCESS_TABLE.
    6. ``chk_ehrp2biis_wip_status_p``.
    7. Promote today's records into the ``*_ALL`` history tables.
    8. ``GATHER_EHRP2BIIS_RUNCOUNTS_P(NULL)``.
    9. Replace cancelled actions (delete-then-reinsert in the ``*_ALL`` tables).
    10. Truncate the new-actions staging table.
    """
    spark = spark or inputs.nwk_action_primary.sparkSession
    plans: List[WritePlan] = []

    # (1) Step 04 - retained-step cleanup.
    updated_secondary = T.nullify_retained_steps(
        inputs.nwk_action_secondary, inputs.nwk_action_primary, run_date, config
    )
    retained_plan = build_retained_step_plan(updated_secondary, config)
    writer.apply(retained_plan)
    plans.append(retained_plan)

    # (2) Sequence-number advance (opaque proc).
    procedures.update_sequence_number_tbl()

    # (3) Non-900 then 900-series formatting (opaque procs), legacy order.
    procedures.create_remarks_non_900()
    procedures.update_non_900()
    procedures.create_remarks_900()
    procedures.update_900_only()

    # (4) Flag original cancelled transactions (opaque proc).
    procedures.update_original_cancelled_transactions()

    # (5) WIP start-date selection + PROCESS_TABLE write.
    wip_start = T.compute_wip_start_date(
        inputs.ehrp_recs_tracking, inputs.ps_gvt_job, run_date, config
    )
    startdt_plan = build_startdt_plan(spark, wip_start, config)
    writer.apply(startdt_plan)
    plans.append(startdt_plan)

    # (6) WIP status reconciliation (opaque proc, consumes P_STARTDT).
    procedures.check_wip_status()

    # (7) Daily historical promotion.
    for plan in T.promote_daily_history(
        inputs.nwk_action_primary,
        inputs.nwk_action_secondary,
        inputs.nwk_action_remarks,
        run_date,
        config,
    ):
        writer.apply(plan)
        plans.append(plan)

    # (8) Run counts (opaque proc; legacy passes NULL).
    procedures.gather_run_counts(None)

    # (9) Cancelled-action replacement (delete-then-reinsert).
    for plan in T.replace_cancelled_actions(
        inputs.ehrp_recs_tracking,
        inputs.nwk_action_primary,
        inputs.nwk_action_secondary,
        inputs.nwk_action_remarks,
        run_date,
        config,
    ):
        writer.apply(plan)
        plans.append(plan)

    # (10) Truncate the staging table.
    truncate_plan = T.truncate_new_actions_plan(config)
    writer.apply(truncate_plan)
    plans.append(truncate_plan)

    procedure_calls = getattr(procedures, "call_names", [])
    return AfterloadResult(
        wip_start_date=wip_start,
        plans=plans,
        procedure_calls=list(procedure_calls),
    )
