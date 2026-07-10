"""Pure afterload transformations (migrated from ``ehrp2biis_afterload.sql``).

Each function corresponds to a block of the legacy afterload script. They take
PySpark ``DataFrame`` inputs plus an explicit ``run_date`` (the legacy
``trunc(sysdate)``) and config, and return either a transformed ``DataFrame`` or an
explicit :class:`~healthcare_etl.pipelines.ehrp2biis.write_plan.WritePlan`. They do
**not** perform any I/O; the orchestration layer applies the plans.

Opaque stored-procedure steps interleaved in the script
(``UPDATE_ERP2BIIS_*``, ``GATHER_EHRP2BIIS_RUNCOUNTS_P`` ...) are *not* handled here
- they are invoked through the
:class:`~healthcare_etl.pipelines.ehrp2biis.adapters.StoredProcedureAdapter`.
"""

from __future__ import annotations

from datetime import date, timedelta
from typing import List

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from .config import Ehrp2BiisConfig
from .write_plan import WriteMode, WritePlan


def nullify_retained_steps(
    action_secondary: DataFrame,
    action_primary: DataFrame,
    run_date: date,
    config: Ehrp2BiisConfig = Ehrp2BiisConfig(),
) -> DataFrame:
    """Step 04 - null out sentinel ``retnd1_step_cd`` for today's non-900 events.

    Legacy::

        UPDATE nwk_action_secondary_tbl a
        SET a.retnd1_step_cd = NULL
        WHERE a.event_id IN (SELECT b.event_id FROM nwk_action_primary_tbl b
                             WHERE b.load_date = trunc(SYSDATE)
                               AND b.event_id < 9000000000)
          AND a.retnd1_step_cd = '0.0000000000000';

    Returns ``action_secondary`` with the matching rows' ``retnd1_step_cd`` set to
    NULL (all other rows and columns untouched).
    """
    eligible_events = (
        action_primary.filter(
            (F.col("load_date") == F.lit(run_date))
            & (F.col("event_id") < F.lit(config.non_900_threshold))
        )
        .select("event_id")
        .distinct()
        .withColumn("_eligible", F.lit(True))
    )

    joined = action_secondary.join(eligible_events, on="event_id", how="left")
    condition = (
        F.col("_eligible").isNotNull()
        & (F.col("retnd1_step_cd") == F.lit(config.retained_step_sentinel))
    )
    updated = joined.withColumn(
        "retnd1_step_cd",
        F.when(condition, F.lit(None).cast(action_secondary.schema["retnd1_step_cd"].dataType))
        .otherwise(F.col("retnd1_step_cd")),
    ).drop("_eligible")

    # Preserve original column order.
    return updated.select(*action_secondary.columns)


def compute_wip_start_date(
    ehrp_recs_tracking: DataFrame,
    ps_gvt_job: DataFrame,
    run_date: date,
    config: Ehrp2BiisConfig = Ehrp2BiisConfig(),
) -> date:
    """Select ``PROCESS_TABLE.P_STARTDT`` from the earliest un-actioned WIP change.

    Legacy (paraphrased)::

        UPDATE PROCESS_TABLE SET P_STARTDT = NULL;
        UPDATE PROCESS_TABLE SET P_STARTDT =
          (SELECT effdt FROM (
             SELECT a.effdt
             FROM ehrp_recs_tracking_tbl a, ps_gvt_job b
             WHERE a.emplid = b.emplid AND a.empl_rcd = b.empl_rcd
               AND a.effdt = b.effdt AND a.effseq = b.effseq
               AND a.gvt_wip_status <> b.gvt_wip_status
               AND a.changed_wip_status IS NULL
             ORDER BY a.effdt, a.biis_event_id) WHERE ROWNUM < 2);
        UPDATE PROCESS_TABLE SET P_STARTDT = trunc(sysdate) + 10000
          WHERE P_STARTDT IS NULL;

    Returns the earliest such ``effdt``; if there is no qualifying WIP change,
    returns ``run_date + default_startdt_offset_days`` (legacy default).
    """
    keys = ["emplid", "empl_rcd", "effdt", "effseq"]
    tracking = ehrp_recs_tracking.select(
        *keys,
        F.col("gvt_wip_status").alias("_old_status"),
        F.col("biis_event_id"),
        F.col("changed_wip_status"),
    )
    job = ps_gvt_job.select(*keys, F.col("gvt_wip_status").alias("_new_status"))

    candidates = (
        tracking.join(job, on=keys, how="inner")
        .filter(
            (F.col("_old_status") != F.col("_new_status"))
            & F.col("changed_wip_status").isNull()
        )
        .orderBy(F.col("effdt").asc(), F.col("biis_event_id").asc())
        .limit(1)
        .collect()
    )

    if candidates:
        return candidates[0]["effdt"]
    return run_date + timedelta(days=config.default_startdt_offset_days)


def promote_daily_history(
    nwk_action_primary: DataFrame,
    nwk_action_secondary: DataFrame,
    nwk_action_remarks: DataFrame,
    run_date: date,
    config: Ehrp2BiisConfig = Ehrp2BiisConfig(),
) -> List[WritePlan]:
    """Append today's freshly loaded records into the ``*_ALL`` history tables.

    Legacy::

        INSERT INTO action_primary_all   SELECT * FROM nwk_action_primary_tbl
            WHERE load_date = trunc(sysdate);
        INSERT INTO action_secondary_all SELECT * FROM nwk_action_secondary_tbl
            WHERE event_id IN (SELECT event_id FROM nwk_action_primary_tbl
                               WHERE load_date = trunc(sysdate));
        INSERT INTO action_remarks_all   SELECT * FROM nwk_action_remarks_tbl
            WHERE event_id IN (...same...);

    Returns three ``APPEND`` write plans (primary, secondary, remarks).
    """
    todays_primary = nwk_action_primary.filter(F.col("load_date") == F.lit(run_date))
    event_ids = todays_primary.select("event_id").distinct()

    secondary = nwk_action_secondary.join(event_ids, on="event_id", how="left_semi")
    remarks = nwk_action_remarks.join(event_ids, on="event_id", how="left_semi")

    return [
        WritePlan(
            target=config.action_primary_all_table,
            mode=WriteMode.APPEND,
            data=todays_primary,
            description="Promote today's primary rows to history (load_date = run_date)",
        ),
        WritePlan(
            target=config.action_secondary_all_table,
            mode=WriteMode.APPEND,
            data=secondary,
            description="Promote today's secondary rows (event_id in today's primary)",
        ),
        WritePlan(
            target=config.action_remarks_all_table,
            mode=WriteMode.APPEND,
            data=remarks,
            description="Promote today's remarks rows (event_id in today's primary)",
        ),
    ]


def _cancelled_event_ids(
    ehrp_recs_tracking: DataFrame, run_date: date
) -> DataFrame:
    """``biis_event_id`` for actions whose WIP status flipped today."""
    return (
        ehrp_recs_tracking.filter(
            F.col("biis_wip_status_changed_dt") == F.lit(run_date)
        )
        .select(F.col("biis_event_id").alias("event_id"))
        .distinct()
    )


def replace_cancelled_actions(
    ehrp_recs_tracking: DataFrame,
    nwk_action_primary: DataFrame,
    nwk_action_secondary: DataFrame,
    nwk_action_remarks: DataFrame,
    run_date: date,
    config: Ehrp2BiisConfig = Ehrp2BiisConfig(),
) -> List[WritePlan]:
    """Delete-then-reinsert history rows for actions cancelled/changed today.

    Legacy (for each of secondary_all, remarks_all, primary_all)::

        DELETE FROM <all> d WHERE d.event_id IN
            (SELECT b.biis_event_id FROM ehrp_recs_tracking_tbl b
             WHERE b.biis_wip_status_changed_dt = trunc(sysdate));
        INSERT INTO <all> SELECT * FROM <nwk_tbl> d WHERE d.event_id IN (...same...);

    Returns an ordered list of write plans: three deletes (secondary, remarks,
    primary - the legacy delete order) followed by three appends (primary,
    secondary, remarks - the legacy insert order), matching the SQL exactly.
    """
    event_ids = _cancelled_event_ids(ehrp_recs_tracking, run_date)

    primary = nwk_action_primary.join(event_ids, on="event_id", how="left_semi")
    secondary = nwk_action_secondary.join(event_ids, on="event_id", how="left_semi")
    remarks = nwk_action_remarks.join(event_ids, on="event_id", how="left_semi")

    delete_plans = [
        WritePlan(
            target=config.action_secondary_all_table,
            mode=WriteMode.DELETE_BY_KEYS,
            keys=event_ids,
            key_columns=("event_id",),
            description="Remove stale cancelled secondary rows before reinsert",
        ),
        WritePlan(
            target=config.action_remarks_all_table,
            mode=WriteMode.DELETE_BY_KEYS,
            keys=event_ids,
            key_columns=("event_id",),
            description="Remove stale cancelled remarks rows before reinsert",
        ),
        WritePlan(
            target=config.action_primary_all_table,
            mode=WriteMode.DELETE_BY_KEYS,
            keys=event_ids,
            key_columns=("event_id",),
            description="Remove stale cancelled primary rows before reinsert",
        ),
    ]
    insert_plans = [
        WritePlan(
            target=config.action_primary_all_table,
            mode=WriteMode.APPEND,
            data=primary,
            description="Reinsert cancelled primary rows from nwk table",
        ),
        WritePlan(
            target=config.action_secondary_all_table,
            mode=WriteMode.APPEND,
            data=secondary,
            description="Reinsert cancelled secondary rows from nwk table",
        ),
        WritePlan(
            target=config.action_remarks_all_table,
            mode=WriteMode.APPEND,
            data=remarks,
            description="Reinsert cancelled remarks rows from nwk table",
        ),
    ]
    return delete_plans + insert_plans


def truncate_new_actions_plan(
    config: Ehrp2BiisConfig = Ehrp2BiisConfig(),
) -> WritePlan:
    """Final step - ``TRUNCATE TABLE nknight.nwk_new_ehrp_actions_tbl``.

    The legacy comment notes this avoids an unintended re-load on Sunday.
    """
    return WritePlan(
        target=config.new_actions_table,
        mode=WriteMode.TRUNCATE,
        description="Truncate new-actions staging table before next load",
    )
