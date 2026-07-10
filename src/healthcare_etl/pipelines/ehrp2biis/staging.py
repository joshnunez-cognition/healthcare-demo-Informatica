"""Staging transformations (migrated from ``XML/EHRP2BIIS_UPDATE`` / ``step01``).

The legacy Informatica mapping reads new EHRP actions (``NWK_NEW_EHRP_ACTIONS_TBL``)
joined to the EHRP job feed (``PS_GVT_JOB``), enriches them through a large set of
``PS_GVT_*`` lookups, and writes three targets: ``NWK_ACTION_PRIMARY_TBL``,
``NWK_ACTION_SECONDARY_TBL`` and ``EHRP_RECS_TRACKING_TBL``.

Most of the ~200 output fields are opaque per-field ``IIF``/``DECODE`` expressions
whose *inputs* come from lookups that are not in the migrated sources. We therefore
re-implement a **representative** subset of the concrete, recoverable derivations:

* the natural-key join between the new-actions feed and the job feed,
* the per-year ``event_id`` assignment
  (``v_EVENT_ID = IIF(year == prev_year, v_EVENT_ID + 1, EHRP_SEQ_NUMBER + 1)``),
* the 900-series classification used throughout the afterload,
* a handful of illustrative scalar derivations that are fully specified in the
  mapping (``LOAD_DATE``, ``LOAD_ID``, ``AGCY_ASSIGN_CD``,
  ``PERMANENT_TEMP_POSITION_CD``, ``EVENT_SUBMITTED_DTE``).

All functions are pure: DataFrames + explicit ``run_date``/config in, DataFrame out.
"""

from __future__ import annotations

from datetime import date

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

from .config import DEFAULT_CONFIG, Ehrp2BiisConfig


def join_new_actions_to_job(new_actions: DataFrame, job: DataFrame) -> DataFrame:
    """Inner-join the new-actions feed to the EHRP job feed on the natural key.

    Mirrors the Source Qualifier ``SQ_PS_GVT_JOB`` which drives the mapping from
    ``PS_GVT_JOB`` for rows present in ``NWK_NEW_EHRP_ACTIONS_TBL``. The join key is
    ``(emplid, empl_rcd, effdt, effseq)``.
    """
    keys = ["emplid", "empl_rcd", "effdt", "effseq"]
    new_keys = new_actions.select(*keys).distinct()
    return job.join(new_keys, on=keys, how="inner")


def with_effdt_year(df: DataFrame) -> DataFrame:
    """Add ``effdt_year`` (``exp_GET_EFFDT_YEAR``: ``GET_DATE_PART(EFFDT,'YYYY')``)."""
    return df.withColumn("effdt_year", F.year(F.col("effdt")))


def assign_event_ids(
    df: DataFrame,
    sequence_seed: DataFrame,
    config: Ehrp2BiisConfig = DEFAULT_CONFIG,
) -> DataFrame:
    """Assign ``event_id`` per the mapping's stateful sequence logic.

    Legacy expression (over input sorted by effdt/effseq within a year)::

        v_CURRENT_YEAR = GET_DATE_PART(EFFDT, 'YYYY')
        v_EVENT_ID = IIF(v_CURRENT_YEAR = v_PREVIOUS_YEAR,
                         v_EVENT_ID + 1,          -- next row, same year
                         EHRP_SEQ_NUMBER + 1)     -- first row of a new year
        o_EVENT_ID = v_EVENT_ID

    ``EHRP_SEQ_NUMBER`` is the last used sequence for the year, looked up from
    ``SEQUENCE_NUM_TBL`` via ``lkp_OLD_SEQUENCE_NUMBER`` on ``EHRP_YEAR = year``.
    Here we reproduce it deterministically: for each year, order the rows and add a
    dense rank to the year's seed value.

    Args:
        df: Rows carrying at least ``effdt``/``effseq`` (``effdt_year`` optional).
        sequence_seed: ``SEQUENCE_NUM_TBL`` projection with columns
            ``ehrp_year`` and ``ehrp_seq_number`` (the last used id for that year).
        config: pipeline config (unused today, accepted for symmetry/extension).
    """
    if "effdt_year" not in df.columns:
        df = with_effdt_year(df)

    seed = sequence_seed.select(
        F.col("ehrp_year").alias("_seed_year"),
        F.col("ehrp_seq_number").cast("long").alias("_seed_seq"),
    )
    joined = df.join(
        seed, on=df["effdt_year"] == seed["_seed_year"], how="left"
    ).drop("_seed_year")

    # Deterministic per-year ordering reproduces the mapping's sorted-input increment.
    order = Window.partitionBy("effdt_year").orderBy(
        F.col("effdt").asc(), F.col("effseq").asc(), F.col("emplid").asc(),
        F.col("empl_rcd").asc(),
    )
    within_year = F.row_number().over(order)
    return joined.withColumn(
        "event_id", (F.coalesce(F.col("_seed_seq"), F.lit(0)) + within_year).cast("long")
    ).drop("_seed_seq")


def with_series_flag(
    df: DataFrame, config: Ehrp2BiisConfig = DEFAULT_CONFIG
) -> DataFrame:
    """Add boolean ``is_900_series`` (``event_id >= NON_900_THRESHOLD``)."""
    return df.withColumn(
        "is_900_series", F.col("event_id") >= F.lit(config.non_900_threshold)
    )


def split_by_series(
    df: DataFrame, config: Ehrp2BiisConfig = DEFAULT_CONFIG
) -> tuple[DataFrame, DataFrame]:
    """Split into ``(non_900, series_900)`` DataFrames.

    Reproduces the branching the afterload relies on: non-900s are formatted by
    ``UPDATE_ERP2BIIS_NO900S01_p`` and 900s by ``UPDATE_ERP2BIIS_900SONLY01_P``.
    """
    flagged = df if "is_900_series" in df.columns else with_series_flag(df, config)
    non_900 = flagged.filter(~F.col("is_900_series"))
    series_900 = flagged.filter(F.col("is_900_series"))
    return non_900, series_900


def _load_id(run_date: date) -> Column:
    """``'NK' || YYYY || MM || DD`` of the run date (``o_LOAD_ID``)."""
    return F.lit("NK" + run_date.strftime("%Y%m%d"))


def derive_representative_fields(
    df: DataFrame, run_date: date
) -> DataFrame:
    """Add a representative subset of fully-specified scalar derivations.

    These are the mapping expressions whose logic is self-contained (no opaque
    lookup input):

    * ``o_LOAD_DATE = trunc(sysdate)``            -> ``load_date``
    * ``o_LOAD_ID   = 'NK' || YYYY || MM || DD``  -> ``load_id``
    * ``o_AGCY_ASSIGN_CD = COMPANY || GVT_SUB_AGENCY`` -> ``agcy_assign_cd``
    * ``o_PERMANENT_TEMP_POSITION_CD`` (REG_TEMP/GVT_WORK_SCHED matrix)
    * ``o_EVENT_SUBMITTED_DTE = NVL(GVT_DATE_WRK, ACTION_DT)``

    Missing optional source columns are tolerated so the function stays usable on
    minimal synthetic inputs.
    """
    out = df.withColumn("load_date", F.lit(run_date).cast("date")).withColumn(
        "load_id", _load_id(run_date)
    )

    if {"company", "gvt_sub_agency"} <= set(out.columns):
        out = out.withColumn(
            "agcy_assign_cd", F.concat(F.col("company"), F.col("gvt_sub_agency"))
        )

    if {"reg_temp", "gvt_work_sched"} <= set(out.columns):
        rt, ws = F.col("reg_temp"), F.col("gvt_work_sched")
        perm_temp = (
            F.when((rt == "R") & (ws == "F"), F.lit("1"))
            .when(rt.isin("R", "T") & ws.isin("P", "I"), F.lit("3"))
            .when((rt == "T") & (ws == "F"), F.lit("2"))
            .otherwise(F.lit(None))
        )
        out = out.withColumn("permanent_temp_position_cd", perm_temp)

    if {"gvt_date_wrk", "action_dt"} <= set(out.columns):
        out = out.withColumn(
            "event_submitted_dte",
            F.coalesce(F.col("gvt_date_wrk"), F.col("action_dt")),
        )

    return out


def build_staged_actions(
    new_actions: DataFrame,
    job: DataFrame,
    sequence_seed: DataFrame,
    run_date: date,
    config: Ehrp2BiisConfig = DEFAULT_CONFIG,
) -> DataFrame:
    """End-to-end representative staging transform (join -> ids -> derivations).

    Returns one enriched row per staged action carrying ``event_id``,
    ``is_900_series``, ``load_date`` and the representative derived fields. The
    orchestration layer persists projections of this into the three legacy targets.
    """
    joined = join_new_actions_to_job(new_actions, job)
    with_year = with_effdt_year(joined)
    with_ids = assign_event_ids(with_year, sequence_seed, config)
    flagged = with_series_flag(with_ids, config)
    return derive_representative_fields(flagged, run_date)
