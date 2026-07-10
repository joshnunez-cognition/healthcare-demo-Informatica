"""Current / retro earnings and leave derivations.

Rec-type ``*C`` (current earnings), ``*R`` (retro earnings) and the leave record
carry a fixed number of repeating ``NAME`` / ``HOURS`` / ``AMT`` (or leave
balance) occurrences on one physical record.  Each load normalizes those
occurrences into one row per populated occurrence, drops blanks, and assigns a
deterministic generated key (``GK_*``) — see :mod:`normalize`.
"""
from __future__ import annotations

from collections.abc import Sequence

from pyspark.sql import DataFrame

from healthcare_etl.pipelines.les.normalize import (
    normalize_repeating_groups,
    occurrence_groups,
)
from healthcare_etl.pipelines.les.write_plan import WritePlan, WritePlanSet

CURR_EARN_TARGET = "LES_EMP_DETAIL_CURR_EARN_TBL"
RETRO_EARN_TARGET = "LES_EMP_DETAIL_RETRO_EARN_TBL"
LEAVE_TARGET = "LES_EMP_DETAIL_LEAVE_TBL"


def normalize_earnings(
    df: DataFrame,
    id_cols: Sequence[str],
    name_prefix: str,
    hours_prefix: str,
    amt_prefix: str,
    count: int = 3,
    key_col: str = "EARN_ID",
    out_prefix: str = "EARN",
) -> DataFrame:
    """Normalize ``count`` earnings occurrences into rows keyed by ``key_col``.

    Occurrence ``i`` reads ``{name,hours,amt}_prefix{i}``; blank-name
    occurrences are dropped.
    """
    out_name = f"{out_prefix}_NAME"
    occurrences = occurrence_groups(
        {
            out_name: name_prefix,
            f"{out_prefix}_HOURS": hours_prefix,
            f"{out_prefix}_AMT": amt_prefix,
        },
        count=count,
    )
    return normalize_repeating_groups(
        df,
        id_cols=id_cols,
        occurrences=occurrences,
        key_col=key_col,
        drop_blank_field=out_name,
    )


def build_current_earnings(
    rectype_c_df: DataFrame,
    id_cols: Sequence[str],
    name_prefix: str = "CURR_EARN_NAME_in",
    hours_prefix: str = "CURR_EARN_HOURS_in",
    amt_prefix: str = "CURR_EARN_AMT_in",
    count: int = 3,
) -> WritePlanSet:
    normalized = normalize_earnings(
        rectype_c_df,
        id_cols=id_cols,
        name_prefix=name_prefix,
        hours_prefix=hours_prefix,
        amt_prefix=amt_prefix,
        count=count,
        key_col="CURR_EARN_ID",
        out_prefix="CURR_EARN",
    )
    return WritePlanSet().add(WritePlan(CURR_EARN_TARGET, normalized))


def build_retro_earnings(
    rectype_r_df: DataFrame,
    id_cols: Sequence[str],
    name_prefix: str = "RETRO_EARN_NAME_in",
    hours_prefix: str = "RETRO_EARN_HOURS_in",
    amt_prefix: str = "RETRO_EARN_AMT_in",
    count: int = 3,
) -> WritePlanSet:
    normalized = normalize_earnings(
        rectype_r_df,
        id_cols=id_cols,
        name_prefix=name_prefix,
        hours_prefix=hours_prefix,
        amt_prefix=amt_prefix,
        count=count,
        key_col="RETRO_EARN_ID",
        out_prefix="RETRO_EARN",
    )
    return WritePlanSet().add(WritePlan(RETRO_EARN_TARGET, normalized))


def build_leave(
    leave_df: DataFrame,
    id_cols: Sequence[str],
    occurrences,
    key_col: str = "LEAVE_ID",
) -> WritePlanSet:
    """Normalize repeating leave occurrences into the leave detail table."""
    name_field = next(iter(occurrences[0]))
    normalized = normalize_repeating_groups(
        leave_df,
        id_cols=id_cols,
        occurrences=occurrences,
        key_col=key_col,
        drop_blank_field=name_field,
    )
    return WritePlanSet().add(WritePlan(LEAVE_TARGET, normalized))


__all__ = [
    "CURR_EARN_TARGET",
    "RETRO_EARN_TARGET",
    "LEAVE_TARGET",
    "normalize_earnings",
    "build_current_earnings",
    "build_retro_earnings",
    "build_leave",
]
