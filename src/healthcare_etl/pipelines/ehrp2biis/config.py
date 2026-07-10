"""Configuration and constants for the EHRP-to-BIIS pipeline.

Values here encode the *literal* business constants found in the legacy sources so
the meaning of each magic number stays traceable to its origin.
"""

from __future__ import annotations

from dataclasses import dataclass, field

# ---------------------------------------------------------------------------
# Business constants recovered from the legacy sources.
# ---------------------------------------------------------------------------

#: Event ids at/above this threshold are "900-series" records that follow a
#: separate formatting path in the afterload (``UPDATE_ERP2BIIS_900SONLY01_P`` /
#: ``ERP2BIIS_CRE8_REMARKS_900s01``) versus the non-900 path
#: (``UPDATE_ERP2BIIS_NO900S01_p`` / ``UPDT_ERP2BIIS_CRE8_REMARKS01_P``).
#: The retained-step cleanup in ``ehrp2biis_afterload.sql`` (Step 04) only touches
#: events with ``event_id < 9000000000``.
NON_900_THRESHOLD: int = 9_000_000_000

#: Sentinel value that ``retnd1_step_cd`` carries when it should be treated as
#: "not populated" and nullified during retained-step cleanup.
#: From ``ehrp2biis_afterload.sql``: ``a.retnd1_step_cd = '0.0000000000000'``.
RETAINED_STEP_SENTINEL: str = "0.0000000000000"

#: When no WIP status change drives ``PROCESS_TABLE.P_STARTDT``, the afterload
#: defaults it to ``trunc(sysdate) + 10000`` (i.e. ~27 years in the future) so the
#: downstream WIP check effectively selects nothing.
DEFAULT_STARTDT_OFFSET_DAYS: int = 10_000

#: Natural key shared by the EHRP job feed, the new-actions feed and the lookups.
JOB_KEY_COLUMNS: tuple[str, ...] = ("emplid", "empl_rcd", "effdt", "effseq")


@dataclass(frozen=True)
class Ehrp2BiisConfig:
    """Tunable configuration for the pipeline.

    Everything defaults to the legacy behaviour; tests and alternate deployments
    can override individual fields without editing transformation code.
    """

    non_900_threshold: int = NON_900_THRESHOLD
    retained_step_sentinel: str = RETAINED_STEP_SENTINEL
    default_startdt_offset_days: int = DEFAULT_STARTDT_OFFSET_DAYS
    job_key_columns: tuple[str, ...] = field(default=JOB_KEY_COLUMNS)

    # Fully-qualified BIIS target tables. Kept as configuration so the transform
    # layer never hard-codes a physical schema.
    action_primary_all_table: str = "action_primary_all"
    action_secondary_all_table: str = "action_secondary_all"
    action_remarks_all_table: str = "action_remarks_all"
    process_table: str = "process_table"
    new_actions_table: str = "nknight.nwk_new_ehrp_actions_tbl"


DEFAULT_CONFIG = Ehrp2BiisConfig()
