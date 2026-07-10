"""Explicit side-effect / write plan for the FDA Leave pipeline.

Rather than have transformation code call ``df.write`` directly, each session's
persistent target is declared here as a :class:`WritePlanEntry`.  A runner (or
an orchestration workstream) consumes :data:`WRITE_PLAN` to perform the actual
loads, while tests assert on the declared metadata.  This keeps the migration's
write semantics (mode, target kind, layout, load order) auditable in one place.
"""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum


class TargetKind(str, Enum):
    ORACLE_TABLE = "oracle_table"
    FLAT_FILE = "flat_file"


class WriteMode(str, Enum):
    INSERT = "insert"       # DD_INSERT (append)
    UPDATE = "update"       # DD_UPDATE (update strategy)
    OVERWRITE = "overwrite" # truncate/replace flat file


@dataclass(frozen=True)
class WritePlanEntry:
    session: str
    target: str
    kind: TargetKind
    mode: WriteMode
    # Producer function reference (module.function) for traceability.
    producer: str
    description: str


WRITE_PLAN: tuple[WritePlanEntry, ...] = (
    WritePlanEntry(
        "s_0020_PM_FDA_Set_CPM_Calendar",
        "CPM_FDA_CPM_PAY_PERIOD_FILE (cpm_fda_cpm_pay_period_file.txt)",
        TargetKind.FLAT_FILE,
        WriteMode.OVERWRITE,
        "calendar.build_pay_period_file",
        "Single-line YYYY-PP token for the CPM calendar.",
    ),
    WritePlanEntry(
        "s_0025_PM_FDA_Set_Pay_Calendar",
        "CPM_FDA_PAY_PERIOD_FILE (cpm_fda_pay_period_file.txt)",
        TargetKind.FLAT_FILE,
        WriteMode.OVERWRITE,
        "calendar.build_pay_period_file",
        "Single-line YYYY-PP token for the pay calendar.",
    ),
    WritePlanEntry(
        "s_0050_PM_FDA_Update_CPM_CYCLE_TBL_FDA",
        "CPM_CYCLE_TBL",
        TargetKind.ORACLE_TABLE,
        WriteMode.UPDATE,
        "cycle.compute_cycle_update",
        "Update the FDA cycle id / PP_END_DTE (DD_UPDATE).",
    ),
    WritePlanEntry(
        "s_0100_PM_FDA_Load_TATRAN_To_DB",
        "HI_PM_FDA_TATRAN_TBL",
        TargetKind.ORACLE_TABLE,
        WriteMode.INSERT,
        "load_tatran.load_tatran",
        "Staged, sequenced TATRAN detail rows.",
    ),
    WritePlanEntry(
        "s_0150_PM_FDA_Error_Counter",
        "ERROR_TBL (CPM/MER/YTD/PAD instances)",
        TargetKind.ORACLE_TABLE,
        WriteMode.INSERT,
        "error_counter.build_error_rows",
        "One error row per leave employee missing a reference record.",
    ),
    WritePlanEntry(
        "s_0200_PM_FDA_Create_200_Rows",
        "HI_PM_FDA_TATRAN_TBL",
        TargetKind.ORACLE_TABLE,
        WriteMode.INSERT,
        "insert_200.build_insert_200_rows",
        "Generated 200-series ('12') leave-balance rows.",
    ),
    WritePlanEntry(
        "s_0300_PM_FDA_Create_Output_File",
        "HI_PM_FDA_TATRAN_FLAT ($Param_FDA_12200_out_file)",
        TargetKind.FLAT_FILE,
        WriteMode.OVERWRITE,
        "output_file.render_output_file",
        "Fixed-width outbound FDA file (minutes-converted, ordered).",
    ),
    WritePlanEntry(
        "s_0500_PM_FDA_IO_Counter",
        "COUNTER_TBL",
        TargetKind.ORACLE_TABLE,
        WriteMode.INSERT,
        "counters.build_counter_rows",
        "Run counters (TATRAN read / leave / errors / written).",
    ),
    WritePlanEntry(
        "s_0500_PM_FDA_IO_Counter",
        "FDA_EXTRACT_MESSAGE_FILE (fda_extract_message_file.txt)",
        TargetKind.FLAT_FILE,
        WriteMode.OVERWRITE,
        "counters.build_message_file",
        "Human-readable counter summary emailed by m_1100.",
    ),
    WritePlanEntry(
        "s_1100_PM_FDA_Send_Email",
        "email:$$WF_CPM_EMAIL_LIST",
        TargetKind.FLAT_FILE,
        WriteMode.OVERWRITE,
        "adapters.build_email_message",
        "Completion email; body is the message file contents.",
    ),
)


# Workflow session order (Start -> ... ), used by the docs and any runner.
SESSION_ORDER: tuple[str, ...] = (
    "s_0010_PM_FDA_Verify_File",
    "s_0020_PM_FDA_Set_CPM_Calendar",
    "s_0025_PM_FDA_Set_Pay_Calendar",
    "s_0050_PM_FDA_Update_CPM_CYCLE_TBL_FDA",
    "s_0100_PM_FDA_Load_TATRAN_To_DB",
    "s_0150_PM_FDA_Error_Counter",
    "s_0200_PM_FDA_Create_200_Rows",
    "s_0300_PM_FDA_Create_Output_File",
    "s_0500_PM_FDA_IO_Counter",
    "s_1100_PM_FDA_Send_Email",
)
