"""Runtime parameters and constants for the FDA Leave pipeline.

The legacy workflow is driven by Informatica parameters/variables
(``$Param_*``, ``$$MAP_*``, ``$$WF_*``).  They are grouped here into an
immutable :class:`FdaLeaveParams` object so the transformation functions stay
free of global session state.
"""

from __future__ import annotations

from dataclasses import dataclass, field


@dataclass(frozen=True)
class FdaLeaveParams:
    """Parameters resolved once at workflow start.

    Attributes mirror the PowerCenter parameters/mapping-variables:

    * ``pp_end_year`` / ``pp_num`` -> ``$$MAP_PP_END_YEAR`` / ``$$MAP_PP_NUM``
      (blank => "default to current pay period").
    * ``cycle_id`` -> ``$$MAP_CYCLE_ID``.
    * ``root_directory`` -> ``$Param_Root_Directory``.
    * ``email_list`` -> ``$$WF_CPM_EMAIL_LIST``.
    * ``repository_service_name`` -> ``$PMRepositoryServiceName`` (Dev/Test/Prod).
    """

    pp_end_year: str | None = None
    pp_num: str | None = None
    cycle_id: int | None = None
    root_directory: str = "/data/BIISINT"
    email_list: str = ""
    repository_service_name: str = "Dev_Repo"

    @property
    def in_dir(self) -> str:
        return f"{self.root_directory}/data/int/in/CPM"

    @property
    def out_dir(self) -> str:
        return f"{self.root_directory}/data/int/out/CPM"


# ``exp_Counters`` environment prefix derived from $PMRepositoryServiceName.
ENVIRONMENT_PREFIXES: dict[str, str] = {
    "Dev_": "Dev: ",
    "Test": "Test: ",
    "Prod": "Prod: ",
}

# Filenames referenced by the sessions (see ``docs/pipelines/fda_leave.md``).
INPUT_FILE_GLOB = "tatran*"
CPM_PAY_PERIOD_FILE = "cpm_fda_pay_period_file.txt"
CPM_CPM_PAY_PERIOD_FILE = "cpm_fda_cpm_pay_period_file.txt"
FDA_OUTPUT_FILE_PARAM = "$Param_FDA_12200_out_file"
MESSAGE_FILE = "fda_extract_message_file.txt"


@dataclass(frozen=True)
class CounterLabels:
    """Descriptions/sequence numbers for the four I/O counters (``exp_Counters``)."""

    labels: tuple[tuple[int, str], ...] = field(
        default=(
            (1, "TATRAN Records Read"),
            (2, "Leave Records Read"),
            (3, "Error Records"),
            (4, "New TATRAN Records Written"),
        )
    )


COUNTER_LABELS = CounterLabels()
COUNTER_PROCESS_NAME = "FDA EXTRACT"
