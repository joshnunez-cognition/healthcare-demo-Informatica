"""Workflow orchestration for ``wf_LES``.

Encodes the session dependency graph extracted from the ``WORKFLOWLINK`` edges
of the export and provides the small adapter seam used to execute
:class:`~healthcare_etl.pipelines.les.write_plan.WritePlan` objects.  The
transformation modules stay pure; only :func:`execute_write_plans` performs IO,
and only through an injected ``WriteAdapter``.
"""
from __future__ import annotations

from collections.abc import Iterable
from typing import Protocol

from healthcare_etl.pipelines.les.write_plan import WritePlan, WritePlanSet

# session -> immediate successor (from the workflow's WORKFLOWLINK edges).
WORKFLOW_EDGES: list[tuple] = [
    ("Start", "s_LES_Current_Pay_Period"),
    ("s_LES_Current_Pay_Period", "s_LES_Verify_Header"),
    ("s_LES_Verify_Header", "s_LES_Verify_Record_Count"),
    ("s_LES_Verify_Record_Count", "s_LES_Load_LES_HEADER_TBL"),
    ("s_LES_Load_LES_HEADER_TBL", "s_LES_Load_LES_EMP_DETAIL_TBL"),
    ("s_LES_Load_LES_EMP_DETAIL_TBL", "s_LES_Load_LES_EMP_DETAIL_RECTYPE_1_TBL"),
    ("s_LES_Load_LES_EMP_DETAIL_RECTYPE_1_TBL", "s_LES_Load_LES_EMP_DETAIL_RECTYPE_2_TBL"),
    ("s_LES_Load_LES_EMP_DETAIL_RECTYPE_2_TBL", "s_LES_Load_LES_EMP_DETAIL_RECTYPE_3_TBL"),
    ("s_LES_Load_LES_EMP_DETAIL_RECTYPE_3_TBL", "s_LES_Load_LES_EMP_DETAIL_RECTYPE_4_TBL"),
    ("s_LES_Load_LES_EMP_DETAIL_RECTYPE_4_TBL", "s_LES_Load_LES_EMP_DETAIL_RECTYPE_5_TBL"),
    ("s_LES_Load_LES_EMP_DETAIL_RECTYPE_5_TBL", "s_LES_Load_LES_EMP_DETAIL_RECTYPE_6_TBL"),
    ("s_LES_Load_LES_EMP_DETAIL_RECTYPE_6_TBL", "s_LES_Load_LES_EMP_DETAIL_RECTYPE_C_TBL"),
    ("s_LES_Load_LES_EMP_DETAIL_RECTYPE_C_TBL", "s_LES_Load_LES_EMP_DETAIL_RECTYPE_R_TBL"),
    ("s_LES_Load_LES_EMP_DETAIL_RECTYPE_R_TBL", "s_LES_Load_LES_EMP_DETAIL_RECTYPE_D_TBL"),
    ("s_LES_Load_LES_EMP_DETAIL_RECTYPE_D_TBL", "s_LES_Load_LES_EMP_DETAIL_RECTYPE_L_TBL"),
    ("s_LES_Load_LES_EMP_DETAIL_RECTYPE_L_TBL", "s_LES_Load_LES_EMP_DETAIL_RECTYPE_U_TBL"),
    ("s_LES_Load_LES_EMP_DETAIL_RECTYPE_U_TBL", "s_LES_Load_LES_EMP_DETAIL_RECTYPE_M_TBL"),
    ("s_LES_Load_LES_EMP_DETAIL_RECTYPE_M_TBL", "s_LES_Load_LES_EMP_DETAIL_RECTYPE_T_TBL"),
    ("s_LES_Load_LES_EMP_DETAIL_RECTYPE_T_TBL", "s_LES_Load_LES_PRIMARY_DATA_TBL"),
    ("s_LES_Load_LES_PRIMARY_DATA_TBL", "s_LES_Load_LES_EMP_DETAIL_CURR_EARN_TBL"),
    ("s_LES_Load_LES_EMP_DETAIL_CURR_EARN_TBL", "s_LES_Load_LES_EMP_DETAIL_RETRO_EARN_TBL"),
    ("s_LES_Load_LES_EMP_DETAIL_RETRO_EARN_TBL", "s_LES_Load_LES_EMP_DETAIL_LEAVE_TBL"),
    ("s_LES_Load_LES_EMP_DETAIL_LEAVE_TBL", "s_LESRPT_Load_LESC"),
    ("s_LESRPT_Load_LESC", "s_LESRPT_Load_LESD"),
    ("s_LESRPT_Load_LESD", "s_LESRPT_Load_LESL"),
    ("s_LESRPT_Load_LESL", "s_LESRPT_Load_LESM"),
    ("s_LESRPT_Load_LESM", "s_LESRPT_Load_LESR"),
    ("s_LESRPT_Load_LESR", "s_LESRPT_Load_LESS"),
    ("s_LESRPT_Load_LESS", "s_LESRPT_Load_LEST"),
    ("s_LESRPT_Load_LEST", "s_LESRPT_Load_LESU"),
    ("s_LESRPT_Load_LESU", "s_LES_NIH_FILE"),
    ("s_LES_NIH_FILE", "s_LES_Build_Message_Counters"),
    ("s_LES_Build_Message_Counters", "email_LES_Complete"),
]


def workflow_order() -> list[str]:
    """Topologically ordered list of workflow sessions (linear chain)."""
    successors: dict[str, str] = {a: b for a, b in WORKFLOW_EDGES}
    order: list[str] = []
    node = "Start"
    seen = set()
    while node is not None and node not in seen:
        order.append(node)
        seen.add(node)
        node = successors.get(node)
    return order


class WriteAdapter(Protocol):
    """Side-effecting sink for write plans (implemented by shared packaging)."""

    def write(self, plan: WritePlan) -> None:  # pragma: no cover - protocol
        ...


def execute_write_plans(
    plan_sets: Iterable[WritePlanSet], adapter: WriteAdapter
) -> list[str]:
    """Execute every plan through ``adapter``; returns the targets written."""
    written: list[str] = []
    for plan_set in plan_sets:
        for target in plan_set.targets():
            adapter.write(plan_set.get(target))
            written.append(target)
    return written


__all__ = ["WORKFLOW_EDGES", "workflow_order", "WriteAdapter", "execute_write_plans"]
