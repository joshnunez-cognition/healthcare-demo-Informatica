"""PySpark migration of the Informatica ``wf_LES`` workflow.

The legacy workflow (``XML/LES``) reads the biweekly LES (Leave & Earnings
Statement) fixed-width input file, validates its header/trailer, loads the
primary/header/detail tables, routes and normalizes the many LES record types
(``0``, ``*E``, ``*1``-``*6``, ``*C``/``*D``/``*L``/``*M``/``*R``/``*T``/``*U``),
derives current/retro earnings and leave rows, builds report tables, counters,
and the NIH extract.

This package re-implements that logic as pure PySpark DataFrame
transformations driven by the extracted record layouts.  Side effects
(database/file writes) are never performed inside the transformations; they are
described by :class:`~healthcare_etl.pipelines.les.write_plan.WritePlan`
objects and executed by an explicit adapter.
"""
from __future__ import annotations

from healthcare_etl.pipelines.les import record_layouts
from healthcare_etl.pipelines.les.schema import (
    FieldSpec,
    RecordLayout,
    get_layout,
    layout_for_marker,
)
from healthcare_etl.pipelines.les.schema import (
    record_layouts as record_layout_map,
)
from healthcare_etl.pipelines.les.write_plan import WritePlan

__all__ = [
    "record_layouts",
    "FieldSpec",
    "RecordLayout",
    "get_layout",
    "layout_for_marker",
    "record_layout_map",
    "WritePlan",
]
