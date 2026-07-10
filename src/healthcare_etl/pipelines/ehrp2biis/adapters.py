"""Injectable boundaries for effects Spark cannot faithfully reproduce.

Two kinds of external effect show up in the legacy flow:

1. **Opaque Oracle stored procedures / PL-SQL packages.** These contain business
   logic that is *not present* in the migrated sources (only the ``EXEC`` call is).
   We cannot and must not pretend Spark reproduces them, so they live behind the
   :class:`StoredProcedureAdapter` protocol and are documented as external
   compatibility dependencies (see ``docs/pipelines/ehrp2biis.md``).

2. **Transactional table writes** (``INSERT``/``DELETE``/``TRUNCATE``). The pure
   layer returns :class:`~healthcare_etl.pipelines.ehrp2biis.write_plan.WritePlan`
   objects; a :class:`TableWriter` (supplied by the foundation I/O workstream)
   executes them.

The concrete Oracle-backed implementations are intentionally **not** provided here
- they belong to the foundation/integration layer. This module ships only the
protocols plus in-memory doubles used by the tests, so nothing in this package has
an Oracle or network dependency.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date
from typing import Protocol, runtime_checkable

from .write_plan import WritePlan


@runtime_checkable
class StoredProcedureAdapter(Protocol):
    """Boundary for the opaque Oracle procedures invoked by the afterload.

    Each method maps 1:1 to an ``EXEC``/``execute`` in ``ehrp2biis_afterload.sql``
    (or ``alter procedure ... compile`` immediately preceding it). Implementations
    are expected to call the real procedure over a database connection. Because the
    procedure bodies are not in the migrated sources, these are compatibility
    dependencies rather than re-implementations.
    """

    def update_sequence_number_tbl(self) -> None:
        """``update_sequence_number_tbl_p`` - advance per-year event-id sequences."""

    def create_remarks_non_900(self) -> None:
        """``HISTDBA.UPDT_ERP2BIIS_CRE8_REMARKS01_P`` - build remarks for non-900s."""

    def update_non_900(self) -> None:
        """``HISTDBA.UPDATE_ERP2BIIS_NO900S01_p`` - format non-900-series records."""

    def create_remarks_900(self) -> None:
        """``HISTDBA.ERP2BIIS_CRE8_REMARKS_900s01`` - build remarks for 900-series."""

    def update_900_only(self) -> None:
        """``HISTDBA.UPDATE_ERP2BIIS_900SONLY01_P`` - format 900-series records."""

    def update_original_cancelled_transactions(self) -> None:
        """``HISTDBA.UPDT_ORIG_CANCELLED_TRANS01_P`` - flag cancelled originals."""

    def check_wip_status(self) -> None:
        """``chk_ehrp2biis_wip_status_p`` - reconcile WIP status using P_STARTDT."""

    def gather_run_counts(self, load_date: date | None) -> None:
        """``HISTDBA.GATHER_EHRP2BIIS_RUNCOUNTS_P`` - record run counts.

        The legacy call passes ``NULL``; ``load_date=None`` preserves that.
        """

    @property
    def call_names(self) -> list[str]:
        """Return procedure names in invocation order for run metadata."""


@runtime_checkable
class TableWriter(Protocol):
    """Boundary that executes :class:`WritePlan` objects transactionally."""

    def apply(self, plan: WritePlan) -> None:
        """Execute a single write plan against its target table."""


# ---------------------------------------------------------------------------
# In-memory test doubles (no Oracle / no network).
# ---------------------------------------------------------------------------


@dataclass
class RecordingStoredProcedureAdapter:
    """Records the order of stored-procedure invocations for assertions in tests."""

    calls: list[tuple[str, object]] = field(default_factory=list)

    def _record(self, name: str, arg: object = None) -> None:
        self.calls.append((name, arg))

    def update_sequence_number_tbl(self) -> None:
        self._record("update_sequence_number_tbl")

    def create_remarks_non_900(self) -> None:
        self._record("create_remarks_non_900")

    def update_non_900(self) -> None:
        self._record("update_non_900")

    def create_remarks_900(self) -> None:
        self._record("create_remarks_900")

    def update_900_only(self) -> None:
        self._record("update_900_only")

    def update_original_cancelled_transactions(self) -> None:
        self._record("update_original_cancelled_transactions")

    def check_wip_status(self) -> None:
        self._record("check_wip_status")

    def gather_run_counts(self, load_date: date | None) -> None:
        self._record("gather_run_counts", load_date)

    @property
    def call_names(self) -> list[str]:
        return [name for name, _ in self.calls]


@dataclass
class RecordingTableWriter:
    """Collects applied :class:`WritePlan` objects instead of touching a database."""

    applied: list[WritePlan] = field(default_factory=list)

    def apply(self, plan: WritePlan) -> None:
        self.applied.append(plan)

    def plans_for(self, target: str) -> list[WritePlan]:
        return [p for p in self.applied if p.target == target]
