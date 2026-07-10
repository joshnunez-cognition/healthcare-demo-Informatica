"""Explicit, side-effect-free description of a target load.

The transformation functions never write to a database or file.  Instead they
return :class:`WritePlan` objects that name the target, the mode, and carry the
computed DataFrame.  A separate adapter (supplied by the shared packaging layer)
is responsible for actually persisting a plan, keeping all IO out of the pure
transformation code so it stays unit-testable.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Dict, Optional

from pyspark.sql import DataFrame


@dataclass(frozen=True)
class WritePlan:
    """A planned write of ``dataframe`` to ``target``.

    ``target``     - logical target name (matches the Informatica target, e.g.
                     ``LES_PRIMARY_DATA_TBL`` or the ``LES_NIH_EMPLOYEE_DETAIL``
                     flat file).
    ``dataframe``  - the fully-derived output DataFrame (no IO performed).
    ``mode``       - ``"insert"`` (append) by default; report loads use the same.
    ``kind``       - ``"table"`` or ``"file"``.
    ``options``    - free-form adapter hints (file path, load number, ...).
    """

    target: str
    dataframe: DataFrame
    mode: str = "insert"
    kind: str = "table"
    options: Dict[str, str] = field(default_factory=dict)

    def with_dataframe(self, dataframe: DataFrame) -> "WritePlan":
        return WritePlan(
            target=self.target,
            dataframe=dataframe,
            mode=self.mode,
            kind=self.kind,
            options=dict(self.options),
        )


@dataclass(frozen=True)
class WritePlanSet:
    """An ordered collection of write plans produced by one mapping."""

    plans: Dict[str, WritePlan] = field(default_factory=dict)

    def add(self, plan: WritePlan) -> "WritePlanSet":
        merged = dict(self.plans)
        merged[plan.target] = plan
        return WritePlanSet(merged)

    def targets(self) -> list:
        return list(self.plans)

    def get(self, target: str) -> Optional[WritePlan]:
        return self.plans.get(target)


__all__ = ["WritePlan", "WritePlanSet"]
