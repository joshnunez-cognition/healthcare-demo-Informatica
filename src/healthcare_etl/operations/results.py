"""Shared structured result primitives for operational tasks."""

from __future__ import annotations

from enum import Enum


class OperationStatus(str, Enum):
    """Outcome status shared by every operational result."""

    SUCCESS = "success"
    FAILURE = "failure"

    def __str__(self) -> str:  # pragma: no cover - trivial
        return self.value
