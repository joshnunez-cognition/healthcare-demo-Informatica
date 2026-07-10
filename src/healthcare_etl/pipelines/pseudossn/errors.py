"""Validation errors that mirror the legacy Informatica ``ABORT()`` calls.

Raising one of these is the PySpark equivalent of a session that ABORTs and
therefore stops the downstream workflow chain.
"""

from __future__ import annotations


class PseudossnValidationError(Exception):
    """Raised when a pre-load validation fails (legacy ``ABORT``)."""


class HeaderDateError(PseudossnValidationError):
    """Header date is not a valid date or not in the current pay period."""


class RecordCountMismatchError(PseudossnValidationError):
    """Trailer record count does not match the detail record count."""
