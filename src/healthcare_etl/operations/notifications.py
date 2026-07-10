"""Notification interfaces used by operational tasks.

The concrete transport (email, chat, ticketing, ...) is intentionally kept
behind the :class:`Notifier` protocol so that operations never hard-code a
delivery mechanism and tests can substitute a fake.  No transport in this
module connects to a network by default; sending email is left to an explicit,
externally configured implementation supplied by the deployment.
"""

from __future__ import annotations

import logging
from collections.abc import Sequence
from dataclasses import dataclass, field
from typing import Protocol, runtime_checkable

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class Notification:
    """A structured message describing an operational outcome."""

    subject: str
    body: str
    recipients: tuple[str, ...] = field(default_factory=tuple)

    def __post_init__(self) -> None:
        # Normalize recipients to an immutable tuple regardless of input type.
        object.__setattr__(self, "recipients", tuple(self.recipients))


@runtime_checkable
class Notifier(Protocol):
    """Anything capable of emitting a :class:`Notification`."""

    def notify(self, notification: Notification) -> None:
        ...


class NullNotifier:
    """A notifier that discards notifications (useful as a safe default)."""

    def notify(self, notification: Notification) -> None:  # noqa: D102
        return None


class LoggingNotifier:
    """A notifier that records notifications via the standard logging module.

    This never touches the network, making it a safe default for local runs
    and tests.
    """

    def __init__(self, log: logging.Logger | None = None, level: int = logging.INFO):
        self._log = log or logger
        self._level = level

    def notify(self, notification: Notification) -> None:  # noqa: D102
        self._log.log(
            self._level,
            "notification subject=%r recipients=%s body=%r",
            notification.subject,
            ",".join(notification.recipients),
            notification.body,
        )


class CollectingNotifier:
    """A notifier that stores notifications in memory.

    Primarily intended for tests and for callers that want to inspect the
    notifications an operation would have emitted.
    """

    def __init__(self) -> None:
        self.notifications: list[Notification] = []

    def notify(self, notification: Notification) -> None:  # noqa: D102
        self.notifications.append(notification)


def coerce_recipients(recipients: Sequence[str] | None) -> tuple[str, ...]:
    """Return a clean tuple of recipient addresses, dropping blanks."""

    if not recipients:
        return ()
    return tuple(r.strip() for r in recipients if r and r.strip())
