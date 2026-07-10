"""Side-effect adapters for the FDA Leave pipeline.

The transformation modules are pure; anything that touches the outside world
(email, file transfer) is modelled behind these small protocols so it can be
injected and stubbed in tests.  ``m_1100_PM_FDA_Send_Email`` and the session
post-command file transfer are the only such effects.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Protocol


@dataclass(frozen=True)
class EmailMessage:
    """Payload assembled from the session's Email task attributes."""

    to: str
    subject: str
    body: str


class EmailAdapter(Protocol):
    """Sends the completion email (``s_1100_PM_FDA_Send_Email``)."""

    def send(self, message: EmailMessage) -> None: ...


class FileTransferAdapter(Protocol):
    """Moves the produced FDA output file to its downstream destination."""

    def transfer(self, source_path: str, destination_path: str) -> None: ...


@dataclass
class RecordingEmailAdapter:
    """Test/dry-run adapter that records messages instead of sending them."""

    sent: list[EmailMessage] = field(default_factory=list)

    def send(self, message: EmailMessage) -> None:
        self.sent.append(message)


@dataclass
class RecordingFileTransferAdapter:
    """Test/dry-run adapter that records transfers instead of performing them."""

    transfers: list[tuple[str, str]] = field(default_factory=list)

    def transfer(self, source_path: str, destination_path: str) -> None:
        self.transfers.append((source_path, destination_path))


def build_email_message(email_list: str, subject: str, message_body: str) -> EmailMessage:
    """Assemble the ``m_1100`` email.

    The session sends to ``$$WF_CPM_EMAIL_LIST`` with subject ``$$WF_SUBJECT``
    and body ``%a<.../fda_extract_message_file.txt>`` -- i.e. the message file's
    contents inlined.
    """
    return EmailMessage(to=email_list, subject=subject, body=message_body)
