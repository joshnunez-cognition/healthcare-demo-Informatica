"""Injectable side-effect adapters for the CPM_AFPS pipeline.

The PowerCenter workflow writes flat files, concatenates them, and emails /
SFTPs the resulting report.  In the migrated pipeline every side effect is
expressed through one of the protocols below so the pure transforms never touch
the network or the filesystem directly.  The orchestration layer receives
adapter instances and hands them metadata / artifacts; production wiring can
supply real implementations, while tests use the in-memory variants here.

No adapter in this module performs real network or SMTP/SFTP I/O.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass, field
from typing import Protocol

from pyspark.sql import DataFrame


@dataclass
class Artifact:
    """A materialised output artifact (a target flat file)."""

    name: str
    rows: list[dict]
    record_count: int
    path: str | None = None


@dataclass
class ReportDeliveryMetadata:
    """Metadata handed to the delivery adapter (email / SFTP report send)."""

    subject: str
    message: str
    attachments: list[str] = field(default_factory=list)
    recipients: list[str] = field(default_factory=list)


@dataclass
class DeliveryReceipt:
    """Result returned by a delivery adapter - proof of (simulated) delivery."""

    subject: str
    attachment_count: int
    delivered: bool = True


class WriteAdapter(Protocol):
    """Writes a DataFrame to a named target artifact."""

    @property
    def artifacts(self) -> dict[str, Artifact]:
        """Return artifacts materialised during the run."""

    def write(self, name: str, df: DataFrame, path: str | None = ...) -> Artifact: ...


class ConcatAdapter(Protocol):
    """Concatenates previously written artifacts (0760 / 0860)."""

    def concatenate(self, name: str, sources: Sequence[str]) -> Artifact: ...


class DeliveryAdapter(Protocol):
    """Delivers report metadata / artifacts (1000 Send_Report)."""

    def deliver(self, metadata: ReportDeliveryMetadata) -> DeliveryReceipt: ...


class InMemoryFileWriter:
    """Collects written artifacts in memory (no filesystem I/O)."""

    def __init__(self) -> None:
        self._artifacts: dict[str, Artifact] = {}

    @property
    def artifacts(self) -> dict[str, Artifact]:
        return self._artifacts

    def write(self, name: str, df: DataFrame, path: str | None = None) -> Artifact:
        rows = [row.asDict(recursive=True) for row in df.collect()]
        artifact = Artifact(name=name, rows=rows, record_count=len(rows), path=path)
        self._artifacts[name] = artifact
        return artifact


class InMemoryFileConcatenator:
    """Concatenates in-memory artifacts, preserving source order."""

    def __init__(self, writer: InMemoryFileWriter) -> None:
        self._writer = writer

    def concatenate(self, name: str, sources: Sequence[str]) -> Artifact:
        rows: list[dict] = []
        for source in sources:
            if source not in self._writer.artifacts:
                raise KeyError(f"Cannot concatenate unknown artifact: {source}")
            rows.extend(self._writer.artifacts[source].rows)
        artifact = Artifact(name=name, rows=rows, record_count=len(rows))
        self._writer.artifacts[name] = artifact
        return artifact


class CollectingDeliveryAdapter:
    """Records delivery metadata instead of sending anything."""

    def __init__(self) -> None:
        self.deliveries: list[ReportDeliveryMetadata] = []

    def deliver(self, metadata: ReportDeliveryMetadata) -> DeliveryReceipt:
        self.deliveries.append(metadata)
        return DeliveryReceipt(
            subject=metadata.subject, attachment_count=len(metadata.attachments)
        )
