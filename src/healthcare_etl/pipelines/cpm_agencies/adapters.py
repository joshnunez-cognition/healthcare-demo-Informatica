from __future__ import annotations

from dataclasses import dataclass
from typing import Protocol

from pyspark.sql import DataFrame


class OutputWriter(Protocol):
    def write(self, rows: DataFrame, destination: str) -> None: ...


class FileTransfer(Protocol):
    def transfer(self, local_path: str, remote_path: str) -> None: ...


class Notifier(Protocol):
    def send(self, metadata: DataFrame, recipients: tuple[str, ...]) -> None: ...


@dataclass(frozen=True)
class AgencyExportAdapters:
    writer: OutputWriter
    transfer: FileTransfer
    notifier: Notifier
