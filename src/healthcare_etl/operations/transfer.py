"""Reusable SFTP transfer service for PySpark job outputs.

Consolidates the six near-identical legacy transfer scripts (AFPS, CDC, FDA,
NIH CPM, NIH LES, OIG) into a single, testable service.  The service:

* validates the requested file name (no traversal / injection);
* resolves the source path from external configuration;
* notifies (never sends email itself) on missing file / success / failure;
* delegates the actual upload to an injected :class:`SFTPClient` factory so
  tests never open a network connection.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Callable, Mapping

from healthcare_etl.operations.config import (
    DestinationKey,
    DestinationProfile,
    TransferConfig,
)
from healthcare_etl.operations.notifications import (
    LoggingNotifier,
    Notification,
    Notifier,
    coerce_recipients,
)
from healthcare_etl.operations.results import OperationStatus
from healthcare_etl.operations.sftp import (
    SFTPClientFactory,
    SFTPDeliveryError,
    paramiko_client_factory,
)


@dataclass(frozen=True)
class TransferResult:
    """Structured outcome of a transfer attempt."""

    status: OperationStatus
    destination: DestinationKey
    filename: str
    source_path: Path
    remote_path: str | None
    message: str
    timestamp: datetime
    metadata: Mapping[str, str] = field(default_factory=dict)

    @property
    def succeeded(self) -> bool:
        return self.status is OperationStatus.SUCCESS


def _is_plain_filename(filename: str) -> bool:
    if not filename or filename in {".", ".."}:
        return False
    return Path(filename).name == filename and "/" not in filename and "\\" not in filename


class TransferService:
    """Deliver a named file to a configured destination over SFTP."""

    def __init__(
        self,
        config: TransferConfig,
        *,
        sftp_factory: SFTPClientFactory = paramiko_client_factory,
        notifier: Notifier | None = None,
        clock: Callable[[], datetime] | None = None,
    ):
        self._config = config
        self._sftp_factory = sftp_factory
        self._notifier = notifier or LoggingNotifier()
        self._clock = clock or (lambda: datetime.now(timezone.utc))

    def transfer(self, destination: DestinationKey, filename: str) -> TransferResult:
        """Transfer ``filename`` to ``destination``.

        Returns a :class:`TransferResult`; never raises for expected
        conditions (missing file, adapter failure) -- those are reflected in
        the result's ``status`` and an emitted notification.
        """

        profile = self._config.profile(destination)
        recipients = coerce_recipients(profile.recipients)

        if not _is_plain_filename(filename):
            return self._fail(
                destination,
                filename,
                self._config.base_output_dir / profile.source_subdir / filename,
                remote_path=None,
                recipients=recipients,
                message=f"invalid file name: {filename!r}",
            )

        source_path = self._config.source_path(destination, filename)
        remote_path = f"{profile.remote_dir.rstrip('/')}/{filename}"

        if not source_path.is_file():
            return self._fail(
                destination,
                filename,
                source_path,
                remote_path=remote_path,
                recipients=recipients,
                message=f"source file not found: {source_path}",
            )

        try:
            self._upload(profile, source_path, remote_path)
        except SFTPDeliveryError as exc:
            return self._fail(
                destination,
                filename,
                source_path,
                remote_path=remote_path,
                recipients=recipients,
                message=f"transfer failed: {exc}",
            )

        timestamp = self._clock()
        result = TransferResult(
            status=OperationStatus.SUCCESS,
            destination=destination,
            filename=filename,
            source_path=source_path,
            remote_path=remote_path,
            message=f"transferred {source_path} to {profile.sftp.host}:{remote_path}",
            timestamp=timestamp,
            metadata={
                "host": profile.sftp.host,
                "remote_dir": profile.remote_dir,
                "destination": str(destination),
            },
        )
        self._notifier.notify(
            Notification(
                subject=f"File {filename} transferred to {profile.sftp.host}",
                body=result.message,
                recipients=recipients,
            )
        )
        return result

    def _upload(
        self, profile: DestinationProfile, source_path: Path, remote_path: str
    ) -> None:
        try:
            with self._sftp_factory(profile.sftp) as client:
                client.put(source_path, remote_path)
        except SFTPDeliveryError:
            raise
        except Exception as exc:  # normalize adapter errors
            raise SFTPDeliveryError(str(exc)) from exc

    def _fail(
        self,
        destination: DestinationKey,
        filename: str,
        source_path: Path,
        *,
        remote_path: str | None,
        recipients: tuple[str, ...],
        message: str,
    ) -> TransferResult:
        timestamp = self._clock()
        self._notifier.notify(
            Notification(
                subject=f"Aborting: transfer of {filename} to {destination} failed",
                body=message,
                recipients=recipients,
            )
        )
        return TransferResult(
            status=OperationStatus.FAILURE,
            destination=destination,
            filename=filename,
            source_path=source_path,
            remote_path=remote_path,
            message=message,
            timestamp=timestamp,
            metadata={"destination": str(destination)},
        )
