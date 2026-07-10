"""Pluggable SFTP delivery abstraction.

The legacy transfer scripts shelled out to ``/usr/bin/sftp`` with a heredoc.
Here delivery is expressed through the :class:`SFTPClient` protocol so that:

* the transfer service depends only on an interface, not a binary;
* tests inject a fake client and never open a real connection;
* a real implementation (e.g. Paramiko) is imported lazily and only when used.
"""

from __future__ import annotations

from collections.abc import Callable
from pathlib import Path
from typing import Protocol, runtime_checkable

from healthcare_etl.operations.config import SFTPSettings


class SFTPDeliveryError(RuntimeError):
    """Raised when an SFTP delivery fails."""


@runtime_checkable
class SFTPClient(Protocol):
    """A minimal connected SFTP session used to upload a single file.

    Implementations act as context managers so connection lifecycle is
    explicit and connections are always closed.
    """

    def __enter__(self) -> SFTPClient:
        ...

    def __exit__(self, exc_type: object, exc: object, tb: object) -> None:
        ...

    def put(self, local_path: Path, remote_path: str) -> None:
        """Upload ``local_path`` to ``remote_path`` on the remote host."""


# A factory produces a (not-yet-entered) client for the given settings.
SFTPClientFactory = Callable[[SFTPSettings], SFTPClient]


class ParamikoSFTPClient:
    """A real SFTP client backed by Paramiko.

    Paramiko is imported lazily inside :meth:`__enter__` so importing this
    module never requires the dependency; only real deliveries do.
    """

    def __init__(self, settings: SFTPSettings):
        self._settings = settings
        self._transport = None
        self._sftp = None

    def __enter__(self) -> ParamikoSFTPClient:
        try:
            import paramiko  # type: ignore[import-untyped]  # lazy, optional dep
        except ImportError as exc:  # pragma: no cover - environment dependent
            raise SFTPDeliveryError(
                "paramiko is required for real SFTP delivery but is not installed"
            ) from exc

        transport = paramiko.Transport((self._settings.host, self._settings.port))
        try:
            transport.connect(
                username=self._settings.username,
                password=self._settings.password,
                pkey=(
                    paramiko.RSAKey.from_private_key_file(self._settings.private_key_path)
                    if self._settings.private_key_path
                    else None
                ),
            )
        except Exception as exc:  # pragma: no cover - network dependent
            transport.close()
            raise SFTPDeliveryError(f"failed to connect to {self._settings.host}") from exc
        self._transport = transport
        self._sftp = paramiko.SFTPClient.from_transport(transport)
        return self

    def __exit__(self, exc_type: object, exc: object, tb: object) -> None:
        if self._sftp is not None:
            self._sftp.close()
        if self._transport is not None:
            self._transport.close()

    def put(self, local_path: Path, remote_path: str) -> None:  # pragma: no cover
        if self._sftp is None:
            raise SFTPDeliveryError("SFTP session is not open")
        self._sftp.put(str(local_path), remote_path)


def paramiko_client_factory(settings: SFTPSettings) -> SFTPClient:
    """Default production factory building a :class:`ParamikoSFTPClient`."""

    return ParamikoSFTPClient(settings)
