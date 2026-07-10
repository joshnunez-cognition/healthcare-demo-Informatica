"""Test fixtures and fakes for the operations package.

Ensures the ``src`` layout is importable even when the package is not
installed, and provides in-memory fakes so tests never send email or open a
real SFTP connection.
"""

from __future__ import annotations

import sys
from dataclasses import dataclass, field
from pathlib import Path

import pytest

_SRC = Path(__file__).resolve().parents[2] / "src"
if str(_SRC) not in sys.path:
    sys.path.insert(0, str(_SRC))

from healthcare_etl.operations.config import SFTPSettings, load_config  # noqa: E402
from healthcare_etl.operations.notifications import (  # noqa: E402
    CollectingNotifier,
    Notification,
)
from healthcare_etl.operations.sftp import SFTPDeliveryError  # noqa: E402


@dataclass
class FakeSFTPClient:
    """In-memory SFTP client recording uploads; never touches the network."""

    settings: SFTPSettings
    uploads: list[tuple[Path, str]] = field(default_factory=list)
    fail_on_connect: bool = False
    fail_on_put: bool = False
    entered: bool = False
    closed: bool = False

    def __enter__(self) -> "FakeSFTPClient":
        if self.fail_on_connect:
            raise SFTPDeliveryError("fake connect failure")
        self.entered = True
        return self

    def __exit__(self, exc_type: object, exc: object, tb: object) -> None:
        self.closed = True

    def put(self, local_path: Path, remote_path: str) -> None:
        if self.fail_on_put:
            raise SFTPDeliveryError("fake put failure")
        self.uploads.append((local_path, remote_path))


class FakeSFTPFactory:
    """Factory that hands out :class:`FakeSFTPClient` instances."""

    def __init__(self, *, fail_on_connect: bool = False, fail_on_put: bool = False):
        self.fail_on_connect = fail_on_connect
        self.fail_on_put = fail_on_put
        self.clients: list[FakeSFTPClient] = []

    def __call__(self, settings: SFTPSettings) -> FakeSFTPClient:
        client = FakeSFTPClient(
            settings=settings,
            fail_on_connect=self.fail_on_connect,
            fail_on_put=self.fail_on_put,
        )
        self.clients.append(client)
        return client


@pytest.fixture()
def notifier() -> CollectingNotifier:
    return CollectingNotifier()


@pytest.fixture()
def sftp_factory() -> FakeSFTPFactory:
    return FakeSFTPFactory()


@pytest.fixture()
def fake_sftp_factory_cls() -> type[FakeSFTPFactory]:
    return FakeSFTPFactory


@pytest.fixture()
def config_dict(tmp_path: Path) -> dict:
    """A fully-populated config covering every destination profile.

    All hosts/usernames/remote dirs/recipients are test doubles supplied here,
    never imported from production code.
    """

    base = tmp_path / "out"
    profiles = {
        "afps": {"source_subdir": "CPM", "remote_dir": "/jail/afps/outbound"},
        "cdc": {"source_subdir": "CPM", "remote_dir": "/jail/cdc/outbound"},
        "fda": {"source_subdir": "CPM", "remote_dir": "/jail/fda/outbound"},
        "nih_cpm": {"source_subdir": "CPM", "remote_dir": "/jail/nihcpm/outbound"},
        "nih_les": {"source_subdir": "LES", "remote_dir": "/jail/nihles/outbound"},
        "oig": {"source_subdir": "CPM", "remote_dir": "/jail/oig/outbound"},
    }
    for name, profile in profiles.items():
        profile["recipients"] = [f"{name}-ops@example.test"]
    return {
        "base_output_dir": str(base),
        "sftp": {"host": "sftp.example.test", "username": "svc-transfer", "port": 22},
        "profiles": profiles,
    }


@pytest.fixture()
def transfer_config(config_dict: dict):
    return load_config(config_dict)


@pytest.fixture()
def make_source_file(transfer_config):
    """Create a source file for a destination and return its path."""

    def _make(destination_subdir: str, filename: str, content: str = "data") -> Path:
        directory = transfer_config.base_output_dir / destination_subdir
        directory.mkdir(parents=True, exist_ok=True)
        path = directory / filename
        path.write_text(content, encoding="utf-8")
        return path

    return _make


__all__ = ["FakeSFTPClient", "FakeSFTPFactory", "Notification"]
