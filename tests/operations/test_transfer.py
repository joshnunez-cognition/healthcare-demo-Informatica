from __future__ import annotations

from datetime import datetime, timezone

import pytest

from healthcare_etl.operations.config import DestinationKey
from healthcare_etl.operations.results import OperationStatus
from healthcare_etl.operations.transfer import TransferService


def _FIXED_CLOCK() -> datetime:
    return datetime(2024, 1, 2, 3, 4, 5, tzinfo=timezone.utc)


_SUBDIR = {
    DestinationKey.AFPS: "CPM",
    DestinationKey.CDC: "CPM",
    DestinationKey.FDA: "CPM",
    DestinationKey.NIH_CPM: "CPM",
    DestinationKey.NIH_LES: "LES",
    DestinationKey.OIG: "CPM",
}


@pytest.mark.parametrize("destination", list(DestinationKey))
def test_successful_transfer_per_destination(
    destination, transfer_config, sftp_factory, notifier, make_source_file
) -> None:
    make_source_file(_SUBDIR[destination], "payload.txt")
    service = TransferService(
        transfer_config,
        sftp_factory=sftp_factory,
        notifier=notifier,
        clock=_FIXED_CLOCK,
    )

    result = service.transfer(destination, "payload.txt")

    assert result.status is OperationStatus.SUCCESS
    profile = transfer_config.profile(destination)
    expected_remote = f"{profile.remote_dir}/payload.txt"
    assert result.remote_path == expected_remote

    # Exactly one upload happened via the fake, and the connection was closed.
    client = sftp_factory.clients[-1]
    assert client.uploads == [(result.source_path, expected_remote)]
    assert client.closed is True

    # A success notification went to the configured recipients (no real email).
    assert len(notifier.notifications) == 1
    note = notifier.notifications[0]
    assert note.recipients == profile.recipients
    assert "transferred" in note.body


def test_missing_source_file_notifies_and_fails(
    transfer_config, sftp_factory, notifier
) -> None:
    service = TransferService(
        transfer_config, sftp_factory=sftp_factory, notifier=notifier, clock=_FIXED_CLOCK
    )

    result = service.transfer(DestinationKey.AFPS, "absent.txt")

    assert result.status is OperationStatus.FAILURE
    assert "not found" in result.message
    assert sftp_factory.clients == []  # never attempted a connection
    assert notifier.notifications[0].subject.startswith("Aborting")


def test_invalid_filename_rejected(transfer_config, sftp_factory, notifier) -> None:
    service = TransferService(
        transfer_config, sftp_factory=sftp_factory, notifier=notifier
    )
    result = service.transfer(DestinationKey.CDC, "../escape.txt")
    assert result.status is OperationStatus.FAILURE
    assert "invalid file name" in result.message
    assert sftp_factory.clients == []


def test_adapter_connect_failure(
    transfer_config, notifier, make_source_file, fake_sftp_factory_cls
) -> None:
    make_source_file("CPM", "payload.txt")
    factory = fake_sftp_factory_cls(fail_on_connect=True)
    service = TransferService(transfer_config, sftp_factory=factory, notifier=notifier)

    result = service.transfer(DestinationKey.FDA, "payload.txt")

    assert result.status is OperationStatus.FAILURE
    assert "transfer failed" in result.message
    assert notifier.notifications[0].subject.startswith("Aborting")


def test_adapter_put_failure(
    transfer_config, notifier, make_source_file, fake_sftp_factory_cls
) -> None:
    make_source_file("CPM", "payload.txt")
    factory = fake_sftp_factory_cls(fail_on_put=True)
    service = TransferService(transfer_config, sftp_factory=factory, notifier=notifier)

    result = service.transfer(DestinationKey.OIG, "payload.txt")

    assert result.status is OperationStatus.FAILURE
    assert "transfer failed" in result.message
    # Connection was opened then closed even though put failed.
    assert factory.clients[-1].closed is True
