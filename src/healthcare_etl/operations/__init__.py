"""Operational orchestration for PySpark job outputs.

This package modernizes the legacy KornShell maintenance and transfer scripts
into safe, testable Python.  It intentionally contains **no ETL / transformation
logic** -- only the operational plumbing that surrounds the PySpark jobs:

* :mod:`~healthcare_etl.operations.archive` -- archive job output files.
* :mod:`~healthcare_etl.operations.remove` -- remove job output files.
* :mod:`~healthcare_etl.operations.transfer` -- deliver files to external
  destination profiles over SFTP.
* :mod:`~healthcare_etl.operations.config` -- externalized destination
  configuration (no hosts, usernames, credentials or email lists in code).
* :mod:`~healthcare_etl.operations.notifications` -- notification interfaces.
* :mod:`~healthcare_etl.operations.sftp` -- pluggable SFTP delivery abstraction.
* :mod:`~healthcare_etl.operations.cli` -- command line entry points.
"""

from __future__ import annotations

from healthcare_etl.operations.archive import ArchiveResult, archive_files
from healthcare_etl.operations.config import (
    DestinationKey,
    DestinationProfile,
    SFTPSettings,
    TransferConfig,
    load_config,
    load_config_from_file,
)
from healthcare_etl.operations.notifications import (
    LoggingNotifier,
    Notification,
    Notifier,
    NullNotifier,
)
from healthcare_etl.operations.remove import RemoveResult, remove_file
from healthcare_etl.operations.results import OperationStatus
from healthcare_etl.operations.sftp import (
    SFTPClient,
    SFTPClientFactory,
    SFTPDeliveryError,
)
from healthcare_etl.operations.transfer import TransferResult, TransferService

__all__ = [
    "ArchiveResult",
    "archive_files",
    "RemoveResult",
    "remove_file",
    "OperationStatus",
    "DestinationKey",
    "DestinationProfile",
    "SFTPSettings",
    "TransferConfig",
    "load_config",
    "load_config_from_file",
    "Notification",
    "Notifier",
    "LoggingNotifier",
    "NullNotifier",
    "SFTPClient",
    "SFTPClientFactory",
    "SFTPDeliveryError",
    "TransferResult",
    "TransferService",
]
