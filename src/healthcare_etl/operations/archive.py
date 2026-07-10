"""Safe archival of PySpark job output files.

Modernizes the legacy ``archive_files`` KornShell script.  For every file in a
source directory the file is moved into a destination directory and renamed to
``<stem>_P<pay_period><suffix>`` (the legacy naming convention).  Unlike the
shell version this implementation:

* uses :mod:`pathlib` and never shells out (no injection surface);
* has explicit overwrite behavior (refuses to clobber by default);
* returns a structured, inspectable result instead of relying on exit codes.
"""

from __future__ import annotations

import shutil
from dataclasses import dataclass, field
from pathlib import Path

from healthcare_etl.operations.results import OperationStatus


@dataclass(frozen=True)
class ArchivedFile:
    """One successfully archived file."""

    source: Path
    destination: Path


@dataclass(frozen=True)
class ArchiveError:
    """A single file that could not be archived, with the reason."""

    source: Path
    reason: str


@dataclass(frozen=True)
class ArchiveResult:
    """Structured outcome of an :func:`archive_files` invocation."""

    status: OperationStatus
    source_dir: Path
    destination_dir: Path
    pay_period: str
    archived: tuple[ArchivedFile, ...] = field(default_factory=tuple)
    skipped: tuple[ArchiveError, ...] = field(default_factory=tuple)
    errors: tuple[ArchiveError, ...] = field(default_factory=tuple)

    @property
    def succeeded(self) -> bool:
        return self.status is OperationStatus.SUCCESS


def archive_filename(source: Path, pay_period: str, *, suffix: str = ".txt") -> str:
    """Return the archived name for ``source`` given a ``pay_period``.

    Mirrors the legacy ``basename <file> .txt`` behavior: the configured
    ``suffix`` is stripped (if present) before appending ``_P<pay_period>`` and
    re-adding the suffix.
    """

    name = source.name
    stem = name[: -len(suffix)] if suffix and name.endswith(suffix) else name
    return f"{stem}_P{pay_period}{suffix}"


def archive_files(
    source_dir: Path | str,
    destination_dir: Path | str,
    pay_period: str,
    *,
    pattern: str = "*",
    suffix: str = ".txt",
    overwrite: bool = False,
    create_destination: bool = True,
) -> ArchiveResult:
    """Archive every matching file from ``source_dir`` into ``destination_dir``.

    Args:
        source_dir: Directory to read files from.
        destination_dir: Directory the renamed files are moved into.
        pay_period: Pay period token embedded in the archived file name.
        pattern: Glob used to select files in ``source_dir`` (default ``*``).
        suffix: File suffix used for stem stripping / re-adding.
        overwrite: When ``False`` (default) an existing destination file is
            left untouched and recorded under ``skipped``; when ``True`` it is
            replaced.
        create_destination: Create ``destination_dir`` when it does not exist.

    Returns:
        An :class:`ArchiveResult` describing archived, skipped and errored
        files.  The overall ``status`` is ``FAILURE`` when any error occurred.
    """

    source = Path(source_dir)
    destination = Path(destination_dir)
    pay_period = str(pay_period).strip()

    archived: list[ArchivedFile] = []
    skipped: list[ArchiveError] = []
    errors: list[ArchiveError] = []

    if not pay_period:
        return ArchiveResult(
            status=OperationStatus.FAILURE,
            source_dir=source,
            destination_dir=destination,
            pay_period=pay_period,
            errors=(ArchiveError(source, "pay_period must be a non-empty value"),),
        )

    if not source.is_dir():
        return ArchiveResult(
            status=OperationStatus.FAILURE,
            source_dir=source,
            destination_dir=destination,
            pay_period=pay_period,
            errors=(ArchiveError(source, f"source directory does not exist: {source}"),),
        )

    if create_destination:
        destination.mkdir(parents=True, exist_ok=True)
    elif not destination.is_dir():
        return ArchiveResult(
            status=OperationStatus.FAILURE,
            source_dir=source,
            destination_dir=destination,
            pay_period=pay_period,
            errors=(
                ArchiveError(destination, f"destination directory does not exist: {destination}"),
            ),
        )

    for entry in sorted(source.glob(pattern)):
        if not entry.is_file():
            continue
        target = destination / archive_filename(entry, pay_period, suffix=suffix)
        try:
            if target.exists() and not overwrite:
                skipped.append(ArchiveError(entry, f"destination exists: {target}"))
                continue
            shutil.move(str(entry), str(target))
            archived.append(ArchivedFile(source=entry, destination=target))
        except OSError as exc:  # pragma: no cover - exercised via fakes/tmp
            errors.append(ArchiveError(entry, str(exc)))

    status = OperationStatus.FAILURE if errors else OperationStatus.SUCCESS
    return ArchiveResult(
        status=status,
        source_dir=source,
        destination_dir=destination,
        pay_period=pay_period,
        archived=tuple(archived),
        skipped=tuple(skipped),
        errors=tuple(errors),
    )
