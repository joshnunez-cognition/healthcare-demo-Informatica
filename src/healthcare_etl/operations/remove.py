"""Safe removal of a single PySpark job output file.

Modernizes the legacy ``remove_file`` KornShell script.  The file name is
validated to be a plain name (no path separators / traversal) and is resolved
strictly inside the provided input directory before deletion.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

from healthcare_etl.operations.results import OperationStatus


@dataclass(frozen=True)
class RemoveResult:
    """Structured outcome of a :func:`remove_file` invocation."""

    status: OperationStatus
    path: Path
    removed: bool
    message: str

    @property
    def succeeded(self) -> bool:
        return self.status is OperationStatus.SUCCESS


def _is_plain_filename(filename: str) -> bool:
    if not filename or filename in {".", ".."}:
        return False
    # Reject anything that carries a directory component or traversal.
    return Path(filename).name == filename and "/" not in filename and "\\" not in filename


def remove_file(
    input_dir: Path | str,
    filename: str,
    *,
    missing_ok: bool = True,
) -> RemoveResult:
    """Remove ``filename`` from ``input_dir`` if it exists.

    Args:
        input_dir: Directory that must contain the file.
        filename: Plain file name (no path separators or ``..``).
        missing_ok: When ``True`` (default, matching legacy behavior) a missing
            file is a success; when ``False`` it is a failure.

    Returns:
        A :class:`RemoveResult`.  ``removed`` indicates whether a file was
        actually deleted.
    """

    directory = Path(input_dir)

    if not _is_plain_filename(filename):
        return RemoveResult(
            status=OperationStatus.FAILURE,
            path=directory / filename,
            removed=False,
            message=f"invalid file name: {filename!r}",
        )

    target = directory / filename

    if not target.exists():
        status = OperationStatus.SUCCESS if missing_ok else OperationStatus.FAILURE
        return RemoveResult(
            status=status,
            path=target,
            removed=False,
            message=f"file not found: {target}",
        )

    if not target.is_file():
        return RemoveResult(
            status=OperationStatus.FAILURE,
            path=target,
            removed=False,
            message=f"not a regular file: {target}",
        )

    try:
        target.unlink()
    except OSError as exc:
        return RemoveResult(
            status=OperationStatus.FAILURE,
            path=target,
            removed=False,
            message=str(exc),
        )

    return RemoveResult(
        status=OperationStatus.SUCCESS,
        path=target,
        removed=True,
        message=f"removed: {target}",
    )
