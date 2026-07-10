from __future__ import annotations

from pathlib import Path

from healthcare_etl.operations.remove import remove_file
from healthcare_etl.operations.results import OperationStatus


def test_remove_existing_file(tmp_path: Path) -> None:
    (tmp_path / "out.txt").write_text("x", encoding="utf-8")
    result = remove_file(tmp_path, "out.txt")
    assert result.status is OperationStatus.SUCCESS
    assert result.removed is True
    assert not (tmp_path / "out.txt").exists()


def test_remove_missing_file_ok_by_default(tmp_path: Path) -> None:
    result = remove_file(tmp_path, "absent.txt")
    assert result.status is OperationStatus.SUCCESS
    assert result.removed is False
    assert "not found" in result.message


def test_remove_missing_file_strict_fails(tmp_path: Path) -> None:
    result = remove_file(tmp_path, "absent.txt", missing_ok=False)
    assert result.status is OperationStatus.FAILURE
    assert result.removed is False


def test_remove_rejects_path_traversal(tmp_path: Path) -> None:
    result = remove_file(tmp_path, "../secret.txt")
    assert result.status is OperationStatus.FAILURE
    assert "invalid file name" in result.message


def test_remove_rejects_nested_path(tmp_path: Path) -> None:
    result = remove_file(tmp_path, "sub/dir.txt")
    assert result.status is OperationStatus.FAILURE
    assert "invalid file name" in result.message


def test_remove_directory_is_failure(tmp_path: Path) -> None:
    (tmp_path / "adir").mkdir()
    result = remove_file(tmp_path, "adir")
    assert result.status is OperationStatus.FAILURE
    assert "not a regular file" in result.message
