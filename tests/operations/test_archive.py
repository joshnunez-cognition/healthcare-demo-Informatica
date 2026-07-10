from __future__ import annotations

from pathlib import Path

from healthcare_etl.operations.archive import archive_filename, archive_files
from healthcare_etl.operations.results import OperationStatus


def test_archive_renames_with_pay_period(tmp_path: Path) -> None:
    src = tmp_path / "in"
    dest = tmp_path / "arch"
    src.mkdir()
    (src / "claims.txt").write_text("a", encoding="utf-8")
    (src / "roster.txt").write_text("b", encoding="utf-8")

    result = archive_files(src, dest, "05")

    assert result.status is OperationStatus.SUCCESS
    names = sorted(f.destination.name for f in result.archived)
    assert names == ["claims_P05.txt", "roster_P05.txt"]
    assert not (src / "claims.txt").exists()
    assert (dest / "claims_P05.txt").read_text(encoding="utf-8") == "a"


def test_archive_filename_strips_only_matching_suffix() -> None:
    assert archive_filename(Path("claims.txt"), "07") == "claims_P07.txt"
    assert archive_filename(Path("claims.dat"), "07") == "claims.dat_P07.txt"


def test_archive_missing_source_dir_is_failure(tmp_path: Path) -> None:
    result = archive_files(tmp_path / "nope", tmp_path / "arch", "01")
    assert result.status is OperationStatus.FAILURE
    assert result.errors
    assert "does not exist" in result.errors[0].reason


def test_archive_empty_pay_period_is_failure(tmp_path: Path) -> None:
    src = tmp_path / "in"
    src.mkdir()
    result = archive_files(src, tmp_path / "arch", "  ")
    assert result.status is OperationStatus.FAILURE
    assert "pay_period" in result.errors[0].reason


def test_archive_does_not_overwrite_by_default(tmp_path: Path) -> None:
    src = tmp_path / "in"
    dest = tmp_path / "arch"
    src.mkdir()
    dest.mkdir()
    (src / "claims.txt").write_text("new", encoding="utf-8")
    (dest / "claims_P05.txt").write_text("old", encoding="utf-8")

    result = archive_files(src, dest, "05")

    assert result.status is OperationStatus.SUCCESS
    assert not result.archived
    assert result.skipped and "exists" in result.skipped[0].reason
    assert (dest / "claims_P05.txt").read_text(encoding="utf-8") == "old"
    assert (src / "claims.txt").exists()


def test_archive_overwrite_replaces(tmp_path: Path) -> None:
    src = tmp_path / "in"
    dest = tmp_path / "arch"
    src.mkdir()
    dest.mkdir()
    (src / "claims.txt").write_text("new", encoding="utf-8")
    (dest / "claims_P05.txt").write_text("old", encoding="utf-8")

    result = archive_files(src, dest, "05", overwrite=True)

    assert result.status is OperationStatus.SUCCESS
    assert (dest / "claims_P05.txt").read_text(encoding="utf-8") == "new"


def test_archive_pattern_filters_files(tmp_path: Path) -> None:
    src = tmp_path / "in"
    dest = tmp_path / "arch"
    src.mkdir()
    (src / "keep.txt").write_text("a", encoding="utf-8")
    (src / "skip.log").write_text("b", encoding="utf-8")

    result = archive_files(src, dest, "05", pattern="*.txt")

    assert [f.source.name for f in result.archived] == ["keep.txt"]
    assert (src / "skip.log").exists()
