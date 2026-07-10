from __future__ import annotations

import json
from pathlib import Path

import pytest

from healthcare_etl.operations import cli


def test_archive_cli_success(tmp_path: Path, capsys) -> None:
    src = tmp_path / "in"
    dest = tmp_path / "arch"
    src.mkdir()
    (src / "a.txt").write_text("x", encoding="utf-8")

    code = cli.main(["archive", str(src), str(dest), "09"])

    assert code == cli.EXIT_SUCCESS
    assert (dest / "a_P09.txt").exists()
    assert "archived" in capsys.readouterr().out


def test_remove_cli_missing_required_arg_exits_usage(capsys) -> None:
    with pytest.raises(SystemExit) as excinfo:
        cli.main(["remove", "/some/dir"])  # missing filename
    assert excinfo.value.code == cli.EXIT_USAGE


def test_remove_cli_strict_missing_file_fails(tmp_path: Path) -> None:
    code = cli.main(["remove", str(tmp_path), "absent.txt", "--require-exists"])
    assert code == cli.EXIT_FAILURE


def test_transfer_cli_missing_filename_exits_usage() -> None:
    with pytest.raises(SystemExit) as excinfo:
        cli.main(["transfer", "afps"])  # missing filename + config
    assert excinfo.value.code == cli.EXIT_USAGE


def test_transfer_cli_missing_source_file_fails(
    tmp_path: Path, config_dict: dict, capsys
) -> None:
    config_path = tmp_path / "config.json"
    config_path.write_text(json.dumps(config_dict), encoding="utf-8")

    code = cli.main(
        ["transfer", "afps", "nope.txt", "--config", str(config_path)]
    )

    assert code == cli.EXIT_FAILURE
    assert "not found" in capsys.readouterr().err
