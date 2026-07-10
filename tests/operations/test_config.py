from __future__ import annotations

import json
from pathlib import Path

import pytest

from healthcare_etl.operations.config import (
    ConfigError,
    DestinationKey,
    load_config,
    load_config_from_env,
    load_config_from_file,
)


def test_load_config_covers_every_destination(transfer_config) -> None:
    assert set(transfer_config.profiles) == set(DestinationKey)


@pytest.mark.parametrize("key", list(DestinationKey))
def test_each_profile_has_required_fields(transfer_config, key: DestinationKey) -> None:
    profile = transfer_config.profile(key)
    assert profile.source_subdir
    assert profile.remote_dir
    assert profile.sftp.host == "sftp.example.test"


def test_source_path_composition(transfer_config) -> None:
    path = transfer_config.source_path(DestinationKey.NIH_LES, "file.txt")
    assert path == transfer_config.base_output_dir / "LES" / "file.txt"


def test_unknown_profile_rejected(config_dict: dict) -> None:
    config_dict["profiles"]["bogus"] = {"source_subdir": "X", "remote_dir": "/y"}
    with pytest.raises(ConfigError):
        load_config(config_dict)


def test_missing_base_output_dir_rejected(config_dict: dict) -> None:
    del config_dict["base_output_dir"]
    with pytest.raises(ConfigError):
        load_config(config_dict)


def test_profile_without_sftp_or_default_rejected() -> None:
    with pytest.raises(ConfigError):
        load_config(
            {
                "base_output_dir": "/tmp/out",
                "profiles": {"afps": {"source_subdir": "CPM", "remote_dir": "/r"}},
            }
        )


def test_recipients_must_be_list(config_dict: dict) -> None:
    config_dict["profiles"]["afps"]["recipients"] = "a@b.test"
    with pytest.raises(ConfigError):
        load_config(config_dict)


def test_load_from_file_and_env(tmp_path: Path, config_dict: dict) -> None:
    path = tmp_path / "config.json"
    path.write_text(json.dumps(config_dict), encoding="utf-8")

    from_file = load_config_from_file(path)
    assert set(from_file.profiles) == set(DestinationKey)

    from_env = load_config_from_env("CFG", environ={"CFG": str(path)})
    assert set(from_env.profiles) == set(DestinationKey)


def test_load_from_missing_file(tmp_path: Path) -> None:
    with pytest.raises(ConfigError):
        load_config_from_file(tmp_path / "nope.json")
