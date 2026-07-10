"""Externalized configuration for file transfers.

No hosts, usernames, credentials, remote paths or email recipient lists are
embedded in code.  The only thing the code knows is the *set of destination
profiles that must exist* (:class:`DestinationKey`); every concrete value is
supplied at runtime from an external mapping (parsed from JSON/TOML/env by the
caller) via :func:`load_config` / :func:`load_config_from_file`.
"""

from __future__ import annotations

import json
import os
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from enum import Enum
from pathlib import Path


class ConfigError(ValueError):
    """Raised when external configuration is missing or malformed."""


class DestinationKey(str, Enum):
    """The destination profiles the transfer service must support."""

    AFPS = "afps"
    CDC = "cdc"
    FDA = "fda"
    NIH_CPM = "nih_cpm"
    NIH_LES = "nih_les"
    OIG = "oig"

    def __str__(self) -> str:  # pragma: no cover - trivial
        return self.value


@dataclass(frozen=True)
class SFTPSettings:
    """Connection settings for an SFTP endpoint (all externally supplied)."""

    host: str
    username: str
    port: int = 22
    password: str | None = None
    private_key_path: str | None = None

    def __post_init__(self) -> None:
        if not self.host:
            raise ConfigError("sftp host is required")
        if not self.username:
            raise ConfigError("sftp username is required")
        if not isinstance(self.port, int) or self.port <= 0:
            raise ConfigError(f"invalid sftp port: {self.port!r}")


@dataclass(frozen=True)
class DestinationProfile:
    """A single delivery destination.

    Attributes:
        key: The destination identifier.
        source_subdir: Subdirectory (under the config base output dir) the
            source file lives in, e.g. ``CPM`` or ``LES``.
        remote_dir: Absolute remote directory to upload into.
        recipients: Notification recipients for this destination.
        sftp: SFTP endpoint settings for this destination.
    """

    key: DestinationKey
    source_subdir: str
    remote_dir: str
    recipients: tuple[str, ...]
    sftp: SFTPSettings

    def __post_init__(self) -> None:
        if not self.source_subdir:
            raise ConfigError(f"{self.key}: source_subdir is required")
        if not self.remote_dir:
            raise ConfigError(f"{self.key}: remote_dir is required")
        object.__setattr__(self, "recipients", tuple(self.recipients))


@dataclass(frozen=True)
class TransferConfig:
    """Top-level transfer configuration."""

    base_output_dir: Path
    profiles: Mapping[DestinationKey, DestinationProfile] = field(default_factory=dict)

    def profile(self, key: DestinationKey) -> DestinationProfile:
        try:
            return self.profiles[key]
        except KeyError as exc:
            raise ConfigError(f"no configuration for destination {key}") from exc

    def source_path(self, key: DestinationKey, filename: str) -> Path:
        profile = self.profile(key)
        return self.base_output_dir / profile.source_subdir / filename


def _build_sftp(data: Mapping[str, object], *, context: str) -> SFTPSettings:
    if not isinstance(data, Mapping):
        raise ConfigError(f"{context}: sftp settings must be a mapping")
    try:
        host = str(data["host"])
        username = str(data["username"])
    except KeyError as exc:
        raise ConfigError(f"{context}: sftp missing required key {exc}") from exc
    raw_port = data.get("port", 22)
    try:
        port = int(raw_port)  # type: ignore[call-overload]
    except (TypeError, ValueError) as exc:
        raise ConfigError(f"{context}: sftp port must be an integer") from exc
    return SFTPSettings(
        host=host,
        username=username,
        port=port,
        password=(str(data["password"]) if data.get("password") is not None else None),
        private_key_path=(
            str(data["private_key_path"]) if data.get("private_key_path") is not None else None
        ),
    )


def _coerce_recipients(value: object, *, context: str) -> tuple[str, ...]:
    if value is None:
        return ()
    if isinstance(value, str):
        raise ConfigError(f"{context}: recipients must be a list, not a string")
    if not isinstance(value, Sequence):
        raise ConfigError(f"{context}: recipients must be a list")
    return tuple(str(item).strip() for item in value if str(item).strip())


def load_config(data: Mapping[str, object]) -> TransferConfig:
    """Build a :class:`TransferConfig` from an already-parsed mapping.

    Expected shape::

        {
          "base_output_dir": "/data/BIISINT/data/int/out",
          "sftp": {"host": "...", "username": "...", "port": 22},
          "profiles": {
            "afps": {
              "source_subdir": "CPM",
              "remote_dir": "/opt/app/jail/sa-afps/outbound",
              "recipients": ["ops@example.gov"],
              "sftp": {...}   # optional per-profile override
            },
            ...
          }
        }
    """

    if not isinstance(data, Mapping):
        raise ConfigError("configuration root must be a mapping")

    base = data.get("base_output_dir")
    if not base:
        raise ConfigError("base_output_dir is required")
    base_output_dir = Path(str(base))

    default_sftp: SFTPSettings | None = None
    if "sftp" in data:
        default_sftp = _build_sftp(data["sftp"], context="sftp")  # type: ignore[arg-type]

    raw_profiles = data.get("profiles")
    if not isinstance(raw_profiles, Mapping) or not raw_profiles:
        raise ConfigError("at least one destination profile is required")

    profiles: dict[DestinationKey, DestinationProfile] = {}
    for raw_key, raw_profile in raw_profiles.items():
        try:
            key = DestinationKey(str(raw_key).lower())
        except ValueError as exc:
            raise ConfigError(f"unknown destination profile: {raw_key!r}") from exc
        if not isinstance(raw_profile, Mapping):
            raise ConfigError(f"{key}: profile must be a mapping")

        if "sftp" in raw_profile:
            sftp = _build_sftp(raw_profile["sftp"], context=f"{key}.sftp")  # type: ignore[arg-type]
        elif default_sftp is not None:
            sftp = default_sftp
        else:
            raise ConfigError(f"{key}: no sftp settings (and no top-level default)")

        try:
            source_subdir = str(raw_profile["source_subdir"])
            remote_dir = str(raw_profile["remote_dir"])
        except KeyError as exc:
            raise ConfigError(f"{key}: missing required key {exc}") from exc

        profiles[key] = DestinationProfile(
            key=key,
            source_subdir=source_subdir,
            remote_dir=remote_dir,
            recipients=_coerce_recipients(
                raw_profile.get("recipients"), context=f"{key}.recipients"
            ),
            sftp=sftp,
        )

    return TransferConfig(base_output_dir=base_output_dir, profiles=profiles)


def load_config_from_file(path: Path | str) -> TransferConfig:
    """Load configuration from a JSON file on disk."""

    config_path = Path(path)
    if not config_path.is_file():
        raise ConfigError(f"configuration file not found: {config_path}")
    with config_path.open("r", encoding="utf-8") as handle:
        data = json.load(handle)
    return load_config(data)


def load_config_from_env(
    env_var: str = "HEALTHCARE_ETL_TRANSFER_CONFIG",
    environ: Mapping[str, str] | None = None,
) -> TransferConfig:
    """Load configuration from a JSON file whose path is in an env var."""

    env = environ if environ is not None else os.environ
    path = env.get(env_var)
    if not path:
        raise ConfigError(f"environment variable {env_var} is not set")
    return load_config_from_file(path)
