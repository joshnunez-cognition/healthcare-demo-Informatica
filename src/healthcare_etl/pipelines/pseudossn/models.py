"""Data-only execution contracts for Pseudossn table/file operations."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum

from pyspark.sql import DataFrame


class WriteMode(str, Enum):
    """Database operation required by a write-plan step."""

    APPEND = "append"
    REPLACE = "replace"
    UPDATE = "update"


@dataclass(frozen=True)
class TableWritePlan:
    """A table write with explicit order and update semantics.

    This project intentionally does not execute writes: the caller can inspect
    and transactionally apply the ordered plan using its database connector.
    """

    order: int
    name: str
    table: str
    mode: WriteMode
    dataframe: DataFrame = field(repr=False, compare=False)
    key_columns: tuple[str, ...] = ()
    update_columns: tuple[str, ...] = ()
    depends_on: tuple[str, ...] = ()
    description: str = ""


@dataclass(frozen=True)
class FileMovePlan:
    """Post-success input-file archive operation."""

    order: int
    source_parameter: str
    destination_template: str
    depends_on: tuple[str, ...]


@dataclass(frozen=True)
class RunMetadata:
    """Workflow variable/message outputs that replace PowerCenter variables."""

    pay_period: str
    main_header_date: str
    sda_header_date: str
    subject: str
    message: str


@dataclass(frozen=True)
class PseudossnPipelinePlan:
    """All transformed outputs and explicit side-effect plans."""

    main_records: DataFrame = field(repr=False)
    error_records: DataFrame = field(repr=False)
    sda_stage_records: DataFrame = field(repr=False)
    timekeeper_updates: DataFrame = field(repr=False)
    sda_insert_records: DataFrame = field(repr=False)
    counter_records: DataFrame = field(repr=False)
    table_writes: tuple[TableWritePlan, ...]
    file_moves: tuple[FileMovePlan, ...]
    metadata: RunMetadata
