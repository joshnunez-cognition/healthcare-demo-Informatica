"""Explicit, side-effect-free descriptions of writes the pipeline wants to perform.

The legacy afterload issues ``INSERT``/``DELETE``/``TRUNCATE`` statements directly.
To keep the transformation layer pure we instead *return* a :class:`WritePlan`
describing the intended mutation. An I/O layer (provided by the foundation
workstream and injected via :class:`~healthcare_etl.pipelines.ehrp2biis.adapters.TableWriter`)
is responsible for executing plans transactionally.
"""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from typing import Optional, Tuple

from pyspark.sql import DataFrame


class WriteMode(str, Enum):
    """How a :class:`WritePlan` should be applied to its target table."""

    #: Append ``data`` rows to the target (legacy ``INSERT INTO ... SELECT``).
    APPEND = "append"

    #: Delete rows from the target whose key columns match ``keys`` (legacy
    #: ``DELETE FROM ... WHERE key IN (...)``).
    DELETE_BY_KEYS = "delete_by_keys"

    #: Replace the entire target column-for-column (legacy
    #: ``UPDATE ... SET ...`` rewritten as a full overwrite of the projection).
    OVERWRITE = "overwrite"

    #: Empty the target table (legacy ``TRUNCATE TABLE``).
    TRUNCATE = "truncate"


@dataclass(frozen=True)
class WritePlan:
    """A single intended mutation against one target table.

    Attributes:
        target: Logical/physical name of the table to mutate.
        mode: The :class:`WriteMode` to apply.
        data: Rows to append or overwrite with (``APPEND`` / ``OVERWRITE``).
        keys: Distinct key rows identifying what to delete (``DELETE_BY_KEYS``).
        key_columns: Column names in ``keys`` used to match rows in ``target``.
        description: Human-readable note tying the plan back to the legacy source.
    """

    target: str
    mode: WriteMode
    data: Optional[DataFrame] = None
    keys: Optional[DataFrame] = None
    key_columns: Tuple[str, ...] = ()
    description: str = ""

    def __post_init__(self) -> None:
        if self.mode in (WriteMode.APPEND, WriteMode.OVERWRITE) and self.data is None:
            raise ValueError(f"{self.mode.value} plan for {self.target!r} requires 'data'")
        if self.mode is WriteMode.DELETE_BY_KEYS:
            if self.keys is None or not self.key_columns:
                raise ValueError(
                    f"delete_by_keys plan for {self.target!r} requires 'keys' and 'key_columns'"
                )
