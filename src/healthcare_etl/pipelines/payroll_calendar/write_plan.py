from dataclasses import dataclass
from typing import Literal

from pyspark.sql import DataFrame


WriteOperation = Literal["append", "overwrite", "update"]
TargetKind = Literal["file", "table"]


@dataclass(frozen=True)
class DataFrameWritePlan:
    name: str
    dataframe: DataFrame
    target: str
    target_kind: TargetKind
    operation: WriteOperation
    key_columns: tuple[str, ...] = ()
    update_columns: tuple[str, ...] = ()
    depends_on: tuple[str, ...] = ()
