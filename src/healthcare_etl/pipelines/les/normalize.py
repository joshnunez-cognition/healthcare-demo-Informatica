"""Normalizer transform: unpivot repeating COBOL groups into rows.

Several record types carry a fixed number of repeating occurrences on one
physical record (e.g. rec-type ``*C`` holds three current-earnings occurrences of
``NAME`` / ``HOURS`` / ``AMT``).  The Informatica Normalizer turns each populated
occurrence into its own output row, drops blank occurrences, and emits a
generated key (``GK_*``).

:func:`normalize_repeating_groups` re-expresses that with ``posexplode`` so the
occurrence order is preserved and the generated key is deterministic.
"""
from __future__ import annotations

from typing import Dict, List, Optional, Sequence

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from healthcare_etl.pipelines.les.keys import generated_key

OCC_INDEX_COL = "_occ_index"


def normalize_repeating_groups(
    df: DataFrame,
    id_cols: Sequence[str],
    occurrences: Sequence[Dict[str, str]],
    key_col: Optional[str] = None,
    drop_blank_field: Optional[str] = None,
    key_order: Optional[Sequence[str]] = None,
) -> DataFrame:
    """Unpivot ``occurrences`` into one row per populated occurrence.

    ``id_cols``        - columns carried onto every output row (keys/parent ids).
    ``occurrences``    - list of occurrence maps ``{out_field: in_column}``; every
                         occurrence must expose the same ``out_field`` set.
    ``key_col``        - if given, add a deterministic generated key.
    ``drop_blank_field`` - drop rows whose named output field is null/blank
                         (mirrors the ``NOT ISNULL(x) AND RTRIM(LTRIM(x)) != ''``
                         filter that follows the Normalizer).
    """
    if not occurrences:
        raise ValueError("occurrences must be non-empty")
    out_names: List[str] = list(occurrences[0].keys())
    for occ in occurrences:
        if list(occ.keys()) != out_names:
            raise ValueError("all occurrences must share the same output fields")

    structs = [
        F.struct(*[F.col(in_col).alias(out) for out, in_col in occ.items()])
        for occ in occurrences
    ]
    exploded = df.select(
        *[F.col(c) for c in id_cols],
        F.posexplode(F.array(*structs)).alias(OCC_INDEX_COL, "_g"),
    )
    result = exploded.select(
        *[F.col(c) for c in id_cols],
        F.col(OCC_INDEX_COL),
        *[F.col(f"_g.{o}").alias(o) for o in out_names],
    )

    if drop_blank_field:
        target = F.col(drop_blank_field)
        result = result.filter(target.isNotNull() & (F.trim(target) != F.lit("")))

    if key_col:
        order = list(key_order) if key_order else list(id_cols) + [OCC_INDEX_COL]
        result = generated_key(result, key_col, order)

    return result.drop(OCC_INDEX_COL)


def occurrence_groups(
    prefix_map: Dict[str, str], count: int, suffix_template: str = "{i}"
) -> List[Dict[str, str]]:
    """Build ``occurrences`` maps for regularly-named repeating columns.

    ``prefix_map`` maps each output field to its input column *prefix*; occurrence
    ``i`` (1-based) uses ``prefix + suffix_template.format(i=i)``.
    """
    groups: List[Dict[str, str]] = []
    for i in range(1, count + 1):
        suffix = suffix_template.format(i=i)
        groups.append({out: f"{prefix}{suffix}" for out, prefix in prefix_map.items()})
    return groups


__all__ = ["normalize_repeating_groups", "occurrence_groups", "OCC_INDEX_COL"]
