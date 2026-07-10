"""Counter / message aggregation (``m_LES_Build_Message_Counters``).

Aggregates row counts across the loads (records read, loaded, errored, NIH) and
formats the summary message that the legacy workflow emailed on completion.
"""
from __future__ import annotations

from typing import Dict, List, Mapping

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from healthcare_etl.pipelines.les.write_plan import WritePlan, WritePlanSet

COUNTERS_TARGET = "LES_MESSAGE_COUNTERS_TBL"


def count_rows(frames: Mapping[str, DataFrame]) -> Dict[str, int]:
    """Return ``{name: row_count}`` for each named frame."""
    return {name: df.count() for name, df in frames.items()}


def build_message(counts: Mapping[str, int]) -> str:
    """Format the completion message from the counter values."""
    lines: List[str] = ["LES load complete."]
    for name in sorted(counts):
        lines.append(f"{name}: {counts[name]}")
    return "\n".join(lines)


def build_counters(
    spark, counts: Mapping[str, int], mapping_name: str = "m_LES_Build_Message_Counters"
) -> WritePlanSet:
    """Build the counters write plan (one row per counter) plus the message."""
    rows = [(name, int(value), mapping_name) for name, value in sorted(counts.items())]
    df = spark.createDataFrame(rows, ["COUNTER_NAME", "COUNTER_VALUE", "MAPPING_NAME"])
    df = df.withColumn("MESSAGE", F.lit(build_message(counts)))
    return WritePlanSet().add(WritePlan(COUNTERS_TARGET, df))


__all__ = ["COUNTERS_TARGET", "count_rows", "build_message", "build_counters"]
