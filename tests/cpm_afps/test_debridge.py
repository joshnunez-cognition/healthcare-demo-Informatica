from __future__ import annotations

import pytest

from healthcare_etl.pipelines.cpm_afps.debridge import (
    debridge_to_flat,
    feeder_record_length,
)

# A small layout keeps the assertions readable while exercising the numeric /
# text padding rules.
LAYOUT = [("FPAYROLL_CODE", 1), ("FSERIAL", 4), ("FLST", 3)]


@pytest.fixture
def feeder(spark):
    return spark.createDataFrame(
        [
            ("R", 3, "PUB", "b"),
            ("M", 42, "DOE", "a"),
        ],
        "FPAYROLL_CODE string, FSERIAL int, FLST string, FFEEDER_SORT string",
    )


def test_numeric_slot_is_zero_filled_text_slot_space_filled(feeder):
    records = [r["FEEDER_RECORD"] for r in debridge_to_flat(feeder, LAYOUT).collect()]
    # Ordered by FFEEDER_SORT: 'a' (M) then 'b' (R)
    assert records[0] == "M0042DOE"
    assert records[1] == "R0003PUB"


def test_record_length_matches_layout(feeder):
    record = debridge_to_flat(feeder, LAYOUT).head(1)[0]["FEEDER_RECORD"]
    assert len(record) == feeder_record_length(LAYOUT) == 8


def test_short_text_is_right_padded(spark):
    df = spark.createDataFrame(
        [("R", 1, "X", "a")],
        "FPAYROLL_CODE string, FSERIAL int, FLST string, FFEEDER_SORT string",
    )
    record = debridge_to_flat(df, LAYOUT).head(1)[0]["FEEDER_RECORD"]
    assert record == "R0001X  "
