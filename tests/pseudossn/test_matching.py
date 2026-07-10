from __future__ import annotations

from healthcare_etl.pipelines.pseudossn.transformations import (
    match_timekeeper_updates,
    select_sda_inserts,
)

from .helpers import SYNTHETIC_PSEUDO_1, SYNTHETIC_PSEUDO_2


def test_timekeeper_updates_only_match_blank_target_values(spark) -> None:
    main = spark.createDataFrame(
        [
            (SYNTHETIC_PSEUDO_1, None),
            (SYNTHETIC_PSEUDO_2, "KEEP1"),
        ],
        ["PSEUDOSSN", "TK_NUM"],
    )
    sda = spark.createDataFrame(
        [
            (SYNTHETIC_PSEUDO_1, "TK001"),
            (SYNTHETIC_PSEUDO_2, "TK002"),
        ],
        ["PSEUDOSSN", "TK_NUM"],
    )

    updates = match_timekeeper_updates(main, sda).collect()

    assert [(row.PSEUDOSSN, row.TK_NUM) for row in updates] == [
        (SYNTHETIC_PSEUDO_1, "TK001")
    ]


def test_sda_insert_lookup_uses_pseudossn_anti_join(spark) -> None:
    main = spark.createDataFrame([(SYNTHETIC_PSEUDO_1,)], ["PSEUDOSSN"])
    sda = spark.createDataFrame(
        [
            (SYNTHETIC_PSEUDO_1, "TK001"),
            (SYNTHETIC_PSEUDO_2, "TK002"),
        ],
        ["PSEUDOSSN", "TK_NUM"],
    )

    inserts = select_sda_inserts(sda, main).collect()

    assert [row.PSEUDOSSN for row in inserts] == [SYNTHETIC_PSEUDO_2]
