from __future__ import annotations

from datetime import date, datetime

from healthcare_etl.pipelines.pseudossn.layouts import FileKind
from healthcare_etl.pipelines.pseudossn.models import WriteMode
from healthcare_etl.pipelines.pseudossn.pipeline import build_pipeline_plan

from .helpers import (
    SYNTHETIC_ID_2,
    SYNTHETIC_PSEUDO_1,
    SYNTHETIC_PSEUDO_2,
    SYNTHETIC_PSEUDO_3,
    detail,
    main_header,
    raw_df,
    sda_header,
    trailer,
)


def _pay_periods(spark):
    return spark.createDataFrame(
        [(15, 2026, "Y", date(2026, 7, 1), date(2026, 7, 31))],
        ["PP_NUM", "PP_END_YEAR", "CURR_PP_FLAG", "PP_START_DTE", "PP_END_DTE"],
    )


def test_pipeline_returns_archive_replace_update_and_counter_order(spark) -> None:
    main_raw = raw_df(
        spark,
        [
            main_header(date(2026, 7, 15)),
            detail(pseudo=SYNTHETIC_PSEUDO_1, effective_date="20260715"),
            detail(pseudo=SYNTHETIC_PSEUDO_1, effective_date="20260714"),
            detail(
                pseudo=SYNTHETIC_PSEUDO_2,
                ssn=SYNTHETIC_ID_2,
                effective_date="20260715",
            ),
            trailer(3),
        ],
    )
    sda_raw = raw_df(
        spark,
        [
            sda_header(date(2026, 7, 15)),
            detail(
                kind=FileKind.SDA,
                pseudo=SYNTHETIC_PSEUDO_1,
                tk_num="TK001",
            ),
            detail(
                kind=FileKind.SDA,
                pseudo=SYNTHETIC_PSEUDO_3,
                ssn="000000003",
                tk_num="TK003",
            ),
        ],
    )
    current_main = spark.createDataFrame(
        [(SYNTHETIC_PSEUDO_2, "OLD01")],
        ["PSEUDOSSN", "TK_NUM"],
    )

    plan = build_pipeline_plan(
        main_raw,
        sda_raw,
        _pay_periods(spark),
        current_main,
        run_at=datetime(2026, 7, 10, 12, 0),
        environment="test",
    )

    assert [(p.name, p.mode) for p in plan.table_writes] == [
        ("archive_snapshot", WriteMode.APPEND),
        ("replace_main", WriteMode.REPLACE),
        ("append_main_errors", WriteMode.APPEND),
        ("replace_sda_stage", WriteMode.REPLACE),
        ("update_timekeepers", WriteMode.UPDATE),
        ("append_sda_only_rows", WriteMode.APPEND),
        ("append_counters", WriteMode.APPEND),
    ]
    assert plan.table_writes[1].depends_on == ("archive_snapshot",)
    assert plan.table_writes[4].key_columns == ("PSEUDOSSN",)
    assert plan.table_writes[4].update_columns == ("TK_NUM",)

    assert plan.timekeeper_updates.first().TK_NUM == "TK001"
    assert plan.sda_insert_records.first().PSEUDOSSN == SYNTHETIC_PSEUDO_3
    assert [row.COUNTER_VALUE for row in plan.counter_records.collect()] == [
        3,
        3,
        1,
    ]
    assert plan.metadata.pay_period == "202615"
    assert plan.metadata.main_header_date == "20260715"
    assert plan.metadata.subject.startswith("Test: ")
    assert plan.file_moves[0].destination_template == "PSEUDO_P202615.txt"
    assert plan.file_moves[0].depends_on == ("append_counters",)
