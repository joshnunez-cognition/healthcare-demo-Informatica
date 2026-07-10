from __future__ import annotations

from datetime import datetime

from healthcare_etl.pipelines.pseudossn.transformations import (
    PayPeriod,
    build_message,
    compute_counters,
)


def test_counters_and_message_metadata() -> None:
    run_at = datetime(2026, 7, 10, 12, 0)
    rows = compute_counters(
        file_detail_count=5,
        loaded_count=4,
        duplicate_count=1,
        process_name="m_Pseudossn_Counters",
        run_date=run_at,
        pay_period=PayPeriod(15, 2026),
    )

    assert [row["COUNTER_VALUE"] for row in rows] == [5, 4, 1]
    assert all(row["RUN_DATE"] == run_at for row in rows)
    assert all((row["PP_END_YEAR"], row["PP_NUM"]) == (2026, 15) for row in rows)
    assert "Number of Duplicate Records" in build_message(rows)
    assert build_message(rows).endswith("= 1")
