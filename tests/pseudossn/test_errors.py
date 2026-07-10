from __future__ import annotations

from datetime import datetime

from healthcare_etl.pipelines.pseudossn.layouts import FileKind
from healthcare_etl.pipelines.pseudossn.parsing import with_record_type
from healthcare_etl.pipelines.pseudossn.transformations import (
    PayPeriod,
    build_error_rows,
    detect_errors,
    route_good_bad,
)

from .helpers import SYNTHETIC_ID_1, detail, raw_df


def test_duplicate_is_routed_to_sanitized_error_without_identifier_values(
    spark,
) -> None:
    typed = with_record_type(
        raw_df(
            spark,
            [
                detail(effective_date="20260715"),
                detail(effective_date="20260714"),
            ],
        ),
        FileKind.MAIN,
    )

    flagged = detect_errors(typed)
    good, bad = route_good_bad(flagged)
    errors = build_error_rows(
        bad,
        "m_Pseudossn_Load_Pseudossn_Tbl",
        datetime(2026, 7, 10, 12, 0),
        PayPeriod(15, 2026),
    ).collect()

    assert good.count() == 1
    assert bad.count() == 1
    assert len(errors) == 1
    assert "duplicate" in errors[0].ERROR_MESSAGE
    assert SYNTHETIC_ID_1 not in errors[0].ERROR_MESSAGE
    assert errors[0].SOURCE_KEY.startswith("source-row:")


def test_invalid_effective_date_routes_to_error(spark) -> None:
    typed = with_record_type(
        raw_df(spark, [detail(effective_date="20261340")]),
        FileKind.MAIN,
    )

    _, bad = route_good_bad(detect_errors(typed))

    row = bad.first()
    assert row.ERROR_FLAG is True
    assert "not a valid date" in row.ERROR_MESSAGE_6
