from __future__ import annotations

from datetime import date
from decimal import Decimal

from healthcare_etl.pipelines.pseudossn.layouts import FileKind
from healthcare_etl.pipelines.pseudossn.parsing import with_record_type
from healthcare_etl.pipelines.pseudossn.transformations import (
    PayPeriod,
    normalize_records,
)

from .helpers import (
    SYNTHETIC_PSEUDO_1,
    detail,
    main_header,
    raw_df,
    sda_header,
)


def test_main_normalization_converts_dates_amounts_and_target_names(spark) -> None:
    typed = with_record_type(
        raw_df(
            spark,
            [main_header(date(2026, 7, 15)), detail()],
        ),
        FileKind.MAIN,
    )

    row = normalize_records(typed, FileKind.MAIN, PayPeriod(15, 2026)).first()

    assert row.PSEUDOSSN == SYNTHETIC_PSEUDO_1
    assert row.HIRE_DATE == date(2026, 7, 15)
    assert row.EFFECTIVE_DATE == date(2026, 7, 15)
    assert row.UNIF_ALLOW_AMT == Decimal("-123.45")
    assert row.APPT_LIMIT_HRS == Decimal("12.50")
    assert row.APPT_LIMIT_PAY == Decimal("-1234.56")
    assert row.TK_NUM is None
    assert (row.PP_END_YEAR, row.PP_NUM) == (2026, 15)


def test_sda_normalization_keeps_timekeeper_and_legacy_subsistence_quirk(
    spark,
) -> None:
    typed = with_record_type(
        raw_df(
            spark,
            [
                sda_header(date(2026, 7, 15)),
                detail(kind=FileKind.SDA, tk_num="TK001"),
            ],
        ),
        FileKind.SDA,
    )

    row = normalize_records(typed, FileKind.SDA, PayPeriod(15, 2026)).first()

    assert row.TK_NUM == "TK001"
    assert row.QUARTERS_DED_AMT == Decimal("123.45")
    # Legacy expression uses the quarter deduction magnitude and the
    # subsistence sign, rather than the subsistence magnitude (987.65).
    assert row.SUBSIST_DED_AMT == Decimal("-123.45")
