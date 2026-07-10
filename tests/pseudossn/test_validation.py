from __future__ import annotations

from datetime import date

import pytest

from healthcare_etl.pipelines.pseudossn.errors import (
    HeaderDateError,
    RecordCountMismatchError,
)
from healthcare_etl.pipelines.pseudossn.layouts import FileKind
from healthcare_etl.pipelines.pseudossn.parsing import with_record_type
from healthcare_etl.pipelines.pseudossn.transformations import (
    PayPeriod,
    verify_header_date,
    verify_record_count,
)

from .helpers import build_line, detail, main_header, raw_df, sda_header, trailer


def test_main_and_sda_header_dates_match_current_pay_period(spark) -> None:
    pp = PayPeriod(15, 2026)
    main = with_record_type(
        raw_df(spark, [main_header(date(2026, 7, 15))]), FileKind.MAIN
    )
    sda = with_record_type(raw_df(spark, [sda_header(date(2026, 7, 15))]), FileKind.SDA)

    assert (
        verify_header_date(main, FileKind.MAIN, pp, date(2026, 7, 1), date(2026, 7, 31))
        == "20260715"
    )
    assert (
        verify_header_date(sda, FileKind.SDA, pp, date(2026, 7, 1), date(2026, 7, 31))
        == "20260715"
    )


def test_header_date_outside_current_pay_period_aborts(spark) -> None:
    typed = with_record_type(
        raw_df(spark, [main_header(date(2026, 8, 1))]), FileKind.MAIN
    )

    with pytest.raises(HeaderDateError, match="current pay period: 2026-15"):
        verify_header_date(
            typed,
            FileKind.MAIN,
            PayPeriod(15, 2026),
            date(2026, 7, 1),
            date(2026, 7, 31),
        )


def test_malformed_header_date_aborts(spark) -> None:
    typed = with_record_type(
        raw_df(
            spark,
            [
                build_line(
                    FileKind.MAIN,
                    SSN="HEADER",
                    CAN_CD="2026-99-",
                    PSEUDO_SSN="99",
                )
            ],
        ),
        FileKind.MAIN,
    )

    with pytest.raises(HeaderDateError, match="not a valid date"):
        verify_header_date(
            typed,
            FileKind.MAIN,
            PayPeriod(15, 2026),
            date(2026, 7, 1),
            date(2026, 7, 31),
        )


def test_trailer_count_matches_nonblank_detail_records(spark) -> None:
    typed = with_record_type(
        raw_df(
            spark,
            [
                main_header(date(2026, 7, 15)),
                detail(),
                detail(pseudo="900000002", ssn="000000002"),
                trailer(2),
            ],
        ),
        FileKind.MAIN,
    )

    assert verify_record_count(typed) == 2


def test_trailer_count_mismatch_aborts(spark) -> None:
    typed = with_record_type(
        raw_df(
            spark,
            [main_header(date(2026, 7, 15)), detail(), trailer(2)],
        ),
        FileKind.MAIN,
    )

    with pytest.raises(RecordCountMismatchError, match="detail record count"):
        verify_record_count(typed)
