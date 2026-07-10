from __future__ import annotations

from decimal import Decimal

import pytest
from pyspark.sql import functions as F

from healthcare_etl.pipelines.cpm_agencies import (
    AGENCY_SPECS,
    build_agency_export,
)


def _pay_periods(spark):
    return spark.createDataFrame(
        [
            (2025, 1, "N"),
            (2025, 2, "Y"),
        ],
        ("PP_END_YEAR", "PP_NUM", "CURR_PP_FLAG"),
    )


def _employees(spark):
    return spark.createDataFrame(
        [
            (2025, 1, "000000009", "PAY", " ", "CDC00", "OTHER", "Z", -12.34, "AB"),
            (2025, 2, "000000002", "PAY", " ", "CDC00", "OTHER", "B", -23.45, "CD"),
            (2025, 2, "000000001", "PAY", " ", "OTHER", "ANC342", "A", 34.56, "EF"),
            (2025, 2, "000000003", "PAY", " ", "NIH00", "OTHER", "N", 45.67, "GH"),
            (2025, 2, "000000004", "PAY", " ", "OIG00", "OTHER", "O", -56.78, "IJ"),
            (2025, 2, "000000005", "PAY", "X", "CDC00", "ANC342", "X", 67.89, "KL"),
        ],
        (
            "PP_END_YEAR",
            "PP_NUM",
            "DFAS_PSEUDO_SSN",
            "LINE_TYPE",
            "MP_POOL_DES",
            "BUSINESS_UNIT",
            "ORG_CDE",
            "FIR_NAME_1",
            "CPP_OT_PAY",
            "FED_RETIRE_CDE",
        ),
    )


def test_agency_specific_filters_and_layouts(spark):
    employees = _employees(spark)
    periods = _pay_periods(spark)

    cdc = build_agency_export(employees, periods, "CDC")
    nih = build_agency_export(employees, periods, "NIH")
    oig = build_agency_export(employees, periods, "OIG")

    assert cdc.counters.first().data_count == 2
    assert nih.counters.first().data_count == 1
    assert oig.counters.first().data_count == 1
    assert AGENCY_SPECS["CDC"].target_layout[0].name == "FIR_NAME_1"
    assert AGENCY_SPECS["NIH"].target_layout[0].name == "SOC_SEC_NO"
    assert AGENCY_SPECS["OIG"].target_layout[0].name == "SKFIR_NAME_1"
    assert len(AGENCY_SPECS["CDC"].target_layout) == 736
    assert len(AGENCY_SPECS["NIH"].target_layout) == 534
    assert len(AGENCY_SPECS["OIG"].target_layout) == 287


def test_pay_period_override_selects_requested_period(spark):
    export = build_agency_export(
        _employees(spark),
        _pay_periods(spark),
        "CDC",
        pay_period_year=2025,
        pay_period_number=1,
    )

    period = export.selected_pay_period.first()
    assert (period.PP_END_YEAR, period.PP_NUM, period.pay_period) == (2025, 1, "2025-01")
    assert export.counters.first().data_count == 1


def test_pay_period_override_requires_both_values(spark):
    with pytest.raises(ValueError, match="must be supplied together"):
        build_agency_export(
            _employees(spark),
            _pay_periods(spark),
            "CDC",
            pay_period_year=2025,
        )


def test_oig_uses_absolute_components_and_separate_sign(spark):
    employees = _employees(spark).withColumnRenamed("CPP_OT_PAY", "unused")
    employees = employees.withColumns(
        {
            "CPP_OT_PAY": employees.unused.cast("decimal(10,2)"),
            "HRLY_RATE": employees.unused.cast("decimal(10,2)"),
            "CPP_MP_CASH_AWARD": F.lit(Decimal("-9.87")),
            "AWOL_CPP": F.lit(Decimal("-4.50")),
        }
    )
    export = build_agency_export(employees, _pay_periods(spark), "OIG")

    row = export.data_rows.select(
        "SKCPP_OT_PAY_INT",
        "SKCPP_OT_PAY_DEC",
        "SKCPP_OT_PAY_SIGN",
        "SKHRLY_RATE_INT",
        "SKHRLY_RATE_DEC",
        "SKCPP_MP_CASH_AWARD_INT",
        "SKCPP_MP_CASH_AWARD_DEC",
        "SKCPP_MP_CASH_AWARD_SIGN",
        "SKAWOL_CPP_INT",
        "SKAWOL_CPP_SIGN",
    ).first()
    assert row.SKCPP_OT_PAY_INT == 56
    assert row.SKCPP_OT_PAY_DEC == Decimal("0.7800000000")
    assert row.SKCPP_OT_PAY_SIGN == "-"
    assert row.SKHRLY_RATE_INT == 56
    assert row.SKHRLY_RATE_DEC == Decimal("0.7800000000")
    assert row.SKCPP_MP_CASH_AWARD_INT == 0
    assert row.SKCPP_MP_CASH_AWARD_DEC == 0
    assert row.SKCPP_MP_CASH_AWARD_SIGN == "+"
    assert row.SKAWOL_CPP_INT == 0
    assert row.SKAWOL_CPP_SIGN == "+"


def test_header_data_concatenation_is_deterministic_and_counters_match(spark):
    export = build_agency_export(_employees(spark), _pay_periods(spark), "CDC")

    first = export.output_rows.collect()
    second = export.output_rows.collect()
    assert [(row.row_kind, row.sequence, row.record) for row in first] == [
        (row.row_kind, row.sequence, row.record) for row in second
    ]
    assert [row.row_kind for row in first] == ["header", "data", "data"]
    assert [row.record[0] for row in first[1:]] == ["A", "B"]

    counters = export.counters.first()
    assert (counters.data_count, counters.header_count, counters.output_count) == (2, 1, 3)
    message = export.message_metadata.first()
    assert message.subject == "CPM CDC Process Completed Successfully for: 2025-02"
    assert message.message == "Total number of CPM CDC records loaded is: 3"
