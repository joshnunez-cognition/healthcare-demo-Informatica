from datetime import date

from healthcare_etl.pipelines.cpm import (
    FIXED_WIDTH_LAYOUTS,
    current_pay_period,
    parse_fixed_width,
    pivot_ytd_states,
    stage_mer_records,
    stage_pad_records,
    stage_pmr_records,
    stage_ytd_records,
)


def test_current_pay_period_and_fixed_width_contract(spark):
    pay_period = spark.createDataFrame(
        [(2025, 7, "N"), (2025, 8, "Y")],
        ["PP_END_YEAR", "PP_NUM", "CURR_PP_FLAG"],
    )
    current = current_pay_period(pay_period).first()
    assert current.PAY_PERIOD == "202508"

    layout = FIXED_WIDTH_LAYOUTS["WS_PAYMASTER_HEADER"]
    raw = " " * layout.record_length
    parsed = parse_fixed_width(
        spark.createDataFrame([(raw,)], ["raw_record"]),
        "WS_PAYMASTER_HEADER",
    )
    assert parsed.count() == 1
    assert parsed.first()[layout.fields[0].name] == " "


def test_record_type_routing_and_sequencing(spark):
    ytd = spark.createDataFrame(
        [
            ("0", "20250118", "20250119", None, None, None, None, 1),
            ("1", None, None, None, None, None, None, 2),
            ("2", None, None, "900000001", "VA", 12.5, 100.0, 3),
            ("9", None, None, None, None, None, None, 4),
        ],
        [
            "DFAS_YTD_RECORD_TYPE1",
            "DFAS_YTD_PPEND_DATE",
            "DFAS_YTD_DATE_OF_FILE",
            "DYD_SSN_2",
            "DYD_STATE_TAX_CODE",
            "DYD_STATE_TAX_DEDUC",
            "DYD_PAY_SUB_STATE_TAX",
            "_source_row_number",
        ],
    )
    ytd_stage = stage_ytd_records(ytd, 2025, 1)
    assert ytd_stage.header.first().DFAS_YTD_PPEND_DATE_PARSED == date(2025, 1, 18)
    assert ytd_stage.detail.count() == 1
    assert ytd_stage.state.first().GEN_SEQ_ID == 1
    assert ytd_stage.rejected.count() == 1

    mer = spark.createDataFrame(
        [("1", "250118"), ("3", None), ("7", None)],
        ["MER_RECTYP1", "MER_REPORT_DT"],
    )
    mer_stage = stage_mer_records(mer, 2025, 1)
    assert mer_stage.header.first().MER_REPORT_DT_PARSED == date(2025, 1, 18)
    assert mer_stage.detail.count() == 1
    assert mer_stage.rejected.count() == 1

    pmr = spark.createDataFrame(
        [
            (" ", "20250118", None, 1),
            ("1", None, None, 2),
            ("2", None, None, 3),
            ("3", None, "900000001", 4),
            ("3", None, "900000002", 5),
            ("X", None, None, 6),
        ],
        ["PYF_REC_NO_BLANK", "PYF_REC_PPE_DATE", "PYF_EYE_ID_PDT3", "_source_row_number"],
    )
    pmr_stage = stage_pmr_records(pmr, 2025, 1)
    assert pmr_stage["CPM_PMH_STG_TBL"].count() == 1
    assert pmr_stage["CPM_PM1_STG_TBL"].count() == 1
    assert pmr_stage["CPM_PM2_STG_TBL"].count() == 1
    assert [row.PYF_GEN_SEQ_ID for row in pmr_stage["CPM_PM3_STG_TBL"].orderBy("PYF_GEN_SEQ_ID").collect()] == [
        1,
        2,
    ]
    assert pmr_stage["REJECTED"].count() == 1

    pad = spark.createDataFrame(
        [
            ("H", "P6331X01", "250118", "250119", "250120"),
            ("D", None, None, None, None),
            ("T", None, None, None, None),
        ],
        [
            "PAD_RECORD_TYPE",
            "PAD_FILE_ID",
            "PAD_PP_END_DTE",
            "PAD_DISBURSING_DTE",
            "PAD_QTR_END_DTE",
        ],
    )
    pad_stage = stage_pad_records(pad, 2025, 1)
    assert pad_stage.header.first().PAD_PP_END_DTE_PARSED == date(2025, 1, 18)
    assert pad_stage.detail.count() == 1
    assert pad_stage.rejected.count() == 1


def test_ytd_state_counter_pivot(spark):
    states = spark.createDataFrame(
        [
            (2025, 1, "900000001", 2, "MD", 20.0, 200.0),
            (2025, 1, "900000001", 1, "VA", 10.0, 100.0),
            (2025, 1, "900000001", 3, "ZZ", 30.0, 300.0),
        ],
        [
            "PP_END_YEAR",
            "PP_NUM",
            "DYD_SSN_2",
            "GEN_SEQ_ID",
            "DYD_STATE_TAX_CODE",
            "DYD_STATE_TAX_DEDUC",
            "DYD_PAY_SUB_STATE_TAX",
        ],
    )
    result = pivot_ytd_states(states).first()
    assert result.DFAS_PSEUDO_SSN == "900000001"
    assert (result.YTD_STATE_1, result.YTD_ST_TX_1_CDE) == ("VA", 51)
    assert (result.YTD_STATE_2, result.YTD_ST_TX_2_CDE) == ("MD", 24)
    assert (result.YTD_STATE_3, result.YTD_ST_TX_3_CDE) == ("ZZ", 99)
    assert result.YTD_STATE_4 == " "
