from healthcare_etl.pipelines.cpm import (
    build_message_counters,
    consolidate_fdr,
    consolidate_pmr,
    stage_allotments,
    stage_detail_records,
    stage_type3_fdr_records,
    stage_type3_records,
    stage_type12_records,
)


def test_allotment_lookup_pivot_and_overflow(spark):
    rows = [
        (2025, 1, "900000001", index, " ", " ", "WL", f"12345678{index}", 10.0 * index, "C", "EMP", "01", "ABCD")
        for index in range(1, 9)
    ]
    pm3 = spark.createDataFrame(
        rows,
        [
            "PP_END_YEAR",
            "PP_NUM",
            "PYF_EYE_ID_PDT3",
            "PYF_GEN_SEQ_ID",
            "PYF_RSN_IDC",
            "PYF_ADJ_RSN_IDC",
            "PYF_PAY_DET_CD",
            "PYF_DDU_PYE",
            "PYF_ACTUAL_AMT",
            "PYF_ITW_MS",
            "PFY_ID_BREAK_SSN",
            "PFY_ID_BREAK_CODE",
            "PFY_FILLER",
        ],
    )
    pseudossn = spark.createDataFrame(
        [("900000001", "123456789")],
        ["PSEUDOSSN", "SSN"],
    )
    result = stage_allotments(pm3, pseudossn, 2025, 1)
    record = result.records.first()
    assert record.DFAS_PSEUDO_SSN == "123456789"
    assert record.ALT_1_INST_AC_NO == "123456781"
    assert record.ALT_2_INST_ACCT_NO == "123456782"
    assert record.CPP_ALT_4_DED == 110.0
    assert record.ALT_4_INST_AC_NO == "123456788"
    assert result.errors.first().ERROR_MESSAGE.startswith("Out of Allotments")


def test_detail_and_type3_amount_aggregation(spark):
    pm3 = spark.createDataFrame(
        [
            (2025, 1, "900000001", 1, " ", " ", "UO", 10.0, 0.0, 0.0, None, None, None, None, " "),
            (2025, 1, "900000001", 2, " ", " ", "UH", 20.0, 0.0, 0.0, None, None, None, None, " "),
            (2025, 1, "900000001", 3, " ", " ", "JO", 5.0, 0.0, 0.0, None, None, None, None, " "),
            (2025, 1, "900000001", 4, " ", "N", "WD", 7.0, 0.0, 0.0, 3.0, None, None, None, " "),
            (2025, 1, "900000001", 5, " ", " ", "WE", 0.0, 0.0, 0.0, None, "M", "2", None, " "),
            (2025, 1, "900000001", 6, " ", " ", "WF", 0.0, 0.0, 0.0, None, "S", "1", "VA0012", " "),
        ],
        [
            "PP_END_YEAR",
            "PP_NUM",
            "PYF_EYE_ID_PDT3",
            "PYF_GEN_SEQ_ID",
            "PYF_RSN_IDC",
            "PYF_ADJ_RSN_IDC",
            "PYF_PAY_DET_CD",
            "PYF_ACTUAL_AMT",
            "PYF_HRS_SCD_AMT",
            "PYF_PAY_RAT",
            "PYF_ITW_ADD",
            "PYF_ITW_MS",
            "PYF_ITW_XMP",
            "PYF_DDU_PYE",
            "PYF_PAY_TAC_TYP",
        ],
    )
    detail = stage_detail_records(pm3, 2025, 1).first()
    assert detail.CPP_REF_DED_CDE == "R"
    assert detail.FED_OPT_TAX_DED == 3.0
    assert detail.ST_TAX_MAR_STAT == "M"
    assert detail.CITY_ST_CDE == "VA"

    type12 = spark.createDataFrame(
        [(2025, 1, "900000001", "CDC00")],
        ["PP_END_YEAR", "PP_NUM", "DFAS_PSEUDO_SSN", "BUSINESS_UNIT"],
    )
    allotments = spark.createDataFrame(
        [(2025, 1, "900000001")],
        ["PP_END_YEAR", "PP_NUM", "DFAS_PSEUDO_SSN"],
    )
    fdr = stage_type3_fdr_records(pm3, type12, allotments, 2025, 1)
    row = fdr.first()
    assert row.CPP_REF_DED_AMT == -10.0
    assert row.CPP_HLTH_EMPLR == 20.0
    assert row.CPP_HLTH_EMPLR_AFPS_PREPD_PREM_COLL == -5.0
    assert row.CPP_FED_WITH_DED == 7.0
    assert row.ADJ_FED_WITH_DED == 7.0
    assert row.LINE_TYPE == "R0001"

    type3 = stage_type3_records(fdr, type12, allotments, stage_detail_records(pm3, 2025, 1), 2025, 1)
    assert type3.first().CPP_FED_WITH_DED == 7.0


def test_type12_lookups_soft_errors_and_newpay_consolidation(spark):
    pm1 = spark.createDataFrame(
        [(2025, 1, "900000001", "ALICE B SMITH", "123456789", "19800102")],
        ["PP_END_YEAR", "PP_NUM", "PYF_EYE_ID_1", "PYF_EYE_NME", "PYF_FIN_ORG_RTN", "PYF_DOB_DATE"],
    )
    pm2 = spark.createDataFrame(
        [(2025, 1, "900000001")],
        ["PP_END_YEAR", "PP_NUM", "PYF_EYE_ID_2"],
    )
    ytd = spark.createDataFrame(
        [(2025, 1, "900000001", 50.0)],
        ["PP_END_YEAR", "PP_NUM", "DYD_SSN_1", "DYD_GROSS_PAY"],
    )
    mer = spark.createDataFrame(
        [(2025, 1, "900000001")],
        ["PP_END_YEAR", "PP_NUM", "MER_SSN"],
    )
    pad = spark.createDataFrame(
        [(2025, 1, "different")],
        ["PP_END_YEAR", "PP_NUM", "PAD_SOC_SEC_NO"],
    )
    state = spark.createDataFrame(
        [(2025, 1, "900000001", "VA")],
        ["PP_END_YEAR", "PP_NUM", "DFAS_PSEUDO_SSN", "YTD_STATE_1"],
    )
    pseudossn = spark.createDataFrame(
        [("900000001", "123456789", "2")],
        ["PSEUDOSSN", "SSN", "EMPL_RCD"],
    )
    staged = stage_type12_records(pm1, pm2, ytd, mer, pad, state, pseudossn, 2025, 1)
    master = staged.records.first()
    assert master.DFAS_PSEUDO_SSN == "900000001"
    assert int(master.SOC_SEC_NO) == 12345678902
    assert (master.FIR_NAME_1, master.MID_INIT, master.SURNAME_3) == ("A", "B", "SMI")
    assert staged.errors.first().ERROR_MESSAGE == "PAD Record not found for SSN: 900000001"

    amounts = spark.createDataFrame(
        [(2025, 1, "900000001", 25.0, "REG", "R0001")],
        ["PP_END_YEAR", "PP_NUM", "DFAS_PSEUDO_SSN", "CPP_GROSS_PAY", "MP_POOL_DES", "LINE_TYPE"],
    )
    pmr = consolidate_pmr(staged.records, amounts, 2025, 1).first()
    fdr = consolidate_fdr(staged.records, amounts, 2025, 1).first()
    assert pmr.LINE_TYPE == "T0001"
    assert fdr.LINE_TYPE == "R0001"
    assert fdr.CPP_GROSS_PAY == 25.0


def test_message_counters(spark):
    pm3 = spark.createDataFrame(
        [
            (2025, 1, "1", " ", " "),
            (2025, 1, "2", " ", " "),
            (2025, 1, "3", "I", " "),
            (2025, 1, "3", "I", "T"),
        ],
        ["PP_END_YEAR", "PP_NUM", "PYF_REC_NO_PDT3", "PYF_RSN_IDC", "PYF_ADJ_RSN_IDC"],
    )
    newpay = spark.createDataFrame(
        [
            (2025, 1, "900000001", 1, " ", "1", "1", "1", "1", 1, "CDC00", "AF1"),
            (2025, 1, "900000001", 0, "CASH", None, None, None, None, 0, "CDC00", "XX"),
            (2025, 1, "900000001", 0, "SUPPL", None, None, None, None, 0, "CDC00", "XX"),
        ],
        [
            "PP_END_YEAR",
            "PP_NUM",
            "DFAS_PSEUDO_SSN",
            "ADJ_NO",
            "MP_POOL_DES",
            "MER_SSN",
            "PAD_SOC_SEC_NO",
            "DYD_SSN_1",
            "PSEUDOSSN",
            "MANUAL_PAYMENTS",
            "BUSINESS_UNIT",
            "ORG_CDE",
        ],
    )
    errors = spark.createDataFrame(
        [
            (2025, 1, "PAD Record not found"),
            (2025, 1, "Out of Allotments"),
        ],
        ["PP_END_YEAR", "PP_NUM", "ERROR_MESSAGE"],
    )
    counters = build_message_counters(pm3, newpay, errors, 2025, 1).first()
    assert counters.COUNT_DOE_RECORDS_READ == 4
    assert counters.COUNT_DOE_TYPE_3_PROCESSED == 1
    assert counters.COUNT_ADJUSTMENTS == 1
    assert counters.COUNT_MULTIPLE_PAY_LINES == 1
    assert counters.COUNT_PAD_NOT_FOUND == 1
    assert counters.COUNT_ALLOTMENTS_EXCEEDED == 1
