from __future__ import annotations

from datetime import date, datetime

import pytest

from healthcare_etl.pipelines.cpm_afps import (
    CpmAfpsConfig,
    CpmAfpsSources,
    run_pipeline,
)
from healthcare_etl.pipelines.cpm_afps import orchestration as O
from healthcare_etl.pipelines.cpm_afps.adapters import (
    CollectingDeliveryAdapter,
    InMemoryFileConcatenator,
    InMemoryFileWriter,
)

FEEDER_SCHEMA = (
    "FPAYROLL_CODE string, FPAY_PERIOD_CODE string, FFISCAL_YEAR string, FAGY string, "
    "FACCT_PT string, FSERIAL string, FINVALID_CODE string, FSOC_SEC_NO string, "
    "FTIME_KEEPER_NO string, FFIRST_INT string, FMIDDLE_INT string, FLST string, "
    "FLST_FILL string, FFEEDER_SORT string, FBASE_PAY_AMOUNT double, "
    "FFEDERAL_TAX_DED double, FOT_PAY double, FEARNED_INCOME_PAY double, FNET_PAY double"
)

NEWPAY_SCHEMA = (
    "PP_END_YEAR int, PP_NUM int, MP_POOL_DES string, LINE_TYPE string, "
    "DFAS_PSEUDO_SSN string, CAN_FY string, CAN_AGCY string, CAN_AP string, "
    "CAN_AGCY_ACCT_CDE string, SOC_SEC_NO string, TK_NO string, FIR_NAME_1 string, "
    "MID_INIT string, SURNAME_3 string, SURNAME_OTHER string"
)


@pytest.fixture
def sources(spark):
    pay_period = spark.createDataFrame(
        [(2019, 13, date(2019, 6, 29), "Y")],
        "PP_END_YEAR int, PP_NUM int, PP_END_DTE date, CURR_PP_FLAG string",
    )
    cpm_cycle_tbl = spark.createDataFrame(
        [("AFPS", 2019, 12, date(2019, 6, 15), 4)],
        "PROCESS_NAME string, PP_END_YEAR int, PP_NUM int, PP_END_DTE date, CYCLE_ID int",
    )
    cpm_newpay = spark.createDataFrame(
        [
            (2019, 13, "REG  ", "RXX", "900000001", "9", "1", "02", "0003", "123456789", "42", "J", "Q", "PUB", ""),
            (2019, 13, " ", "RNO", "900000009", "9", "1", "02", "0009", "923456789", "49", "Z", "Z", "NON", ""),
        ],
        NEWPAY_SCHEMA,
    )
    feeder = spark.createDataFrame(
        [
            ("R", "13", "9", "1", "02", "0003", " ", "123456789", "00042", "J", "Q", "PUB", "", "9000000011R", 1000.0, 200.0, 0.0, 0.0, 800.0),
            ("M", "13", "9", "1", "02", "0004", " ", "223456789", "00043", "A", "B", "DOE", "", "9000000022C", 1000.0, 200.0, 0.0, 0.0, 750.0),
        ],
        FEEDER_SCHEMA,
    )
    pm3 = spark.createDataFrame(
        [(2019, 13, "3", "223456789", -50.0, 5, "AB", date(2019, 6, 20))],
        "PP_END_YEAR int, PP_NUM int, PYF_REC_NO_PDT3 string, PYF_EYE_ID_PDT3 string, "
        "PYF_ACTUAL_AMT double, PYF_GEN_SEQ_ID int, PYF_PAY_DET_CD string, PYF_ADJ_DATE_EFF date",
    )
    return CpmAfpsSources(pay_period, cpm_cycle_tbl, cpm_newpay, feeder, pm3)


def test_full_pipeline_default_period(spark, sources):
    writer = InMemoryFileWriter()
    concat = InMemoryFileConcatenator(writer)
    delivery = CollectingDeliveryAdapter()
    config = CpmAfpsConfig(recipients=["ops@example.gov"], run_date_time=datetime(2019, 6, 27))

    result = run_pipeline(spark, sources, config, writer, concat, delivery)

    # 0010/0025 calendar + 0050 cycle
    assert result.selection.cpm_pay_period == "2019-13"
    assert result.cycle_id == 0  # new pay period -> reset

    # 0200 debridge produced one fixed-width record per feeder row
    assert result.feeder_flat.record_count == 2

    # 0300/0400 crossfoot: one discrepancy detected & attributed
    errors = result.crossfoot_errors.collect()
    assert len(errors) == 1
    assert errors[0]["SOURCE_KEY"] == "223456789"
    assert errors[0]["ERROR_CODE"].startswith("AB  ")

    # 0700/0720 counts + total
    assert result.counts.feeder_records_read == 2
    assert result.counts.crossfoot_error_records == 1
    assert result.gross_expend_total == 2000.0

    # 0760/0860 concatenated artifacts exist
    assert O.CROSSFOOT_FILE in result.artifacts
    assert O.COUNTS_CONCAT_FILE in result.artifacts

    # 1000 delivery metadata (no real network)
    assert delivery.deliveries[0].recipients == ["ops@example.gov"]
    assert result.delivery.attachments == [
        O.FEEDER_FLAT_FILE,
        O.CROSSFOOT_FILE,
        O.COUNTS_CONCAT_FILE,
    ]
    assert "AFPS Process Completed Successfully for: 2019-13" in result.delivery.subject


def test_pipeline_uses_default_adapters(spark, sources):
    result = run_pipeline(spark, sources, CpmAfpsConfig())
    assert result.feeder_flat.record_count == 2
    assert O.COUNTS_CONCAT_FILE in result.artifacts
