from __future__ import annotations

import pytest

from healthcare_etl.pipelines.cpm_afps.data_separate import (
    filter_division,
    separate_data,
)

NEWPAY_SCHEMA = (
    "PP_END_YEAR int, PP_NUM int, MP_POOL_DES string, LINE_TYPE string, "
    "DFAS_PSEUDO_SSN string, CAN_FY string, CAN_AGCY string, CAN_AP string, "
    "CAN_AGCY_ACCT_CDE string, SOC_SEC_NO string, TK_NO string, FIR_NAME_1 string, "
    "MID_INIT string, SURNAME_3 string, SURNAME_OTHER string"
)


def _rows():
    return [
        (2019, 13, "REG  ", "RXX", "900000001", "9", "1", "02", "0003", "12345678900", "00042", "J", "Q", "PUB", "LIC"),
        (2019, 13, "CASH ", "CYY", "900000002", "9", "1", "02", "0004", "22345678900", "00043", "A", "B", "DOE", ""),
        (2019, 13, "SUPPL", "SZZ", "900000003", "9", "1", "02", "0005", "32345678900", "00044", "C", "D", "ROE", ""),
        (2019, 13, " ", "RNO", "900000004", "9", "1", "02", "0006", "42345678900", "00045", "E", "F", "NON", ""),
        (2019, 12, "REG  ", "RWR", "900000005", "9", "1", "02", "0007", "52345678900", "00046", "G", "H", "OLD", ""),
    ]


@pytest.fixture
def newpay(spark):
    return spark.createDataFrame(_rows(), NEWPAY_SCHEMA)


def test_filter_drops_blank_pool_and_other_periods(newpay):
    filtered = filter_division(newpay, 2019, 13)
    pseudos = {r["DFAS_PSEUDO_SSN"] for r in filtered.collect()}
    assert pseudos == {"900000001", "900000002", "900000003"}


def test_payroll_code_decode(newpay):
    result = {
        r["DFAS_PSEUDO_SSN"]: r["FPAYROLL_CODE"]
        for r in separate_data(newpay, 2019, 13).collect()
    }
    assert result == {"900000001": "R", "900000002": "M", "900000003": "S"}


def test_feeder_sort_key_and_ordering(newpay):
    rows = separate_data(newpay, 2019, 13).collect()
    sort_keys = [r["FFEEDER_SORT"] for r in rows]
    assert sort_keys == sorted(sort_keys)
    assert rows[0]["FFEEDER_SORT"] == "9000000011RXX"


def test_soc_sec_no_is_left_padded_and_truncated(newpay):
    reg = [r for r in separate_data(newpay, 2019, 13).collect() if r["FPAYROLL_CODE"] == "R"][0]
    assert reg["FSOC_SEC_NO"] == "123456789"
    assert len(reg["FSOC_SEC_NO"]) == 9
