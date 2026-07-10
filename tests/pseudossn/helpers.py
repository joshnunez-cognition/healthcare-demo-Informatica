"""Synthetic fixed-width data builders.

All identity-like values use invalid/reserved all-zero prefixes and are
deliberately non-real.
"""

from __future__ import annotations

from datetime import date

from pyspark.sql import DataFrame, SparkSession

from healthcare_etl.pipelines.pseudossn.layouts import (
    FileKind,
    fields_for,
)

SYNTHETIC_ID_1 = "000000001"
SYNTHETIC_ID_2 = "000000002"
SYNTHETIC_PSEUDO_1 = "900000001"
SYNTHETIC_PSEUDO_2 = "900000002"
SYNTHETIC_PSEUDO_3 = "900000003"


def _blank(kind: FileKind) -> list[str]:
    length = 505 if kind == FileKind.SDA else 500
    return [" "] * length


def build_line(kind: FileKind, **values: str) -> str:
    chars = _blank(kind)
    by_name = {field.name: field for field in fields_for(kind)}
    for name, value in values.items():
        field = by_name[name]
        if len(value) > field.length:
            raise ValueError(f"{name} exceeds {field.length} characters")
        padded = value.ljust(field.length)
        chars[field.offset : field.end] = padded
    return "".join(chars)


def main_header(header_date: date) -> str:
    text = header_date.isoformat()
    return build_line(
        FileKind.MAIN,
        SSN="HEADER",
        CAN_CD=text[:8],
        PSEUDO_SSN=text[8:10],
    )


def sda_header(header_date: date) -> str:
    text = header_date.isoformat()
    return build_line(
        FileKind.SDA,
        SSN=f"HEADER {text[:2]}",
        CAN_CD=text[2:10],
    )


def trailer(count: int) -> str:
    return build_line(
        FileKind.MAIN,
        SSN="TRAILER",
        CAN_CD=f"{count:06d}",
    )


def detail(
    *,
    kind: FileKind = FileKind.MAIN,
    ssn: str = SYNTHETIC_ID_1,
    pseudo: str = SYNTHETIC_PSEUDO_1,
    effective_date: str = "20260715",
    tk_num: str = "",
    **overrides: str,
) -> str:
    values = {
        "SSN": ssn,
        "CAN_CD": "SYN00001",
        "PSEUDO_SSN": pseudo,
        "EIN": "EMP00001",
        "EMP_REC_NO": "01",
        "LEGACY_APPT_NO": "01",
        "FIRST_NAME": "SYNTHETIC",
        "MIDDLE_INIT": "X",
        "LAST_NAME": "TEST-RECORD",
        "SEX": "X",
        "VET_PREF": "N",
        "TENURE_CD": "T",
        "POSITION_CD": "P",
        "CITIZENSHIP_STATUS": "Y",
        "APPT_TYPE_CD": "FT",
        "HIRE_DATE": "07152026",
        "HANDICAP_CODE": "00",
        "UNIF_ALLOW_CODE": "UNA",
        "UNIF_ALLOW_DATE": "20260715",
        "UNIF_ALLOW_AMT": "12345-",
        "RSSSDP": "R001",
        "CEILING_CODE": "C",
        "FUNCTION_CODE": "F",
        "EMPLOYEE_STATUS": "A",
        "MANAGER_STATUS": "N",
        "POSITION_SENS_CODE": "L",
        "CAREER_START_DATE": "07152026",
        "CAREER_CONV_DATE": "07152026",
        "PROBATION_DATE": "07152026",
        "ABNORMAL_RATE_CODE": "N",
        "APPT_LIMIT_HRS": "001250+",
        "APPT_LIMIT_PAY": "0123456-",
        "LAST_PAY_CHANGE": "07152026",
        "CHARITY_AREA_CODE": "001",
        "CHARITY_EFF_DATE": "20260715",
        "CHARITY_DED_AMT": "00125+",
        "LAST_NOA": "NOA1",
        "QUARTERS_DEDUCTION": "0012345+",
        "SUBSIST_DEDUCTION": "0098765-",
        "PAY_BASIS": "BW",
        "WORK_SCHEDULE": "F",
        "OCCUPATION_CODE": "0001",
        "GEO_LOCATION": "SYNTHETIC",
        "JOB_INDICATOR": "P",
        "REG_TEMP": "R",
        "SEPARATION_DATE": "20260731",
        "PCA_CONTR_EFF_START_DATE": "20260701",
        "PCA_CONTR_EFF_END_DATE": "20260731",
        "MAX_ANNUAL_PAY": "1234567+",
        "PCA_BIWEEKLY_AMOUNT": "0012345+",
        "PAY_PLAN_CD": "GS",
        "APP_LIMIT_DATE": "20260731",
        "SPO_CD": "SYN1",
        "TERM_ID": "01",
        "EFFECTIVE_DATE": effective_date,
        "EFFECTIVE_SEQ": "001",
        "PAY_TABL_NO": "0001",
        "BUSINESS_UNIT": "SYN01",
        "DEPTID": "SYNTHETIC1",
        "PCA_CONTR_YEAR": "01",
    }
    if kind == FileKind.SDA:
        values["TK_NUM"] = tk_num
    values.update(overrides)
    return build_line(kind, **values)


def raw_df(spark: SparkSession, lines: list[str]) -> DataFrame:
    return spark.createDataFrame(
        [(index, line) for index, line in enumerate(lines)],
        ["_source_row_id", "_raw"],
    )
