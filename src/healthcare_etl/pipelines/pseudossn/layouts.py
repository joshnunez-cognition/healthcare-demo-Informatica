"""Fixed-width flat-file layouts and source->target field mapping for the
Pseudossn pipeline, reconstructed from the legacy Informatica metadata.

Sensitive data note: the ``SSN`` and ``PSEUDOSSN`` fields carry Social Security
Numbers. This module only declares offsets/lengths and never logs values.
"""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum


@dataclass(frozen=True)
class FixedField:
    """A fixed-width field: zero-based ``offset`` and byte ``length``."""

    name: str
    offset: int
    length: int

    @property
    def end(self) -> int:
        return self.offset + self.length


# Physical layout of the main PseudoSSN flat file (PSEUDOSSN_FILE, 66 fields,
# 350 bytes of named data + FILLER_6). Offsets/lengths are taken verbatim from
# the Informatica SOURCE definition.
_RAW_FIELDS: list[tuple[str, int, int]] = [
    ("SSN", 0, 9),
    ("CAN_CD", 9, 8),
    ("PSEUDO_SSN", 17, 9),
    ("EIN", 26, 8),
    ("EMP_REC_NO", 34, 2),
    ("LEGACY_APPT_NO", 36, 2),
    ("FIRST_NAME", 38, 11),
    ("MIDDLE_INIT", 49, 1),
    ("LAST_NAME", 50, 16),
    ("SEX", 66, 1),
    ("VET_PREF", 67, 1),
    ("TENURE_CD", 68, 1),
    ("POSITION_CD", 69, 1),
    ("CITIZENSHIP_STATUS", 70, 1),
    ("APPT_TYPE_CD", 71, 2),
    ("HIRE_DATE", 73, 8),
    ("HANDICAP_CODE", 81, 2),
    ("UNIF_ALLOW_CODE", 83, 3),
    ("UNIF_ALLOW_DATE", 86, 8),
    ("UNIF_ALLOW_AMT", 94, 6),
    ("RSSSDP", 100, 4),
    ("CEILING_CODE", 104, 1),
    ("FUNCTION_CODE", 105, 1),
    ("EMPLOYEE_STATUS", 106, 1),
    ("MANAGER_STATUS", 107, 1),
    ("POSITION_SENS_CODE", 108, 1),
    ("CAREER_START_DATE", 109, 8),
    ("CAREER_CONV_DATE", 117, 8),
    ("PROBATION_DATE", 125, 8),
    ("ABNORMAL_RATE_CODE", 133, 1),
    ("APPT_LIMIT_HRS", 134, 7),
    ("APPT_LIMIT_PAY", 141, 8),
    ("LAST_PAY_CHANGE", 149, 8),
    ("CHARITY_AREA_CODE", 157, 3),
    ("CHARITY_EFF_DATE", 160, 8),
    ("CHARITY_DED_AMT", 168, 6),
    ("LAST_NOA", 174, 4),
    ("FILLER_1", 178, 4),
    ("QUARTERS_DEDUCTION", 182, 8),
    ("SUBSIST_DEDUCTION", 190, 8),
    ("PAY_BASIS", 198, 2),
    ("WORK_SCHEDULE", 200, 1),
    ("OCCUPATION_CODE", 201, 4),
    ("FILLER_2", 205, 3),
    ("GEO_LOCATION", 208, 9),
    ("JOB_INDICATOR", 217, 1),
    ("REG_TEMP", 218, 1),
    ("SEPARATION_DATE", 219, 8),
    ("FILLER_3", 227, 1),
    ("PCA_CONTR_EFF_START_DATE", 228, 8),
    ("PCA_CONTR_EFF_END_DATE", 236, 8),
    ("MAX_ANNUAL_PAY", 244, 8),
    ("PCA_BIWEEKLY_AMOUNT", 252, 8),
    ("FILLER_4", 260, 33),
    ("PAY_PLAN_CD", 293, 2),
    ("APP_LIMIT_DATE", 295, 8),
    ("SPO_CD", 303, 4),
    ("TERM_ID", 307, 2),
    ("EFFECTIVE_DATE", 309, 8),
    ("EFFECTIVE_SEQ", 317, 3),
    ("FILLER_5", 320, 9),
    ("PAY_TABL_NO", 329, 4),
    ("BUSINESS_UNIT", 333, 5),
    ("DEPTID", 338, 10),
    ("PCA_CONTR_YEAR", 348, 2),
    ("FILLER_6", 350, 150),
]

# The SDA / backup file (PSEUDOSSN_FILE_TK_NUM) is identical plus a trailing
# timekeeper number.
_TK_NUM_FIELD = ("TK_NUM", 500, 5)

MAIN_FIELDS: list[FixedField] = [FixedField(*f) for f in _RAW_FIELDS]
SDA_FIELDS: list[FixedField] = [FixedField(*f) for f in (*_RAW_FIELDS, _TK_NUM_FIELD)]

MAIN_RECORD_LENGTH = 500
SDA_RECORD_LENGTH = 505


class FileKind(str, Enum):
    MAIN = "main"
    SDA = "sda"


def fields_for(kind: FileKind) -> list[FixedField]:
    return SDA_FIELDS if kind == FileKind.SDA else MAIN_FIELDS


class Conv(str, Enum):
    """Normalization strategy for a source field -> target column."""

    STRING = "string"  # trimmed passthrough
    DATE_MMDDYYYY = "mmddyyyy"  # source MMDDYYYY -> DateType
    DATE_YYYYMMDD = "yyyymmdd"  # source YYYYMMDD -> DateType
    DECIMAL = "decimal"  # signed implied-decimal amount
    INTEGER = "integer"  # numeric -> integer (0 when not numeric)


@dataclass(frozen=True)
class ColumnMap:
    """Maps a source flat-file field to a target column with a conversion.

    For :data:`Conv.DECIMAL`, ``int_len``/``dec_len``/``sign_pos`` describe the
    implied-decimal layout: ``int_len`` leading integer digits, ``dec_len``
    fractional digits, and a 1-based ``sign_pos`` holding ``+``/``-``.
    """

    source: str
    target: str
    conv: Conv
    int_len: int = 0
    dec_len: int = 0
    sign_pos: int = 0


# Ordered source->target column mapping shared by PSEUDOSSN_TBL and
# PSEUDOSSN_FROM_SDA_TBL. Derived from exp_Determine_Record_Type + exp_Conversions.
COLUMN_MAP: list[ColumnMap] = [
    ColumnMap("SSN", "SSN", Conv.STRING),
    ColumnMap("CAN_CD", "CAN_CD", Conv.STRING),
    ColumnMap("PSEUDO_SSN", "PSEUDOSSN", Conv.STRING),
    ColumnMap("EIN", "EMPLID", Conv.STRING),
    ColumnMap("EMP_REC_NO", "EMPL_RCD", Conv.STRING),
    ColumnMap("LEGACY_APPT_NO", "APPT_NUM", Conv.STRING),
    ColumnMap("FIRST_NAME", "EMP_FIRST_NAME", Conv.STRING),
    ColumnMap("MIDDLE_INIT", "EMP_MID_INIT", Conv.STRING),
    ColumnMap("LAST_NAME", "EMP_LAST_NAME", Conv.STRING),
    ColumnMap("SEX", "SEX", Conv.STRING),
    ColumnMap("VET_PREF", "VETERANS_PREFERENCE_CD", Conv.STRING),
    ColumnMap("TENURE_CD", "TENURE_CD", Conv.STRING),
    ColumnMap("POSITION_CD", "POSITION_NUM", Conv.STRING),
    ColumnMap("CITIZENSHIP_STATUS", "US_CITIZENSHIP_CD", Conv.STRING),
    ColumnMap("APPT_TYPE_CD", "APPT_TYPE_CD", Conv.STRING),
    ColumnMap("HIRE_DATE", "HIRE_DATE", Conv.DATE_MMDDYYYY),
    ColumnMap("HANDICAP_CODE", "HANDICAP_CD", Conv.STRING),
    ColumnMap("UNIF_ALLOW_CODE", "UNF_ALLOW_CD", Conv.STRING),
    ColumnMap("UNIF_ALLOW_DATE", "UNIF_ALLOW_DATE", Conv.DATE_YYYYMMDD),
    ColumnMap("UNIF_ALLOW_AMT", "UNIF_ALLOW_AMT", Conv.DECIMAL, 3, 2, 6),
    ColumnMap("RSSSDP", "RSSSDP", Conv.STRING),
    ColumnMap("CEILING_CODE", "CEIL_REPORTING_CD", Conv.STRING),
    ColumnMap("FUNCTION_CODE", "FUNCTNL_CLASSFCTN_CD", Conv.STRING),
    ColumnMap("EMPLOYEE_STATUS", "EMP_STATUS", Conv.STRING),
    ColumnMap("MANAGER_STATUS", "MANAGER_STATUS", Conv.STRING),
    ColumnMap("POSITION_SENS_CODE", "POSITION_SENSITIVITY_CD", Conv.STRING),
    ColumnMap("CAREER_START_DATE", "CAREER_START_DATE", Conv.DATE_MMDDYYYY),
    ColumnMap("CAREER_CONV_DATE", "CAREER_CONV_DATE", Conv.DATE_MMDDYYYY),
    ColumnMap("PROBATION_DATE", "PROBATION_DATE", Conv.DATE_MMDDYYYY),
    ColumnMap("ABNORMAL_RATE_CODE", "ABNORMAL_RATE_CD", Conv.STRING),
    ColumnMap("APPT_LIMIT_HRS", "APPT_LIMIT_HRS", Conv.DECIMAL, 4, 2, 7),
    ColumnMap("APPT_LIMIT_PAY", "APPT_LIMIT_PAY", Conv.DECIMAL, 5, 2, 8),
    ColumnMap("LAST_PAY_CHANGE", "LAST_PAY_CHANGE", Conv.DATE_MMDDYYYY),
    ColumnMap("CHARITY_AREA_CODE", "CHARITY_AREA_CD", Conv.STRING),
    ColumnMap("CHARITY_EFF_DATE", "CHARITY_EFF_DATE", Conv.DATE_YYYYMMDD),
    ColumnMap("CHARITY_DED_AMT", "CHARITY_DED_AMT", Conv.DECIMAL, 3, 2, 6),
    ColumnMap("LAST_NOA", "LAST_NOA_CD", Conv.STRING),
    ColumnMap("QUARTERS_DEDUCTION", "QUARTERS_DED_AMT", Conv.DECIMAL, 5, 2, 8),
    ColumnMap("SUBSIST_DEDUCTION", "SUBSIST_DED_AMT", Conv.DECIMAL, 5, 2, 8),
    ColumnMap("PAY_BASIS", "PAY_BASIS_CD", Conv.STRING),
    ColumnMap("WORK_SCHEDULE", "WORK_SCHEDULE_CD", Conv.STRING),
    ColumnMap("OCCUPATION_CODE", "OCCUPATION_CD", Conv.STRING),
    ColumnMap("GEO_LOCATION", "DUTY_STATION", Conv.STRING),
    ColumnMap("JOB_INDICATOR", "JOB_IND", Conv.STRING),
    ColumnMap("REG_TEMP", "REG_TEMP_CD", Conv.STRING),
    ColumnMap("SEPARATION_DATE", "SEPERATION_DATE", Conv.DATE_YYYYMMDD),
    ColumnMap(
        "PCA_CONTR_EFF_START_DATE", "PCA_CONTR_EFF_START_DATE", Conv.DATE_YYYYMMDD
    ),
    ColumnMap("PCA_CONTR_EFF_END_DATE", "PCA_CONTR_EFF_END_DATE", Conv.DATE_YYYYMMDD),
    ColumnMap("MAX_ANNUAL_PAY", "MAX_ANNUAL_PAY", Conv.DECIMAL, 5, 2, 8),
    ColumnMap("PCA_BIWEEKLY_AMOUNT", "PCA_BIWEEKLY_AMT", Conv.DECIMAL, 5, 2, 8),
    ColumnMap("PAY_PLAN_CD", "PAY_PLAN_CD", Conv.STRING),
    ColumnMap("APP_LIMIT_DATE", "APPT_NTE_DTE", Conv.DATE_YYYYMMDD),
    ColumnMap("SPO_CD", "SPECIAL_PROGRAM_CD", Conv.STRING),
    ColumnMap("TERM_ID", "TERM_ID", Conv.STRING),
    ColumnMap("EFFECTIVE_DATE", "EFFECTIVE_DATE", Conv.DATE_YYYYMMDD),
    ColumnMap("EFFECTIVE_SEQ", "EFFECTIVE_SEQ", Conv.INTEGER),
    ColumnMap("PAY_TABL_NO", "PAY_TABL_NO", Conv.STRING),
    ColumnMap("BUSINESS_UNIT", "BUSINESS_UNIT", Conv.STRING),
    ColumnMap("DEPTID", "DEPTID", Conv.STRING),
    ColumnMap("PCA_CONTR_YEAR", "PCA_CONTR_LEN_YEAR", Conv.INTEGER),
]

# Target column order for PSEUDOSSN_TBL / PSEUDOSSN_FROM_SDA_TBL. TK_NUM, PP_NUM
# and PP_END_YEAR are populated outside COLUMN_MAP (SDA / pay-period context).
TARGET_COLUMNS: list[str] = [cm.target for cm in COLUMN_MAP] + [
    "TK_NUM",
    "PP_NUM",
    "PP_END_YEAR",
]

ERROR_COLUMNS: list[str] = [
    "PROCESS_NAME",
    "ERROR_MESSAGE",
    "SOURCE_KEY",
    "ERROR_DATE",
    "PP_END_YEAR",
    "PP_NUM",
    "CYCLE_ID",
    "ERROR_CODE",
]

COUNTER_COLUMNS: list[str] = [
    "RUN_DATE",
    "PROCESS_NAME",
    "COUNTER_DESCRIPTION",
    "COUNTER_VALUE",
    "PP_END_YEAR",
    "PP_NUM",
    "CYCLE_ID",
]

PRIMARY_KEY = "PSEUDOSSN"
