from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from functools import reduce
from operator import and_

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

from .aggregations import aggregate_from_rules
from .contracts import FIXED_WIDTH_LAYOUTS
from .rules import (
    TYPE3_AGGREGATIONS,
    TYPE3_FDR_AGGREGATIONS,
    TYPE3_FDR_GROUP_BY,
    TYPE3_GROUP_BY,
)

STATE_TAX_CODES = {
    "AL": 1,
    "AK": 2,
    "AZ": 4,
    "AR": 5,
    "CA": 6,
    "CO": 8,
    "CT": 9,
    "DE": 10,
    "DC": 11,
    "FL": 12,
    "GA": 13,
    "HI": 15,
    "ID": 16,
    "IL": 17,
    "IN": 18,
    "IA": 19,
    "KS": 20,
    "KY": 21,
    "LA": 22,
    "ME": 23,
    "MD": 24,
    "MA": 25,
    "MI": 26,
    "MN": 27,
    "MS": 28,
    "MO": 29,
    "MT": 30,
    "NE": 31,
    "NV": 32,
    "NH": 33,
    "NJ": 34,
    "NM": 35,
    "NY": 36,
    "NC": 37,
    "ND": 38,
    "OH": 39,
    "OK": 40,
    "OR": 41,
    "PA": 42,
    "RI": 44,
    "SC": 45,
    "SD": 46,
    "TN": 47,
    "TX": 48,
    "UT": 49,
    "VT": 50,
    "VA": 51,
    "WA": 53,
    "WV": 54,
    "WI": 55,
    "WY": 56,
    "PR": 72,
}

DETAIL_PAY_CODES = ("UO", "WD", "WE", "WF", "WG", "P3", "PS", "XA", "XB", "JF", "JG", "JH")
VALID_REASON_CODES = (" ", "I", "G")
VALID_ADJUSTMENT_CODES = (" ", "A", "C", "D", "E", "N")
EXCLUDED_ADJUSTMENT_CODES = ("T", "Y", "1", "2", "3", "4")
ALLOTMENT_SUFFIXES = (1, 2, 4, 5, 6, 7, 8, 9)


@dataclass(frozen=True)
class RoutedStage:
    header: DataFrame
    detail: DataFrame
    rejected: DataFrame
    state: DataFrame | None = None


@dataclass(frozen=True)
class Type12Stage:
    records: DataFrame
    errors: DataFrame


def parse_fixed_width(
    records: DataFrame,
    layout_name: str,
    raw_column: str = "raw_record",
) -> DataFrame:
    layout = FIXED_WIDTH_LAYOUTS[layout_name]
    parsed = records.filter(F.length(F.col(raw_column)) >= layout.record_length)
    return parsed.select(
        "*",
        *[
            F.substring(F.col(raw_column), field.offset + 1, field.length).alias(field.name)
            for field in layout.fields
        ],
    )


def current_pay_period(pay_period: DataFrame) -> DataFrame:
    return (
        pay_period.filter(F.col("CURR_PP_FLAG") == "Y")
        .withColumn("PAY_PERIOD", F.concat(F.col("PP_END_YEAR").cast("string"), F.lpad(F.col("PP_NUM"), 2, "0")))
        .select("PP_END_YEAR", "PP_NUM", "PAY_PERIOD", *[name for name in pay_period.columns if name not in {"PP_END_YEAR", "PP_NUM"}])
    )


def filter_current_pay_period(records: DataFrame, pp_end_year: int, pp_num: int) -> DataFrame:
    return records.filter(
        (F.col("PP_END_YEAR") == F.lit(pp_end_year)) & (F.col("PP_NUM") == F.lit(pp_num))
    )


def stage_ytd_records(
    records: DataFrame,
    pp_end_year: int,
    pp_num: int,
    order_column: str = "_source_row_number",
) -> RoutedStage:
    staged = records.withColumn("PP_END_YEAR", F.lit(pp_end_year)).withColumn("PP_NUM", F.lit(pp_num))
    header = staged.filter(F.col("DFAS_YTD_RECORD_TYPE1") == "0").withColumn(
        "DFAS_YTD_PPEND_DATE_PARSED", F.to_date(F.col("DFAS_YTD_PPEND_DATE"), "yyyyMMdd")
    ).withColumn("DFAS_YTD_DATE_OF_FILE_PARSED", F.to_date(F.col("DFAS_YTD_DATE_OF_FILE"), "yyyyMMdd"))
    detail = staged.filter(F.col("DFAS_YTD_RECORD_TYPE1") == "1")
    state = _with_sequence(
        staged.filter(F.col("DFAS_YTD_RECORD_TYPE1") == "2"),
        ("PP_END_YEAR", "PP_NUM", "DYD_SSN_2"),
        (order_column,),
        "GEN_SEQ_ID",
    )
    rejected = staged.filter(~F.col("DFAS_YTD_RECORD_TYPE1").isin("0", "1", "2"))
    return RoutedStage(header=header, detail=detail, state=state, rejected=rejected)


def stage_mer_records(records: DataFrame, pp_end_year: int, pp_num: int) -> RoutedStage:
    staged = records.withColumn("PP_END_YEAR", F.lit(pp_end_year)).withColumn("PP_NUM", F.lit(pp_num))
    header = staged.filter(F.col("MER_RECTYP1") == "1").withColumn(
        "MER_REPORT_DT_PARSED", F.to_date(F.col("MER_REPORT_DT"), "yyMMdd")
    )
    detail = staged.filter(F.col("MER_RECTYP1") == "3")
    rejected = staged.filter(~F.col("MER_RECTYP1").isin("1", "3"))
    return RoutedStage(header=header, detail=detail, rejected=rejected)


def stage_pmr_records(
    records: DataFrame,
    pp_end_year: int,
    pp_num: int,
    order_column: str = "_source_row_number",
) -> Mapping[str, DataFrame]:
    pay_date = F.to_date(F.col("PYF_REC_PPE_DATE"), "yyyyMMdd")
    record_number = F.trim(F.col("PYF_REC_NO_BLANK"))
    record_type = (
        F.when((record_number == "") & pay_date.isNotNull(), F.lit("H"))
        .when(record_number.isin("1", "2", "3"), record_number)
        .otherwise(F.lit("R"))
    )
    staged = (
        records.withColumn("PP_END_YEAR", F.lit(pp_end_year))
        .withColumn("PP_NUM", F.lit(pp_num))
        .withColumn("RECORD_TYPE_FLAG", record_type)
    )
    type3 = _with_sequence(
        staged.filter(F.col("RECORD_TYPE_FLAG") == "3"),
        (),
        (order_column,),
        "PYF_GEN_SEQ_ID",
    )
    return {
        "CPM_PMH_STG_TBL": staged.filter(F.col("RECORD_TYPE_FLAG") == "H").withColumn(
            "PYF_REC_PPE_DATE_PARSED", pay_date
        ),
        "CPM_PM1_STG_TBL": staged.filter(F.col("RECORD_TYPE_FLAG") == "1"),
        "CPM_PM2_STG_TBL": staged.filter(F.col("RECORD_TYPE_FLAG") == "2"),
        "CPM_PM3_STG_TBL": type3,
        "REJECTED": staged.filter(F.col("RECORD_TYPE_FLAG") == "R"),
    }


def stage_pad_records(records: DataFrame, pp_end_year: int, pp_num: int) -> RoutedStage:
    record_type = (
        F.when(
            (F.col("PAD_RECORD_TYPE") == "H") & (F.col("PAD_FILE_ID") == "P6331X01"),
            F.lit("H"),
        )
        .when(F.col("PAD_RECORD_TYPE") == "T", F.lit("T"))
        .when(F.trim(F.col("PAD_RECORD_TYPE")) == "", F.lit("N"))
        .otherwise(F.lit("D"))
    )
    staged = (
        records.withColumn("PP_END_YEAR", F.lit(pp_end_year))
        .withColumn("PP_NUM", F.lit(pp_num))
        .withColumn("RECORD_TYPE", record_type)
    )
    header = (
        staged.filter(F.col("RECORD_TYPE") == "H")
        .withColumn("PAD_PP_END_DTE_PARSED", F.to_date(F.col("PAD_PP_END_DTE"), "yyMMdd"))
        .withColumn("PAD_DISBURSING_DTE_PARSED", F.to_date(F.col("PAD_DISBURSING_DTE"), "yyMMdd"))
        .withColumn("PAD_QTR_END_DTE_PARSED", F.to_date(F.col("PAD_QTR_END_DTE"), "yyMMdd"))
    )
    return RoutedStage(
        header=header,
        detail=staged.filter(F.col("RECORD_TYPE") == "D"),
        rejected=staged.filter(~F.col("RECORD_TYPE").isin("H", "D")),
    )


def pivot_ytd_states(states: DataFrame) -> DataFrame:
    ordering = Window.partitionBy("PP_END_YEAR", "PP_NUM", "DYD_SSN_2").orderBy("GEN_SEQ_ID")
    ranked = states.withColumn("_state_counter", F.row_number().over(ordering)).withColumn(
        "_state_code", _state_code(F.col("DYD_STATE_TAX_CODE"))
    )
    aggregations: list[Column] = []
    for index in range(1, 5):
        match = F.col("_state_counter") == index
        aggregations.extend(
            [
                F.first(F.when(match, F.col("DYD_STATE_TAX_CODE")), ignorenulls=True).alias(
                    f"YTD_STATE_{index}"
                ),
                F.first(F.when(match, F.col("_state_code")), ignorenulls=True).alias(
                    f"YTD_ST_TX_{index}_CDE"
                ),
                F.first(F.when(match, F.col("DYD_STATE_TAX_DEDUC")), ignorenulls=True).alias(
                    f"YTD_ST_TX_{index}_DED"
                ),
                F.first(F.when(match, F.col("DYD_PAY_SUB_STATE_TAX")), ignorenulls=True).alias(
                    f"YTD_ST_TX_{index}_GRS"
                ),
            ]
        )
    result = ranked.groupBy("PP_END_YEAR", "PP_NUM", "DYD_SSN_2").agg(*aggregations)
    for index in range(1, 5):
        result = (
            result.withColumn(f"YTD_STATE_{index}", F.coalesce(F.col(f"YTD_STATE_{index}"), F.lit(" ")))
            .withColumn(f"YTD_ST_TX_{index}_CDE", F.coalesce(F.col(f"YTD_ST_TX_{index}_CDE"), F.lit(0)))
            .withColumn(f"YTD_ST_TX_{index}_DED", F.coalesce(F.col(f"YTD_ST_TX_{index}_DED"), F.lit(0)))
            .withColumn(f"YTD_ST_TX_{index}_GRS", F.coalesce(F.col(f"YTD_ST_TX_{index}_GRS"), F.lit(0)))
        )
    return result.withColumnRenamed("DYD_SSN_2", "DFAS_PSEUDO_SSN")


def stage_allotments(
    pm3: DataFrame,
    pseudossn: DataFrame,
    pp_end_year: int,
    pp_num: int,
) -> Type12Stage:
    source = filter_current_pay_period(pm3, pp_end_year, pp_num).filter(
        (_nullable_in("PYF_RSN_IDC", VALID_REASON_CODES))
        & (_nullable_in("PYF_ADJ_RSN_IDC", VALID_ADJUSTMENT_CODES))
        & (F.col("PYF_PAY_DET_CD") == "WL")
    )
    joined = _join_with_columns(
        source,
        pseudossn,
        (("PYF_EYE_ID_PDT3", "PSEUDOSSN"),),
        "left",
        "PSEUDO_",
    ).withColumn(
        "DFAS_PSEUDO_SSN",
        F.coalesce(F.col("SSN"), F.col("PYF_EYE_ID_PDT3")),
    )
    ordering = Window.partitionBy("PP_END_YEAR", "PP_NUM", "PYF_EYE_ID_PDT3").orderBy("PYF_GEN_SEQ_ID")
    ranked = joined.withColumn("_allotment_counter", F.row_number().over(ordering)).withColumn(
        "_identification",
        F.concat(
            F.coalesce(F.col("PFY_ID_BREAK_SSN"), F.lit("")),
            F.coalesce(F.col("PFY_ID_BREAK_CODE"), F.lit("")),
            F.substring(F.coalesce(F.col("PFY_FILLER"), F.lit("")), 1, 4),
        ),
    )
    grouped = ranked.groupBy("PP_END_YEAR", "PP_NUM", "DFAS_PSEUDO_SSN")
    aggregations: list[Column] = []
    for counter, suffix in enumerate(ALLOTMENT_SUFFIXES, start=1):
        match = F.col("_allotment_counter") == counter
        account_name = "ALT_2_INST_ACCT_NO" if suffix == 2 else f"ALT_{suffix}_INST_AC_NO"
        aggregations.extend(
            [
                F.first(F.when(match, F.col("PYF_DDU_PYE")), ignorenulls=True).alias(account_name),
                F.first(F.when(match, F.col("PYF_ACTUAL_AMT")), ignorenulls=True).alias(
                    f"CPP_ALT_{suffix}_DED"
                ),
                F.first(F.when(match, F.col("_identification")), ignorenulls=True).alias(
                    f"ALT_{suffix}_EE_ACCT_NO"
                ),
                F.first(F.when(match, F.col("PYF_ITW_MS")), ignorenulls=True).alias(
                    f"ALT_{suffix}_ACCT_TYPE"
                ),
            ]
        )
    staged = grouped.agg(*aggregations, F.max("_allotment_counter").alias("ALLOTMENT_COUNTER"))
    staged = staged.withColumn(
        "CPP_ALT_4_DED",
        F.coalesce(F.col("CPP_ALT_4_DED"), F.lit(0))
        + F.when(F.col("ALLOTMENT_COUNTER") == 8, F.coalesce(F.col("CPP_ALT_9_DED"), F.lit(0))).otherwise(
            F.lit(0)
        ),
    )
    staged = staged.withColumn(
        "ALT_4_INST_AC_NO",
        F.when(F.col("ALLOTMENT_COUNTER") == 8, F.col("ALT_9_INST_AC_NO")).otherwise(
            F.col("ALT_4_INST_AC_NO")
        ),
    ).withColumn(
        "ALT_4_EE_ACCT_NO",
        F.when(F.col("ALLOTMENT_COUNTER") == 8, F.col("ALT_9_EE_ACCT_NO")).otherwise(
            F.col("ALT_4_EE_ACCT_NO")
        ),
    ).withColumn(
        "ALT_4_ACCT_TYPE",
        F.when(F.col("ALLOTMENT_COUNTER") == 8, F.col("ALT_9_ACCT_TYPE")).otherwise(
            F.col("ALT_4_ACCT_TYPE")
        ),
    )
    for suffix in (1, 2, 4, 5, 6, 7, 8):
        account_name = "ALT_2_INST_ACCT_NO" if suffix == 2 else f"ALT_{suffix}_INST_AC_NO"
        staged = staged.withColumn(
            f"ALT_{suffix}_ROUTE_ID",
            F.when(F.col(account_name).rlike(r"^[0-9]{8,9}$"), F.substring(account_name, 1, 8).cast("long")).otherwise(
                F.lit(0)
            ),
        ).withColumn(
            f"ALT_{suffix}_ROUTE_DIGIT",
            F.when(F.col(account_name).rlike(r"^[0-9]{9}$"), F.substring(account_name, 9, 1).cast("int")).otherwise(
                F.lit(0)
            ),
        )
    errors = staged.filter(F.col("ALLOTMENT_COUNTER") > 7).select(
        F.lit("m_CPM_Load_CPM_NEWPAY_STG_ALT_TBL").alias("PROCESS_NAME"),
        F.concat(
            F.lit("Out of Allotments for "),
            F.col("DFAS_PSEUDO_SSN"),
            F.lit(". Amounts added to Allotment 4."),
        ).alias("ERROR_MESSAGE"),
        F.col("DFAS_PSEUDO_SSN").alias("SOURCE_KEY"),
        "PP_END_YEAR",
        "PP_NUM",
    )
    return Type12Stage(records=staged.drop(*[name for name in staged.columns if "_9_" in name]), errors=errors)


def stage_detail_records(pm3: DataFrame, pp_end_year: int, pp_num: int) -> DataFrame:
    source = filter_current_pay_period(pm3, pp_end_year, pp_num).filter(
        _nullable_in("PYF_RSN_IDC", VALID_REASON_CODES)
        & (~F.col("PYF_ADJ_RSN_IDC").isin(*EXCLUDED_ADJUSTMENT_CODES) | F.col("PYF_ADJ_RSN_IDC").isNull())
        & F.col("PYF_PAY_DET_CD").isin(*DETAIL_PAY_CODES)
    )
    ordering = Window.partitionBy("PP_END_YEAR", "PP_NUM", "PYF_EYE_ID_PDT3").orderBy("PYF_GEN_SEQ_ID")
    ranked = source.withColumn("_rank", F.row_number().over(ordering))
    return ranked.groupBy("PP_END_YEAR", "PP_NUM", "PYF_EYE_ID_PDT3").agg(
        _last_when("PYF_PAY_DET_CD", "UO", F.lit("R")).alias("CPP_REF_DED_CDE"),
        _last_when("PYF_PAY_DET_CD", "WD", F.col("PYF_ITW_ADD")).alias("FED_OPT_TAX_DED"),
        _last_when("PYF_PAY_DET_CD", "WE", F.col("PYF_ITW_MS")).alias("ST_TAX_MAR_STAT"),
        _last_when("PYF_PAY_DET_CD", "WE", F.col("PYF_ITW_XMP")).alias("ST_TAX_EXEMP"),
        _last_when("PYF_PAY_DET_CD", "WE", F.col("PYF_ITW_ADD")).alias("ST_TAX_OPT_DED"),
        _last_when("PYF_PAY_DET_CD", "WE", F.substring("PYF_DDU_PYE", 1, 2)).alias("ST_TAX_CDE"),
        _last_when("PYF_PAY_DET_CD", "WF", F.substring("PYF_DDU_PYE", 1, 2)).alias("CITY_ST_CDE"),
        _last_when("PYF_PAY_DET_CD", "WF", F.substring("PYF_DDU_PYE", 6, 4)).alias("CITY_ID_CDE"),
        _last_when("PYF_PAY_DET_CD", "WF", F.col("PYF_ITW_MS")).alias("CITY_MAR_STAT"),
        _last_when("PYF_PAY_DET_CD", "WF", F.col("PYF_ITW_XMP")).alias("CITY_EXEMP"),
        F.max(F.when(F.col("PYF_PAY_DET_CD").isin("P3", "PS"), F.col("PYF_PAY_RAT"))).alias(
            "COMP_TIME_HRLY_RATE"
        ),
    ).withColumnRenamed("PYF_EYE_ID_PDT3", "DFAS_PSEUDO_SSN")


def stage_type12_records(
    pm1: DataFrame,
    pm2: DataFrame,
    ytd_detail: DataFrame,
    mer_detail: DataFrame,
    pad_detail: DataFrame,
    ytd_state: DataFrame,
    pseudossn: DataFrame,
    pp_end_year: int,
    pp_num: int,
) -> Type12Stage:
    one = filter_current_pay_period(pm1, pp_end_year, pp_num)
    two = filter_current_pay_period(pm2, pp_end_year, pp_num)
    records = _join_with_columns(
        one,
        two,
        (("PP_END_YEAR", "PP_END_YEAR"), ("PP_NUM", "PP_NUM"), ("PYF_EYE_ID_1", "PYF_EYE_ID_2")),
        "inner",
        "TYPE2_",
    )
    records = _join_with_columns(records, pseudossn, (("PYF_EYE_ID_1", "PSEUDOSSN"),), "left", "PSEUDO_")
    records = _join_with_columns(
        records,
        filter_current_pay_period(ytd_detail, pp_end_year, pp_num),
        (("PP_END_YEAR", "PP_END_YEAR"), ("PP_NUM", "PP_NUM"), ("PYF_EYE_ID_1", "DYD_SSN_1")),
        "left",
        "YTD_",
    )
    records = _join_with_columns(
        records,
        filter_current_pay_period(mer_detail, pp_end_year, pp_num),
        (("PP_END_YEAR", "PP_END_YEAR"), ("PP_NUM", "PP_NUM"), ("PYF_EYE_ID_1", "MER_SSN")),
        "left",
        "MER_",
    )
    records = _join_with_columns(
        records,
        filter_current_pay_period(pad_detail, pp_end_year, pp_num),
        (("PP_END_YEAR", "PP_END_YEAR"), ("PP_NUM", "PP_NUM"), ("PYF_EYE_ID_1", "PAD_SOC_SEC_NO")),
        "left",
        "PAD_",
    )
    records = _join_with_columns(
        records,
        filter_current_pay_period(ytd_state, pp_end_year, pp_num),
        (("PP_END_YEAR", "PP_END_YEAR"), ("PP_NUM", "PP_NUM"), ("PYF_EYE_ID_1", "DFAS_PSEUDO_SSN")),
        "left",
        "STATE_",
    ).withColumn("DFAS_PSEUDO_SSN", F.col("PYF_EYE_ID_1"))
    records = records.withColumn(
        "SOC_SEC_NO",
        F.when(
            F.col("SSN").isNotNull(),
            F.concat(
                F.col("SSN"),
                F.when(F.col("EMPL_RCD").rlike(r"^[0-9]+$"), F.lpad(F.col("EMPL_RCD"), 2, "0")).otherwise(
                    F.lit("00")
                ),
            ).cast("decimal(20,0)"),
        ).otherwise(F.concat(F.col("PYF_EYE_ID_1"), F.lit("99")).cast("decimal(20,0)")),
    )
    name_parts = F.split(F.trim(F.col("PYF_EYE_NME")), r"\s+")
    records = (
        records.withColumn("FIR_NAME_1", F.substring(F.element_at(name_parts, 1), 1, 1))
        .withColumn("CODE_CONSL", F.substring(F.element_at(name_parts, 1), 2, 1))
        .withColumn("FIR_NAME_3_11", F.substring(F.element_at(name_parts, 1), 3, 9))
        .withColumn(
            "MID_INIT",
            F.when(F.size(name_parts) > 2, F.substring(F.element_at(name_parts, 2), 1, 1)).otherwise(
                F.lit(" ")
            ),
        )
        .withColumn("SURNAME_3", F.substring(F.element_at(name_parts, -1), 1, 3))
        .withColumn("SURNAME_OTHER", F.substring(F.element_at(name_parts, -1), 4, 24))
        .withColumn("EFT_ROUTE_ID", F.substring(F.col("PYF_FIN_ORG_RTN"), 1, 8).cast("long"))
        .withColumn("EFT_CK_DIGIT", F.substring(F.col("PYF_FIN_ORG_RTN"), 9, 1).cast("int"))
        .withColumn(
            "DOB",
            F.date_format(F.to_date(F.col("PYF_DOB_DATE"), "yyyyMMdd"), "MMddyyyy"),
        )
    )
    error_arrays = F.array(
        F.when(
            F.col("PAD_SOC_SEC_NO").isNull(),
            F.concat(F.lit("PAD Record not found for SSN: "), F.col("PYF_EYE_ID_1")),
        ),
        F.when(
            F.col("MER_SSN").isNull(),
            F.concat(F.lit("MER Record not found for SSN: "), F.col("PYF_EYE_ID_1")),
        ),
        F.when(
            F.col("PSEUDOSSN").isNull(),
            F.concat(F.lit("PSEUDO Record not found for SSN: "), F.col("PYF_EYE_ID_1")),
        ),
    )
    errors = (
        records.select(
            "PP_END_YEAR",
            "PP_NUM",
            F.col("PYF_EYE_ID_1").alias("SOURCE_KEY"),
            F.explode(error_arrays).alias("ERROR_MESSAGE"),
        )
        .filter(F.col("ERROR_MESSAGE").isNotNull())
        .withColumn("PROCESS_NAME", F.lit("m_CPM_Load_CPM_NEWPAY_STG_TYPE_1_2_TBL"))
    )
    return Type12Stage(records=records, errors=errors)


def stage_type3_fdr_records(
    pm3: DataFrame,
    type12: DataFrame,
    allotments: DataFrame,
    pp_end_year: int,
    pp_num: int,
) -> DataFrame:
    source = filter_current_pay_period(pm3, pp_end_year, pp_num).filter(
        _nullable_in("PYF_RSN_IDC", VALID_REASON_CODES)
        & (~F.col("PYF_ADJ_RSN_IDC").isin(*EXCLUDED_ADJUSTMENT_CODES) | F.col("PYF_ADJ_RSN_IDC").isNull())
    )
    pool = (
        F.when(F.col("PYF_PAY_TAC_TYP").isNull() | (F.substring("PYF_PAY_TAC_TYP", 1, 1) == " "), "REG")
        .when(F.substring("PYF_PAY_TAC_TYP", 1, 1).isin("Y", "Z"), "CASH")
        .when(F.substring("PYF_PAY_TAC_TYP", 1, 1).isin("C", "D"), "SUPPL")
        .otherwise("OTHER")
    )
    source = source.withColumn("MP_POOL_DES", pool).withColumn(
        "ADJ_NO", F.when(F.col("PYF_ADJ_RSN_IDC") == "N", F.col("PP_NUM")).otherwise(F.lit(0))
    ).withColumn("PYF_PAY_TAC_TYP_LINE", F.coalesce(F.col("PYF_PAY_TAC_TYP"), F.lit(" ")))
    source = source.withColumn("PYF_PAY_DET_CD_ORIG", F.col("PYF_PAY_DET_CD")).withColumn(
        "LINE_TYPE", F.col("MP_POOL_DES")
    )
    if "PFY_ID_BREAK_SSN" in source.columns:
        source = source.withColumn(
            "PYF_PAY_DET_CD",
            F.when(
                (F.col("PYF_PAY_DET_CD") == "QA")
                & (F.substring(F.col("PFY_ID_BREAK_SSN"), 4, 1) == "B"),
                F.substring(F.col("PFY_ID_BREAK_SSN"), 1, 2),
            ).otherwise(F.col("PYF_PAY_DET_CD")),
        )
    source = _join_with_columns(
        source,
        type12,
        (("PP_END_YEAR", "PP_END_YEAR"), ("PP_NUM", "PP_NUM"), ("PYF_EYE_ID_PDT3", "DFAS_PSEUDO_SSN")),
        "left",
        "BASE_",
    ).withColumn("DFAS_PSEUDO_SSN", F.col("PYF_EYE_ID_PDT3"))
    if "HRLY_RATE" in source.columns:
        source = source.withColumn("lkp_HRLY_RATE", F.col("HRLY_RATE"))
    if "POSITION_1" in source.columns:
        source = source.withColumn("lkp_POSITION_1", F.col("POSITION_1"))
    aggregated = aggregate_from_rules(source, TYPE3_FDR_GROUP_BY, TYPE3_FDR_AGGREGATIONS)
    aggregated = aggregated.withColumnRenamed("PYF_EYE_ID_PDT3", "DFAS_PSEUDO_SSN")
    aggregated = _join_with_columns(
        aggregated,
        allotments,
        (
            ("PP_END_YEAR", "PP_END_YEAR"),
            ("PP_NUM", "PP_NUM"),
            ("DFAS_PSEUDO_SSN", "DFAS_PSEUDO_SSN"),
        ),
        "left",
        "ALT_",
    )
    ordering = Window.partitionBy("DFAS_PSEUDO_SSN", "MP_POOL_DES").orderBy(
        "PYF_PAY_TAC_TYP_LINE", "PP_END_YEAR", "PP_NUM"
    )
    return aggregated.withColumn("_pool_sequence", F.row_number().over(ordering)).withColumn(
        "LINE_TYPE",
        F.concat(F.substring("MP_POOL_DES", 1, 1), F.lpad(F.col("_pool_sequence"), 4, "0")),
    ).drop("_pool_sequence")


def stage_type3_records(
    type3_fdr: DataFrame,
    type12: DataFrame,
    allotments: DataFrame,
    detail: DataFrame,
    pp_end_year: int,
    pp_num: int,
) -> DataFrame:
    records = filter_current_pay_period(type3_fdr, pp_end_year, pp_num).withColumnRenamed(
        "DFAS_PSEUDO_SSN", "PYF_EYE_ID_PDT3"
    )
    records = aggregate_from_rules(records, TYPE3_GROUP_BY, TYPE3_AGGREGATIONS).withColumnRenamed(
        "PYF_EYE_ID_PDT3", "DFAS_PSEUDO_SSN"
    )
    records = _join_with_columns(
        records,
        type12,
        (("PP_END_YEAR", "PP_END_YEAR"), ("PP_NUM", "PP_NUM"), ("DFAS_PSEUDO_SSN", "DFAS_PSEUDO_SSN")),
        "left",
        "BASE_",
    )
    records = _join_with_columns(
        records,
        allotments,
        (("PP_END_YEAR", "PP_END_YEAR"), ("PP_NUM", "PP_NUM"), ("DFAS_PSEUDO_SSN", "DFAS_PSEUDO_SSN")),
        "left",
        "ALT_",
    )
    return _join_with_columns(
        records,
        detail,
        (("PP_END_YEAR", "PP_END_YEAR"), ("PP_NUM", "PP_NUM"), ("DFAS_PSEUDO_SSN", "DFAS_PSEUDO_SSN")),
        "left",
        "DETAIL_",
    )


def consolidate_pmr(type12: DataFrame, type3: DataFrame, pp_end_year: int, pp_num: int) -> DataFrame:
    consolidated = _consolidate(type12, type3, pp_end_year, pp_num)
    return consolidated.withColumn("LINE_TYPE", F.lit("T0001"))


def consolidate_fdr(type12: DataFrame, type3_fdr: DataFrame, pp_end_year: int, pp_num: int) -> DataFrame:
    return _consolidate(type12, type3_fdr, pp_end_year, pp_num)


def build_message_counters(
    pm3: DataFrame,
    newpay: DataFrame,
    errors: DataFrame,
    pp_end_year: int,
    pp_num: int,
) -> DataFrame:
    inputs = filter_current_pay_period(pm3, pp_end_year, pp_num).agg(
        F.sum(F.when(F.col("PYF_REC_NO_PDT3") == "1", 1).otherwise(0)).alias("COUNT_DOE_TYPE_1"),
        F.sum(F.when(F.col("PYF_REC_NO_PDT3") == "2", 1).otherwise(0)).alias("COUNT_DOE_TYPE_2"),
        F.sum(F.when(F.col("PYF_REC_NO_PDT3") == "3", 1).otherwise(0)).alias("COUNT_DOE_TYPE_3"),
        F.sum(F.when(F.col("PYF_REC_NO_PDT3").isin("1", "2", "3"), 1).otherwise(0)).alias(
            "COUNT_DOE_RECORDS_READ"
        ),
        F.sum(
            F.when(
                (F.col("PYF_REC_NO_PDT3") == "3")
                & _nullable_in("PYF_RSN_IDC", VALID_REASON_CODES)
                & (~F.col("PYF_ADJ_RSN_IDC").isin(*EXCLUDED_ADJUSTMENT_CODES) | F.col("PYF_ADJ_RSN_IDC").isNull()),
                1,
            ).otherwise(0)
        ).alias("COUNT_DOE_TYPE_3_PROCESSED"),
    )
    cpm = filter_current_pay_period(newpay, pp_end_year, pp_num).agg(
        _count_when((F.col("ADJ_NO") != 0) & _master_pool()).alias("COUNT_ADJUSTMENTS"),
        _count_when(F.col("MER_SSN").isNotNull() & _master_pool()).alias("COUNT_MER_FOUND"),
        _count_when(F.col("PAD_SOC_SEC_NO").isNotNull() & _master_pool()).alias("COUNT_PAD_FOUND"),
        _count_when(F.col("DYD_SSN_1").isNotNull() & _master_pool()).alias("COUNT_YTD_FOUND"),
        _count_when(F.col("PSEUDOSSN").isNotNull() & _master_pool()).alias("COUNT_PSEUDO_FOUND"),
        _count_when(F.col("MP_POOL_DES") == " ").alias("COUNT_MASTERS_WRITTEN"),
        _count_when(F.col("MP_POOL_DES") == "CASH").alias("COUNT_CASH_AWARDS"),
        _count_when(F.col("MP_POOL_DES") == "SUPPL").alias("COUNT_CANCELLED_CHECKS"),
        _count_when(_master_pool() & (F.col("MANUAL_PAYMENTS") > 0)).alias("COUNT_MANUAL_PAYMENTS"),
        _count_when(_master_pool() & (F.col("BUSINESS_UNIT") == "CDC00")).alias("COUNT_CDC"),
        _count_when(_master_pool() & (F.col("BUSINESS_UNIT") == "NIH00")).alias("COUNT_NIH"),
        _count_when(_master_pool() & (F.substring("ORG_CDE", 1, 2) == "AF")).alias("COUNT_OIG"),
    )
    error_counts = filter_current_pay_period(errors, pp_end_year, pp_num).agg(
        _count_when(F.substring("ERROR_MESSAGE", 1, 3) == "MER").alias("COUNT_MER_NOT_FOUND"),
        _count_when(F.substring("ERROR_MESSAGE", 1, 3) == "PAD").alias("COUNT_PAD_NOT_FOUND"),
        _count_when(F.substring("ERROR_MESSAGE", 1, 3) == "PSE").alias("COUNT_PSEUDO_NOT_FOUND"),
        _count_when(F.substring(F.upper("ERROR_MESSAGE"), 1, 3) == "OUT").alias(
            "COUNT_ALLOTMENTS_EXCEEDED"
        ),
    )
    multiple_pay_lines = (
        filter_current_pay_period(newpay, pp_end_year, pp_num)
        .filter(F.trim(F.col("MP_POOL_DES")) != "")
        .groupBy("PP_END_YEAR", "PP_NUM", "DFAS_PSEUDO_SSN")
        .count()
        .filter(F.col("count") > 1)
        .agg(F.count("*").alias("COUNT_MULTIPLE_PAY_LINES"))
    )
    return (
        inputs.crossJoin(cpm)
        .crossJoin(error_counts)
        .crossJoin(multiple_pay_lines)
        .withColumn("PP_END_YEAR", F.lit(pp_end_year))
        .withColumn("PP_NUM", F.lit(pp_num))
        .withColumn(
            "TITLE_DESCRIPTION",
            F.concat(
                F.lit("Paymaster Counts for Pay Period: "),
                F.lit(str(pp_end_year)),
                F.lit("-"),
                F.lpad(F.lit(pp_num), 2, "0"),
            ),
        )
    )


def _consolidate(left: DataFrame, right: DataFrame, pp_end_year: int, pp_num: int) -> DataFrame:
    base = filter_current_pay_period(left, pp_end_year, pp_num).alias("base")
    detail = filter_current_pay_period(right, pp_end_year, pp_num).alias("detail")
    keys = ("PP_END_YEAR", "PP_NUM", "DFAS_PSEUDO_SSN")
    condition = reduce(and_, [F.col(f"base.{name}") == F.col(f"detail.{name}") for name in keys])
    joined = base.join(detail, condition, "inner")
    columns: list[Column] = []
    for name in keys:
        columns.append(F.col(f"base.{name}").alias(name))
    for name in dict.fromkeys([*left.columns, *right.columns]):
        if name in keys:
            continue
        if name in left.columns and name in right.columns:
            columns.append(F.coalesce(F.col(f"detail.{name}"), F.col(f"base.{name}")).alias(name))
        elif name in right.columns:
            columns.append(F.col(f"detail.{name}").alias(name))
        else:
            columns.append(F.col(f"base.{name}").alias(name))
    return joined.select(*columns)


def _join_with_columns(
    left: DataFrame,
    right: DataFrame,
    keys: Sequence[tuple[str, str]],
    how: str,
    right_prefix: str,
) -> DataFrame:
    master = left.alias("master")
    lookup = right.alias("lookup")
    condition = reduce(
        and_,
        [F.col(f"master.{left_name}") == F.col(f"lookup.{right_name}") for left_name, right_name in keys],
    )
    right_keys = {right_name: left_name for left_name, right_name in keys}
    columns = [F.col(f"master.{name}").alias(name) for name in left.columns]
    columns.extend(
        F.col(f"lookup.{name}").alias(f"{right_prefix}{name}" if name in left.columns else name)
        for name in right.columns
        if name not in right_keys
    )
    columns.extend(
        F.col(f"lookup.{right_name}").alias(
            right_name if right_name not in left.columns else f"{right_prefix}{right_name}"
        )
        for right_name, left_name in right_keys.items()
        if right_name != left_name
    )
    return master.join(lookup, condition, how).select(*columns)


def _with_sequence(
    records: DataFrame,
    partition_columns: Sequence[str],
    order_columns: Sequence[str],
    output_column: str,
) -> DataFrame:
    missing = [name for name in [*partition_columns, *order_columns] if name not in records.columns]
    if missing:
        raise ValueError(f"Missing deterministic sequencing columns: {', '.join(missing)}")
    window = Window.partitionBy(*partition_columns).orderBy(*order_columns)
    return records.withColumn(output_column, F.row_number().over(window))


def _nullable_in(column_name: str, values: Sequence[str]) -> Column:
    return F.col(column_name).isin(*values) | F.col(column_name).isNull()


def _state_code(state: Column) -> Column:
    expression = F.lit(99)
    for abbreviation, code in reversed(tuple(STATE_TAX_CODES.items())):
        expression = F.when(state == abbreviation, F.lit(code)).otherwise(expression)
    return expression


def _last_when(code_column: str, code: str, value: Column) -> Column:
    match = F.col(code_column) == code
    return F.max_by(F.when(match, value), F.when(match, F.col("_rank")))


def _count_when(condition: Column) -> Column:
    return F.sum(F.when(condition, 1).otherwise(0))


def _master_pool() -> Column:
    return (F.col("MP_POOL_DES") == " ") | F.col("MP_POOL_DES").isNull()
