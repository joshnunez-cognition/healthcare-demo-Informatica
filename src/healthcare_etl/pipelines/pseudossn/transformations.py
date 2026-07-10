"""Pure PySpark transformations replicating the Pseudossn Informatica mappings.

Every function takes and returns Spark ``DataFrame`` objects (or raises a
:mod:`.errors` exception for the ``ABORT`` cases) so the behaviour is unit
testable without any database or file system.

Sensitive data: identifier columns (``SSN``, ``PSEUDOSSN``) flow through these
transforms as ordinary data columns. Nothing here logs row values.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType
from pyspark.sql.window import Window

from . import parsing
from .errors import HeaderDateError, RecordCountMismatchError
from .layouts import (
    COLUMN_MAP,
    ColumnMap,
    Conv,
    FileKind,
    PRIMARY_KEY,
)

_AMOUNT_TYPE = DecimalType(12, 2)


@dataclass(frozen=True)
class PayPeriod:
    """Current pay period context injected into the load mappings."""

    pp_num: int
    pp_end_year: int

    @property
    def formatted(self) -> str:
        """``YYYYNN`` string used to rename the archived files."""
        return f"{self.pp_end_year}{self.pp_num:02d}"

    @property
    def label(self) -> str:
        """``YYYY-NN`` label used in header/pay-period messages."""
        return f"{self.pp_end_year}-{self.pp_num:02d}"


# --------------------------------------------------------------------------- #
# Column-level conversions (exp_Conversions / exp_Determine_Record_Type)
# --------------------------------------------------------------------------- #
def _date_column(src: str, conv: Conv) -> Column:
    col = F.trim(F.col(src))
    if conv == Conv.DATE_MMDDYYYY:
        month = F.substring(col, 1, 2)
        day = F.substring(col, 3, 2)
        year = F.substring(col, 5, 4)
    else:  # YYYYMMDD
        year = F.substring(col, 1, 4)
        month = F.substring(col, 5, 2)
        day = F.substring(col, 7, 2)
    valid = col.rlike(r"^\d{8}$")
    return F.when(
        valid,
        F.make_date(year.cast("int"), month.cast("int"), day.cast("int")),
    ).otherwise(F.lit(None).cast("date"))


def _decimal_column(cm: ColumnMap) -> Column:
    col = F.col(cm.source)
    int_part = F.substring(col, 1, cm.int_len)
    dec_part = F.substring(col, cm.int_len + 1, cm.dec_len)
    sign = F.substring(col, cm.sign_pos, 1)
    value = F.concat(int_part, F.lit("."), dec_part)
    numeric = value.rlike(r"^\d+\.\d+$")
    # Preserve the legacy SUBSIST_DED_AMT expression, which validates/signs the
    # subsistence field but takes the magnitude from QUARTERS_DEDUCTION.
    magnitude_value = (
        F.concat(
            F.substring(F.col("QUARTERS_DEDUCTION"), 1, 5),
            F.lit("."),
            F.substring(F.col("QUARTERS_DEDUCTION"), 6, 2),
        )
        if cm.target == "SUBSIST_DED_AMT"
        else value
    )
    magnitude = magnitude_value.cast(_AMOUNT_TYPE)
    return (
        F.when(numeric & (sign == F.lit("-")), -magnitude)
        .when(numeric, magnitude)
        .otherwise(F.lit(0).cast(_AMOUNT_TYPE))
    )


def _integer_column(src: str) -> Column:
    col = F.trim(F.col(src))
    return F.when(col.rlike(r"^\d+$"), col.cast("int")).otherwise(F.lit(0))


def _converted_column(cm: ColumnMap) -> Column:
    if cm.conv == Conv.STRING:
        return F.trim(F.col(cm.source))
    if cm.conv in (Conv.DATE_MMDDYYYY, Conv.DATE_YYYYMMDD):
        return _date_column(cm.source, cm.conv)
    if cm.conv == Conv.DECIMAL:
        return _decimal_column(cm)
    return _integer_column(cm.source)


def normalize_records(
    typed_df: DataFrame,
    kind: FileKind,
    pay_period: PayPeriod,
) -> DataFrame:
    """Convert valued detail records to the target column layout.

    Applies date, signed-decimal, and integer conversions and injects the
    timekeeper number (SDA only) and pay-period context.
    """
    detail = typed_df.where(parsing.is_valued_detail())
    cols = [_converted_column(cm).alias(cm.target) for cm in COLUMN_MAP]
    tk = F.trim(F.col("TK_NUM")) if kind == FileKind.SDA else F.lit(None).cast("string")
    return detail.select(
        *cols,
        tk.alias("TK_NUM"),
        F.lit(pay_period.pp_num).alias("PP_NUM"),
        F.lit(pay_period.pp_end_year).alias("PP_END_YEAR"),
    )


# --------------------------------------------------------------------------- #
# Error detection / routing (exp_Determine_Errors + rtr_Good_Bad_Records)
# --------------------------------------------------------------------------- #
def detect_errors(typed_df: DataFrame) -> DataFrame:
    """Flag duplicate and missing/invalid-field detail records.

    Returns valued detail records with six ``ERROR_MESSAGE_n`` columns, an
    ``ERROR_FLAG`` boolean and ``SOURCE_KEY``.
    """
    detail = typed_df.where(parsing.is_valued_detail())

    dup_window = Window.partitionBy("PSEUDO_SSN").orderBy(
        F.col("EMPLOYEE_STATUS").asc(),
        F.col("EFFECTIVE_DATE").desc(),
        F.col("_source_row_id").asc(),
    )
    ranked = detail.withColumn("_rn", F.row_number().over(dup_window))

    eff_valid = (
        F.trim(F.col("EFFECTIVE_DATE")).rlike(r"^\d{8}$")
        & F.make_date(
            F.substring(F.col("EFFECTIVE_DATE"), 1, 4).cast("int"),
            F.substring(F.col("EFFECTIVE_DATE"), 5, 2).cast("int"),
            F.substring(F.col("EFFECTIVE_DATE"), 7, 2).cast("int"),
        ).isNotNull()
    )

    flag_dup = F.col("_rn") > 1
    flag_ssn = F.col("SSN").isNull() | (F.length(F.trim(F.col("SSN"))) == 0)
    flag_can = F.col("CAN_CD").isNull() | (F.length(F.trim(F.col("CAN_CD"))) == 0)
    flag_pseudo = F.col("PSEUDO_SSN").isNull() | (
        F.length(F.trim(F.col("PSEUDO_SSN"))) == 0
    )
    flag_eff_missing = F.col("EFFECTIVE_DATE").isNull() | (
        F.length(F.trim(F.col("EFFECTIVE_DATE"))) == 0
    )
    flag_eff_invalid = ~eff_valid

    return (
        ranked.withColumn(
            "ERROR_MESSAGE_1",
            F.when(
                flag_dup,
                F.lit("A duplicate has been detected for a protected identity record."),
            ),
        )
        .withColumn(
            "ERROR_MESSAGE_2",
            F.when(flag_ssn, F.lit("Protected identity value is not found.")),
        )
        .withColumn(
            "ERROR_MESSAGE_3",
            F.when(flag_can, F.lit("CAN_CD is not found.")),
        )
        .withColumn(
            "ERROR_MESSAGE_4",
            F.when(flag_pseudo, F.lit("PSEUDOSSN is not found.")),
        )
        .withColumn(
            "ERROR_MESSAGE_5",
            F.when(flag_eff_missing, F.lit("EFFECTIVE_DATE is not found.")),
        )
        .withColumn(
            "ERROR_MESSAGE_6",
            F.when(
                flag_eff_invalid,
                F.concat(
                    F.lit("EFFECTIVE_DATE is not a valid date. Value: "),
                    F.col("EFFECTIVE_DATE"),
                ),
            ),
        )
        .withColumn(
            "ERROR_FLAG",
            flag_dup
            | flag_ssn
            | flag_can
            | flag_pseudo
            | flag_eff_missing
            | flag_eff_invalid,
        )
        .withColumn(
            "SOURCE_KEY",
            F.concat(
                F.lit("source-row:"),
                F.col("_source_row_id").cast("string"),
            ),
        )
        .drop("_rn")
    )


def route_good_bad(flagged_df: DataFrame) -> tuple[DataFrame, DataFrame]:
    """rtr_Good_Bad_Records: split on ERROR_FLAG."""
    good = flagged_df.where(~F.col("ERROR_FLAG"))
    bad = flagged_df.where(F.col("ERROR_FLAG"))
    return good, bad


def build_error_rows(
    bad_df: DataFrame,
    process_name: str,
    error_date: datetime,
    pay_period: PayPeriod,
) -> DataFrame:
    """nrm_Errors: melt the six message columns into ERROR_TBL rows.

    Only non-empty messages become rows (fil_Error_Message).
    """
    messages = F.array(*[F.col(f"ERROR_MESSAGE_{i}") for i in range(1, 7)])
    exploded = bad_df.select(
        "SOURCE_KEY", F.explode(messages).alias("ERROR_MESSAGE")
    ).where(
        F.col("ERROR_MESSAGE").isNotNull()
        & (F.length(F.trim(F.col("ERROR_MESSAGE"))) > 0)
    )
    return exploded.select(
        F.lit(process_name).alias("PROCESS_NAME"),
        F.col("ERROR_MESSAGE"),
        F.col("SOURCE_KEY"),
        F.lit(error_date).cast("timestamp").alias("ERROR_DATE"),
        F.lit(pay_period.pp_end_year).alias("PP_END_YEAR"),
        F.lit(pay_period.pp_num).alias("PP_NUM"),
        F.lit(None).cast("int").alias("CYCLE_ID"),
        F.lit(None).cast("string").alias("ERROR_CODE"),
    )


# --------------------------------------------------------------------------- #
# Header-date verification (m_Pseudossn_Verify_Header_Date_Current_Pay_Period)
# --------------------------------------------------------------------------- #
def _parse_header_date(text: str | None) -> date | None:
    if text is None:
        return None
    try:
        return datetime.strptime(text, "%Y-%m-%d").date()
    except ValueError:
        return None


def extract_header_date(typed_df: DataFrame, kind: FileKind) -> str | None:
    """Return the raw ``YYYY-MM-DD`` header-date text (or ``None``)."""
    headers = (
        typed_df.where(F.col("RECORD_TYPE_FLAG") == parsing.HEADER)
        .select(parsing.header_date_string(kind).alias("hdr"))
        .collect()
    )
    if not headers:
        return None
    return headers[0]["hdr"]


def verify_header_date(
    typed_df: DataFrame,
    kind: FileKind,
    pay_period: PayPeriod,
    pp_start: date,
    pp_end: date,
) -> str:
    """o_BAD_DATE_FLAG: ABORT when the header date is invalid or outside the
    current pay period. Returns the dash-stripped ``YYYYMMDD`` date on success.
    """
    texts = [
        row["hdr"]
        for row in (
            typed_df.where(F.col("RECORD_TYPE_FLAG") == parsing.HEADER)
            .select(parsing.header_date_string(kind).alias("hdr"))
            .collect()
        )
    ]
    if not texts:
        texts = [None]
    for text in texts:
        parsed = _parse_header_date(text)
        if parsed is None:
            raise HeaderDateError(f"!!!! The value : {text} is not a valid date")
        if not (pp_start <= parsed <= pp_end):
            raise HeaderDateError(
                f"!!!! The date in the Header Record: {text} is not in the "
                f"current pay period: {pay_period.label}"
            )
    return texts[0].replace("-", "")


# --------------------------------------------------------------------------- #
# Record-count verification (m_Pseudossn_Verify_Record_Count)
# --------------------------------------------------------------------------- #
def detail_record_count(typed_df: DataFrame) -> int:
    """agg_ALL_RECORDS: COUNT of valued detail records."""
    return typed_df.where(parsing.is_valued_detail()).count()


def trailer_record_count(typed_df: DataFrame) -> int:
    """Numeric trailer count; 0 when the trailer count is not numeric."""
    rows = (
        typed_df.where(F.col("RECORD_TYPE_FLAG") == parsing.TRAILER)
        .select(parsing.trailer_count_string().alias("cnt"))
        .collect()
    )
    if not rows:
        return 0
    raw = (rows[0]["cnt"] or "").strip()
    return int(raw) if raw.isdigit() else 0


def verify_record_count(typed_df: DataFrame) -> int:
    """exp_COMPARE: ABORT when trailer count != detail count; else the count."""
    detail = detail_record_count(typed_df)
    rows = (
        typed_df.where(F.col("RECORD_TYPE_FLAG") == parsing.TRAILER)
        .select(parsing.trailer_count_string().alias("cnt"))
        .collect()
    )
    raw_counts = [(row["cnt"] or "").strip() for row in rows] or [""]
    for raw in raw_counts:
        trailer = int(raw) if raw.isdigit() else 0
        if trailer != detail:
            raise RecordCountMismatchError(
                f"!!!! The record count in the trailer: {trailer} does not "
                f"match the detail record count of the file: {detail}"
            )
    return detail


# --------------------------------------------------------------------------- #
# Timekeeper update & SDA insert matching
# --------------------------------------------------------------------------- #
def match_timekeeper_updates(main_df: DataFrame, sda_df: DataFrame) -> DataFrame:
    """m_Pseudossn_Update_Timekeeper_Number: rows to UPDATE on PSEUDOSSN_TBL.

    Selects main rows whose ``TK_NUM`` is null/blank and whose PSEUDOSSN has a
    non-blank ``TK_NUM`` in the SDA staging table.
    """
    needs_update = main_df.where(
        F.col("TK_NUM").isNull() | (F.length(F.trim(F.col("TK_NUM"))) == 0)
    ).select(PRIMARY_KEY)
    sda_tk = (
        sda_df.where(
            F.col("TK_NUM").isNotNull() & (F.length(F.trim(F.col("TK_NUM"))) > 0)
        )
        .select(PRIMARY_KEY, F.trim(F.col("TK_NUM")).alias("TK_NUM"))
        .dropDuplicates([PRIMARY_KEY])
    )
    return needs_update.join(sda_tk, on=PRIMARY_KEY, how="inner")


def select_sda_inserts(sda_df: DataFrame, main_df: DataFrame) -> DataFrame:
    """m_Pseudossn_Load_SDA_Records_Pseudossn_Tbl: SDA rows absent from main."""
    existing = main_df.select(PRIMARY_KEY).dropDuplicates([PRIMARY_KEY])
    return sda_df.join(existing, on=PRIMARY_KEY, how="left_anti")


# --------------------------------------------------------------------------- #
# Counters (m_Pseudossn_Counters)
# --------------------------------------------------------------------------- #
def compute_counters(
    file_detail_count: int,
    loaded_count: int,
    duplicate_count: int,
    process_name: str,
    run_date: datetime,
    pay_period: PayPeriod,
) -> list[dict]:
    """nrm_Counters: the three counter rows written to COUNTER_TBL."""
    descriptions = [
        ("Number of detail records from the PSEUDOSSN file.", file_detail_count),
        ("Number of detail records loaded to the PSEUDOSSN table.", loaded_count),
        ("Number of duplicate records found.", duplicate_count),
    ]
    return [
        {
            "RUN_DATE": run_date,
            "PROCESS_NAME": process_name,
            "COUNTER_DESCRIPTION": desc,
            "COUNTER_VALUE": value,
            "PP_END_YEAR": pay_period.pp_end_year,
            "PP_NUM": pay_period.pp_num,
            "CYCLE_ID": None,
        }
        for desc, value in descriptions
    ]


def build_message(counters: list[dict]) -> str:
    """exp_Build_Message: the success e-mail body."""
    by_desc = {c["COUNTER_DESCRIPTION"]: c["COUNTER_VALUE"] for c in counters}
    detail = by_desc["Number of detail records from the PSEUDOSSN file."]
    loaded = by_desc["Number of detail records loaded to the PSEUDOSSN table."]
    dup = by_desc["Number of duplicate records found."]
    return (
        f"Number of Detail Records from PseudoSSN file\t= {detail}\n"
        f"Number of Records loaded\t\t\t\t= {loaded}\n"
        f"Number of Duplicate Records\t\t\t\t= {dup}"
    )
