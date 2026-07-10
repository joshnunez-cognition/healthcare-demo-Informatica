"""End-to-end, side-effect-free Pseudossn workflow planner.

``build_pipeline_plan`` performs the validations and transformations from all
ten legacy mappings, then returns ordered table/file plans. It never writes a
table, moves a file, or logs row data.
"""

from __future__ import annotations

from datetime import date, datetime

from pyspark.sql import DataFrame, Row
from pyspark.sql import functions as F
from pyspark.sql.types import (
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from .layouts import FileKind, PRIMARY_KEY
from .models import (
    FileMovePlan,
    PseudossnPipelinePlan,
    RunMetadata,
    TableWritePlan,
    WriteMode,
)
from .parsing import with_record_type
from .transformations import (
    PayPeriod,
    build_error_rows,
    build_message,
    compute_counters,
    detect_errors,
    detail_record_count,
    match_timekeeper_updates,
    normalize_records,
    route_good_bad,
    select_sda_inserts,
    verify_header_date,
    verify_record_count,
)

MAIN_PROCESS = "m_Pseudossn_Load_Pseudossn_Tbl"
COUNTER_PROCESS = "m_Pseudossn_Counters"

COUNTER_SCHEMA = StructType(
    [
        StructField("RUN_DATE", TimestampType(), False),
        StructField("PROCESS_NAME", StringType(), False),
        StructField("COUNTER_DESCRIPTION", StringType(), False),
        StructField("COUNTER_VALUE", LongType(), False),
        StructField("PP_END_YEAR", IntegerType(), False),
        StructField("PP_NUM", IntegerType(), False),
        StructField("CYCLE_ID", IntegerType(), True),
    ]
)


def resolve_current_pay_period(
    pay_periods: DataFrame,
) -> tuple[PayPeriod, date, date]:
    """Apply the PAY_PERIOD lookup SQL: ``WHERE CURR_PP_FLAG = 'Y'``.

    The header lookup additionally matches
    ``PP_START_DTE <= header_date <= PP_END_DTE``.
    """
    rows = (
        pay_periods.where(F.col("CURR_PP_FLAG") == F.lit("Y"))
        .select("PP_NUM", "PP_END_YEAR", "PP_START_DTE", "PP_END_DTE")
        .collect()
    )
    if len(rows) != 1:
        raise ValueError(
            "PAY_PERIOD must contain exactly one row with CURR_PP_FLAG = 'Y'"
        )
    row = rows[0]
    return (
        PayPeriod(int(row["PP_NUM"]), int(row["PP_END_YEAR"])),
        row["PP_START_DTE"],
        row["PP_END_DTE"],
    )


def _environment_prefix(environment: str) -> str:
    normalized = environment.strip().lower()
    return {"dev": "Dev: ", "test": "Test: ", "prod": "Prod: "}.get(normalized, "")


def _counter_dataframe(
    main_lines: DataFrame,
    main_records: DataFrame,
    sda_inserts: DataFrame,
    flagged: DataFrame,
    error_records: DataFrame,
    run_at: datetime,
    pay_period: PayPeriod,
) -> tuple[DataFrame, list[dict]]:
    file_count = detail_record_count(main_lines)
    loaded_count = main_records.count() + sda_inserts.count()
    has_duplicate = (
        flagged.where(F.col("ERROR_MESSAGE_1").isNotNull()).limit(1).count() > 0
    )
    # Preserve the lookup SQL: if the latest load has a duplicate, count all
    # normalized ERROR_TBL rows with that same session timestamp.
    duplicate_count = error_records.count() if has_duplicate else 0
    rows = compute_counters(
        file_count,
        loaded_count,
        duplicate_count,
        COUNTER_PROCESS,
        run_at,
        pay_period,
    )
    spark = main_lines.sparkSession
    df = spark.createDataFrame([Row(**row) for row in rows], COUNTER_SCHEMA)
    return df, rows


def build_pipeline_plan(
    main_raw: DataFrame,
    sda_raw: DataFrame,
    pay_periods: DataFrame,
    current_main_table: DataFrame,
    *,
    run_at: datetime,
    environment: str = "",
) -> PseudossnPipelinePlan:
    """Build all transformed outputs and the ordered side-effect plan.

    Expected raw inputs have an ``_raw`` column containing each fixed-width
    line and may optionally have a stable ``_source_row_id`` column.
    """
    pay_period, pp_start, pp_end = resolve_current_pay_period(pay_periods)
    main_typed = with_record_type(main_raw, FileKind.MAIN)
    sda_typed = with_record_type(sda_raw, FileKind.SDA)

    main_header = verify_header_date(
        main_typed, FileKind.MAIN, pay_period, pp_start, pp_end
    )
    verify_record_count(main_typed)
    sda_header = verify_header_date(
        sda_typed, FileKind.SDA, pay_period, pp_start, pp_end
    )

    flagged = detect_errors(main_typed)
    good, bad = route_good_bad(flagged)
    main_records = normalize_records(good, FileKind.MAIN, pay_period)
    error_records = build_error_rows(bad, MAIN_PROCESS, run_at, pay_period)

    # fil_Detail_Records in the SDA mapping also requires IS_NUMBER(SSN).
    sda_numeric = sda_typed.where(F.trim(F.col("SSN")).rlike(r"^\d+$"))
    sda_stage = normalize_records(sda_numeric, FileKind.SDA, pay_period).orderBy(
        F.col(PRIMARY_KEY).asc(),
        F.col("EMP_STATUS").asc(),
        F.col("EFFECTIVE_DATE").desc(),
    )

    timekeeper_updates = match_timekeeper_updates(main_records, sda_stage)
    sda_inserts = select_sda_inserts(sda_stage, main_records)

    counter_records, counter_rows = _counter_dataframe(
        main_typed,
        main_records,
        sda_inserts,
        flagged,
        error_records,
        run_at,
        pay_period,
    )

    subject = (
        f"{_environment_prefix(environment)}Pseudo SSN loaded successfully "
        f"for Pay Period:  {pay_period.label}"
    )
    metadata = RunMetadata(
        pay_period=pay_period.formatted,
        main_header_date=main_header,
        sda_header_date=sda_header,
        subject=subject,
        message=build_message(counter_rows),
    )

    # Workflow order:
    #   archive snapshot -> truncate/replace main -> replace SDA stage
    #   -> update timekeepers -> append SDA-only rows -> counters.
    # Error rows are emitted by the same legacy session as replace_main.
    table_writes = (
        TableWritePlan(
            order=10,
            name="archive_snapshot",
            table="HI_ARCH_PSEUDOSSN_TBL",
            mode=WriteMode.APPEND,
            dataframe=current_main_table,
            description="Snapshot current PSEUDOSSN_TBL before replacement.",
        ),
        TableWritePlan(
            order=20,
            name="replace_main",
            table="PSEUDOSSN_TBL",
            mode=WriteMode.REPLACE,
            dataframe=main_records,
            depends_on=("archive_snapshot",),
            description="Truncate/replace main table with accepted main-file rows.",
        ),
        TableWritePlan(
            order=21,
            name="append_main_errors",
            table="ERROR_TBL",
            mode=WriteMode.APPEND,
            dataframe=error_records,
            depends_on=("archive_snapshot",),
            description="Append normalized error rows from the main-file load.",
        ),
        TableWritePlan(
            order=30,
            name="replace_sda_stage",
            table="PSEUDOSSN_FROM_SDA_TBL",
            mode=WriteMode.REPLACE,
            dataframe=sda_stage,
            depends_on=("replace_main",),
            description="Truncate/replace the SDA staging table.",
        ),
        TableWritePlan(
            order=40,
            name="update_timekeepers",
            table="PSEUDOSSN_TBL",
            mode=WriteMode.UPDATE,
            dataframe=timekeeper_updates,
            key_columns=(PRIMARY_KEY,),
            update_columns=("TK_NUM",),
            depends_on=("replace_sda_stage",),
            description="Update blank main TK_NUM values from SDA staging.",
        ),
        TableWritePlan(
            order=50,
            name="append_sda_only_rows",
            table="PSEUDOSSN_TBL",
            mode=WriteMode.APPEND,
            dataframe=sda_inserts,
            depends_on=("update_timekeepers",),
            description="Insert SDA rows whose PSEUDOSSN is absent from main.",
        ),
        TableWritePlan(
            order=60,
            name="append_counters",
            table="COUNTER_TBL",
            mode=WriteMode.APPEND,
            dataframe=counter_records,
            depends_on=("append_sda_only_rows",),
            description="Append three workflow counter rows.",
        ),
    )
    file_moves = (
        FileMovePlan(
            order=70,
            source_parameter="$Param_PSEUDOSSN_file",
            destination_template=f"PSEUDO_P{pay_period.formatted}.txt",
            depends_on=("append_counters",),
        ),
        FileMovePlan(
            order=71,
            source_parameter="$Param_PSEUDOSSN_Backup_file",
            destination_template=f"bkup.pseudssn.P{pay_period.formatted}.txt",
            depends_on=("append_counters",),
        ),
    )
    return PseudossnPipelinePlan(
        main_records=main_records,
        error_records=error_records,
        sda_stage_records=sda_stage,
        timekeeper_updates=timekeeper_updates,
        sda_insert_records=sda_inserts,
        counter_records=counter_records,
        table_writes=table_writes,
        file_moves=file_moves,
        metadata=metadata,
    )
