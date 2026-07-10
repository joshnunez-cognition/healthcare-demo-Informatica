from dataclasses import dataclass
from datetime import date, datetime

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DecimalType,
    StringType,
    StructField,
    StructType,
)

from .pay_calendar import current_pay_period, select_pay_period
from .write_plan import DataFrameWritePlan


COMPTIME_SOURCE_SCHEMA = StructType(
    [
        StructField("SSN", StringType(), True),
        StructField("NAME", StringType(), True),
        StructField("CURRENT_ACCT", StringType(), True),
        StructField("CURRENT_ORG", StringType(), True),
        StructField("FLSA_STATUS", StringType(), True),
        StructField("COMP_TIME_CUR_BAL", DecimalType(8, 2), True),
        StructField("COMP_TIME_YEAR_EARNED", DecimalType(4, 0), True),
        StructField("PP_END_DATE", StringType(), True),
        StructField("DAILY_DATE_EARNED", StringType(), True),
        StructField("COMP_TIME_RATE", DecimalType(6, 2), True),
        StructField("COMP_TIME_HOURS", DecimalType(8, 2), True),
        StructField("COMP_TIME_UNDEF", DecimalType(6, 0), True),
    ]
)

DAILY_COLUMNS = (
    "PP_END_YEAR",
    "PP_NUM",
    "PP_YEAR_NUM",
    "SSN",
    "NAME",
    "CURRENT_ACCT",
    "CURRENT_ORG",
    "FLSA_STATUS",
    "COMP_TIME_CUR_BAL",
    "COMP_TIME_YEAR_EARNED",
    "PP_END_DATE",
    "DAILY_DATE_EARNED",
    "COMP_TIME_RATE",
    "COMP_TIME_HOURS",
    "COMP_TIME_UNDEF",
)

COUNTER_DESCRIPTION = "Number of detail records from the COMP TIME file."


@dataclass(frozen=True)
class ComptimeOutputs:
    current_period_file: DataFrame
    daily_rows: DataFrame
    counter_rows: DataFrame
    notification: DataFrame


def parse_comptime_lines(
    lines: DataFrame,
    *,
    value_column: str = "value",
) -> DataFrame:
    options = {
        "sep": ",",
        "quote": '"',
        "mode": "PERMISSIVE",
        "nullValue": "*",
    }
    return lines.select(
        F.from_csv(
            F.col(value_column),
            COMPTIME_SOURCE_SCHEMA.simpleString(),
            options,
        ).alias("record")
    ).select("record.*")


def read_comptime_file(spark: SparkSession, path: str) -> DataFrame:
    lines = spark.read.option("encoding", "windows-1252").text(path)
    return parse_comptime_lines(lines)


def filter_detail_records(records: DataFrame) -> DataFrame:
    return records.filter(F.trim(F.col("SSN")).rlike(r"^[0-9]+$"))


def current_period_output(period: DataFrame) -> DataFrame:
    return period.select(
        F.concat(
            F.col("PP_END_YEAR").cast("string"),
            F.lpad(F.col("PP_NUM").cast("string"), 2, "0"),
        ).alias("PAY_PERIOD")
    )


def project_daily_rows(detail_records: DataFrame, period: DataFrame) -> DataFrame:
    period_values = period.select(
        F.col("PP_END_YEAR").alias("_PP_END_YEAR"),
        F.col("PP_NUM").alias("_PP_NUM"),
    )
    return detail_records.crossJoin(period_values).select(
        F.col("_PP_END_YEAR").cast("decimal(4,0)").alias("PP_END_YEAR"),
        F.col("_PP_NUM").cast("decimal(2,0)").alias("PP_NUM"),
        F.concat(
            F.col("_PP_END_YEAR").cast("string"),
            F.lpad(F.col("_PP_NUM").cast("string"), 2, "0"),
        )
        .cast("decimal(6,0)")
        .alias("PP_YEAR_NUM"),
        F.col("SSN"),
        F.col("NAME"),
        F.col("CURRENT_ACCT"),
        F.col("CURRENT_ORG"),
        F.col("FLSA_STATUS"),
        F.col("COMP_TIME_CUR_BAL"),
        F.col("COMP_TIME_YEAR_EARNED"),
        F.to_date(F.col("PP_END_DATE"), "yyyyMMdd").alias("PP_END_DATE"),
        F.to_date(F.col("DAILY_DATE_EARNED"), "yyyyMMdd").alias(
            "DAILY_DATE_EARNED"
        ),
        F.col("COMP_TIME_RATE"),
        F.col("COMP_TIME_HOURS"),
        F.col("COMP_TIME_UNDEF"),
    )


def _session_timestamp(value: datetime | None) -> Column:
    if value is None:
        return F.current_timestamp()
    return F.lit(value).cast("timestamp")


def build_counter_rows(
    detail_records: DataFrame,
    *,
    run_timestamp: datetime | None = None,
    process_name: str = "m_COMPTIME_Build_Message_Counters",
) -> DataFrame:
    return detail_records.agg(
        F.count(F.col("SSN")).cast("decimal(15,0)").alias("COUNTER_VALUE")
    ).select(
        _session_timestamp(run_timestamp).alias("RUN_DATE"),
        F.lit(process_name).alias("PROCESS_NAME"),
        F.lit(COUNTER_DESCRIPTION).alias("COUNTER_DESCRIPTION"),
        F.col("COUNTER_VALUE"),
        F.lit(None).cast("decimal(4,0)").alias("PP_END_YEAR"),
        F.lit(None).cast("decimal(2,0)").alias("PP_NUM"),
        F.lit(None).cast("decimal(1,0)").alias("CYCLE_ID"),
    )


def _environment_prefix(repository_service_name: str) -> str:
    return {
        "Dev_": "Dev: ",
        "Test": "Test: ",
        "Prod": "Prod: ",
    }.get(repository_service_name[:4], "")


def build_comptime_notification(
    detail_records: DataFrame,
    period: DataFrame,
    *,
    repository_service_name: str,
) -> DataFrame:
    count = detail_records.agg(F.count(F.col("SSN")).alias("_DETAIL_COUNT"))
    values = period.select("PP_END_YEAR", "PP_NUM").crossJoin(count)
    pp_num = F.lpad(F.col("PP_NUM").cast("string"), 2, "0")
    return values.select(
        F.concat(
            F.lit(_environment_prefix(repository_service_name)),
            F.lit("Comp Time File loaded successfully for Pay Period:  "),
            F.col("PP_END_YEAR").cast("string"),
            F.lit("-"),
            pp_num,
        ).alias("SUBJECT"),
        F.concat(
            F.lit("Number of Detail Records from Comp Time file\t= "),
            F.col("_DETAIL_COUNT").cast("string"),
        ).alias("MESSAGE"),
    )


def build_comptime_outputs(
    records: DataFrame,
    pay_periods: DataFrame,
    *,
    repository_service_name: str,
    pp_num: int | None = None,
    pp_end_year: int | None = None,
    as_of_date: date | str | None = None,
    run_timestamp: datetime | None = None,
    process_name: str = "m_COMPTIME_Build_Message_Counters",
) -> ComptimeOutputs:
    if pp_num is not None or pp_end_year is not None or as_of_date is not None:
        period = select_pay_period(
            pay_periods,
            pp_num=pp_num,
            pp_end_year=pp_end_year,
            as_of_date=as_of_date,
        )
    else:
        period = current_pay_period(pay_periods)
    details = filter_detail_records(records)
    return ComptimeOutputs(
        current_period_file=current_period_output(period),
        daily_rows=project_daily_rows(details, period),
        counter_rows=build_counter_rows(
            details,
            run_timestamp=run_timestamp,
            process_name=process_name,
        ),
        notification=build_comptime_notification(
            details,
            period,
            repository_service_name=repository_service_name,
        ),
    )


def comptime_write_plans(
    outputs: ComptimeOutputs,
) -> tuple[DataFrameWritePlan, ...]:
    return (
        DataFrameWritePlan(
            name="write_current_pay_period",
            dataframe=outputs.current_period_file,
            target="COMP_TIME_DATE_FILE",
            target_kind="file",
            operation="overwrite",
        ),
        DataFrameWritePlan(
            name="load_comp_time_daily",
            dataframe=outputs.daily_rows,
            target="COMP_TIME_DAILY_TBL",
            target_kind="table",
            operation="append",
            depends_on=("write_current_pay_period",),
        ),
        DataFrameWritePlan(
            name="append_comptime_counter",
            dataframe=outputs.counter_rows,
            target="COUNTER_TBL",
            target_kind="table",
            operation="append",
            depends_on=("load_comp_time_daily",),
        ),
        DataFrameWritePlan(
            name="write_comptime_notification",
            dataframe=outputs.notification,
            target="COMPTIME_MESSAGE_FILE",
            target_kind="file",
            operation="overwrite",
            depends_on=("append_comptime_counter",),
        ),
    )
