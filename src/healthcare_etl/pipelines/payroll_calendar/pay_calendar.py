from dataclasses import dataclass
from datetime import date

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from .write_plan import DataFrameWritePlan


PAY_PERIOD_KEYS = ("PP_NUM", "PP_END_YEAR")
CURRENT_FLAG = "Y"


class PayCalendarError(ValueError):
    pass


class CurrentPayPeriodError(PayCalendarError):
    pass


class PeriodSelectionError(PayCalendarError):
    pass


@dataclass(frozen=True)
class PayCalendarOutputs:
    reset_updates: DataFrame
    set_updates: DataFrame
    updated_pay_periods: DataFrame
    verification: DataFrame
    notification: DataFrame


def _require_exactly_one(periods: DataFrame, context: str) -> DataFrame:
    count = periods.limit(2).count()
    if count == 0:
        raise CurrentPayPeriodError(f"No {context} pay period was found.")
    if count > 1:
        raise CurrentPayPeriodError(f"More than one {context} pay period was found.")
    return periods


def _override_filter(pp_num: int | None, pp_end_year: int | None) -> Column | None:
    if pp_num is None and pp_end_year is None:
        return None
    if pp_num is None or pp_end_year is None:
        raise PeriodSelectionError(
            "A pay-period override requires both pp_num and pp_end_year."
        )
    return (F.col("PP_NUM") == F.lit(pp_num)) & (
        F.col("PP_END_YEAR") == F.lit(pp_end_year)
    )


def _as_of_date(value: date | str | None) -> Column:
    if isinstance(value, date):
        return F.lit(value.isoformat()).cast("date")
    if isinstance(value, str):
        return F.lit(value).cast("date")
    return F.current_date()


def current_pay_period(pay_periods: DataFrame) -> DataFrame:
    current = pay_periods.filter(F.col("CURR_PP_FLAG") == F.lit(CURRENT_FLAG))
    return _require_exactly_one(current, "current")


def select_pay_period(
    pay_periods: DataFrame,
    *,
    pp_num: int | None = None,
    pp_end_year: int | None = None,
    as_of_date: date | str | None = None,
) -> DataFrame:
    override = _override_filter(pp_num, pp_end_year)
    if override is not None and as_of_date is not None:
        raise PeriodSelectionError(
            "Use either a pay-period override or as_of_date, not both."
        )

    if override is not None:
        selected = pay_periods.filter(override)
        context = "overridden"
    else:
        effective_date = _as_of_date(as_of_date)
        selected = pay_periods.filter(
            (F.to_date(F.col("PP_START_DTE")) <= effective_date)
            & (F.to_date(F.col("PP_END_DTE")) >= effective_date)
        )
        context = "date-matched"
    return _require_exactly_one(selected, context)


def reset_current_period(pay_periods: DataFrame) -> DataFrame:
    return pay_periods.withColumn(
        "CURR_PP_FLAG",
        F.when(
            F.col("CURR_PP_FLAG") == F.lit(CURRENT_FLAG),
            F.lit(None).cast("string"),
        ).otherwise(F.col("CURR_PP_FLAG")),
    )


def reset_update_rows(pay_periods: DataFrame) -> DataFrame:
    return pay_periods.filter(
        F.col("CURR_PP_FLAG") == F.lit(CURRENT_FLAG)
    ).select(
        *PAY_PERIOD_KEYS,
        F.lit(None).cast("string").alias("CURR_PP_FLAG"),
    )


def set_current_period(
    pay_periods: DataFrame,
    *,
    pp_num: int | None = None,
    pp_end_year: int | None = None,
    as_of_date: date | str | None = None,
) -> DataFrame:
    selected = select_pay_period(
        pay_periods,
        pp_num=pp_num,
        pp_end_year=pp_end_year,
        as_of_date=as_of_date,
    ).select(*PAY_PERIOD_KEYS)
    selected_row = selected.first()
    selected_filter = (F.col("PP_NUM") == F.lit(selected_row["PP_NUM"])) & (
        F.col("PP_END_YEAR") == F.lit(selected_row["PP_END_YEAR"])
    )
    return pay_periods.withColumn(
        "CURR_PP_FLAG",
        F.when(selected_filter, F.lit(CURRENT_FLAG))
        .when(
            F.col("CURR_PP_FLAG") == F.lit(CURRENT_FLAG),
            F.lit(None).cast("string"),
        )
        .otherwise(F.col("CURR_PP_FLAG")),
    )


def set_update_rows(updated_pay_periods: DataFrame) -> DataFrame:
    return current_pay_period(updated_pay_periods).select(
        *PAY_PERIOD_KEYS,
        F.col("CURR_PP_FLAG"),
    )


def verification_metadata(pay_periods: DataFrame) -> DataFrame:
    current = current_pay_period(pay_periods)
    return current.select(
        F.lit("!!!! Current flag has been properly set").alias("SUBJECT"),
        F.col("PP_END_YEAR"),
        F.col("PP_NUM"),
    )


def _environment_prefix(repository_service_name: str) -> str | None:
    prefix = repository_service_name[:4]
    return {
        "Dev_": "Dev: ",
        "Test": "Test: ",
        "Prod": "Prod: ",
    }.get(prefix)


def notification_metadata(
    pay_periods: DataFrame,
    *,
    repository_service_name: str,
) -> DataFrame:
    current = current_pay_period(pay_periods)
    environment = _environment_prefix(repository_service_name)
    subject_prefix = environment or ""
    pp_num = F.lpad(F.col("PP_NUM").cast("string"), 2, "0")
    return current.select(
        F.concat(
            F.lit(subject_prefix),
            F.lit("Pay Calendar Process Completed Successfully for: "),
            F.col("PP_END_YEAR").cast("string"),
            F.lit("-"),
            pp_num,
        ).alias("SUBJECT"),
        F.concat(
            F.lit("Current Pay Period = "),
            pp_num,
            F.lit("\nBegin Date         = "),
            F.date_format(F.col("PP_START_DTE"), "MM/dd/yyyy"),
            F.lit("\nEnd Date           = "),
            F.date_format(F.col("PP_END_DTE"), "MM/dd/yyyy"),
        ).alias("MESSAGE"),
    )


def build_pay_calendar_outputs(
    pay_periods: DataFrame,
    *,
    repository_service_name: str,
    pp_num: int | None = None,
    pp_end_year: int | None = None,
    as_of_date: date | str | None = None,
) -> PayCalendarOutputs:
    updated = set_current_period(
        pay_periods,
        pp_num=pp_num,
        pp_end_year=pp_end_year,
        as_of_date=as_of_date,
    )
    return PayCalendarOutputs(
        reset_updates=reset_update_rows(pay_periods),
        set_updates=set_update_rows(updated),
        updated_pay_periods=updated,
        verification=verification_metadata(updated),
        notification=notification_metadata(
            updated,
            repository_service_name=repository_service_name,
        ),
    )


def pay_calendar_write_plans(
    outputs: PayCalendarOutputs,
) -> tuple[DataFrameWritePlan, ...]:
    return (
        DataFrameWritePlan(
            name="reset_current_pay_period",
            dataframe=outputs.reset_updates,
            target="PAY_PERIOD",
            target_kind="table",
            operation="update",
            key_columns=PAY_PERIOD_KEYS,
            update_columns=("CURR_PP_FLAG",),
        ),
        DataFrameWritePlan(
            name="set_current_pay_period",
            dataframe=outputs.set_updates,
            target="PAY_PERIOD",
            target_kind="table",
            operation="update",
            key_columns=PAY_PERIOD_KEYS,
            update_columns=("CURR_PP_FLAG",),
            depends_on=("reset_current_pay_period",),
        ),
        DataFrameWritePlan(
            name="verify_current_pay_period",
            dataframe=outputs.verification.select("SUBJECT"),
            target="PAY_PERIOD_VERIFY_FILE",
            target_kind="file",
            operation="overwrite",
            depends_on=("set_current_pay_period",),
        ),
        DataFrameWritePlan(
            name="write_pay_calendar_notification",
            dataframe=outputs.notification,
            target="PAY_PERIOD_MESSAGE_FILE",
            target_kind="file",
            operation="overwrite",
            depends_on=("verify_current_pay_period",),
        ),
    )
