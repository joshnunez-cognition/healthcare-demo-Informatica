"""``m_0020`` / ``m_0025`` -- resolve the CPM / pay calendar.

Both mappings resolve the effective pay period from the run parameters and
write a single-line ``YYYY-PP`` token to a pay-period file.  ``m_0025`` also
validates that CPM (paymaster) records exist for the resolved period and
aborts otherwise.
"""

from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F


@dataclass(frozen=True)
class ResolvedCalendar:
    pp_end_year: int
    pp_num: int
    default_to_current: bool
    param_exists: bool

    @property
    def pay_period_token(self) -> str:
        """``PARAM_PP_END_YEAR || '-' || LPAD(PARAM_PP_NUM, 2, '0')``."""
        return f"{self.pp_end_year}-{self.pp_num:02d}"


def _blank(value: str | None) -> bool:
    return value is None or value.strip() == ""


def resolve_pay_period(
    param_pp_end_year: str | None,
    param_pp_num: str | None,
    current_pp_end_year: int,
    current_pp_num: int,
    param_period_exists: bool,
) -> ResolvedCalendar:
    """Reproduce ``exp_Set_Parameters``' pay-period resolution.

    * When both parameters are blank -> default to the *current* pay period.
    * Otherwise, when the supplied period exists in ``PAY_PERIOD`` -> use it.
    """
    default_to_current = _blank(param_pp_end_year) and _blank(param_pp_num)
    if default_to_current:
        return ResolvedCalendar(current_pp_end_year, current_pp_num, True, param_period_exists)
    if param_period_exists:
        return ResolvedCalendar(
            int(str(param_pp_end_year).strip()),
            int(str(param_pp_num).strip()),
            False,
            True,
        )
    # Parameter supplied but not found in PAY_PERIOD: keep the requested value;
    # ``m_0025`` guards this via validate_cpm_records_exist().
    return ResolvedCalendar(
        int(str(param_pp_end_year).strip()),
        int(str(param_pp_num).strip()),
        False,
        False,
    )


def validate_cpm_records_exist(pseudo_ssn_found: bool, resolved: ResolvedCalendar) -> str | None:
    """``m_0025`` abort message when no CPM/paymaster rows exist for the period."""
    if not pseudo_ssn_found:
        return (
            "!!!! There were no CPM records found for this pay period: "
            f"{resolved.pay_period_token}"
        )
    return None


def build_pay_period_file(spark: SparkSession, resolved: ResolvedCalendar) -> DataFrame:
    """Single-row DataFrame with the ``CPM_PAY_PERIOD`` token written to file."""
    return spark.createDataFrame(
        [(resolved.pay_period_token,)], ["CPM_PAY_PERIOD"]
    ).select(F.col("CPM_PAY_PERIOD"))
