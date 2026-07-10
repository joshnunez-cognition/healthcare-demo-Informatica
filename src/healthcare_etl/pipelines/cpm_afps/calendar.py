"""Pay-period / calendar selection.

Covers:
  * ``m_CPM_AFPS_0010_Set_CPM_Calendar``
  * ``m_CPM_AFPS_0025_Set_Pay_Calendar``

Both mappings resolve which pay period the run should process.  In PowerCenter
this is driven by the ``$$MAP_PP_END_YEAR`` / ``$$MAP_PP_NUM`` mapping variables:

  * when both are blank the run defaults to the *current* pay period, i.e. the
    ``PAY_PERIOD`` row flagged ``CURR_PP_FLAG = 'Y'`` (``exp_Set_Parameters`` /
    ``lkp_Current_Pay_Period``);
  * otherwise the supplied values are used, and ``exp_Validate_Parameters``
    ``ABORT``s the session when they are not numeric.

The resolved period is emitted as ``o_CPM_PAY_PERIOD`` =
``PP_END_YEAR || '-' || LPAD(PP_NUM, 2, '0')``.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Optional

from pyspark.sql import DataFrame, Row
from pyspark.sql import functions as F


class PayPeriodAbort(ValueError):
    """Raised in place of the Informatica ``ABORT()`` call in exp_Validate_Parameters."""


@dataclass(frozen=True)
class PayPeriodSelection:
    """Resolved calendar for the run (mirrors the SETVARIABLE outputs)."""

    pp_end_year: int
    pp_num: int
    defaulted_to_current: bool

    @property
    def cpm_pay_period(self) -> str:
        """``o_CPM_PAY_PERIOD`` = ``YEAR-NN``."""
        return f"{self.pp_end_year}-{self.pp_num:02d}"

    @property
    def pp_year_num(self) -> str:
        """``$$MAP_PP_YEAR_NUM`` = ``PARAM_PP_END_YEAR || PARAM_PP_NUM``."""
        return f"{self.pp_end_year}{self.pp_num:02d}"


def _blank(value: Optional[str]) -> bool:
    return value is None or str(value).strip() == ""


def _is_number(value: str) -> bool:
    try:
        int(str(value).strip())
        return True
    except (TypeError, ValueError):
        return False


def resolve_pay_period(
    pay_period: DataFrame,
    param_pp_end_year: Optional[str] = None,
    param_pp_num: Optional[str] = None,
) -> PayPeriodSelection:
    """Resolve the pay period to process.

    Parameters
    ----------
    pay_period:
        ``PAY_PERIOD`` source rows (needs ``PP_END_YEAR``, ``PP_NUM`` and
        ``CURR_PP_FLAG``).
    param_pp_end_year, param_pp_num:
        The ``$$MAP_*`` overrides; ``None``/blank means "use current period".
    """
    default_to_current = _blank(param_pp_end_year) and _blank(param_pp_num)

    if default_to_current:
        current = (
            pay_period.filter(F.upper(F.col("CURR_PP_FLAG")) == F.lit("Y"))
            .select("PP_END_YEAR", "PP_NUM")
            .orderBy(F.col("PP_END_YEAR").desc(), F.col("PP_NUM").desc())
            .head(1)
        )
        if not current:
            raise PayPeriodAbort(
                "!!!! No current pay period (CURR_PP_FLAG='Y') found in PAY_PERIOD"
            )
        row: Row = current[0]
        return PayPeriodSelection(int(row["PP_END_YEAR"]), int(row["PP_NUM"]), True)

    if not _is_number(param_pp_end_year):
        raise PayPeriodAbort(
            f"!!!! The value : {param_pp_end_year} is not a valid pay period year"
        )
    if not _is_number(param_pp_num):
        raise PayPeriodAbort(
            f"!!!! The value : {param_pp_num} is not a valid pay period number"
        )

    return PayPeriodSelection(
        int(str(param_pp_end_year).strip()), int(str(param_pp_num).strip()), False
    )


def calendar_output(spark, selection: PayPeriodSelection) -> DataFrame:
    """One-row calendar DataFrame written to ``CPM_AFPS_PAY_PERIOD_CAL_FILE``."""
    return spark.createDataFrame(
        [Row(CPM_PAY_PERIOD=selection.cpm_pay_period)]
    )
