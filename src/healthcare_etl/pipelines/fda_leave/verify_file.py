"""``m_0010_PM_FDA_Verify_File`` -- inbound file verification.

The session builds a file list with ``ls -1 tatran*`` and the mapping:

1. counts the number of matching files (``agg_Count_Number_of_Files``);
2. extracts the pay-period token embedded in the file name
   (``exp_Validate_Parameters``);
3. looks up the *current* pay period (``PAY_PERIOD.CURR_PP_FLAG='Y'``); and
4. ABORTs unless exactly one file exists whose embedded pay period matches the
   current one.

The abort logic is a pure function so it can be exercised without Spark.
"""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class VerifyResult:
    abort: bool
    message: str | None
    file_pay_period: str | None
    current_pay_period: str | None


def pay_period_from_filename(path: str) -> str | None:
    """Extract the ``YPP`` token from a TATRAN file name.

    Mirrors ``exp_Validate_Parameters``::

        v_POS_LAST_DIVIDER          = INSTR(name, '/', -1)
        v_FILE_NAME                 = SUBSTR(name, pos+1, 20)
        v_POS_PAY_PERIOD_FILE_NAME  = INSTR(file, 'P', -1)
        v_PAY_PERIOD_IN_FILE_NAME   = SUBSTR(file, pos+1, 3)

    The token is the last digit of the year followed by the 2-digit pay period
    (e.g. ``tatran.P914`` -> ``914`` => PP 14 of 2019).  Returns ``None`` when
    the token is not numeric.
    """
    file_name = path.rsplit("/", 1)[-1][:20]
    idx = file_name.rfind("P")
    if idx == -1:
        return None
    token = file_name[idx + 1 : idx + 4]
    return token if token.isdigit() and len(token) == 3 else None


def current_pay_period_token(curr_pp_end_year: int, curr_pp_num: int) -> str:
    """``SUBSTR(TO_CHAR(year), 4, 1) || LPAD(pp_num, 2, '0')`` -> ``YPP``."""
    return f"{str(curr_pp_end_year)[-1]}{curr_pp_num:02d}"


def verify_input_files(
    file_names: list[str],
    curr_pp_end_year: int,
    curr_pp_num: int,
) -> VerifyResult:
    """Return the abort decision produced by the mapping (see module docstring)."""
    current = current_pay_period_token(curr_pp_end_year, curr_pp_num)
    count = len(file_names)

    if count == 0:
        return VerifyResult(
            True,
            "!!!! There are no FDA TATRAN files ready for processing",
            None,
            current,
        )
    if count > 1:
        return VerifyResult(
            True,
            f"!!!! There are : {count} FDA TATRAN files. There should only be 1.",
            None,
            current,
        )

    file_pp = pay_period_from_filename(file_names[0])
    if file_pp != current:
        return VerifyResult(
            True,
            (
                f"!!!! The file named: {file_names[0].rsplit('/', 1)[-1]} does not "
                f"match the current pay period. {curr_pp_end_year}-{curr_pp_num:02d}"
            ),
            file_pp,
            current,
        )

    return VerifyResult(False, None, file_pp, current)
