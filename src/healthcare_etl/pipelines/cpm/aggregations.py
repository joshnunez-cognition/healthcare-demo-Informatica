from __future__ import annotations

import re
from collections.abc import Callable, Sequence

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

SQL_KEYWORDS = {
    "AND",
    "AS",
    "DOUBLE",
    "FALSE",
    "IN",
    "IS",
    "NOT",
    "NULL",
    "OR",
    "TRUE",
}
SQL_FUNCTIONS = {
    "COALESCE",
    "ISNULL",
    "IS_NUMBER",
    "LENGTH",
    "LTRIM",
    "RTRIM",
    "SUBSTR",
    "TO_DECIMAL",
    "TRIM",
    "UPPER",
}


def aggregate_from_rules(
    records: DataFrame,
    group_by: Sequence[str],
    rules: Sequence[tuple[str, str]],
) -> DataFrame:
    active_groups = [name for name in group_by if name in records.columns]
    if not active_groups:
        raise ValueError("No Informatica group-by columns are present")
    unique_rules = dict(rules)
    aggregations = [
        _aggregation(name, expression, records.columns)
        for name, expression in unique_rules.items()
        if name not in active_groups
    ]
    return records.groupBy(*active_groups).agg(*aggregations)


def _aggregation(name: str, expression: str, columns: Sequence[str]) -> Column:
    active = _strip_comments(expression).strip()
    calls = _aggregate_calls(active)
    if not calls:
        return _constant_or_first(name, active, columns)
    function, body, end = calls[-1]
    arguments = _split_arguments(body)
    if function == "COUNT":
        condition = arguments[1] if len(arguments) > 1 else "TRUE"
        return F.sum(F.when(_condition(condition, columns), 1).otherwise(0)).alias(name)
    value = arguments[0]
    condition = arguments[1] if len(arguments) > 1 else "TRUE"
    if not _references_available(value, columns) or not _references_available(condition, columns):
        return _default(name, active)
    selected = F.when(_condition(condition, columns), F.expr(_translate_functions(value)))
    if function == "SUM":
        result = F.sum(selected)
    elif function == "FIRST":
        result = F.first(selected, ignorenulls=True)
    else:
        result = F.last(selected, ignorenulls=True)
    suffix = active[end : end + 12].replace(" ", "")
    if suffix.startswith("*-1"):
        result = result * -1
    return F.coalesce(result, _default_value(active)).alias(name)


def _constant_or_first(name: str, expression: str, columns: Sequence[str]) -> Column:
    compact = expression.strip()
    if compact in columns:
        return F.first(F.col(compact), ignorenulls=True).alias(name)
    if re.fullmatch(r"'[^']*'", compact):
        return F.lit(compact[1:-1]).alias(name)
    if re.fullmatch(r"-?\d+(?:\.\d+)?", compact):
        return F.lit(float(compact) if "." in compact else int(compact)).alias(name)
    return _default(name, expression)


def _default(name: str, expression: str) -> Column:
    return _default_value(expression).alias(name)


def _default_value(expression: str) -> Column:
    if re.search(r",\s*'\s*'\s*\)\s*$", expression):
        return F.lit(" ")
    if re.search(r",\s*NULL\s*\)\s*$", expression, re.IGNORECASE):
        return F.lit(None)
    return F.lit(0)


def _condition(condition: str, columns: Sequence[str]) -> Column:
    if not _references_available(condition, columns):
        return F.lit(False)
    translated = _translate_functions(condition)
    return F.expr(translated)


def _references_available(expression: str, columns: Sequence[str]) -> bool:
    without_strings = re.sub(r"'[^']*'", "", expression)
    identifiers = set(re.findall(r"\b[A-Za-z_][A-Za-z0-9_]*\b", without_strings))
    required = identifiers - SQL_KEYWORDS - SQL_FUNCTIONS
    return required.issubset(set(columns))


def _translate_functions(expression: str) -> str:
    translated = expression
    translated = _replace_function(
        translated,
        "IN",
        lambda arguments: f"({arguments[0]} IN ({', '.join(arguments[1:])}))",
    )
    translated = _replace_function(
        translated,
        "ISNULL",
        lambda arguments: f"({arguments[0]} IS NULL)",
    )
    translated = re.sub(
        r"\bNOT\s+\(([^()]+)\s+IS\s+NULL\)",
        r"(\1 IS NOT NULL)",
        translated,
        flags=re.IGNORECASE,
    )
    translated = _replace_function(
        translated,
        "IS_SPACES",
        lambda arguments: f"(TRIM({arguments[0]}) = '')",
    )
    translated = _replace_function(
        translated,
        "IS_NUMBER",
        lambda arguments: f"(TRY_CAST({arguments[0]} AS DOUBLE) IS NOT NULL)",
    )
    translated = _replace_function(
        translated,
        "TO_DECIMAL",
        lambda arguments: f"CAST({arguments[0]} AS DECIMAL(38, {arguments[1]}))",
    )
    return translated


def _replace_function(
    expression: str,
    function: str,
    replacement: Callable[[list[str]], str],
) -> str:
    result = expression
    while True:
        separator = "" if function == "IN" else r"\s*"
        match = re.search(rf"\b{function}{separator}\(", result, re.IGNORECASE)
        if match is None:
            return result
        start = match.start()
        open_index = result.find("(", match.start())
        close_index = _matching_parenthesis(result, open_index)
        arguments = _split_arguments(result[open_index + 1 : close_index])
        result = result[:start] + replacement(arguments) + result[close_index + 1 :]


def _aggregate_calls(expression: str) -> list[tuple[str, str, int]]:
    calls: list[tuple[str, str, int]] = []
    for match in re.finditer(r"\b(SUM|FIRST|LAST|COUNT)\s*\(", expression, re.IGNORECASE):
        open_index = expression.find("(", match.start())
        close_index = _matching_parenthesis(expression, open_index)
        calls.append((match.group(1).upper(), expression[open_index + 1 : close_index], close_index + 1))
    return calls


def _matching_parenthesis(expression: str, open_index: int) -> int:
    depth = 0
    quoted = False
    for index in range(open_index, len(expression)):
        character = expression[index]
        if character == "'":
            quoted = not quoted
        elif not quoted and character == "(":
            depth += 1
        elif not quoted and character == ")":
            depth -= 1
            if depth == 0:
                return index
    raise ValueError(f"Unbalanced Informatica expression: {expression}")


def _split_arguments(expression: str) -> list[str]:
    arguments: list[str] = []
    start = 0
    depth = 0
    quoted = False
    for index, character in enumerate(expression):
        if character == "'":
            quoted = not quoted
        elif not quoted and character == "(":
            depth += 1
        elif not quoted and character == ")":
            depth -= 1
        elif not quoted and character == "," and depth == 0:
            arguments.append(expression[start:index].strip())
            start = index + 1
    arguments.append(expression[start:].strip())
    return arguments


def _strip_comments(expression: str) -> str:
    return re.sub(r"--[^\r\n]*", "", expression)
