from __future__ import annotations

import re
from dataclasses import dataclass
from decimal import Decimal

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

from .specs import AgencySpec, TargetField, get_agency_spec


@dataclass(frozen=True)
class AgencyExport:
    selected_pay_period: DataFrame
    data_rows: DataFrame
    header_rows: DataFrame
    output_rows: DataFrame
    counters: DataFrame
    message_metadata: DataFrame


def _column_or_default(
    dataframe: DataFrame, name: str, default: str | int | float | None = None
) -> Column:
    return F.col(name) if name in dataframe.columns else F.lit(default)


def resolve_pay_period(
    pay_periods: DataFrame,
    *,
    pay_period_year: int | None = None,
    pay_period_number: int | None = None,
) -> DataFrame:
    if (pay_period_year is None) != (pay_period_number is None):
        raise ValueError("pay_period_year and pay_period_number must be supplied together")

    periods = pay_periods.select(
        F.col("PP_END_YEAR").cast("int").alias("PP_END_YEAR"),
        F.col("PP_NUM").cast("int").alias("PP_NUM"),
        _column_or_default(pay_periods, "CURR_PP_FLAG", "").alias("CURR_PP_FLAG"),
    )
    if pay_period_year is not None:
        periods = periods.where(
            (F.col("PP_END_YEAR") == F.lit(pay_period_year))
            & (F.col("PP_NUM") == F.lit(pay_period_number))
        )

    ordering = Window.orderBy(
        F.when(F.upper(F.trim(F.col("CURR_PP_FLAG"))) == "Y", 0).otherwise(1),
        F.col("PP_END_YEAR").desc(),
        F.col("PP_NUM").desc(),
    )
    return (
        periods.withColumn("_pay_period_rank", F.row_number().over(ordering))
        .where(F.col("_pay_period_rank") == 1)
        .select(
            "PP_END_YEAR",
            "PP_NUM",
            F.concat(
                F.col("PP_END_YEAR").cast("string"),
                F.lit("-"),
                F.lpad(F.col("PP_NUM").cast("string"), 2, "0"),
            ).alias("pay_period"),
        )
    )


def filter_agency_employees(
    employees: DataFrame, selected_pay_period: DataFrame, spec: AgencySpec
) -> DataFrame:
    joined = employees.join(
        F.broadcast(selected_pay_period),
        on=["PP_END_YEAR", "PP_NUM"],
        how="inner",
    )
    pool_filter = _column_or_default(joined, "MP_POOL_DES", "") == F.lit(" ")
    business_filter = _column_or_default(joined, "BUSINESS_UNIT", "").isin(
        *spec.business_units
    )
    if spec.organization_codes:
        organization_filter = F.trim(
            _column_or_default(joined, "ORG_CDE", "")
        ).isin(*spec.organization_codes)
        agency_filter = business_filter | organization_filter
    else:
        agency_filter = business_filter
    return joined.where(pool_filter & agency_filter)


def _date_mmddyy(dataframe: DataFrame, source: str) -> Column:
    value = F.lpad(_column_or_default(dataframe, source, 0).cast("string"), 8, "0")
    return F.concat(
        F.substring(value, 1, 2),
        F.substring(value, 3, 2),
        F.substring(value, 7, 2),
    ).cast("long")


def _concat_columns(dataframe: DataFrame, names: tuple[str, ...]) -> Column:
    return F.concat(
        *[F.coalesce(_column_or_default(dataframe, name, ""), F.lit("")) for name in names]
    )


def _constant_expression(expression: str) -> Column | None:
    numeric_match = re.fullmatch(r"\s*(-?\d+(?:\.\d+)?)\s*", expression)
    if numeric_match:
        return F.lit(Decimal(numeric_match.group(1)))
    quoted_match = re.fullmatch(r"\s*'([^']*)'\s*", expression)
    if quoted_match:
        return F.lit(quoted_match.group(1))
    return None


def _target_default(field: TargetField) -> Column:
    return F.lit(" " if field.datatype.upper() == "CHAR" else 0)


def _oig_expression(
    dataframe: DataFrame, spec: AgencySpec, field: TargetField
) -> Column:
    name = field.name
    source_name = name[2:]
    binding = spec.target_binding_by_field.get(name, {})
    if not binding:
        return _target_default(field)
    expression = binding.get("expression", "")
    constant = _constant_expression(expression)
    if constant is not None:
        return constant
    if source_name == "ORG_CDE":
        return _concat_columns(
            dataframe,
            (
                "ORG_P01",
                "ORG_P2",
                "ORG_P3",
                "ORG_P4",
                "ORG_P5",
                "ORG_P6",
                "ORG_P7",
                "ORG_P8",
                "ORG_P9",
                "ORG_PX",
                "ORG_P11",
            ),
        )
    suffix_match = re.fullmatch(r"(.+)_(INT|PT|DEC|SIGN)", source_name)
    if suffix_match:
        source_name, part = suffix_match.groups()
        source = _column_or_default(dataframe, source_name, 0).cast("decimal(38,10)")
        absolute = F.abs(source)
        integer = F.floor(absolute)
        if part == "INT":
            return integer
        if part == "PT":
            return F.lit(".")
        if part == "DEC":
            return (absolute - integer).cast("decimal(20,10)")
        return F.when(source < 0, "-").otherwise("+")
    abs_match = re.search(r"ABS\((?:TRUNC\()?([A-Z0-9_]+)", expression)
    if abs_match:
        value = F.abs(_column_or_default(dataframe, abs_match.group(1), 0))
        return F.floor(value) if "TRUNC" in expression else value
    bound_source = binding.get("source_field", source_name)
    return _column_or_default(dataframe, bound_source, None)


def _standard_expression(
    dataframe: DataFrame, spec: AgencySpec, field: TargetField
) -> Column:
    name = field.name
    binding = spec.target_binding_by_field.get(name, {})
    if not binding:
        return _target_default(field)
    expression = binding.get("expression", spec.expression_by_field.get(name, ""))

    concatenations = {
        "JOB_LOC_CDE": ("ST_CONT_LOC", "CITY_LOC", "CTY_CTRY_LOC"),
        "CAN": ("CAN_FY", "CAN_AGCY", "CAN_AP", "CAN_AGCY_ACCT_CDE"),
        "ORG_CDE": (
            "ORG_P01",
            "ORG_P2",
            "ORG_P3",
            "ORG_P4",
            "ORG_P5",
            "ORG_P6",
            "ORG_P7",
            "ORG_P8",
            "ORG_P9",
            "ORG_PX",
            "ORG_P11",
        ),
        "PAY_PLAN": ("POSITION_1", "POSITION_2"),
        "HLTH_ENROL_CDE": ("HLTH_ENROL_CDE_1_2", "HLTH_ENROL_CDE_3"),
    }
    if name in concatenations:
        return _concat_columns(dataframe, concatenations[name])

    if name in {
        "DATE_BIRTH",
        "FS_DATE",
        "EOD_DATE",
        "SEP_DATE",
        "PSI_START_DATE",
        "PROB_DTE",
        "TSPA_STATUS_CODE_DTE",
        "TSPA_SCD",
    } and ("SUBSTR" in expression or spec.agency in {"CDC", "NIH"}):
        return _date_mmddyy(dataframe, name)

    if name == "CAR_SERV_DTE" and "SUBSTR" in expression:
        value = F.lpad(_column_or_default(dataframe, name, 0).cast("string"), 16, "0")
        return F.concat(
            F.substring(value, 9, 2),
            F.substring(value, 11, 2),
            F.substring(value, 15, 2),
        ).cast("long")

    if name == "FED_RETIRE_1":
        return F.substring(_column_or_default(dataframe, "FED_RETIRE_CDE", ""), 1, 1)
    if name == "FED_RETIRE_2":
        return F.substring(_column_or_default(dataframe, "FED_RETIRE_CDE", ""), 2, 1)

    if name in {"CPP_LUMPSUM_LVPY", "YTD_LSL_PAY", "CPP_ST_TAX_GROSS"}:
        source = _column_or_default(dataframe, name, 0).cast("decimal(38,2)")
        absolute = F.abs(source)
        wrapped = F.when(
            absolute > F.lit(Decimal("99999.99")),
            F.pmod(absolute, F.lit(100000)),
        ).otherwise(absolute)
        if spec.agency == "NIH":
            return F.when(source < 0, -wrapped).otherwise(wrapped)
        return wrapped

    if name == "ALT_1_INST_AC_NO":
        return F.concat(
            F.lpad(_column_or_default(dataframe, "ALT_1_ROUTE_ID", 0).cast("string"), 8, "0"),
            F.lpad(_column_or_default(dataframe, "ALT_1_ROUTE_DIGIT", 0).cast("string"), 1, "0"),
        )
    if name == "ALT_2_INST_ACCT_NO":
        return F.concat(
            F.lpad(_column_or_default(dataframe, "ALT_2_ROUTE_ID", 0).cast("string"), 8, "0"),
            F.lpad(_column_or_default(dataframe, "ALT_2_ROUTE_DIGIT", 0).cast("string"), 1, "0"),
        )

    if spec.agency == "NIH" and name == "FED_TAX_MAR_STAT":
        return F.coalesce(
            F.create_map(
                F.lit("F"),
                F.lit("6"),
                F.lit("M"),
                F.lit("4"),
                F.lit("S"),
                F.lit("2"),
            )[_column_or_default(dataframe, name, "")],
            F.lit("0"),
        )
    if spec.agency == "NIH" and name == "ST_TAX_MAR_STAT":
        mapping = {
            "D": "4",
            "E": "5",
            "F": "6",
            "H": "8",
            "M": "4",
            "N": "5",
            "O": "6",
            "S": "2",
            "T": "3",
            "W": "6",
            "X": "7",
            "Y": "8",
            "Z": "9",
        }
        entries = [item for pair in mapping.items() for item in (F.lit(pair[0]), F.lit(pair[1]))]
        return F.coalesce(
            F.create_map(*entries)[_column_or_default(dataframe, name, "")],
            F.lit("0"),
        )

    sign_match = re.search(r"SIGN\(([A-Z0-9_]+)\)", expression)
    if sign_match:
        source = _column_or_default(dataframe, sign_match.group(1), 0)
        return F.when(source.cast("decimal(38,10)") < 0, "-").otherwise("+")

    abs_match = re.search(r"ABS\((?:TRUNC\()?([A-Z0-9_]+)", expression)
    if abs_match:
        value = F.abs(_column_or_default(dataframe, abs_match.group(1), 0))
        return F.floor(value) if "TRUNC" in expression else value

    constant_match = re.fullmatch(r"\s*'([^']*)'\s*", expression)
    if constant_match:
        return F.lit(constant_match.group(1))

    if name.startswith(("FILLER", "EMPTY")) or name in {"NOTHING", "FIL_POS_CDE"}:
        return F.lit(" " if field.datatype.upper() == "CHAR" else 0)
    return _column_or_default(dataframe, name, None)


def _field_expression(
    dataframe: DataFrame, spec: AgencySpec, field: TargetField
) -> Column:
    if spec.agency == "OIG":
        return _oig_expression(dataframe, spec, field)
    return _standard_expression(dataframe, spec, field)


def _format_field(field: TargetField) -> Column:
    value = F.col(field.name)
    datatype = field.datatype.upper()
    if datatype == "CHAR":
        return F.rpad(F.substring(F.coalesce(value.cast("string"), F.lit("")), 1, field.width), field.width, " ")

    numeric = F.coalesce(value.cast("decimal(38,10)"), F.lit(0))
    scaled = F.bround(F.abs(numeric) * F.lit(10**field.scale), 0).cast("long")
    digits = F.lpad(scaled.cast("string"), field.width, "0")
    if datatype == "ZONED":
        return F.when(numeric < 0, F.concat(F.lit("-"), F.substring(digits, 2, field.width - 1))).otherwise(digits)
    return digits


def build_data_rows(filtered: DataFrame, spec: AgencySpec) -> DataFrame:
    source_columns = sorted(filtered.columns)
    stable_hash = F.sha2(
        F.to_json(
            F.struct(
                *[
                    F.coalesce(F.col(name).cast("string"), F.lit("")).alias(name)
                    for name in source_columns
                ]
            )
        ),
        256,
    )
    order_columns = [
        _column_or_default(filtered, key, "").asc_nulls_last() for key in spec.sort_keys
    ]
    ordered = filtered.withColumn(
        "_data_sequence",
        F.row_number().over(Window.orderBy(*order_columns, stable_hash)),
    )
    projected = ordered.select(
        "_data_sequence",
        *[
            _field_expression(ordered, spec, field).alias(field.name)
            for field in spec.target_layout
        ],
    )
    record = F.concat(*[_format_field(field) for field in spec.target_layout])
    return projected.withColumn("record", record).withColumnRenamed(
        "_data_sequence", "sequence"
    )


def build_header_rows(selected_pay_period: DataFrame, spec: AgencySpec) -> DataFrame:
    if not spec.header_layout:
        return selected_pay_period.where(F.lit(False)).select(
            F.lit("header").alias("row_kind"),
            F.lit(0).cast("int").alias("sequence"),
            F.lit("").alias("record"),
        )

    fields: list[Column] = []
    for field in spec.header_layout:
        if field.name == "HDR_PP_NUMBER":
            value = F.lpad(F.col("PP_NUM").cast("string"), 2, "0")
        else:
            value = F.lit(spec.header_values.get(field.name))
        fields.append(value.alias(field.name))
    header = selected_pay_period.select(*fields)
    record = F.concat(*[_format_field(field) for field in spec.header_layout])
    return header.select(
        F.lit("header").alias("row_kind"),
        F.lit(0).cast("int").alias("sequence"),
        record.alias("record"),
    )


def build_counters(data_rows: DataFrame, spec: AgencySpec) -> DataFrame:
    header_count = 1 if spec.header_layout else 0
    return data_rows.agg(F.count(F.lit(1)).cast("long").alias("data_count")).select(
        F.col("data_count"),
        F.lit(header_count).cast("long").alias("header_count"),
        (F.col("data_count") + F.lit(header_count)).cast("long").alias("output_count"),
    )


def build_message_metadata(
    counters: DataFrame,
    selected_pay_period: DataFrame,
    spec: AgencySpec,
    *,
    environment: str = "",
) -> DataFrame:
    prefix = f"{environment.rstrip(': ')}: " if environment.strip() else ""
    return selected_pay_period.crossJoin(counters).select(
        F.lit(spec.agency).alias("agency"),
        "PP_END_YEAR",
        "PP_NUM",
        "pay_period",
        "data_count",
        "header_count",
        "output_count",
        F.concat(
            F.lit(f"{prefix}CPM {spec.agency} Process Completed Successfully for: "),
            F.col("pay_period"),
        ).alias("subject"),
        F.concat(
            F.lit(f"Total number of CPM {spec.agency} records loaded is: "),
            F.col("output_count").cast("string"),
        ).alias("message"),
    )


def build_agency_export(
    employees: DataFrame,
    pay_periods: DataFrame,
    agency: str,
    *,
    pay_period_year: int | None = None,
    pay_period_number: int | None = None,
    environment: str = "",
) -> AgencyExport:
    spec = get_agency_spec(agency)
    selected_pay_period = resolve_pay_period(
        pay_periods,
        pay_period_year=pay_period_year,
        pay_period_number=pay_period_number,
    )
    filtered = filter_agency_employees(employees, selected_pay_period, spec)
    data_rows = build_data_rows(filtered, spec)
    header_rows = build_header_rows(selected_pay_period, spec)
    output_rows = header_rows.unionByName(
        data_rows.select(
            F.lit("data").alias("row_kind"),
            "sequence",
            "record",
        )
    ).orderBy("sequence", "row_kind")
    counters = build_counters(data_rows, spec)
    message_metadata = build_message_metadata(
        counters,
        selected_pay_period,
        spec,
        environment=environment,
    )
    return AgencyExport(
        selected_pay_period=selected_pay_period,
        data_rows=data_rows,
        header_rows=header_rows,
        output_rows=output_rows,
        counters=counters,
        message_metadata=message_metadata,
    )
