from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass

from .generated_specs import AGENCY_XML_SPECS


@dataclass(frozen=True)
class TargetField:
    name: str
    datatype: str
    position: int
    width: int
    scale: int


@dataclass(frozen=True)
class AgencySpec:
    agency: str
    business_units: tuple[str, ...]
    organization_codes: tuple[str, ...]
    target_layout: tuple[TargetField, ...]
    header_layout: tuple[TargetField, ...]
    header_values: Mapping[str, str | int]
    expression_by_field: Mapping[str, str]
    target_binding_by_field: Mapping[str, Mapping[str, str]]
    include_header_in_count: bool
    sort_keys: tuple[str, ...] = ("DFAS_PSEUDO_SSN", "LINE_TYPE")


def _layout(agency: str, key: str) -> tuple[TargetField, ...]:
    return tuple(TargetField(**field) for field in AGENCY_XML_SPECS[agency][key])


def _expressions(agency: str) -> dict[str, str]:
    result: dict[str, str] = {}
    for item in AGENCY_XML_SPECS[agency]["expressions"]:
        field = item["field"]
        if field.startswith("o_"):
            result[field[2:]] = item["expression"]
    return result


def _target_bindings(agency: str) -> dict[str, Mapping[str, str]]:
    return dict(AGENCY_XML_SPECS[agency]["target_bindings"])


CDC = AgencySpec(
    agency="CDC",
    business_units=("CDC00", "ATSDR"),
    organization_codes=("ANC34", "ANC341", "ANC342", "ANC343", "ANC344", "ANC345"),
    target_layout=_layout("CDC", "target_layout"),
    header_layout=_layout("CDC", "header_layout"),
    header_values={
        "HDR_LNAME": "REGULAR",
        "HDR_LVII_NUMBER": 14,
        "LVIISITE_2": "21",
        "LVIISITE_3": "24",
        "LVIISITE_4": "25",
        "LVIISITE_5": "26",
        "LVIISITE_6": "44",
        "LVIISITE_7": "49",
        "LVIISITE_8": "92",
        "LVIISITE_9": " ",
        "LVIISITE_10": " ",
        "TAPE_NUMBER": "1",
    },
    expression_by_field=_expressions("CDC"),
    target_binding_by_field=_target_bindings("CDC"),
    include_header_in_count=True,
)

NIH = AgencySpec(
    agency="NIH",
    business_units=("NIH00",),
    organization_codes=(),
    target_layout=_layout("NIH", "target_layout"),
    header_layout=_layout("NIH", "header_layout"),
    header_values={
        "HDR_SOC_SEC": 0,
        "HDR_FNAME": " ",
        "HDR_INITIAL": " ",
        "HDR_LNAME": "REGULAR",
        "HDR_LVII_NUMBER": "15",
        "LVIISITE_1": "08",
        "LVIISITE_2": "10",
        "LVIISITE_3": "17",
        "LVIISITE_4": "39",
        "LVIISITE_5": "41",
        "LVIISITE_6": "46",
        "LVIISITE_7": "50",
        "LVIISITE_8": "51",
        "LVIISITE_9": "90",
        "LVIISITE_10": "93",
        "TAPE_NUMBER": 1,
    },
    expression_by_field=_expressions("NIH"),
    target_binding_by_field=_target_bindings("NIH"),
    include_header_in_count=True,
)

OIG = AgencySpec(
    agency="OIG",
    business_units=("OIG00",),
    organization_codes=(),
    target_layout=_layout("OIG", "target_layout"),
    header_layout=(),
    header_values={},
    expression_by_field=_expressions("OIG"),
    target_binding_by_field=_target_bindings("OIG"),
    include_header_in_count=False,
)

AGENCY_SPECS = {spec.agency: spec for spec in (CDC, NIH, OIG)}


def get_agency_spec(agency: str) -> AgencySpec:
    try:
        return AGENCY_SPECS[agency.upper()]
    except KeyError as error:
        raise ValueError(f"Unsupported CPM agency: {agency}") from error
