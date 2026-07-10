from __future__ import annotations

import argparse
import pprint
import xml.etree.ElementTree as ET
from pathlib import Path


WORKFLOWS = {
    "CDC": {
        "xml": "CPM_CDC",
        "mapping": "m_CPM_CDC_Load_CPM_CDC_Data_File",
        "target": "cdcskel_WS_PAY_OUT_REC",
        "header_target": "cdchdr_WS_CDC_HDR",
    },
    "NIH": {
        "xml": "CPM_NIH",
        "mapping": "m_CPM_NIH_Load_CPM_NIH_Data_File",
        "target": "nihtest_NIH_PAYROLL_MASTER",
        "header_target": "nihhdr_WS_NIH_HDR",
    },
    "OIG": {
        "xml": "CPM_OIG",
        "mapping": "m_CPM_OIG_Load_CPM_OIG_File",
        "target": "oigsgndec_SKPAYROLL_MASTER",
        "header_target": None,
    },
}


def _attributes(element: ET.Element, names: tuple[str, ...]) -> dict[str, str]:
    return {name.lower(): element.get(name, "") for name in names}


def _target_layout(root: ET.Element, target_name: str) -> tuple[dict[str, object], ...]:
    target = next(item for item in root.iter("TARGET") if item.get("NAME") == target_name)
    return tuple(
        {
            **_attributes(field, ("NAME", "DATATYPE")),
            "position": int(field.get("FIELDNUMBER", "0")),
            "width": int(field.get("PRECISION", "0")),
            "scale": int(field.get("SCALE", "0")),
        }
        for field in target.findall("TARGETFIELD")
    )


def _source_layout(root: ET.Element) -> tuple[dict[str, object], ...]:
    source = next(item for item in root.iter("SOURCE") if item.get("NAME") == "CPM_NEWPAY_TBL")
    return tuple(
        {
            **_attributes(field, ("NAME", "DATATYPE")),
            "position": int(field.get("FIELDNUMBER", "0")),
            "precision": int(field.get("PRECISION", "0")),
            "scale": int(field.get("SCALE", "0")),
        }
        for field in source.findall("SOURCEFIELD")
    )


def _mapping_expressions(
    root: ET.Element, mapping_name: str
) -> tuple[dict[str, str], ...]:
    mapping = next(item for item in root.iter("MAPPING") if item.get("NAME") == mapping_name)
    expressions: list[dict[str, str]] = []
    for transformation in mapping.findall("TRANSFORMATION"):
        for attribute in transformation.findall("TABLEATTRIBUTE"):
            if attribute.get("NAME") in {"Source Filter", "User Defined Join"} and attribute.get(
                "VALUE"
            ):
                expressions.append(
                    {
                        "transformation": transformation.get("NAME", ""),
                        "field": attribute.get("NAME", ""),
                        "port_type": "TABLEATTRIBUTE",
                        "expression": attribute.get("VALUE", ""),
                    }
                )
        for field in transformation.findall("TRANSFORMFIELD"):
            expression = field.get("EXPRESSION", "")
            if expression and expression != field.get("NAME"):
                expressions.append(
                    {
                        "transformation": transformation.get("NAME", ""),
                        "field": field.get("NAME", ""),
                        "port_type": field.get("PORTTYPE", ""),
                        "expression": expression,
                    }
                )
    return tuple(expressions)


def _target_bindings(
    root: ET.Element, mapping_name: str, target_name: str
) -> dict[str, dict[str, str]]:
    mapping = next(item for item in root.iter("MAPPING") if item.get("NAME") == mapping_name)
    transformations = {
        item.get("NAME", ""): {
            field.get("NAME", ""): field for field in item.findall("TRANSFORMFIELD")
        }
        for item in mapping.findall("TRANSFORMATION")
    }
    inbound = {
        (item.get("TOINSTANCE", ""), item.get("TOFIELD", "")): (
            item.get("FROMINSTANCE", ""),
            item.get("FROMFIELD", ""),
        )
        for item in mapping.findall("CONNECTOR")
    }

    def resolve(
        instance: str, field_name: str, visited: frozenset[tuple[str, str]]
    ) -> dict[str, str]:
        node = (instance, field_name)
        if node in visited:
            return {"source_field": field_name, "expression": field_name}
        field = transformations.get(instance, {}).get(field_name)
        expression = field.get("EXPRESSION", "") if field is not None else ""
        if expression and expression != field_name:
            variable = transformations.get(instance, {}).get(expression)
            if variable is not None and variable.get("EXPRESSION"):
                expression = variable.get("EXPRESSION", expression)
            return {
                "source_field": field_name.removeprefix("o_"),
                "expression": expression,
            }
        upstream = inbound.get(node)
        if upstream:
            return resolve(*upstream, visited | {node})
        return {"source_field": field_name.removeprefix("o_"), "expression": field_name}

    return {
        target_field: resolve(from_instance, from_field, frozenset())
        for (to_instance, target_field), (from_instance, from_field) in inbound.items()
        if to_instance == target_name
    }


def extract(xml_dir: Path) -> dict[str, dict[str, object]]:
    result: dict[str, dict[str, object]] = {}
    common_source: tuple[dict[str, object], ...] | None = None
    for agency, workflow in WORKFLOWS.items():
        root = ET.parse(xml_dir / workflow["xml"]).getroot()
        source_layout = _source_layout(root)
        if common_source is None:
            common_source = source_layout
        elif source_layout != common_source:
            raise ValueError(f"{agency} CPM_NEWPAY_TBL layout differs from the shared layout")
        result[agency] = {
            "target_layout": _target_layout(root, workflow["target"]),
            "header_layout": (
                _target_layout(root, workflow["header_target"])
                if workflow["header_target"]
                else ()
            ),
            "expressions": _mapping_expressions(root, workflow["mapping"]),
            "target_bindings": _target_bindings(
                root, workflow["mapping"], workflow["target"]
            ),
        }
    return {"CPM_SOURCE_LAYOUT": common_source or (), "AGENCY_XML_SPECS": result}


def render(specs: dict[str, object]) -> str:
    body = pprint.pformat(specs, width=100, sort_dicts=False)
    return (
        "from __future__ import annotations\n\n"
        "# Generated from XML/CPM_CDC, XML/CPM_NIH, and XML/CPM_OIG.\n"
        "# Regenerate with: python -m healthcare_etl.pipelines.cpm_agencies.extract_specs\n\n"
        f"_EXTRACTED = {body}\n\n"
        'CPM_SOURCE_LAYOUT = _EXTRACTED["CPM_SOURCE_LAYOUT"]\n'
        'AGENCY_XML_SPECS = _EXTRACTED["AGENCY_XML_SPECS"]\n'
    )


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--xml-dir", type=Path, default=Path("XML"))
    parser.add_argument(
        "--output",
        type=Path,
        default=Path(__file__).with_name("generated_specs.py"),
    )
    args = parser.parse_args()
    args.output.write_text(render(extract(args.xml_dir)), encoding="utf-8")


if __name__ == "__main__":
    main()
