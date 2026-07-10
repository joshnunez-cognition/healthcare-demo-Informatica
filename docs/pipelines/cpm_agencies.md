# CPM agency exports

`healthcare_etl.pipelines.cpm_agencies` replaces the CDC, NIH, and OIG
PowerCenter workflows with one configurable PySpark engine. Transformations are
pure DataFrame plans; writing, transfer, and notification are adapter
boundaries and make no network calls.

## Extracted workflow contract

The committed `generated_specs.py` is generated from `XML/CPM_CDC`,
`XML/CPM_NIH`, and `XML/CPM_OIG`. It preserves the common
`CPM_NEWPAY_TBL` source layout, complete target/header layouts, source filters,
and non-identity Informatica expressions. Regenerate it from the repository
root with:

```bash
PYTHONPATH=src python -m healthcare_etl.pipelines.cpm_agencies.extract_specs
```

| Agency | Employee selection | Data target | Fields | Header |
| --- | --- | --- | ---: | --- |
| CDC | blank `MP_POOL_DES` and (`BUSINESS_UNIT` in `CDC00`, `ATSDR` or trimmed `ORG_CDE` in `ANC34`-`ANC345`) | `cdcskel_WS_PAY_OUT_REC` | 736 | `cdchdr_WS_CDC_HDR` |
| NIH | blank `MP_POOL_DES` and `BUSINESS_UNIT = NIH00` | `nihtest_NIH_PAYROLL_MASTER` | 534 | `nihhdr_WS_NIH_HDR` |
| OIG | blank `MP_POOL_DES` and `BUSINESS_UNIT = OIG00` | `oigsgndec_SKPAYROLL_MASTER` | 287 | none |

CDC and NIH retain their distinct header constants and fixed-width layouts.
OIG retains its `SK` layout, splitting signed decimal values into absolute
integer/fraction components, a decimal-point field, and a separate sign.

## Engine

```python
from healthcare_etl.pipelines.cpm_agencies import build_agency_export

export = build_agency_export(
    employees,
    pay_periods,
    "CDC",
    pay_period_year=None,
    pay_period_number=None,
    environment="Test",
)
```

If no override is provided, `CURR_PP_FLAG = Y` wins, followed by the latest
year/period. Overrides must supply both year and period and are constrained to
rows present in the pay-period DataFrame.

The result contains:

- `selected_pay_period`: one selected `PP_END_YEAR`/`PP_NUM`.
- `data_rows`: target-layout columns plus deterministic `sequence` and
  fixed-width `record`.
- `header_rows`: the agency header record, or an empty DataFrame for OIG.
- `output_rows`: header first, then data ordered by pseudo-SSN/line type and a
  stable row hash.
- `counters`: data, header, and total output counts.
- `message_metadata`: subject/message values and their count/pay-period inputs.

## Side-effect adapters

`AgencyExportAdapters` defines separate `OutputWriter`, `FileTransfer`, and
`Notifier` protocols. Production file, SFTP, and email implementations can be
injected by orchestration code; the pipeline package does not instantiate a
client or perform I/O.

## Known semantic boundaries

- PowerCenter `ZONED` output is represented as fixed-width text with a leading
  negative sign. The production writer must validate this against an accepted
  agency file because a mainframe adapter may require zoned-decimal overpunch.
- OIG Update Strategy semantics are modeled as a pure export projection; no
  source/target mutation is performed.
- Current-period fallback prioritizes `CURR_PP_FLAG = Y`, then the latest
  year/period. Integration with the production calendar lookup remains an
  orchestration responsibility.
- The generated specification preserves every non-identity XML expression and
  target binding. The engine implements the expression families used by these
  workflows; newly introduced PowerCenter syntax should be added explicitly
  rather than evaluated dynamically.
