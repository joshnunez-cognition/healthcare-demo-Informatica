from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql import DataFrame

from .transformations import (
    RoutedStage,
    Type12Stage,
    build_message_counters,
    consolidate_fdr,
    consolidate_pmr,
    pivot_ytd_states,
    stage_allotments,
    stage_detail_records,
    stage_mer_records,
    stage_pad_records,
    stage_pmr_records,
    stage_type12_records,
    stage_type3_fdr_records,
    stage_type3_records,
    stage_ytd_records,
)


@dataclass(frozen=True)
class CpmInputs:
    ytd_records: DataFrame
    mer_records: DataFrame
    paymaster_records: DataFrame
    pad_records: DataFrame
    pseudossn: DataFrame


@dataclass(frozen=True)
class CpmOutputs:
    ytd: RoutedStage
    mer: RoutedStage
    pmr_staging: dict[str, DataFrame]
    pad: RoutedStage
    ytd_state: DataFrame
    allotments: Type12Stage
    detail: DataFrame
    type12: Type12Stage
    type3_fdr: DataFrame
    type3: DataFrame
    pmr_newpay: DataFrame
    fdr_newpay: DataFrame
    cpm_newpay: DataFrame
    counters: DataFrame


def run_cpm(
    inputs: CpmInputs,
    pp_end_year: int,
    pp_num: int,
    order_column: str = "_source_row_number",
) -> CpmOutputs:
    ytd = stage_ytd_records(inputs.ytd_records, pp_end_year, pp_num, order_column)
    mer = stage_mer_records(inputs.mer_records, pp_end_year, pp_num)
    pmr = stage_pmr_records(inputs.paymaster_records, pp_end_year, pp_num, order_column)
    pad = stage_pad_records(inputs.pad_records, pp_end_year, pp_num)
    if ytd.state is None:
        raise ValueError("YTD state records were not produced")
    ytd_state = pivot_ytd_states(ytd.state)
    allotments = stage_allotments(
        pmr["CPM_PM3_STG_TBL"],
        inputs.pseudossn,
        pp_end_year,
        pp_num,
    )
    detail = stage_detail_records(pmr["CPM_PM3_STG_TBL"], pp_end_year, pp_num)
    type12 = stage_type12_records(
        pmr["CPM_PM1_STG_TBL"],
        pmr["CPM_PM2_STG_TBL"],
        ytd.detail,
        mer.detail,
        pad.detail,
        ytd_state,
        inputs.pseudossn,
        pp_end_year,
        pp_num,
    )
    type3_fdr = stage_type3_fdr_records(
        pmr["CPM_PM3_STG_TBL"],
        type12.records,
        allotments.records,
        pp_end_year,
        pp_num,
    )
    type3 = stage_type3_records(
        type3_fdr,
        type12.records,
        allotments.records,
        detail,
        pp_end_year,
        pp_num,
    )
    pmr_newpay = consolidate_pmr(type12.records, type3, pp_end_year, pp_num)
    fdr_newpay = consolidate_fdr(type12.records, type3_fdr, pp_end_year, pp_num)
    cpm_newpay = pmr_newpay.unionByName(fdr_newpay, allowMissingColumns=True)
    errors = type12.errors.unionByName(allotments.errors, allowMissingColumns=True)
    counters = build_message_counters(
        pmr["CPM_PM3_STG_TBL"],
        cpm_newpay,
        errors,
        pp_end_year,
        pp_num,
    )
    return CpmOutputs(
        ytd=ytd,
        mer=mer,
        pmr_staging=pmr,
        pad=pad,
        ytd_state=ytd_state,
        allotments=allotments,
        detail=detail,
        type12=type12,
        type3_fdr=type3_fdr,
        type3=type3,
        pmr_newpay=pmr_newpay,
        fdr_newpay=fdr_newpay,
        cpm_newpay=cpm_newpay,
        counters=counters,
    )
