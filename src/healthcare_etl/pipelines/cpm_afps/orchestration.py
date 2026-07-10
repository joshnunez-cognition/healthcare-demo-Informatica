"""Explicit orchestration / write plan for the CPM_AFPS workflow.

``wf_CPM_AFPS`` is a strictly linear session chain (each session is gated on the
previous one succeeding).  The order, recovered from the ``WORKFLOWLINK``
entries in ``XML/CPM_AFPS``, is::

    Start
      -> 0010 Set_CPM_Calendar
      -> 0025 Set_Pay_Calendar
      -> 0050 Update_CPM_CYCLE_TBL
      -> 0100 Data_Seperate
      -> 0200 Debridge_To_FEEDER_FLAT
      -> 0300 Gross_Exp_Report
      -> 0400 Crossfoot_Errors
      -> 0500 Crossfoot_Message_Header
      -> 0600 Crossfoot_Message_Details
      -> 0700 Crossfoot_Message_Summary_Counts
      -> 0720 Crossfoot_Message_Gross_Expend
      -> 0760 Concatenate_Crossfoot_Files
      -> 0800 Build_Message_Counters
      -> 0820 Build_Message_Totals
      -> 0860 Concatenate_Counts_Files
      -> 0900 Build_Message
      -> 1000 Send_Report

This module reproduces that order in ``run_pipeline`` and routes every write /
concat / delivery through the injectable adapters.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from typing import List, Optional

from pyspark.sql import DataFrame, SparkSession

from . import counts as counts_mod
from . import crossfoot, data_separate, debridge, gross_expenditure, messages
from .adapters import (
    Artifact,
    CollectingDeliveryAdapter,
    ConcatAdapter,
    DeliveryAdapter,
    InMemoryFileConcatenator,
    InMemoryFileWriter,
    ReportDeliveryMetadata,
    WriteAdapter,
)
from .calendar import PayPeriodSelection, resolve_pay_period
from .cycle import apply_cycle_update, compute_cycle_update

# Target artifact names (flat-file targets in the PowerCenter sessions).
FEEDER_RELATIONAL_TABLE = "HI_AFPS_FEEDER_TBL"
FEEDER_FLAT_FILE = "AFPS_FEEDER_FLAT_FILE"
CROSSFOOT_HEADER_FILE = "CPM_AFPS_MESSAGE_HEADER_FILE"
CROSSFOOT_DETAIL_FILE = "CPM_AFPS_MESSAGE_DETAILS_FILE"
CROSSFOOT_FILE = "CPM_AFPS_CROSSFOOT_FILE"
COUNTS_FILE = "CPM_AFPS_MESSAGE_COUNTS_FILE"
COUNTS_TOTALS_FILE = "CPM_AFPS_MESSAGE_COUNTS_TOT_FILE"
COUNTS_CONCAT_FILE = "CPM_AFPS_MESSAGE_COUNTS_CONCAT_FILE"


@dataclass
class CpmAfpsSources:
    """Input DataFrames for a run."""

    pay_period: DataFrame
    cpm_cycle_tbl: DataFrame
    cpm_newpay: DataFrame
    feeder: DataFrame  # HI_AFPS_FEEDER_TBL (identity + money columns)
    pm3: DataFrame  # CPM_PM3_STG_TBL


@dataclass
class CpmAfpsConfig:
    """Run configuration (mapping variables + environment)."""

    param_pp_end_year: Optional[str] = None
    param_pp_num: Optional[str] = None
    environment: str = "Test: "
    recipients: List[str] = field(default_factory=list)
    run_date_time: datetime = field(default_factory=datetime.utcnow)


@dataclass
class CpmAfpsResult:
    """Everything a run produces (artifacts + metadata for adapters)."""

    selection: PayPeriodSelection
    cycle_id: int
    updated_cycle_tbl: DataFrame
    feeder_flat: Artifact
    gross_exp: DataFrame
    crossfoot_errors: DataFrame
    crossfoot_report: Artifact
    counts: counts_mod.SummaryCounts
    counts_report: Artifact
    gross_expend_total: Optional[float]
    delivery: ReportDeliveryMetadata
    artifacts: dict = field(default_factory=dict)


def run_pipeline(
    spark: SparkSession,
    sources: CpmAfpsSources,
    config: CpmAfpsConfig,
    writer: Optional[WriteAdapter] = None,
    concatenator: Optional[ConcatAdapter] = None,
    delivery: Optional[DeliveryAdapter] = None,
) -> CpmAfpsResult:
    """Execute the linear CPM_AFPS workflow, routing side effects to adapters."""
    if writer is None:
        writer = InMemoryFileWriter()
    if concatenator is None:
        concatenator = (
            InMemoryFileConcatenator(writer)
            if isinstance(writer, InMemoryFileWriter)
            else None
        )
    if delivery is None:
        delivery = CollectingDeliveryAdapter()

    # 0010 / 0025 :: calendar selection
    selection = resolve_pay_period(
        sources.pay_period, config.param_pp_end_year, config.param_pp_num
    )
    year, num = selection.pp_end_year, selection.pp_num

    # 0050 :: cycle update
    cycle_update = compute_cycle_update(sources.cpm_cycle_tbl, sources.pay_period, year, num)
    updated_cycle_tbl = apply_cycle_update(sources.cpm_cycle_tbl, cycle_update)
    cycle_id = cycle_update.cycle_id

    # 0100 :: data separation (division / paymaster pool) -> relational feeder
    separated = data_separate.separate_data(sources.cpm_newpay, year, num)
    writer.write(FEEDER_RELATIONAL_TABLE, separated)

    # 0200 :: debridge to fixed-width feeder flat file
    feeder_flat_df = debridge.debridge_to_flat(sources.feeder)
    feeder_flat = writer.write(FEEDER_FLAT_FILE, feeder_flat_df)

    # 0300 :: per-record gross expenditure / crossfoot
    gross_exp = gross_expenditure.compute_gross_expenditure(sources.feeder, year, num)

    # 0400 :: crossfoot error detection
    crossfoot_errors = crossfoot.detect_crossfoot_errors(
        gross_exp, sources.pm3, config.run_date_time, cycle_id
    )

    # 0500 / 0600 :: crossfoot message header + details, then 0760 concat
    header_df = messages.build_crossfoot_header(spark, year, num, config.environment)
    details_df = messages.build_crossfoot_details(crossfoot_errors)
    writer.write(CROSSFOOT_HEADER_FILE, header_df.select("MESSAGE"))
    writer.write(CROSSFOOT_DETAIL_FILE, details_df.select("SUBJECT", "MESSAGE"))
    crossfoot_report = concatenator.concatenate(
        CROSSFOOT_FILE, [CROSSFOOT_HEADER_FILE, CROSSFOOT_DETAIL_FILE]
    )

    # 0700 / 0720 :: summary counts + gross-expend total
    counts = counts_mod.summary_counts(sources.feeder, crossfoot_errors)
    counts_report_df = counts_mod.build_counts_report(spark, counts)
    total = counts_mod.gross_expend_total(sources.feeder)
    gross_report_df = counts_mod.build_gross_expend_report(spark, total)

    # 0800 / 0820 :: build counter + total message files, then 0860 concat
    writer.write(COUNTS_FILE, counts_report_df)
    writer.write(COUNTS_TOTALS_FILE, gross_report_df)
    counts_report = concatenator.concatenate(
        COUNTS_CONCAT_FILE, [COUNTS_FILE, COUNTS_TOTALS_FILE]
    )

    # 0900 :: success message
    success_df = messages.build_success_message(spark, year, num, config.environment)
    success_row = success_df.head(1)[0]

    # 1000 :: report delivery (metadata only)
    metadata = ReportDeliveryMetadata(
        subject=success_row["SUBJECT"],
        message=success_row["MESSAGE"],
        attachments=[FEEDER_FLAT_FILE, CROSSFOOT_FILE, COUNTS_CONCAT_FILE],
        recipients=list(config.recipients),
    )
    delivery.deliver(metadata)

    artifacts = getattr(writer, "artifacts", {})
    return CpmAfpsResult(
        selection=selection,
        cycle_id=cycle_id,
        updated_cycle_tbl=updated_cycle_tbl,
        feeder_flat=feeder_flat,
        gross_exp=gross_exp,
        crossfoot_errors=crossfoot_errors,
        crossfoot_report=crossfoot_report,
        counts=counts,
        counts_report=counts_report,
        gross_expend_total=total,
        delivery=metadata,
        artifacts=dict(artifacts),
    )
