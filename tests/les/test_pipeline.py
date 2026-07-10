"""Workflow ordering, write-plan adapter seam, and counter aggregation."""
from __future__ import annotations

from typing import List

from healthcare_etl.pipelines.les import counters, pipeline
from healthcare_etl.pipelines.les.write_plan import WritePlan, WritePlanSet


def test_workflow_order_is_full_linear_chain():
    order = pipeline.workflow_order()
    assert order[0] == "Start"
    assert order[-1] == "email_LES_Complete"
    # every node appears once and matches the edge count + 1
    assert len(order) == len(set(order)) == len(pipeline.WORKFLOW_EDGES) + 1
    assert order.index("s_LES_Verify_Header") < order.index("s_LES_Verify_Record_Count")
    assert order.index("s_LES_Load_LES_PRIMARY_DATA_TBL") < order.index("s_LES_NIH_FILE")


def test_execute_write_plans_uses_adapter(spark):
    df = spark.createDataFrame([(1,)], ["x"])
    plan_set = WritePlanSet().add(WritePlan("T1", df)).add(WritePlan("T2", df))

    written: List[str] = []

    class RecordingAdapter:
        def write(self, plan: WritePlan) -> None:
            written.append(plan.target)

    result = pipeline.execute_write_plans([plan_set], RecordingAdapter())
    assert set(result) == {"T1", "T2"}
    assert set(written) == {"T1", "T2"}


def test_build_counters_message(spark):
    counts = {"records_read": 10, "records_loaded": 8, "records_error": 2, "nih_records": 3}
    plan = counters.build_counters(spark, counts).get(counters.COUNTERS_TARGET)
    rows = plan.dataframe.collect()
    assert len(rows) == 4
    message = rows[0]["MESSAGE"]
    assert "records_loaded: 8" in message
    assert "LES load complete." in message
