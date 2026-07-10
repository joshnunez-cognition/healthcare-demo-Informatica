"""NIH extract: block flag propagation and detail/summary projection."""
from __future__ import annotations

from pyspark.sql import functions as F

from healthcare_etl.pipelines.les import nih
from healthcare_etl.pipelines.les.parser import SEQ_COL


def _pseudossn_df(spark):
    return spark.createDataFrame(
        [
            ("111223333", "111223333", "NIH00"),   # NIH employee
            ("444556666", "444556666", "OTHER"),   # non-NIH employee
        ],
        ["PSEUDOSSN", "SSN", "BUSINESS_UNIT"],
    )


def _records(spark):
    # header, NIH master + child, non-NIH master + child, trailer
    return spark.createDataFrame(
        [
            (0, "0", "000000000", 0),
            (1, "*E", "111223333", 1000001),
            (2, "*1", "111223333", 1000001),
            (3, "*E", "444556666", 1000002),
            (4, "*1", "444556666", 1000002),
            (5, "2", "000000000", 0),
        ],
        [SEQ_COL, "RECORD_TYPE", "SOCIAL_SECURITY_NUMBER", "LES_NUMBER"],
    )


def test_flag_propagates_within_nih_block(spark):
    flagged = nih.flag_nih_records(_records(spark), _pseudossn_df(spark)).orderBy(SEQ_COL)
    by_seq = {r[SEQ_COL]: r["NIH_RECORD_FLAG"] for r in flagged.collect()}
    # header/trailer excluded; NIH master + its child flagged, non-NIH not
    assert by_seq[1] is True
    assert by_seq[2] is True
    assert by_seq[3] is False
    assert by_seq[4] is False


def test_nih_detail_and_summary(spark):
    plans = nih.build_nih_extract(
        _records(spark),
        _pseudossn_df(spark),
        current_pp_year=F.lit(2024),
        current_pp_num=F.lit(1),
    )
    detail = plans.get(nih.NIH_DETAIL_TARGET).dataframe
    summary = plans.get(nih.NIH_SUMMARY_TARGET).dataframe
    assert detail.count() == 2  # NIH master + child
    assert summary.count() == 1  # only the *E master
    srow = summary.collect()[0]
    assert srow["LES_NUMBER"] == 1000001
    assert srow["SSN"] == "111223333"
    assert srow["PP_END_YEAR"] == 2024
    assert plans.get(nih.NIH_DETAIL_TARGET).kind == "file"
