"""Detail/primary load tests: SSN reconstruct, lookup, router, LES-number carry, join."""
from __future__ import annotations

from pyspark.sql import functions as F

from healthcare_etl.pipelines.les import loads
from healthcare_etl.pipelines.les.parser import SEQ_COL


def _pseudossn_df(spark):
    return spark.createDataFrame(
        [("456126789", "111223333", "NIH00", "E0001", "TK001")],
        ["PSEUDOSSN", "SSN", "BUSINESS_UNIT", "EMPLID", "TK_NUM"],
    )


def _header_df(spark):
    return spark.createDataFrame([(2024, 1)], ["PP_END_YEAR", "PP_NUM"])


def test_reconstruct_ssn(spark):
    df = spark.createDataFrame([("456", "12", "6789")], ["a", "b", "c"])
    out = df.select(loads.reconstruct_ssn(F.col("a"), F.col("b"), F.col("c")).alias("ssn"))
    assert out.collect()[0]["ssn"] == "456126789"


def test_emp_detail_good_and_bad_routing(spark):
    emp = spark.createDataFrame(
        [
            (0, "*E", "456", "12", "6789", "1000001"),  # -> pseudossn 456126789 (match)
            (1, "*E", "999", "99", "9999", "1000002"),  # -> no match -> error
        ],
        [SEQ_COL, "WS_EMP_REC_TYPE", "WS_SSN3", "WS_SSN2", "WS_SSN4", "WS_EMP_LES_NUM"],
    )
    plans = loads.build_emp_detail(emp, _header_df(spark), _pseudossn_df(spark))
    good = plans.get(loads.EMP_DETAIL_TARGET).dataframe
    bad = plans.get(loads.EMP_DETAIL_ERROR_TARGET).dataframe
    assert good.count() == 2
    assert bad.count() == 1
    bad_row = bad.collect()[0]
    assert bad_row["ERROR_FLAG"] is True
    assert "999999999" in bad_row["ERROR_MESSAGE"]
    good_match = good.filter(good.PSEUDOSSN == "456126789").collect()[0]
    assert good_match["SSN"] == "111223333"  # resolved from lookup


def test_carry_les_number_forward_fills(spark):
    df = spark.createDataFrame(
        [
            (0, "*E", 1000001),
            (1, "*1", None),
            (2, "*1", None),
            (3, "*E", 1000002),
            (4, "*1", None),
        ],
        [SEQ_COL, "rectype", "les_on_master"],
    )
    is_master = F.col("rectype") == "*E"
    out = loads.carry_les_number(
        df, F.col("les_on_master"), is_master, out_col="LES_NUMBER"
    ).orderBy(SEQ_COL)
    vals = [r["LES_NUMBER"] for r in out.collect()]
    assert vals == [1000001, 1000001, 1000001, 1000002, 1000002]


def test_primary_join_fans_rectypes_on_les_number(spark):
    detail = spark.createDataFrame(
        [(1000001, "111223333"), (1000002, "444556666")], ["LES_NUMBER", "SSN"]
    )
    rt1 = spark.createDataFrame([(1000001, "GS")], ["LES_NUMBER", "PAY_PLAN"])
    plans = loads.build_primary_data(detail, [rt1])
    out = plans.get(loads.PRIMARY_TARGET).dataframe
    assert out.count() == 2
    row = out.filter(out.LES_NUMBER == 1000001).collect()[0]
    assert row["PAY_PLAN"] == "GS"
    missing = out.filter(out.LES_NUMBER == 1000002).collect()[0]
    assert missing["PAY_PLAN"] is None
