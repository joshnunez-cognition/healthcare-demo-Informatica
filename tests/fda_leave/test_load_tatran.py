from healthcare_etl.pipelines.fda_leave import load_tatran

COLS = ["FDA_TK_NO", "FDA_EMP_ID", "FDA_PP_YEAR", "FDA_PP_NUM", "FDA_REC_TYPE", "FDA_DATA"]


def _rows(spark):
    return spark.createDataFrame(
        [
            ("TK1", "E1", "2019", "14", "01", "header"),
            ("TK1", "E1", "2019", "14", "02", "a"),
            ("TK1", "E1", "2019", "14", "02", "b"),
            ("TK1", "E2", "2019", "14", "02", "c"),
            ("TK1", "E2", "2019", "14", "99", "trailer"),
        ],
        COLS,
    )


def test_filter_header_trailer_drops_01_and_99(spark):
    out = load_tatran.filter_header_trailer(_rows(spark))
    types = {r["FDA_REC_TYPE"] for r in out.collect()}
    assert types == {"02"}
    assert out.count() == 3


def test_sequences_are_assigned_and_batch_bumps_on_key_change(spark):
    out = load_tatran.load_tatran(_rows(spark)).collect()
    # FDA_SEQ is a contiguous 1-based counter.
    assert [r["FDA_SEQ"] for r in out] == [1, 2, 3]
    # E1 rows share batch 1; the E2 row starts batch 2.
    by_emp = {(r["FDA_EMP_ID"]): r["FDA_BATCH_SEQ"] for r in out}
    assert by_emp["E1"] == 1
    assert by_emp["E2"] == 2


def test_output_sorted_by_batch_seq(spark):
    out = load_tatran.load_tatran(_rows(spark)).collect()
    batch_seqs = [r["FDA_BATCH_SEQ"] for r in out]
    assert batch_seqs == sorted(batch_seqs)
