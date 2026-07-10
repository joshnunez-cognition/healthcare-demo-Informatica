from healthcare_etl.pipelines.fda_leave import verify_file as vf


def test_pay_period_from_filename_extracts_ypp_token():
    assert vf.pay_period_from_filename("/data/int/in/CPM/tatran.P914") == "914"
    assert vf.pay_period_from_filename("tatran_P801.dat") == "801"


def test_pay_period_from_filename_non_numeric_returns_none():
    assert vf.pay_period_from_filename("tatran.Pxyz") is None
    assert vf.pay_period_from_filename("tatran_no_marker") is None


def test_current_pay_period_token():
    assert vf.current_pay_period_token(2019, 14) == "914"
    assert vf.current_pay_period_token(2018, 1) == "801"


def test_verify_no_files_aborts():
    result = vf.verify_input_files([], 2019, 14)
    assert result.abort
    assert "no FDA TATRAN files" in result.message


def test_verify_multiple_files_aborts():
    result = vf.verify_input_files(["tatran.P914", "tatran.P915"], 2019, 14)
    assert result.abort
    assert "There should only be 1" in result.message


def test_verify_pay_period_mismatch_aborts():
    result = vf.verify_input_files(["/in/tatran.P801"], 2019, 14)
    assert result.abort
    assert "does not match the current pay period" in result.message
    assert result.file_pay_period == "801"
    assert result.current_pay_period == "914"


def test_verify_single_matching_file_passes():
    result = vf.verify_input_files(["/in/CPM/tatran.P914"], 2019, 14)
    assert not result.abort
    assert result.message is None
    assert result.file_pay_period == result.current_pay_period == "914"
