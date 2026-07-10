from healthcare_etl.pipelines.fda_leave import write_plan
from healthcare_etl.pipelines.fda_leave.write_plan import TargetKind, WriteMode


def test_session_order_matches_workflow_links():
    assert write_plan.SESSION_ORDER == (
        "s_0010_PM_FDA_Verify_File",
        "s_0020_PM_FDA_Set_CPM_Calendar",
        "s_0025_PM_FDA_Set_Pay_Calendar",
        "s_0050_PM_FDA_Update_CPM_CYCLE_TBL_FDA",
        "s_0100_PM_FDA_Load_TATRAN_To_DB",
        "s_0150_PM_FDA_Error_Counter",
        "s_0200_PM_FDA_Create_200_Rows",
        "s_0300_PM_FDA_Create_Output_File",
        "s_0500_PM_FDA_IO_Counter",
        "s_1100_PM_FDA_Send_Email",
    )


def test_cycle_table_uses_update_mode():
    entry = next(e for e in write_plan.WRITE_PLAN if e.target == "CPM_CYCLE_TBL")
    assert entry.mode is WriteMode.UPDATE
    assert entry.kind is TargetKind.ORACLE_TABLE


def test_tatran_table_written_by_two_sessions_as_insert():
    entries = [e for e in write_plan.WRITE_PLAN if e.target == "HI_PM_FDA_TATRAN_TBL"]
    assert {e.session for e in entries} == {
        "s_0100_PM_FDA_Load_TATRAN_To_DB",
        "s_0200_PM_FDA_Create_200_Rows",
    }
    assert all(e.mode is WriteMode.INSERT for e in entries)


def test_flat_file_targets_overwrite():
    files = [e for e in write_plan.WRITE_PLAN if e.kind is TargetKind.FLAT_FILE]
    assert files
    assert all(e.mode is WriteMode.OVERWRITE for e in files)
