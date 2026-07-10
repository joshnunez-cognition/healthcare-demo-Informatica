"""Column groups and layouts extracted from the CPM_AFPS PowerCenter export.

Rather than hard-coding the (very large) additive/subtractive field lists inside
the transform functions, they are captured here so the migrated logic stays
declarative and auditable against ``XML/CPM_AFPS``.
"""

from __future__ import annotations

# ---------------------------------------------------------------------------
# m_CPM_AFPS_0300_Gross_Exp_Report :: exp_Compute_Main
# ---------------------------------------------------------------------------
# v_CHECK_TOT_ADD = FBASE_PAY_AMOUNT + FANNUITY_GROSS + ... (earnings side)
GROSS_EXP_ADD_COLUMNS = [
    "FBASE_PAY_AMOUNT",
    "FANNUITY_GROSS",
    "FOT_PAY",
    "FOLD_OT_PAY",
    "FND_PAY",
    "FPCA_PAY",
    "FHOL_PREM_PAY",
    "FSUN_PAY",
    "FON_CALL_PAY",
    "FPSP_PAY",
    "FLSLP_PAY",
    "FICENT_PAY",
    "FPOST_DIFF_PAY",
    "FSEV_PAY",
    "FSEP_INCENT_AMT",
    "FEMPL_AWDS_AMT",
    "FRECRUITBONUS",
    "FRELOCBONUS",
    "FRETENTALLOW",
    "FSTAFFINGDIFF",
    "FSUPVSRDIFF",
    "FSUBOBJ_GM_BONUSES",
    "FUNIF_ALLOW_AMT",
    "FCOLA_ALLOW_AMT",
    "FYOC_ADVANCE_REPAY",
    "FOTHER_BEN_PAY",
    "FTEA_EMPLR_TV_CONTR",
    "FTEA_EMPLR_PK_CONTR",
    "FTEA_CASH_OUT",
    "FCHILD_SUP_SUB",
    "FREL_COMP_LS_PAY",
    "FCR_HRS_PAY",
    "FCR_HRS_LS_PAY",
    "FTRVL_SAV_AWD",
    "FOTHER_PAY_AB",
]

# v_CHECK_TOT_SUBTRACT = FANNUITY_GROSS + FMILITARY_COLA + ... (deduction side)
GROSS_EXP_SUBTRACT_COLUMNS = [
    "FANNUITY_GROSS",
    "FMILITARY_COLA",
    "FFEDERAL_TAX_DED",
    "FSTATE_TAX_DED",
    "FMTOLDFUNDTAX",
    "FCITY_TAX",
    "FCOUNTY_TAX",
    "FCITY_OP_TAX",
    "FFEGLI_DED_AMT",
    "FOPT_FEGLI_DED",
    "FBOND_DED_AMT",
    "FMEDICARE",
    "FFICA_DED_AMT",
    "FCSRA_DED_AMT",
    "FUNION_DED_AMT",
    "FNATL_UNION_DED",
    "FCHARITY_DED_AMT",
    "FFEHBA_DED_AMT",
    "FLEVY_DED_AMT",
    "FQTRS_DED_AMT",
    "FSUBST_DED_AMT",
    "FLAUNDRY_DED_AMT",
    "FREFUND_DED_AMT",
    "FDCS_DEBT_AMT",
    "FOTHER_DED_AMT",
    "FALLOTMENT1",
    "FALLOTMENT2",
    "FALLOTMENT4",
    "FLOAN_1_DED",
    "FLOAN_2_DED",
    "FLOAN_OWED_TO_AGENCY",
    "FFERS_EMP_DED",
    "FTSPG_EADIST",
    "FTSPG_PRADIST",
    "FTSPG_UND_DED_EMP",
    "FTSPF_UND_DED_EMP",
    "FTSPC_EADIST",
    "FTSPC_PRADIST",
    "FTEA_EMP_DED",
    "FPREPD_HB",
    "FLTC_DED",
    "FFSAHC_DED",
    "FFSADC_DED",
    "FTSP_OVER50",
    "FTSPC_UND_DED_EMP",
]

# ---------------------------------------------------------------------------
# m_CPM_AFPS_0720_Crossfoot_Message_Gross_Expend :: agg_Gross_Expenditures
# o_TOTAL_GROSS_EXPEND = SUM(FBASE_PAY_AMOUNT) + SUM(FOT_PAY) + ...
# ---------------------------------------------------------------------------
GROSS_EXPEND_TOTAL_COLUMNS = [
    "FBASE_PAY_AMOUNT",
    "FOT_PAY",
    "FND_PAY",
    "FHOL_PREM_PAY",
    "FANNUITY_GROSS",
    "FSUN_PAY",
    "FON_CALL_PAY",
    "FPSP_PAY",
    "FLSLP_PAY",
    "FICENT_PAY",
    "FPOST_DIFF_PAY",
    "FOLD_OT_PAY",
    "FRECRUITBONUS",
    "FRELOCBONUS",
    "FRETENTALLOW",
    "FSTAFFINGDIFF",
    "FSUPVSRDIFF",
    "FPCA_PAY",
    "FSUBOBJ_GM_BONUSES",
    "FSEV_PAY",
    "FSEP_INCENT_AMT",
    "FEMPL_AWDS_AMT",
    "FUNIF_ALLOW_AMT",
    "FCOLA_ALLOW_AMT",
    "FOTHER_BEN_PAY",
    "FOTHER_PAY_AB",
    "FCSRA_CONTR_AMT",
    "FFICA_CONTR_AMT",
    "FFEGLI_CONTR_AMT",
    "FFEHBA_CONTR_AMT",
    "FYOC_ADVANCE_REPAY",
    "FFERS_AGY_DED",
    "FTSPG_GBADIST",
    "FTSPG_GMADIST",
    "FTSPG_UND_DED_GVT",
    "FTSPF_UND_DED_GVT",
    "FTSPC_GBADIST",
    "FTSPC_GMADIST",
    "FTSPC_UND_DED_GVT",
    "FTEA_EMPLR_TV_CONTR",
    "FTEA_EMPLR_PK_CONTR",
    "FTEA_CASH_OUT",
    "FCHILD_SUP_SUB",
    "FREL_COMP_LS_PAY",
    "FCR_HRS_PAY",
    "FCR_HRS_LS_PAY",
    "FTRVL_SAV_AWD",
]

# ---------------------------------------------------------------------------
# m_CPM_AFPS_0100_Data_Seperate :: FPAYROLL_CODE = DECODE(RTRIM(MP_POOL_DES), ...)
# The "paymaster pool" designator drives division / data separation.
# ---------------------------------------------------------------------------
PAYROLL_CODE_BY_POOL = {
    "REG": "R",
    "CASH": "M",
    "SUPPL": "S",
}
PAYROLL_CODE_DEFAULT = "X"

# FFEEDER_SORT = DECODE(SUBSTR(LINE_TYPE, 1, 1), 'R', .., 'C', .., 'S', ..)
FEEDER_SORT_RANK_BY_LINE_TYPE = {
    "R": "1",
    "C": "2",
    "S": "3",
}

# Representative subset of the HI_AFPS_FEEDER_TBL fixed-width feeder layout used
# by m_CPM_AFPS_0200_Debridge_To_FEEDER_FLAT.  Each entry is (column, width).
# The production feeder record has ~200 columns; this captures the leading
# identity/CAN block that downstream systems key on.  See the semantic-gaps
# section of docs/pipelines/cpm_afps.md.
FEEDER_FLAT_LAYOUT = [
    ("FPAYROLL_CODE", 1),
    ("FPAY_PERIOD_CODE", 2),
    ("FFISCAL_YEAR", 1),
    ("FAGY", 1),
    ("FACCT_PT", 2),
    ("FSERIAL", 4),
    ("FINVALID_CODE", 1),
    ("FSOC_SEC_NO", 9),
    ("FTIME_KEEPER_NO", 5),
    ("FFIRST_INT", 1),
    ("FMIDDLE_INT", 1),
    ("FLST", 3),
    ("FLST_FILL", 13),
]
