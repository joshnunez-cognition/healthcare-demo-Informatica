from __future__ import annotations

# Expressions are mechanically extracted from XML/CPM and retained verbatim.

TYPE3_FDR_GROUP_BY = ('PP_END_YEAR', 'PP_NUM', 'PYF_EYE_ID_PDT3', 'MP_POOL_DES', 'PYF_PAY_TAC_TYP_LINE')

TYPE3_FDR_AGGREGATIONS = (('LINE_TYPE', 'LINE_TYPE'),
 ('PYF_PAY_DET_CD', 'PYF_PAY_DET_CD'),
 ('PYF_PAY_DET_CD_ORIG', 'PYF_PAY_DET_CD_ORIG'),
 ('ADJ_NO', 'DECODE(TRUE,\r\n\tNOT ISNULL(FIRST(ADJ_NO, ADJ_NO  != 0)),\r\n\r\n      FIRST(ADJ_NO, ADJ_NO != 0),\r\n\r\n                      0)'),
 ('lkp_HRLY_RATE', 'lkp_HRLY_RATE'),
 ('CPP_GROSS_PAY',
  'DECODE(TRUE,\r\n'
  '                          NOT ISNULL(\r\n'
  '\t\t\t\t\t\t\tSUM(PYF_ACTUAL_AMT,\r\n'
  "   \t\t\t\t                              (PYF_PAY_DET_CD = 'AA' OR PYF_PAY_DET_CD = 'AE' OR \r\n"
  "\t\t\t\t                               PYF_PAY_DET_CD = 'Y5' OR PYF_PAY_DET_CD = 'PK' OR\r\n"
  "\t\t\t                \t                  PYF_PAY_DET_CD = 'PW'))),\r\n"
  '\r\n'
  '                                                 SUM(PYF_ACTUAL_AMT,\r\n'
  "\t\t\t\t                                  (PYF_PAY_DET_CD = 'AA' OR PYF_PAY_DET_CD = 'AE' OR \r\n"
  "\t\t\t\t                                   PYF_PAY_DET_CD = 'Y5' OR PYF_PAY_DET_CD = 'PK' OR\r\n"
  "\t\t\t                \t                      PYF_PAY_DET_CD = 'PW')),\r\n"
  '                      0)'),
 ('CPP_GROSS_PAY_MINUS',
  'DECODE(TRUE,\r\n'
  '                          NOT ISNULL(\r\n'
  '\t\t\t\t\t\t\tSUM(PYF_ACTUAL_AMT,\r\n'
  "   \t\t\t\t                              (PYF_PAY_DET_CD = 'YC' OR PYF_PAY_DET_CD = 'ZP'))),\r\n"
  '\r\n'
  '                                                 SUM(PYF_ACTUAL_AMT,\r\n'
  "\t\t\t\t                                  (PYF_PAY_DET_CD = 'YC' OR PYF_PAY_DET_CD = 'ZP')),\r\n"
  '                          0)'),
 ('ADJ_GROSS_PAY',
  'DECODE(TRUE,\r\n'
  '                           NOT ISNULL(\r\n'
  '\t\t\t\t\t        SUM(PYF_ACTUAL_AMT,                           \r\n'
  "\t\t\t\t\t\t\t           (PYF_PAY_DET_CD = 'AA' OR PYF_PAY_DET_CD = 'AE' OR \r\n"
  "\t\t\t                                      PYF_PAY_DET_CD = 'Y5' OR PYF_PAY_DET_CD = 'PK' OR\r\n"
  "\t\t\t                                      PYF_PAY_DET_CD = 'PW') AND PYF_ADJ_RSN_IDC = 'N')),\r\n"
  '\r\n'
  '\t\t\t\tSUM(PYF_ACTUAL_AMT,\r\n'
  "                                        (PYF_PAY_DET_CD = 'AA' OR PYF_PAY_DET_CD = 'AE' OR \r\n"
  "                                         PYF_PAY_DET_CD = 'Y5' OR PYF_PAY_DET_CD = 'PK' OR\r\n"
  "                                         PYF_PAY_DET_CD = 'PW') AND PYF_ADJ_RSN_IDC = 'N'),\r\n"
  '\t\t          0)'),
 ('CPP_REF_DED_CDE', "DECODE(TRUE,\r\n                            NOT ISNULL(FIRST(PYF_PAY_DET_CD,  PYF_PAY_DET_CD = 'UO')),\r\n       \t               'R',\r\n                      ' ')"),
 ('CPP_REF_DED_AMT',
  'DECODE(TRUE,\r\n'
  "                               NOT ISNULL(SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'UO') * -1),\r\n"
  "                      \t                SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'UO') * -1,\r\n"
  '                     0)'),
 ('CPP_HLTH_EMPLR',
  'DECODE(TRUE,\r\n'
  '\r\n'
  "                        NOT ISNULL(SUM(PYF_ACTUAL_AMT,  (PYF_PAY_DET_CD = 'UH'))),\r\n"
  '\r\n'
  "                        SUM(PYF_ACTUAL_AMT, (PYF_PAY_DET_CD = 'UH')),\r\n"
  '\r\n'
  '                       0)'),
 ('CPP_HLTH_EMPLR_AFPS_PREPD_PREM',
  'DECODE(TRUE,\r\n'
  '\r\n'
  "                        NOT ISNULL(SUM(PYF_ACTUAL_AMT,  (PYF_PAY_DET_CD = 'UO'))),\r\n"
  '\r\n'
  "                        SUM(PYF_ACTUAL_AMT, (PYF_PAY_DET_CD = 'UO')),\r\n"
  '\r\n'
  '                       0)'),
 ('CPP_HLTH_EMPLR_AFPS_PREPD_PREM_COLL',
  'DECODE(TRUE,\r\n'
  '\r\n'
  "                        NOT ISNULL(SUM(PYF_ACTUAL_AMT,  (PYF_PAY_DET_CD = 'JO'))),\r\n"
  '\r\n'
  "                        SUM(PYF_ACTUAL_AMT, (PYF_PAY_DET_CD = 'JO')) * -1,\r\n"
  '\r\n'
  '                       0)'),
 ('ADJ_HLTH_EMPLR',
  'DECODE(TRUE,\r\n'
  "                         NOT ISNULL(SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'UH' AND PYF_ADJ_RSN_IDC ='N')),\r\n"
  '\r\n'
  "                         SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'UH' AND PYF_ADJ_RSN_IDC = 'N'),\r\n"
  '\r\n'
  '                      0)'),
 ('ADJ_REFUND_CDE',
  "DECODE(TRUE,\r\n                           NOT ISNULL(FIRST(PYF_PAY_DET_CD, PYF_PAY_DET_CD = 'UO' AND PYF_ADJ_RSN_IDC = 'N')),\r\n\t                    'R',\r\n                       ' ')"),
 ('ADJ_REFUND_DED',
  'DECODE(TRUE,\r\n'
  "                              NOT ISNULL(SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'UO' AND PYF_ADJ_RSN_IDC = 'N') * -1),\r\n"
  "       \t                  SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'UO' AND PYF_ADJ_RSN_IDC = 'N') * -1,\r\n"
  '                      0)'),
 ('CPP_DCS_DEBT_AMT',
  'DECODE (TRUE,\r\n'
  '\r\n'
  '--\tNOT ISNULL (SUM(PYF_ACTUAL_AMT, \r\n'
  "--\t\t\t\t\t\tPYF_PAY_DET_CD = 'QA' AND (SUBSTR(PFY_ID_BREAK_SSN, 4, 1) != 'B'))),\r\n"
  '\r\n'
  '--       SUM(PYF_ACTUAL_AMT, \r\n'
  "--\t\t\t\t\t\tPYF_PAY_DET_CD = 'QA' AND (SUBSTR(PFY_ID_BREAK_SSN, 4, 1)  != 'B' )),\r\n"
  '\r\n'
  '--\tNOT ISNULL (SUM(PYF_ACTUAL_AMT, \r\n'
  "--\t\t\t\t\t\tPYF_PAY_DET_CD = 'QA' AND v_QA_B_FLAG = TRUE)),\r\n"
  '\r\n'
  '--       SUM(PYF_ACTUAL_AMT, \r\n'
  "--\t\t\t\t\t\tPYF_PAY_DET_CD = 'QA' AND v_QA_B_FLAG  = TRUE ),\r\n"
  '\r\n'
  '\r\n'
  'NOT ISNULL(SUM(PYF_ACTUAL_AMT,\r\n'
  "                                          (PYF_PAY_DET_CD = 'Q1' OR PYF_PAY_DET_CD = 'Q3' OR PYF_PAY_DET_CD = 'XJ' OR\r\n"
  "                                           PYF_PAY_DET_CD = 'XM' OR PYF_PAY_DET_CD = 'XP' OR PYF_PAY_DET_CD = 'XX' OR\r\n"
  "                                           PYF_PAY_DET_CD = 'XY'  OR PYF_PAY_DET_CD = 'XZ' OR PYF_PAY_DET_CD = 'XC' OR\r\n"
  "                                           PYF_PAY_DET_CD = 'XI'  OR PYF_PAY_DET_CD = 'XG'  OR PYF_PAY_DET_CD = 'XH' OR\r\n"
  "                                           PYF_PAY_DET_CD = 'XD'  OR PYF_PAY_DET_CD = 'XE'  OR PYF_PAY_DET_CD = 'XF' OR\r\n"
  "                                           PYF_PAY_DET_CD = 'XO'  OR PYF_PAY_DET_CD = 'X8'  OR PYF_PAY_DET_CD = 'JB' OR\r\n"
  "                                           PYF_PAY_DET_CD = 'JA'  OR PYF_PAY_DET_CD = 'XL'  OR PYF_PAY_DET_CD = 'XZ' OR\r\n"
  "\t\t \t\t\t\t     PYF_PAY_DET_CD = 'X5' OR PYF_PAY_DET_CD = 'QB' OR PYF_PAY_DET_CD = 'QC'  OR \t\t\t\t\t\t     PYF_PAY_DET_CD = 'JJ' OR  PYF_PAY_DET_CD = 'JO' OR PYF_PAY_DET_CD = 'QA' )   )),\r\n"
  '\r\n'
  'SUM(PYF_ACTUAL_AMT,\r\n'
  "               (PYF_PAY_DET_CD = 'Q1' OR PYF_PAY_DET_CD = 'Q3' OR PYF_PAY_DET_CD = 'XJ' OR\r\n"
  "                PYF_PAY_DET_CD = 'XM' OR PYF_PAY_DET_CD = 'XP' OR PYF_PAY_DET_CD = 'XX' OR\r\n"
  "                PYF_PAY_DET_CD = 'XY'  OR PYF_PAY_DET_CD = 'XZ' OR PYF_PAY_DET_CD = 'XC' OR\r\n"
  "                PYF_PAY_DET_CD = 'XI'  OR PYF_PAY_DET_CD = 'XG'  OR PYF_PAY_DET_CD = 'XH' OR\r\n"
  "                PYF_PAY_DET_CD = 'XD'  OR PYF_PAY_DET_CD = 'XE'  OR PYF_PAY_DET_CD = 'XF' OR\r\n"
  "                PYF_PAY_DET_CD = 'XO'  OR PYF_PAY_DET_CD = 'X8'  OR PYF_PAY_DET_CD = 'JB' OR\r\n"
  "                PYF_PAY_DET_CD = 'JA'  OR PYF_PAY_DET_CD = 'XL'  OR PYF_PAY_DET_CD = 'XZ' OR \t\t\t\t\t   PYF_PAY_DET_CD = 'X5' OR PYF_PAY_DET_CD = 'QB' OR PYF_PAY_DET_CD = 'QC'  OR \t\t\t\t\t   "
  "PYF_PAY_DET_CD = 'JJ' OR PYF_PAY_DET_CD = 'JO' OR PYF_PAY_DET_CD = 'QA' )  ),\r\n"
  '\r\n'
  '--NOT ISNULL(SUM(PYF_ACTUAL_AMT,\r\n'
  "--                               \t     (PYF_PAY_DET_CD = 'Q1'  OR PYF_PAY_DET_CD = 'QA' OR PYF_PAY_DET_CD = 'QB' OR \t\t\t\t\t\t      PYF_PAY_DET_CD = 'Q3'  OR PYF_PAY_DET_CD = 'QC') AND "
  'PYF_ACTUAL_AMT  < 0)),\r\n'
  '\r\n'
  '--SUM(PYF_ACTUAL_AMT,\r\n'
  "--                 (PYF_PAY_DET_CD = 'Q1'  OR PYF_PAY_DET_CD = 'QA' OR PYF_PAY_DET_CD = 'QB' OR \t\t--\t\t\t     PYF_PAY_DET_CD = 'Q3'  OR PYF_PAY_DET_CD = 'QC') AND PYF_ACTUAL_AMT  < 0),\r\n"
  '\r\n'
  "--NOT ISNULL(SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'JO' AND PYF_ACTUAL_AMT != 0)),\r\n"
  "--            SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'JO' AND PYF_ACTUAL_AMT != 0),\r\n"
  '\r\n'
  "--NOT ISNULL(SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'Q2' AND PYF_ACTUAL_AMT  != 0) * -1),\r\n"
  "--            SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'Q2' AND PYF_ACTUAL_AMT  != 0) * -1,\r\n"
  '\r\n'
  '      0)\r\n'),
 ('CPP_DCS_DEBT_AMT_MINUS',
  'DECODE (TRUE,\r\n'
  '\tNOT ISNULL (SUM(PYF_ACTUAL_AMT, \r\n'
  "\t\t\t\t\t\tPYF_PAY_DET_CD = 'QA' AND (SUBSTR(PFY_ID_BREAK_SSN, 4, 1) = 'B'))),\r\n"
  '\r\n'
  '       SUM(PYF_ACTUAL_AMT, \r\n'
  "\t\t\t\t\t\tPYF_PAY_DET_CD = 'QA' AND (SUBSTR(PFY_ID_BREAK_SSN, 4, 1)  = 'B' )),\r\n"
  '\r\n'
  '      0)'),
 ('CPP_DCS_DEBT_AMT_PRIOR_YR',
  'DECODE (TRUE,\r\n'
  '\r\n'
  "\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'Q2' AND PYF_ACTUAL_AMT  != 0) * -1),\r\n"
  '      \r\n'
  "      SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'Q2' AND PYF_ACTUAL_AMT  != 0) * -1,\r\n"
  '\r\n'
  '                       0)'),
 ('CPP_DCS_DEBT_AMT_AFPS',
  'DECODE (TRUE,\r\n'
  '\r\n'
  'NOT ISNULL(SUM(PYF_ACTUAL_AMT,\r\n'
  "                               \t     (PYF_PAY_DET_CD = 'Q1'  OR PYF_PAY_DET_CD = 'QA' OR \r\n"
  "                                       PYF_PAY_DET_CD = 'QB' OR PYF_PAY_DET_CD = 'Q3'  OR                     \r\n"
  "                                       PYF_PAY_DET_CD = 'QC') AND PYF_ACTUAL_AMT  < 0)),\r\n"
  '\r\n'
  'SUM(PYF_ACTUAL_AMT,\r\n'
  "                 (PYF_PAY_DET_CD = 'Q1' OR PYF_PAY_DET_CD = 'QA' OR \r\n"
  "                  PYF_PAY_DET_CD = 'QB' OR PYF_PAY_DET_CD = 'Q3' OR \r\n"
  "                  PYF_PAY_DET_CD = 'QC') AND PYF_ACTUAL_AMT  < 0),\r\n"
  '\r\n'
  '      0)\r\n'),
 ('DCS_NBR_DEBTS',
  'DECODE(TRUE,\r\n'
  'NOT ISNULL(COUNT(*, \r\n'
  "                                    PYF_PAY_DET_CD = 'Q1' OR PYF_PAY_DET_CD = 'Q3' OR PYF_PAY_DET_CD = 'XJ' OR\r\n"
  "                                    PYF_PAY_DET_CD = 'XM' OR PYF_PAY_DET_CD = 'XP' OR PYF_PAY_DET_CD = 'XX' OR\r\n"
  "                                    PYF_PAY_DET_CD = 'XY'  OR PYF_PAY_DET_CD = 'XZ' OR PYF_PAY_DET_CD = 'XC' OR\r\n"
  "                                    PYF_PAY_DET_CD = 'XI'  OR PYF_PAY_DET_CD = 'XG'  OR PYF_PAY_DET_CD = 'XH' OR\r\n"
  "                                    PYF_PAY_DET_CD = 'XD'  OR PYF_PAY_DET_CD = 'XE'  OR PYF_PAY_DET_CD = 'XF' OR\r\n"
  "                                    PYF_PAY_DET_CD = 'XO'  OR PYF_PAY_DET_CD = 'X8'  OR PYF_PAY_DET_CD = 'JB' OR\r\n"
  "                                    PYF_PAY_DET_CD = 'JA'  OR PYF_PAY_DET_CD = 'XL'  OR PYF_PAY_DET_CD = 'X5' OR\r\n"
  "                                    PYF_PAY_DET_CD = 'QB'  OR PYF_PAY_DET_CD = 'QC'  OR PYF_PAY_DET_CD = 'JJ' OR\r\n"
  "                                    PYF_PAY_DET_CD = 'QA')),\r\n"
  '\r\n'
  'COUNT(*,\r\n'
  "        PYF_PAY_DET_CD = 'Q1' OR PYF_PAY_DET_CD = 'Q3' OR PYF_PAY_DET_CD = 'XJ' OR\r\n"
  "        PYF_PAY_DET_CD = 'XM' OR PYF_PAY_DET_CD = 'XP' OR PYF_PAY_DET_CD = 'XX' OR\r\n"
  "        PYF_PAY_DET_CD = 'XY'  OR PYF_PAY_DET_CD = 'XZ' OR PYF_PAY_DET_CD = 'XC' OR\r\n"
  "        PYF_PAY_DET_CD = 'XI'  OR PYF_PAY_DET_CD = 'XG'  OR PYF_PAY_DET_CD = 'XH' OR\r\n"
  "        PYF_PAY_DET_CD = 'XD'  OR PYF_PAY_DET_CD = 'XE'  OR PYF_PAY_DET_CD = 'XF' OR\r\n"
  "        PYF_PAY_DET_CD = 'XO'  OR PYF_PAY_DET_CD = 'X8'  OR PYF_PAY_DET_CD = 'JB' OR\r\n"
  "        PYF_PAY_DET_CD = 'JA'  OR PYF_PAY_DET_CD = 'XL'  OR PYF_PAY_DET_CD = 'X5' OR\r\n"
  "        PYF_PAY_DET_CD = 'QB'  OR PYF_PAY_DET_CD = 'QC'  OR PYF_PAY_DET_CD = 'JJ' OR\r\n"
  "        PYF_PAY_DET_CD = 'QA') , \r\n"
  '\r\n'
  '\r\n'
  '      0)'),
 ('DCS_NBR_DEBTS_MINUS',
  'DECODE (TRUE,\r\n'
  '\r\n'
  "\tNOT ISNULL (COUNT(*, PYF_PAY_DET_CD = 'QA' AND (SUBSTR(PFY_ID_BREAK_SSN, 4, 1) = 'B'))),\r\n"
  '\r\n'
  "       COUNT(*,  PYF_PAY_DET_CD = 'QA' AND (SUBSTR(PFY_ID_BREAK_SSN, 4, 1)  = 'B' )),\r\n"
  '\r\n'
  '      0)'),
 ('DCS_NBR_DEBTS_PRIOR_YR',
  "DECODE(TRUE,\r\n\r\n\t\t      NOT ISNULL(COUNT(*, PYF_PAY_DET_CD = 'Q2' AND PYF_ACTUAL_AMT  != 0)),\r\n\r\n\t            COUNT(*, PYF_PAY_DET_CD = 'Q2' AND PYF_ACTUAL_AMT  != 0),\r\n\r\n      0)"),
 ('DCS_NBR_DEBTS_PREPAID_FEHB_PREM',
  "DECODE(TRUE,\r\n\r\n\t\t      NOT ISNULL(COUNT(*, PYF_PAY_DET_CD = 'JO' AND PYF_ACTUAL_AMT  != 0)),\r\n\r\n\t            COUNT(*, PYF_PAY_DET_CD = 'JO' AND PYF_ACTUAL_AMT  != 0),\r\n\r\n      0)"),
 ('ADJ_DCS_DEBT_AMT',
  'DECODE(TRUE,\r\n'
  'NOT ISNULL(SUM(PYF_ACTUAL_AMT, \r\n'
  "                                        ((PYF_PAY_DET_CD = 'Q1' OR PYF_PAY_DET_CD = 'Q3' OR PYF_PAY_DET_CD = 'XJ' OR\r\n"
  "                                         PYF_PAY_DET_CD = 'XM' OR PYF_PAY_DET_CD = 'XP' OR PYF_PAY_DET_CD = 'XX' OR\r\n"
  "                                         PYF_PAY_DET_CD = 'XY'  OR PYF_PAY_DET_CD = 'XZ' OR PYF_PAY_DET_CD = 'XC' OR\r\n"
  "                                         PYF_PAY_DET_CD = 'XI'  OR PYF_PAY_DET_CD = 'XG'  OR PYF_PAY_DET_CD = 'XH' OR\r\n"
  "                                         PYF_PAY_DET_CD = 'XD'  OR PYF_PAY_DET_CD = 'XE'  OR PYF_PAY_DET_CD = 'XF' OR\r\n"
  "                                         PYF_PAY_DET_CD = 'XO'  OR PYF_PAY_DET_CD = 'X8'  OR PYF_PAY_DET_CD = 'JB' OR\r\n"
  "                                         PYF_PAY_DET_CD = 'JA'  OR PYF_PAY_DET_CD = 'XL' OR PYF_PAY_DET_CD = 'XZ' OR \t\t\t\t\t\t\t   PYF_PAY_DET_CD = 'X5' OR PYF_PAY_DET_CD = 'QB'  OR "
  "PYF_PAY_DET_CD = 'QC'  OR \t\t\t\t\t\t   PYF_PAY_DET_CD = 'JJ' OR PYF_PAY_DET_CD = 'JO' OR PYF_PAY_DET_CD = 'QA')  )\r\n"
  "                                         AND PYF_ADJ_RSN_IDC = 'N' )), \r\n"
  '\r\n'
  'SUM(PYF_ACTUAL_AMT, \r\n'
  "                                        ((PYF_PAY_DET_CD = 'Q1' OR PYF_PAY_DET_CD = 'Q3' OR PYF_PAY_DET_CD = 'XJ' OR\r\n"
  "                                         PYF_PAY_DET_CD = 'XM' OR PYF_PAY_DET_CD = 'XP' OR PYF_PAY_DET_CD = 'XX' OR\r\n"
  "                                         PYF_PAY_DET_CD = 'XY'  OR PYF_PAY_DET_CD = 'XZ' OR PYF_PAY_DET_CD = 'XC' OR\r\n"
  "                                         PYF_PAY_DET_CD = 'XI'  OR PYF_PAY_DET_CD = 'XG'  OR PYF_PAY_DET_CD = 'XH' OR\r\n"
  "                                         PYF_PAY_DET_CD = 'XD'  OR PYF_PAY_DET_CD = 'XE'  OR PYF_PAY_DET_CD = 'XF' OR\r\n"
  "                                         PYF_PAY_DET_CD = 'XO'  OR PYF_PAY_DET_CD = 'X8'  OR PYF_PAY_DET_CD = 'JB' OR\r\n"
  "                                         PYF_PAY_DET_CD = 'JA'  OR PYF_PAY_DET_CD = 'XL' OR PYF_PAY_DET_CD = 'XZ' OR \t\t\t\t\t\t\t   PYF_PAY_DET_CD = 'X5' OR PYF_PAY_DET_CD = 'QB'  OR "
  "PYF_PAY_DET_CD = 'QC'  OR \t\t\t\t\t\t   PYF_PAY_DET_CD = 'JJ' OR PYF_PAY_DET_CD = 'JO' OR PYF_PAY_DET_CD = 'QA')  )\r\n"
  "                                         AND PYF_ADJ_RSN_IDC = 'N' ),\r\n"
  '\r\n'
  "--NOT ISNULL(SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'JO' AND PYF_ACTUAL_AMT != 0 AND \t--\t\t\t\t\t\t   PYF_ADJ_RSN_IDC = 'N')),\r\n"
  '\r\n'
  "--                  SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'JO' AND PYF_ACTUAL_AMT != 0 AND \t\t\t--\t                        PYF_ADJ_RSN_IDC = 'N'),\r\n"
  '\r\n'
  '\r\n'
  '      0)'),
 ('ADJ_DCS_DEBT_AMT_MINUS',
  'DECODE(TRUE,\r\n'
  '\r\n'
  '\tNOT ISNULL (SUM(PYF_ACTUAL_AMT, \r\n'
  "\t\t\t\t\t\tPYF_PAY_DET_CD = 'QA' AND SUBSTR(PFY_ID_BREAK_SSN, 4, 1) = 'B' AND       \r\n"
  "                                                     PYF_ADJ_RSN_IDC = 'N')),\r\n"
  '\r\n'
  '\t\t\t\t\t      SUM(PYF_ACTUAL_AMT, \r\n'
  "\t\t\t\t\t\tPYF_PAY_DET_CD = 'QA' AND SUBSTR(PFY_ID_BREAK_SSN, 4, 1) = 'B' AND \t\t\t\t\t\t\t\t\t\t\tPYF_ADJ_RSN_IDC = 'N'),\r\n"
  '\r\n'
  '      0)'),
 ('ADJ_DCS_DEBT_AMT_PRIOR_YR',
  'DECODE(TRUE,\r\n'
  '\r\n'
  "NOT ISNULL(SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'Q2' AND PYF_ACTUAL_AMT  != 0 AND \t\t\t\t\t\t\t   PYF_ADJ_RSN_IDC = 'N') *-1),\r\n"
  '\r\n'
  "\t            SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'Q2' AND PYF_ACTUAL_AMT  != 0 AND \t\t\t\t\t\t\t     PYF_ADJ_RSN_IDC = 'N') *-1,\r\n"
  '\r\n'
  '      0)'),
 ('CPP_OTHER_PAY',
  'DECODE(TRUE,\r\n'
  '\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, \r\n'
  "\t\t\t\t(PYF_PAY_DET_CD = 'YR' OR PYF_PAY_DET_CD = 'P5'))),\r\n"
  '\r\n'
  '\t\tSUM(PYF_ACTUAL_AMT,\r\n'
  "\t\t             (PYF_PAY_DET_CD = 'YR' OR PYF_PAY_DET_CD = 'P5')),\r\n"
  '                                  \r\n'
  '                      0)'),
 ('CPP_OTHER_PAY_AFPS_DEBT_DED',
  'DECODE(TRUE,\r\n'
  '\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, \r\n'
  "\t\t\t\t(PYF_PAY_DET_CD = 'Q1' OR PYF_PAY_DET_CD = 'QA' OR\r\n"
  "\t\t\t\t PYF_PAY_DET_CD = 'QB' OR PYF_PAY_DET_CD = 'Q3' OR\r\n"
  "\t\t\t\t PYF_PAY_DET_CD = 'QC') AND PYF_ACTUAL_AMT  < 0)),\r\n"
  '\r\n'
  '\t\tSUM(PYF_ACTUAL_AMT,\r\n'
  "\t\t             (PYF_PAY_DET_CD = 'Q1' OR PYF_PAY_DET_CD = 'QA' OR\r\n"
  "\t\t\t\t PYF_PAY_DET_CD = 'QB' OR PYF_PAY_DET_CD = 'Q3' OR\r\n"
  "\t\t\t\t PYF_PAY_DET_CD = 'QC')  AND PYF_ACTUAL_AMT  < 0),\r\n"
  '                                  \r\n'
  '                      0)'),
 ('CPP_OTHER_PAY_AFPS_WORK_COND',
  'DECODE(TRUE,\r\n'
  '\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, \r\n'
  "\t\t\t\t(PYF_PAY_DET_CD = 'EE' OR PYF_PAY_DET_CD = 'ZL' OR PYF_PAY_DET_CD = 'A3' OR \t\t\t\t\t\tPYF_PAY_DET_CD = 'FE' OR PYF_PAY_DET_CD = 'YE'))),\r\n"
  '\r\n'
  '\t\tSUM(PYF_ACTUAL_AMT,\r\n'
  "\t\t             (PYF_PAY_DET_CD = 'EE' OR PYF_PAY_DET_CD = 'ZL' OR PYF_PAY_DET_CD = 'A3' OR \t\t\t\t\t\tPYF_PAY_DET_CD = 'FE' OR PYF_PAY_DET_CD = 'YE')),\r\n"
  '                                  \r\n'
  '                      0)'),
 ('ADJ_OTHER_PAY',
  'DECODE(TRUE,\r\n'
  '\tNOT ISNULL(SUM(PYF_ACTUAL_AMT,  \r\n'
  "\t\t\t\t((PYF_PAY_DET_CD = 'YR' OR PYF_PAY_DET_CD = 'P5') AND \r\n"
  "                          PYF_ADJ_RSN_IDC = 'N'))),\r\n"
  '\r\n'
  '       SUM(PYF_ACTUAL_AMT,\r\n'
  "                         ((PYF_PAY_DET_CD = 'YR' OR   PYF_PAY_DET_CD = 'P5') AND \r\n"
  "                          PYF_ADJ_RSN_IDC = 'N')),\r\n"
  '\r\n'
  '                      0)'),
 ('OC_1217_TOT',
  'DECODE(TRUE,\r\n'
  "\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'JO' AND PYF_ACTUAL_AMT  != 0)),\r\n"
  '\r\n'
  "      SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'JO' AND PYF_ACTUAL_AMT  != 0),\r\n"
  '\r\n'
  '                      0)'),
 ('FED_OPT_TAX_DED',
  'DECODE(TRUE,\r\n'
  '\t\r\n'
  "\tNOT ISNULL(FIRST(PYF_ITW_ADD, PYF_PAY_DET_CD = 'WD')), \r\n"
  '\r\n'
  "      FIRST(PYF_ITW_ADD, PYF_PAY_DET_CD = 'WD'),\r\n"
  '                                \r\n'
  '                       0)'),
 ('CPP_FED_WITH_DED',
  "DECODE(TRUE,\r\n\r\n\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'WD')),\r\n                       \r\n       SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'WD'),\r\n\r\n                      0)"),
 ('ADJ_FED_WITH_DED',
  'DECODE(TRUE, \r\n'
  '\r\n'
  "\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'WD' AND PYF_ADJ_RSN_IDC = 'N')),\r\n"
  '\r\n'
  "      SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'WD' AND PYF_ADJ_RSN_IDC = 'N'),\r\n"
  '\r\n'
  '                       0)'),
 ('ST_TAX_MAR_STAT',
  'DECODE(TRUE,\r\n'
  '\t\r\n'
  "\tNOT ISNULL(LAST(PYF_ITW_MS, PYF_PAY_DET_CD = 'WE')),\r\n"
  '\r\n'
  "\tLAST(PYF_ITW_MS, PYF_PAY_DET_CD = 'WE'),\r\n"
  '                                 \r\n'
  "                      ' ')\r\n"
  '\r\n'
  '\r\n'
  "--\tNOT ISNULL(FIRST(TO_DECIMAL(PYF_ITW_MS, 0), PYF_PAY_DET_CD = 'WE' AND IS_NUMBER(PYF_ITW_MS))),\r\n"
  '\r\n'
  "--\tFIRST(TO_DECIMAL(PYF_ITW_MS, 0), PYF_PAY_DET_CD = 'WE' AND IS_NUMBER(PYF_ITW_MS)),"),
 ('ST_TAX_EXEMP',
  'DECODE(TRUE,\r\n'
  '\r\n'
  "\t\tNOT ISNULL(LAST(PYF_ITW_XMP, PYF_PAY_DET_CD = 'WE')),\r\n"
  '\r\n'
  "              LAST(PYF_ITW_XMP, PYF_PAY_DET_CD = 'WE'),\r\n"
  '\r\n'
  '\t\t\t   0)\r\n'
  '\r\n'
  '\r\n'
  "--\t\tNOT ISNULL(FIRST(PYF_ITW_XMP, PYF_PAY_DET_CD = 'WE')),\r\n"
  '\r\n'
  "--              FIRST(PYF_ITW_XMP, PYF_PAY_DET_CD = 'WE'),"),
 ('ST_TAX_OPT_DED',
  'DECODE(TRUE,\r\n'
  '\t\r\n'
  "\tNOT ISNULL(LAST(PYF_ITW_ADD, PYF_PAY_DET_CD = 'WE')), \r\n"
  '\r\n'
  "      LAST(PYF_ITW_ADD, PYF_PAY_DET_CD = 'WE'),\r\n"
  '                                \r\n'
  '                       0)\r\n'
  '\r\n'
  '\r\n'
  "--\tNOT ISNULL(FIRST(PYF_ITW_ADD, PYF_PAY_DET_CD = 'WE')), \r\n"
  '\r\n'
  "--      FIRST(PYF_ITW_ADD, PYF_PAY_DET_CD = 'WE'),"),
 ('ST_TAX_CDE',
  'DECODE(TRUE,\r\n'
  "\tNOT ISNULL(LAST(SUBSTR(PYF_DDU_PYE, 1, 2),  PYF_PAY_DET_CD = 'WE')),\r\n"
  '\r\n'
  "\tLAST(SUBSTR(PYF_DDU_PYE, 1, 2), PYF_PAY_DET_CD = 'WE'),\r\n"
  '                                  \r\n'
  "                      ' ')\r\n"
  '\r\n'
  '\r\n'
  "--\tNOT ISNULL(FIRST(SUBSTR(PYF_DDU_PYE, 1, 2),  PYF_PAY_DET_CD = 'WE')),\r\n"
  '\r\n'
  "--\tFIRST(SUBSTR(PYF_DDU_PYE, 1, 2), PYF_PAY_DET_CD = 'WE'),"),
 ('CPP_ST_TAX_DED',
  "DECODE(TRUE,\r\n\r\n\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'WE')),\r\n                       \r\n       SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'WE'),\r\n\r\n                      0)"),
 ('ADJ_ST_TAX_DED',
  'DECODE(TRUE, \r\n'
  '\r\n'
  "\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'WE' AND PYF_ADJ_RSN_IDC = 'N')),\r\n"
  '\r\n'
  "      SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'WE' AND PYF_ADJ_RSN_IDC = 'N'),\r\n"
  '\r\n'
  '                       0)'),
 ('CITY_ST_CDE',
  'DECODE(TRUE,\r\n'
  '\r\n'
  "\tNOT ISNULL(LAST(SUBSTR(PYF_DDU_PYE, 1, 2),  PYF_PAY_DET_CD = 'WF')),\r\n"
  '\r\n'
  "\tLAST(SUBSTR(PYF_DDU_PYE, 1, 2), PYF_PAY_DET_CD = 'WF'),\r\n"
  '                                  \r\n'
  "                      ' ')\r\n"
  '\r\n'
  "--\tNOT ISNULL(FIRST(SUBSTR(PYF_DDU_PYE, 1, 2),  PYF_PAY_DET_CD = 'WF')),\r\n"
  '\r\n'
  "--\tFIRST(SUBSTR(PYF_DDU_PYE, 1, 2), PYF_PAY_DET_CD = 'WF'),"),
 ('CITY_ID_CDE',
  'DECODE(TRUE,\r\n'
  '\r\n'
  "\tNOT ISNULL(LAST(SUBSTR(PYF_DDU_PYE, 6, 4), PYF_PAY_DET_CD = 'WF')),\r\n"
  '\r\n'
  "      LAST(SUBSTR(PYF_DDU_PYE, 6, 4), PYF_PAY_DET_CD = 'WF'),\r\n"
  '\r\n'
  "                      ' ')\r\n"
  '\r\n'
  "--\tNOT ISNULL(FIRST(SUBSTR(PYF_DDU_PYE, 6, 4), PYF_PAY_DET_CD = 'WF')),\r\n"
  '\r\n'
  "--      FIRST(SUBSTR(PYF_DDU_PYE, 6, 4), PYF_PAY_DET_CD = 'WF'),"),
 ('CITY_MAR_STAT',
  'DECODE(TRUE,\r\n'
  '\t\r\n'
  "\tNOT ISNULL(LAST(PYF_ITW_MS, PYF_PAY_DET_CD = 'WF')),\r\n"
  '\r\n'
  "\tLAST(PYF_ITW_MS, PYF_PAY_DET_CD = 'WF'),\r\n"
  '                                 \r\n'
  "                      ' ')\r\n"
  '\r\n'
  '\r\n'
  "--\tNOT ISNULL(FIRST(TO_DECIMAL(PYF_ITW_MS, 0), PYF_PAY_DET_CD = 'WF' AND IS_NUMBER(PYF_ITW_MS))),\r\n"
  '\r\n'
  "--\tFIRST(TO_DECIMAL(PYF_ITW_MS, 0), PYF_PAY_DET_CD = 'WF' AND IS_NUMBER(PYF_ITW_MS)),"),
 ('CITY_EXEMP',
  'DECODE(TRUE,\r\n'
  '\r\n'
  "\t\tNOT ISNULL(LAST(PYF_ITW_XMP, PYF_PAY_DET_CD = 'WF')),\r\n"
  '\r\n'
  "              LAST(PYF_ITW_XMP, PYF_PAY_DET_CD = 'WF'),\r\n"
  '\r\n'
  '\t\t\t   0)\r\n'
  '\r\n'
  '\r\n'
  "--\t\tNOT ISNULL(FIRST(PYF_ITW_XMP, PYF_PAY_DET_CD = 'WF')),\r\n"
  '\r\n'
  "--              FIRST(PYF_ITW_XMP, PYF_PAY_DET_CD = 'WF'),"),
 ('CPP_CITY_DED', "DECODE(TRUE,\r\n\t\r\n\t\tNOT ISNULL( SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'WF')),\r\n\r\n            SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'WF'),\r\n\r\n                      0)"),
 ('ADJ_CITY_DED',
  'DECODE(TRUE,\r\n'
  '\t\t\r\n'
  "\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'WF' AND PYF_ADJ_RSN_IDC = 'N')),\r\n"
  '\r\n'
  "       SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'WF' AND PYF_ADJ_RSN_IDC = 'N'),\r\n"
  '\r\n'
  '                       0)'),
 ('CPP_LUMPSUM_LVPY',
  'DECODE(TRUE,\r\n'
  '\r\n'
  '\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, \r\n'
  "\t\t\t\t(PYF_PAY_DET_CD = 'PA' OR PYF_PAY_DET_CD = 'PB' OR PYF_PAY_DET_CD = 'PF' OR\r\n"
  "\t\t\t\t PYF_PAY_DET_CD = 'PL'  OR PYF_PAY_DET_CD = 'PK' OR PYF_PAY_DET_CD = 'PC' OR\r\n"
  "\t\t\t\t PYF_PAY_DET_CD = 'PD' OR PYF_PAY_DET_CD = 'PE' OR PYF_PAY_DET_CD = 'PG' OR\r\n"
  "\t\t\t\t PYF_PAY_DET_CD = 'PM'))),\r\n"
  '\r\n'
  '\t\tSUM(PYF_ACTUAL_AMT,\r\n'
  "                        (PYF_PAY_DET_CD = 'PA' OR PYF_PAY_DET_CD = 'PB' OR PYF_PAY_DET_CD = 'PF' OR\r\n"
  "                         PYF_PAY_DET_CD = 'PL'  OR PYF_PAY_DET_CD = 'PK' OR PYF_PAY_DET_CD = 'PC' OR\r\n"
  "                         PYF_PAY_DET_CD = 'PD' OR PYF_PAY_DET_CD = 'PE' OR PYF_PAY_DET_CD = 'PG' OR\r\n"
  "                         PYF_PAY_DET_CD = 'PM')),\r\n"
  '\r\n'
  '                      0)'),
 ('ADJ_LUMP_SUM',
  'DECODE(TRUE,\r\n'
  '\r\n'
  '\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, \r\n'
  "                        (PYF_PAY_DET_CD = 'PA' OR PYF_PAY_DET_CD = 'PB' OR PYF_PAY_DET_CD = 'PF' OR\r\n"
  "                         PYF_PAY_DET_CD = 'PL'  OR PYF_PAY_DET_CD = 'PK' OR PYF_PAY_DET_CD = 'PC' OR\r\n"
  "                         PYF_PAY_DET_CD = 'PD' OR PYF_PAY_DET_CD = 'PE' OR PYF_PAY_DET_CD = 'PG' OR\r\n"
  "                         PYF_PAY_DET_CD = 'PM') AND PYF_ADJ_RSN_IDC = 'N')),\r\n"
  '\r\n'
  '\t\tSUM(PYF_ACTUAL_AMT, \r\n'
  "                        (PYF_PAY_DET_CD = 'PA' OR PYF_PAY_DET_CD = 'PB' OR PYF_PAY_DET_CD = 'PF' OR\r\n"
  "                         PYF_PAY_DET_CD = 'PL'  OR PYF_PAY_DET_CD = 'PK' OR PYF_PAY_DET_CD = 'PC' OR\r\n"
  "                         PYF_PAY_DET_CD = 'PD' OR PYF_PAY_DET_CD = 'PE' OR PYF_PAY_DET_CD = 'PG' OR\r\n"
  "                         PYF_PAY_DET_CD = 'PM') AND PYF_ADJ_RSN_IDC = 'N'),\r\n"
  '\r\n'
  '                      0)'),
 ('RESTOR_AL_PAID_CPP',
  'DECODE(TRUE,\r\n'
  '\r\n'
  '\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, \r\n'
  "\t\t\t\t\t\t\t\tPYF_PAY_DET_CD = 'PC' OR PYF_PAY_DET_CD = 'PD' OR PYF_PAY_DET_CD = 'PE')),\r\n"
  '\r\n'
  '\t\tSUM(PYF_ACTUAL_AMT, \r\n'
  "\t\t\t\t\t\t\t\tPYF_PAY_DET_CD = 'PC' OR PYF_PAY_DET_CD = 'PD' OR PYF_PAY_DET_CD = 'PE'),\r\n"
  '\r\n'
  '                      0)'),
 ('RESTOR_AL_PAID_ADJ',
  'DECODE(TRUE,\r\n'
  '\t\t\r\n'
  '\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, \r\n'
  "\t\t\t\t\t\t(PYF_PAY_DET_CD = 'PC' OR PYF_PAY_DET_CD = 'PD' OR \r\n"
  "\t\t\t\t\t\t PYF_PAY_DET_CD = 'PE') AND PYF_ADJ_RSN_IDC = 'N')),\r\n"
  '\r\n'
  '\tSUM(PYF_ACTUAL_AMT, \r\n'
  "                         (PYF_PAY_DET_CD = 'PC' OR PYF_PAY_DET_CD = 'PD' OR \r\n"
  "                          PYF_PAY_DET_CD = 'PE') AND PYF_ADJ_RSN_IDC = 'N'),\r\n"
  '\r\n'
  '                      0)'),
 ('BASE_HRS',
  'DECODE(TRUE,\r\n'
  '\r\n'
  "--\t\t\t   NOT ISNULL(SUM(BASE_HRS_INPUT, PYF_PAY_DET_CD = 'RA')),\r\n"
  '\r\n'
  "--            \t\t   \t     SUM(BASE_HRS_INPUT, PYF_PAY_DET_CD = 'RA'),\r\n"
  '\r\n'
  "\t\t\t   NOT ISNULL(TRUNC(SUM(PYF_HRS_SCD_AMT, PYF_PAY_DET_CD = 'RA'))),\r\n"
  '\r\n'
  "            \t\t             TRUNC(SUM(PYF_HRS_SCD_AMT, PYF_PAY_DET_CD = 'RA')),\r\n"
  '\r\n'
  "--\t\t\t   NOT ISNULL(SUM(PYF_HRS_SCD_AMT, PYF_PAY_DET_CD = 'RA')),\r\n"
  '\r\n'
  "--            \t\t   SUM(PYF_HRS_SCD_AMT, PYF_PAY_DET_CD = 'RA'),\r\n"
  '\r\n'
  '                      0)'),
 ('BASE_HRS_TEST',
  'DECODE(TRUE,\r\n'
  '\r\n'
  "\t\t\t   NOT ISNULL(TRUNC(SUM(PYF_HRS_SCD_AMT, PYF_PAY_DET_CD = 'RA'))),\r\n"
  '\r\n'
  "            \t\t   TRUNC(SUM(PYF_HRS_SCD_AMT, PYF_PAY_DET_CD = 'RA')),\r\n"
  '\r\n'
  "--\t\t\t   NOT ISNULL(TRUNC(SUM(BASE_HRS_INPUT, PYF_PAY_DET_CD = 'RA'))),\r\n"
  '\r\n'
  "--            \t\t   TRUNC(SUM(BASE_HRS_INPUT, PYF_PAY_DET_CD = 'RA')),\r\n"
  '\r\n'
  '                      0)'),
 ('REG_HRS_CPP',
  "DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(PYF_HRS_SCD_AMT, PYF_PAY_DET_CD = 'RA')),\r\n\r\n                          SUM(PYF_HRS_SCD_AMT, PYF_PAY_DET_CD = 'RA'),\r\n\r\n                      0)"),
 ('REEMMP_ANNU_SWITCH', "DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(FIRST(PYF_PAY_DET_CD, PYF_PAY_DET_CD = 'UA')),\r\n\r\n                          'Y',\r\n\r\n                         'N')"),
 ('WORK_REEMP_OFFSET',
  "DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'UA')),\r\n\r\n                          SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'UA'),\r\n\r\n                      0)"),
 ('CPP_BASE_PAY',
  'DECODE(TRUE,\r\n'
  '\r\n'
  '\t\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, \r\n'
  "\t\t\t\t(PYF_PAY_DET_CD = 'RA' OR PYF_PAY_DET_CD = 'YT' OR \r\n"
  "                        \t PYF_PAY_DET_CD = 'YU' OR PYF_PAY_DET_CD = 'ZM' OR \r\n"
  "                           PYF_PAY_DET_CD = 'Y5' OR PYF_PAY_DET_CD = 'PK' OR\r\n"
  "                           PYF_PAY_DET_CD = 'PW'))),\r\n"
  '\r\n'
  '                        SUM(PYF_ACTUAL_AMT, \r\n'
  "\t\t\t\t\t(PYF_PAY_DET_CD = 'RA' OR PYF_PAY_DET_CD = 'YT' OR \r\n"
  "\t\t\t\t\t PYF_PAY_DET_CD = 'YU' OR PYF_PAY_DET_CD = 'ZM' OR \r\n"
  "\t\t\t\t\t PYF_PAY_DET_CD = 'Y5' OR PYF_PAY_DET_CD = 'PK' OR\r\n"
  "\t\t\t\t\t PYF_PAY_DET_CD = 'PW')),\r\n"
  '                      0)'),
 ('CPP_BASE_PAY_AFPS',
  'DECODE(TRUE,\r\n'
  '\r\n'
  '\t\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, \r\n'
  "\t\t\t\t(PYF_PAY_DET_CD = 'Q2'))),\r\n"
  '\r\n'
  '                        SUM(PYF_ACTUAL_AMT, \r\n'
  "\t\t\t\t\t(PYF_PAY_DET_CD = 'Q2')),\r\n"
  '                      0)'),
 ('ADJ_BASE_PAY',
  'DECODE(TRUE,\r\n'
  '\t\t\r\n'
  '\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, \r\n'
  "                         (PYF_PAY_DET_CD = 'RA'  OR PYF_PAY_DET_CD = 'YT' OR \r\n"
  "                          PYF_PAY_DET_CD = 'YU' OR PYF_PAY_DET_CD = 'ZM' OR \r\n"
  "                          PYF_PAY_DET_CD = 'Y5' OR PYF_PAY_DET_CD = 'PK' OR\r\n"
  "                          PYF_PAY_DET_CD = 'PW')\r\n"
  "                          AND PYF_ADJ_RSN_IDC = 'N')),\r\n"
  '\r\n'
  '             SUM(PYF_ACTUAL_AMT,\r\n'
  "                      \t(PYF_PAY_DET_CD = 'RA'  OR PYF_PAY_DET_CD = 'YT' OR \r\n"
  "                           PYF_PAY_DET_CD = 'YU' OR PYF_PAY_DET_CD = 'ZM' OR \r\n"
  "                           PYF_PAY_DET_CD = 'Y5' OR PYF_PAY_DET_CD = 'PK' OR\r\n"
  "                           PYF_PAY_DET_CD = 'PW')\r\n"
  "                           AND PYF_ADJ_RSN_IDC = 'N'),\r\n"
  '\r\n'
  '                      0)\r\n'
  '\r\n'
  '\r\n'),
 ('MP_POOL_DES',
  'DECODE(TRUE,\r\n'
  '\r\n'
  '\t\t\tNOT ISNULL(FIRST(PYF_PAY_DET_CD, \r\n'
  "                      \tPYF_PAY_DET_CD = 'YV' OR PYF_PAY_DET_CD = 'YW' OR PYF_PAY_DET_CD = 'Y8' OR\r\n"
  "                      \tPYF_PAY_DET_CD = 'YX' OR PYF_PAY_DET_CD = 'YA'  OR  PYF_PAY_DET_CD = 'ZI')),\r\n"
  '\r\n'
  "                     'CASH',\r\n"
  '\r\n'
  "\t\t\t' ')"),
 ('CPP_CASH_AWARD',
  'DECODE(TRUE,\r\n'
  '\r\n'
  '\t\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, \r\n'
  "\t\t                      PYF_PAY_DET_CD = 'YV' OR PYF_PAY_DET_CD = 'YW' OR PYF_PAY_DET_CD = 'Y8' OR\r\n"
  "\t\t\t               PYF_PAY_DET_CD = 'YX' OR PYF_PAY_DET_CD = 'YA'  OR  PYF_PAY_DET_CD = 'ZI')),\r\n"
  '\r\n'
  '\t            SUM(PYF_ACTUAL_AMT,\r\n'
  "\t\t\t                PYF_PAY_DET_CD = 'YV' OR PYF_PAY_DET_CD = 'YW' OR PYF_PAY_DET_CD = 'Y8' OR\r\n"
  "\t                             PYF_PAY_DET_CD = 'YX' OR PYF_PAY_DET_CD = 'YA'  OR  PYF_PAY_DET_CD = 'ZI'),\r\n"
  '\r\n'
  '                      0)'),
 ('ADJ_CAS_AWARD',
  'DECODE(TRUE,\r\n'
  '\r\n'
  '\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, \r\n'
  "\t                      (PYF_PAY_DET_CD = 'YV' OR PYF_PAY_DET_CD = 'YW' OR PYF_PAY_DET_CD = 'Y8' OR\r\n"
  "\t                       PYF_PAY_DET_CD = 'YX' OR PYF_PAY_DET_CD = 'YA'  OR  PYF_PAY_DET_CD = 'ZI') AND  \r\n"
  "\t                       PYF_ADJ_RSN_IDC = 'N')),\r\n"
  '\r\n'
  '\t      SUM(PYF_ACTUAL_AMT, \t                      \r\n'
  "\t\t\t\t  (PYF_PAY_DET_CD = 'YV' OR PYF_PAY_DET_CD = 'YW' OR PYF_PAY_DET_CD = 'Y8' OR\r\n"
  "\t                       PYF_PAY_DET_CD = 'YX' OR PYF_PAY_DET_CD = 'YA'  OR  PYF_PAY_DET_CD = 'ZI') AND  \r\n"
  "\t                       PYF_ADJ_RSN_IDC = 'N'),\r\n"
  '\r\n'
  '                       0)'),
 ('ALT_4_ROUTE_ID',
  'DECODE(TRUE,\r\n'
  '\t\t\r\n'
  '\t\tNOT ISNULL(FIRST(TO_DECIMAL(SUBSTR(PYF_DDU_PYE, 1, 8), 0),\r\n'
  "\t\t\t\tPYF_PAY_DET_CD = 'WL' AND IS_NUMBER(SUBSTR(PYF_DDU_PYE, 1, 8)))),\r\n"
  '\r\n'
  '\t\tFIRST(TO_DECIMAL(SUBSTR(PYF_DDU_PYE, 1, 8), 0),\r\n'
  "\t\t\t\tPYF_PAY_DET_CD = 'WL' AND IS_NUMBER(SUBSTR(PYF_DDU_PYE, 1, 8))),\r\n"
  '\r\n'
  '                      0)'),
 ('ALT_4_ROUTE_DIGIT',
  'DECODE(TRUE,\r\n'
  '\r\n'
  '\t\tNOT ISNULL(FIRST(TO_DECIMAL(SUBSTR(PYF_DDU_PYE, 9, 1), 0), \r\n'
  "                         PYF_PAY_DET_CD = 'WL' AND IS_NUMBER(SUBSTR(PYF_DDU_PYE, 9, 1)))),\r\n"
  '\r\n'
  '\t\tFIRST(TO_DECIMAL(SUBSTR(PYF_DDU_PYE, 9, 1), 0),\r\n'
  "                         PYF_PAY_DET_CD = 'WL' AND IS_NUMBER(SUBSTR(PYF_DDU_PYE, 9, 1))),\r\n"
  '\r\n'
  '                      0)'),
 ('CPP_ALT_4_DED',
  "DECODE(TRUE, \r\n\t\t\r\n\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'WL')),\r\n\r\n             SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'WL'),\r\n\r\n                       0)"),
 ('ALT_4_EE_ACCT_NO',
  'DECODE(TRUE,\r\n'
  '\t\t\r\n'
  "\t\tNOT ISNULL(FIRST(PFY_ID_BREAK_SSN  || PFY_ID_BREAK_CODE, PYF_PAY_DET_CD = 'WL')),\r\n"
  '\r\n'
  "             FIRST(PFY_ID_BREAK_SSN  || PFY_ID_BREAK_CODE, PYF_PAY_DET_CD = 'WL'),\r\n"
  '\r\n'
  "                      ' ')"),
 ('ALT_4_ACCT_TYPE',
  'DECODE(TRUE, \r\n'
  '\t\t\r\n'
  "\t\tNOT ISNULL(FIRST(PYF_ITW_MS,  PYF_PAY_DET_CD = 'WL')),\r\n"
  '            \r\n'
  "\t\tFIRST(PYF_ITW_MS, PYF_PAY_DET_CD = 'WL'),\r\n"
  '                                      \r\n'
  "                       ' ')"),
 ('CPP_LTC_DED',
  'DECODE(TRUE,\r\n'
  '\r\n'
  "\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'JD' OR PYF_PAY_DET_CD = 'JE')),\r\n"
  '\r\n'
  "            SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'JD' OR PYF_PAY_DET_CD = 'JE'),\r\n"
  '\r\n'
  '                      0)'),
 ('ADJ_LTC_DED',
  'DECODE(TRUE,\r\n'
  '\r\n'
  '\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, \r\n'
  "\t\t\t\t(PYF_PAY_DET_CD = 'JD' OR PYF_PAY_DET_CD = 'JE') AND PYF_ADJ_RSN_IDC = 'N')),\r\n"
  '\r\n'
  '            SUM(PYF_ACTUAL_AMT, \r\n'
  "\t\t\t\t(PYF_PAY_DET_CD = 'JD' OR PYF_PAY_DET_CD = 'JE') AND PYF_ADJ_RSN_IDC = 'N'),\r\n"
  '\r\n'
  '                      0)'),
 ('CPP_PSP_PAY',
  'DECODE(TRUE,\r\n'
  '\r\n'
  "\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'ZN' OR PYF_PAY_DET_CD = 'ZK')),\r\n"
  '\r\n'
  "            SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'ZN' OR PYF_PAY_DET_CD = 'ZK'),\r\n"
  '\r\n'
  '                      0)'),
 ('ADJ_PSP_PAY',
  'DECODE(TRUE,\r\n'
  '\r\n'
  '\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, \r\n'
  "                          (PYF_PAY_DET_CD = 'ZN' OR PYF_PAY_DET_CD = 'ZK') AND PYF_ADJ_RSN_IDC = 'N')),\r\n"
  '\r\n'
  '            SUM(PYF_ACTUAL_AMT, \r\n'
  "\t\t\t\t(PYF_PAY_DET_CD = 'ZN' OR PYF_PAY_DET_CD = 'ZK') AND PYF_ADJ_RSN_IDC = 'N'),\r\n"
  '\r\n'
  '                      0)'),
 ('HLTH_ENROL_CDE_1_2',
  'DECODE(TRUE, \r\n'
  '\r\n'
  "\t\tNOT ISNULL(LAST(SUBSTR(PFY_ID_BREAK_SSN, 1, 2),  PYF_PAY_DET_CD = 'WG')), \r\n"
  '\r\n'
  "\t\tLAST(SUBSTR(PFY_ID_BREAK_SSN, 1, 2), PYF_PAY_DET_CD = 'WG'),\r\n"
  '\r\n'
  "                       ' ')\r\n"
  '\r\n'
  "--\t\tNOT ISNULL(FIRST(SUBSTR(PFY_ID_BREAK_SSN, 1, 2),  PYF_PAY_DET_CD = 'WG')), \r\n"
  '\r\n'
  "--\t\tFIRST(SUBSTR(PFY_ID_BREAK_SSN, 1, 2), PYF_PAY_DET_CD = 'WG'),"),
 ('HLTH_ENROL_CDE_3',
  'DECODE(TRUE, \r\n'
  '\r\n'
  "\tNOT ISNULL(LAST(SUBSTR(PFY_ID_BREAK_SSN, 3, 1), PYF_PAY_DET_CD = 'WG')),\r\n"
  '\r\n'
  "\tLAST(SUBSTR(PFY_ID_BREAK_SSN, 3, 1), PYF_PAY_DET_CD = 'WG'),\r\n"
  '                     \r\n'
  "                       ' ')"),
 ('CPP_HLTH_DED', "DECODE(TRUE, \r\n\r\n\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'WG')),\r\n\r\n            SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'WG'),\r\n\r\n                       0)"),
 ('ADJ_HLTH_DED',
  'DECODE(TRUE, \r\n'
  '\r\n'
  "\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'WG' AND PYF_ADJ_RSN_IDC = 'N')),\r\n"
  '\r\n'
  "            SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'WG' AND PYF_ADJ_RSN_IDC = 'N'),\r\n"
  '\r\n'
  '                       0)'),
 ('COMP_HRS_PAID',
  'DECODE(TRUE,\r\n'
  '\r\n'
  "\t\tNOT ISNULL(SUM(PYF_HRS_SCD_AMT, PYF_PAY_DET_CD = 'P3' OR PYF_PAY_DET_CD = 'PS')),\r\n"
  '\r\n'
  "             SUM(PYF_HRS_SCD_AMT, PYF_PAY_DET_CD = 'P3' OR PYF_PAY_DET_CD = 'PS'),\r\n"
  '\r\n'
  '                      0)'),
 ('COMP_TIME_HRLY_RATE',
  'DECODE(TRUE,\r\n'
  '\r\n'
  "\t\tNOT ISNULL(LAST(PYF_PAY_RAT, PYF_PAY_DET_CD = 'P3' OR PYF_PAY_DET_CD = 'PS')),\r\n"
  '\r\n'
  "             LAST(PYF_PAY_RAT, PYF_PAY_DET_CD = 'P3' OR PYF_PAY_DET_CD = 'PS'),\r\n"
  '\r\n'
  '                      0)\r\n'
  '\r\n'
  "--\t\tNOT ISNULL(FIRST(PYF_PAY_RAT, PYF_PAY_DET_CD = 'P3' OR PYF_PAY_DET_CD = 'PS')),\r\n"
  '\r\n'
  "--             FIRST(PYF_PAY_RAT, PYF_PAY_DET_CD = 'P3' OR PYF_PAY_DET_CD = 'PS'),"),
 ('CPP_STAFFING', "DECODE(TRUE,\r\n\r\n\t\tNOT ISNULL(SUM(PYF_HRS_SCD_AMT, PYF_PAY_DET_CD = 'Y3')),\r\n\r\n\t      SUM(PYF_HRS_SCD_AMT,  PYF_PAY_DET_CD = 'Y3'),\r\n\r\n                     0)"),
 ('CPP_COUNTY_TAX_GROSS',
  "DECODE(TRUE, \r\n\r\n\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'VE')),\r\n\r\n\t      SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'VE'),\r\n\r\n                      0)"),
 ('CPP_TEA_GVT_TV_CONT',
  'DECODE(TRUE,\r\n'
  '\r\n'
  "\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'W8' OR PYF_PAY_DET_CD = 'W9')),\r\n"
  '\r\n'
  "             SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'W8' OR PYF_PAY_DET_CD = 'W9'),\r\n"
  '\r\n'
  '                      0)'),
 ('ADJ_TEA_GVT_TV_CONT',
  'DECODE(TRUE,\r\n'
  '\r\n'
  '\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT,  \r\n'
  "\t\t\t\t(PYF_PAY_DET_CD = 'W8' OR PYF_PAY_DET_CD = 'W9') AND PYF_ADJ_RSN_IDC = 'N')),\r\n"
  '\r\n'
  '\t      SUM(PYF_ACTUAL_AMT, \r\n'
  "\t\t\t\t(PYF_PAY_DET_CD = 'W8' OR PYF_PAY_DET_CD = 'W9') AND PYF_ADJ_RSN_IDC = 'N'),\r\n"
  '\r\n'
  '                      0)'),
 ('CPP_TEA_EMP_DED', "DECODE(TRUE,\r\n\r\n\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'W6')),\r\n\r\n            SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'W6'),\r\n\r\n                      0)"),
 ('ADJ_TEA_EMP_DED',
  'DECODE(TRUE,\r\n'
  '\r\n'
  "\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'W6' AND PYF_ADJ_RSN_IDC = 'N')),\r\n"
  '\r\n'
  "            SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'W6' AND PYF_ADJ_RSN_IDC = 'N'),\r\n"
  '\r\n'
  '                      0)'),
 ('CPP_FSAHC_DED', "DECODE(TRUE,\r\n\r\n\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'JM')),\r\n\r\n             SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'JM'),\r\n\r\n                       0)"),
 ('ADJ_FSAHC_DED',
  'DECODE(TRUE,\r\n'
  '\r\n'
  "\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'JM' AND PYF_ADJ_RSN_IDC = 'N')),\r\n"
  '\r\n'
  "            SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'JM' AND PYF_ADJ_RSN_IDC = 'N'),\r\n"
  '\r\n'
  '                      0)'),
 ('CPP_FSADC_DED', "DECODE(TRUE,\r\n\r\n\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'JL')),\r\n\r\n            SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'JL'),\r\n\r\n                      0)"),
 ('ADJ_FSADC_DED',
  'DECODE(TRUE,\r\n'
  '\r\n'
  "\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'JL' AND PYF_ADJ_RSN_IDC = 'N')),\r\n"
  '\r\n'
  "            SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'JL' AND PYF_ADJ_RSN_IDC = 'N'),\r\n"
  '\r\n'
  '                      0)'),
 ('CPP_TSP_OVER50', "DECODE(TRUE, \r\n\r\n\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'JV')),\r\n\r\n             SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'JV'),\r\n\r\n                      0)"),
 ('ADJ_TSP_OVER50',
  'DECODE(TRUE,\r\n'
  '\r\n'
  "\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'JV' AND PYF_ADJ_RSN_IDC ='N')),\r\n"
  '\r\n'
  "             SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'JV' AND PYF_ADJ_RSN_IDC = 'N'),\r\n"
  '\r\n'
  '                      0)'),
 ('CPP_OT_PAY',
  'DECODE(TRUE,\r\n'
  '\r\n'
  '\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, \r\n'
  "\t\t\t\t(PYF_PAY_DET_CD = 'OZ' OR PYF_PAY_DET_CD = 'OT' OR PYF_PAY_DET_CD = 'ZV' OR \t\t\t\t\t PYF_PAY_DET_CD = 'P3' OR PYF_PAY_DET_CD = 'PS' OR PYF_PAY_DET_CD = 'OF'))),\r\n"
  '\r\n'
  '\t       SUM(PYF_ACTUAL_AMT, \r\n'
  "\t\t\t\t(PYF_PAY_DET_CD = 'OZ' OR PYF_PAY_DET_CD = 'OT' OR PYF_PAY_DET_CD = 'ZV' OR \t\t\t\t\t PYF_PAY_DET_CD = 'P3' OR PYF_PAY_DET_CD = 'PS' OR PYF_PAY_DET_CD = 'OF')),\r\n"
  '\r\n'
  '                       0)'),
 ('ADJ_OT_PAY',
  'DECODE(TRUE,\r\n'
  '\t\t\r\n'
  '\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, \r\n'
  "\t                          (PYF_PAY_DET_CD = 'OZ' OR PYF_PAY_DET_CD = 'OT' OR PYF_PAY_DET_CD = 'ZV' OR\r\n"
  "\t                           PYF_PAY_DET_CD = 'P3' OR PYF_PAY_DET_CD = 'PS' OR PYF_PAY_DET_CD = 'OF') AND\r\n"
  "\t                           PYF_ADJ_RSN_IDC = 'N')),\r\n"
  '\r\n'
  '\t       SUM(PYF_ACTUAL_AMT, \t                          \r\n'
  "\t\t\t\t\t(PYF_PAY_DET_CD = 'OZ' OR PYF_PAY_DET_CD = 'OT' OR PYF_PAY_DET_CD = 'ZV' OR\r\n"
  "\t                           PYF_PAY_DET_CD = 'P3' OR PYF_PAY_DET_CD = 'PS' OR PYF_PAY_DET_CD = 'OF') AND\r\n"
  "\t                           PYF_ADJ_RSN_IDC = 'N'),\r\n"
  '\r\n'
  '                      0)'),
 ('HRS_OT_1',
  'DECODE(TRUE,\r\n'
  '\r\n'
  "\t\tNOT ISNULL(SUM(PYF_HRS_SCD_AMT, PYF_PAY_DET_CD = 'OZ' OR PYF_PAY_DET_CD = 'OT')),\r\n"
  '\r\n'
  "\t      SUM(PYF_HRS_SCD_AMT, PYF_PAY_DET_CD = 'OZ' OR PYF_PAY_DET_CD = 'OT'),\r\n"
  '\r\n'
  '                     0)'),
 ('HRS_OT_PL', "DECODE(TRUE,\r\n\r\n\t\tNOT ISNULL(SUM(PYF_HRS_SCD_AMT, PYF_PAY_DET_CD = 'OF')),\r\n\r\n\t       SUM(PYF_HRS_SCD_AMT, PYF_PAY_DET_CD = 'OF'),\r\n\r\n                     0)"),
 ('CPP_ND_PAY',
  'DECODE(TRUE,\r\n'
  '\r\n'
  '\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT,\r\n'
  "\t                         (PYF_PAY_DET_CD = 'ND' OR PYF_PAY_DET_CD = 'ZG' OR \r\n"
  "\t\t\t\t\tPYF_PAY_DET_CD = 'NT' OR PYF_PAY_DET_CD = 'ZH'))),\r\n"
  '\r\n'
  '\t \tSUM(PYF_ACTUAL_AMT,\r\n'
  "\t                         (PYF_PAY_DET_CD = 'ND' OR PYF_PAY_DET_CD = 'ZG' OR \r\n"
  "\t\t\t\t\tPYF_PAY_DET_CD = 'NT' OR PYF_PAY_DET_CD = 'ZH')),\r\n"
  '\r\n'
  '                       0)'),
 ('ADJ_ND_PAY',
  'DECODE(TRUE,\r\n'
  '\r\n'
  '\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, \r\n'
  "\t                         (PYF_PAY_DET_CD = 'ND' OR PYF_PAY_DET_CD = 'ZG' OR \r\n"
  "\t\t\t\t\tPYF_PAY_DET_CD = 'NT' OR PYF_PAY_DET_CD = 'ZH') AND\r\n"
  "\t                          PYF_ADJ_RSN_IDC = 'N')),\r\n"
  '\r\n'
  '\t        SUM(PYF_ACTUAL_AMT, \r\n'
  "\t                         (PYF_PAY_DET_CD = 'ND' OR PYF_PAY_DET_CD = 'ZG' OR \r\n"
  "\t\t\t\t\tPYF_PAY_DET_CD = 'NT' OR PYF_PAY_DET_CD = 'ZH') AND\r\n"
  "\t\t\t\t\tPYF_ADJ_RSN_IDC = 'N'),\r\n"
  '\r\n'
  '                     0)'),
 ('HRS_ND_1',
  'DECODE(TRUE,\r\n'
  '\r\n'
  "\t\tNOT ISNULL(SUM(PYF_HRS_SCD_AMT, PYF_PAY_DET_CD = 'ND')),\r\n"
  '\t                          \r\n'
  "\t     SUM(PYF_HRS_SCD_AMT, PYF_PAY_DET_CD = 'ND'),\r\n"
  '\r\n'
  '                      0)'),
 ('CPP_SD_PAY',
  'DECODE(TRUE,\r\n'
  '\r\n'
  '\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, \r\n'
  "\t                          (PYF_PAY_DET_CD = 'ZE' OR PYF_PAY_DET_CD = 'ZW' OR\r\n"
  "\t                           PYF_PAY_DET_CD = 'ZS'))),\r\n"
  '\r\n'
  '\t       SUM(PYF_ACTUAL_AMT, \r\n'
  "\t                          (PYF_PAY_DET_CD = 'ZE' OR PYF_PAY_DET_CD = 'ZW' OR\r\n"
  "\t                           PYF_PAY_DET_CD = 'ZS')),\r\n"
  '\r\n'
  '                      0)'),
 ('ADJ_SD_PAY',
  'DECODE(TRUE,\r\n'
  '\r\n'
  '\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, \r\n'
  "\t                          (PYF_PAY_DET_CD = 'ZE' OR PYF_PAY_DET_CD = 'ZW' OR\r\n"
  "\t                           PYF_PAY_DET_CD = 'ZS') AND PYF_ADJ_RSN_IDC = 'N')),\r\n"
  '\r\n'
  '\t      SUM(PYF_ACTUAL_AMT, \r\n'
  "\t                          (PYF_PAY_DET_CD = 'ZE' OR PYF_PAY_DET_CD = 'ZW' OR\r\n"
  "\t                           PYF_PAY_DET_CD = 'ZS') AND PYF_ADJ_RSN_IDC = 'N'),\r\n"
  '\r\n'
  '                      0)'),
 ('CPP_HOL_PAY',
  'DECODE(TRUE,\r\n'
  '\r\n'
  "\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, (PYF_PAY_DET_CD = 'ZF' OR PYF_PAY_DET_CD = 'ZU'))),\r\n"
  '\r\n'
  "\t       SUM(PYF_ACTUAL_AMT, (PYF_PAY_DET_CD = 'ZF' OR PYF_PAY_DET_CD = 'ZU')),\r\n"
  '\r\n'
  '                      0)'),
 ('ADJ_HOL_PAY',
  'DECODE(TRUE,\r\n'
  '\r\n'
  '\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, \r\n'
  "\t                          (PYF_PAY_DET_CD = 'ZF' OR PYF_PAY_DET_CD = 'ZU') AND\r\n"
  "\t                           PYF_ADJ_RSN_IDC = 'N')),\r\n"
  '\r\n'
  '\t        SUM(PYF_ACTUAL_AMT, \r\n'
  "\t                          (PYF_PAY_DET_CD = 'ZF' OR PYF_PAY_DET_CD = 'ZU') AND\r\n"
  "\t                           PYF_ADJ_RSN_IDC = 'N'),\r\n"
  '\r\n'
  '                      0)'),
 ('CPP_PD_PAY',
  'DECODE(TRUE,\r\n'
  '\r\n'
  "\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT,  (PYF_PAY_DET_CD = 'YG' OR PYF_PAY_DET_CD = 'YD'))),\r\n"
  '\t                        \r\n'
  "\t     \tSUM(PYF_ACTUAL_AMT, (PYF_PAY_DET_CD = 'YG' OR PYF_PAY_DET_CD = 'YD')),\r\n"
  '\r\n'
  '                       0)'),
 ('ADJ_PD_PAY',
  'DECODE(TRUE,\r\n'
  '\r\n'
  '\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, \r\n'
  "\t                          (PYF_PAY_DET_CD = 'YG' OR PYF_PAY_DET_CD = 'YD') AND\r\n"
  " \t                           PYF_ADJ_RSN_IDC = 'N')),\r\n"
  '\r\n'
  '\t        SUM(PYF_ACTUAL_AMT, \r\n'
  "\t                          (PYF_PAY_DET_CD = 'YG' OR PYF_PAY_DET_CD = 'YD') AND\r\n"
  " \t                           PYF_ADJ_RSN_IDC = 'N'),\r\n"
  '\r\n'
  '                      0)'),
 ('CPP_COLA_PAY', "DECODE(TRUE,\r\n\r\n\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'YC')),\r\n\r\n            SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'YC'),\r\n\r\n                      0)"),
 ('ADJ_COLA_PAY',
  'DECODE(TRUE,\r\n'
  '\r\n'
  "\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'YC' AND PYF_ADJ_RSN_IDC = 'N')),\r\n"
  '\r\n'
  "\t      SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'YC' AND PYF_ADJ_RSN_IDC = 'N'),\r\n"
  '\r\n'
  '                      0)'),
 ('CPP_UNIF_ALLOW',
  'DECODE(TRUE,\r\n'
  '\r\n'
  "\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'ZP')),\r\n"
  '\t                        \r\n'
  "\t       SUM(PYF_ACTUAL_AMT,  PYF_PAY_DET_CD = 'ZP'),\r\n"
  '\r\n'
  '                      0)'),
 ('ADJ_UNIF_ALLOW',
  'DECODE(TRUE,\r\n'
  '\r\n'
  "\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'ZP' AND PYF_ADJ_RSN_IDC = 'N')),\r\n"
  '                          \r\n'
  "              SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'ZP' AND PYF_ADJ_RSN_IDC = 'N'),\r\n"
  '\r\n'
  '                       0)'),
 ('CPP_SEV_PAY',
  'DECODE(TRUE,\r\n'
  '\r\n'
  "\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'YP')),\r\n"
  '                          \r\n'
  "             SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'YP'),\r\n"
  '\r\n'
  '                      0)'),
 ('ADJ_SEV_PAY',
  'DECODE(TRUE,\r\n'
  '\r\n'
  "\t\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'YP' AND PYF_ADJ_RSN_IDC = 'N')),\r\n"
  '\r\n'
  "\t              SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'YP' AND PYF_ADJ_RSN_IDC = 'N'),\r\n"
  '\r\n'
  '                       0)'),
 ('CPP_PAY_NS_FWIT', "DECODE(TRUE,\r\n\r\n\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'V8')),\r\n\r\n            SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'V8'),\r\n\r\n                      0)"),
 ('ADJ_PAY_NS_FWIT',
  'DECODE(TRUE,\r\n'
  '\r\n'
  "\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'V8' AND PYF_ADJ_RSN_IDC = 'N')) ,\r\n"
  '\r\n'
  "\t      SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'V8' AND PYF_ADJ_RSN_IDC = 'N'),\r\n"
  '\r\n'
  '                      0)'),
 ('CPP_PAY_S_FEDTX', "DECODE(TRUE,\r\n\r\n\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'VC')),\r\n\r\n\t      SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'VC'),\r\n\r\n                       0)"),
 ('CPP_CSR_DED',
  'DECODE(TRUE,\r\n'
  '\r\n'
  "\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, (PYF_PAY_DET_CD = 'WA' OR PYF_PAY_DET_CD = 'WQ'))),\r\n"
  '\r\n'
  "\t      SUM(PYF_ACTUAL_AMT, (PYF_PAY_DET_CD = 'WA' OR PYF_PAY_DET_CD = 'WQ')),\r\n"
  '\r\n'
  '                       0)'),
 ('ADJ_CSR_DED',
  'DECODE(TRUE,\r\n'
  '\r\n'
  '\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, \r\n'
  "\t\t\t\t\t(PYF_PAY_DET_CD = 'WA' OR PYF_PAY_DET_CD = 'WQ') AND\r\n"
  "\t                           PYF_ADJ_RSN_IDC = 'N')),\r\n"
  '\r\n'
  '\t    SUM(PYF_ACTUAL_AMT, \r\n'
  "\t                          (PYF_PAY_DET_CD = 'WA' OR PYF_PAY_DET_CD = 'WQ') AND\r\n"
  "\t\t\t\t\t  PYF_ADJ_RSN_IDC = 'N'),\r\n"
  '\r\n'
  '                       0)'),
 ('CPP_CSR_EMPLR', "DECODE(TRUE,\r\n\r\n\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'UB')),\r\n\r\n\t      SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'UB'),\r\n\r\n                       0)"),
 ('ADJ_CSR_EMPL_DED',
  'DECODE(TRUE,\r\n'
  '\r\n'
  "\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'UB' AND PYF_ADJ_RSN_IDC = 'N')),\r\n"
  '\r\n'
  "\t      SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'UB' AND PYF_ADJ_RSN_IDC = 'N'),\r\n"
  '\r\n'
  '                       0)'),
 ('CPP_PAY_S_CSR', "DECODE(TRUE,\r\n\r\n\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'VB')),\r\n\r\n\t      SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'VB'),\r\n\r\n                       0)"),
 ('CPP_FICA_DED', "DECODE(TRUE,\r\n\t\t\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'WM')),\r\n\r\n\t\t\t\tSUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'WM'),\r\n\r\n                       0)"),
 ('ADJ_FICA_DED',
  'DECODE(TRUE,\r\n'
  '\r\n'
  "\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'WM' AND PYF_ADJ_RSN_IDC ='N')),\r\n"
  '\r\n'
  "             SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'WM' AND PYF_ADJ_RSN_IDC = 'N'),\r\n"
  '\r\n'
  '                       0)'),
 ('CPP_FICA_EMPLR',
  'DECODE(TRUE,\r\n'
  '\r\n'
  "\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'UJ')),\r\n"
  '\r\n'
  "\t\tSUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'UJ'),\r\n"
  '\r\n'
  '                     0)\r\n'
  '\r\n'
  '--DECODE(TRUE,\r\n'
  "--                          PYF_PAY_DET_CD = 'UJ',\r\n"
  '--                                  SUM(PYF_ACTUAL_AMT)\r\n'
  '--                       )'),
 ('ADJ_FICA_EMPL_DED',
  'DECODE(TRUE,\r\n'
  '\r\n'
  "\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'UJ' AND PYF_ADJ_RSN_IDC = 'N')),\r\n"
  '\r\n'
  "\t      SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'UJ' AND PYF_ADJ_RSN_IDC = 'N'),\r\n"
  '\r\n'
  '                      0)'),
 ('CPP_PAY_S_FICA', "DECODE(TRUE,\r\n\r\n\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'VI')),\r\n\r\n            SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'VI'),\r\n\r\n                      0)"),
 ('ADJ_FICA_WAGES',
  'DECODE(TRUE,\r\n'
  '\r\n'
  "\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'VI' AND PYF_ADJ_RSN_IDC = 'N')),\r\n"
  '\r\n'
  "            SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'VI' AND PYF_ADJ_RSN_IDC = 'N'),\r\n"
  '\r\n'
  '                      0)'),
 ('CPP_MEDC_DED', "DECODE(TRUE,\r\n\r\n\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'WB')),\r\n\r\n\t      SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'WB'),\r\n\r\n                      0)"),
 ('ADJ_MEDC_DED',
  'DECODE(TRUE,\r\n'
  '\r\n'
  "\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'WB' AND PYF_ADJ_RSN_IDC = 'N')),\r\n"
  '\r\n'
  "\t      SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'WB' AND PYF_ADJ_RSN_IDC = 'N'),\r\n"
  '\r\n'
  '                      0)'),
 ('CPP_MEDC_EMPLR', "DECODE(TRUE,\r\n\r\n\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'UF')),\r\n\r\n\t      SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'UF'),\r\n\r\n                      0)"),
 ('ADJ_MEDC_EMPL_DED',
  'DECODE(TRUE,\r\n'
  '\r\n'
  "\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'UF' AND PYF_ADJ_RSN_IDC = 'N')),\r\n"
  '\r\n'
  "\t      SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'UF' AND PYF_ADJ_RSN_IDC = 'N'),\r\n"
  '\r\n'
  '                      0)'),
 ('CPP_PAY_S_MEDC', "DECODE(TRUE,\r\n\r\n\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'VF')),\r\n\r\n\t       SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'VF'),\r\n\r\n                      0)"),
 ('ADJ_MEDC_WAGES',
  'DECODE(TRUE,\r\n'
  '\r\n'
  "\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'VF' AND PYF_ADJ_RSN_IDC = 'N')),\r\n"
  '\r\n'
  "\t      SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'VF' AND PYF_ADJ_RSN_IDC = 'N'),\r\n"
  '\r\n'
  '                      0)'),
 ('CPP_FERS_EMP_DED',
  'DECODE(TRUE,\r\n'
  '\r\n'
  "\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, (PYF_PAY_DET_CD = 'WP' OR PYF_PAY_DET_CD = 'WR'))),\r\n"
  '\r\n'
  "\t      SUM(PYF_ACTUAL_AMT, (PYF_PAY_DET_CD = 'WP' OR PYF_PAY_DET_CD = 'WR')),\r\n"
  '\r\n'
  '                      0)'),
 ('ADJ_FERS_EMP_DED',
  'DECODE(TRUE,\r\n'
  '\r\n'
  '\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, \r\n'
  "\t\t\t\t\t(PYF_PAY_DET_CD = 'WP' OR PYF_PAY_DET_CD = 'WR') AND PYF_ADJ_RSN_IDC = 'N')),\r\n"
  '\r\n'
  '\t      SUM(PYF_ACTUAL_AMT, \r\n'
  "\t\t\t\t\t(PYF_PAY_DET_CD = 'WP' OR PYF_PAY_DET_CD = 'WR') AND PYF_ADJ_RSN_IDC = 'N'),\r\n"
  '\r\n'
  '                      0)'),
 ('CPP_FERS_AGY_DED', "DECODE(TRUE,\r\n\r\n\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'UC')),\r\n\r\n\t       SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'UC'),\r\n\r\n                       0)"),
 ('ADJ_FERS_AGY_DED',
  'DECODE(TRUE,\r\n'
  '\r\n'
  "\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'UC' AND PYF_ADJ_RSN_IDC = 'N')),\r\n"
  '\r\n'
  "\t      SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'UC' AND PYF_ADJ_RSN_IDC = 'N'),\r\n"
  '\r\n'
  '                      0)'),
 ('CPP_FERS_PAY_SUB',
  "DECODE(TRUE,\r\n\r\n\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'VG')),\r\n\r\n             SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'VG'),\r\n\r\n                       0)"),
 ('ADJ_FERS_WAGES',
  'DECODE(TRUE, \r\n'
  '\r\n'
  "\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'VG' AND PYF_ADJ_RSN_IDC = 'N')),\r\n"
  '\r\n'
  "             SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'VG' AND PYF_ADJ_RSN_IDC = 'N'),\r\n"
  '\r\n'
  '                       0)'),
 ('CPP_BOND_DED', "DECODE(TRUE,\r\n\r\n\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'XS')),\r\n\r\n             SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'XS'),\r\n\r\n                       0)"),
 ('ADJ_BOND_DED',
  'DECODE(TRUE,\r\n'
  '\r\n'
  "\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'XS' AND PYF_ADJ_RSN_IDC = 'N')),\r\n"
  '\r\n'
  "            SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'XS' AND PYF_ADJ_RSN_IDC = 'N'),\r\n"
  '\r\n'
  '                       0)'),
 ('CPP_LI_REG_DED',
  'DECODE(TRUE,\r\n'
  '\r\n'
  "                          NOT ISNULL(SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'WH')),\r\n"
  '\r\n'
  "\t\t\t\tSUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'WH'),\r\n"
  '\r\n'
  '\t\t         0)\r\n'
  '\r\n'
  '--DECODE(TRUE,\r\n'
  "--                          PYF_PAY_DET_CD = 'WH' AND NOT ISNULL(PYF_ACTUAL_AMT),\r\n"
  '--                                  SUM(PYF_ACTUAL_AMT,\r\n'
  "--                                               PYF_PAY_DET_CD = 'WH' AND NOT ISNULL(PYF_ACTUAL_AMT)),\r\n"
  '--                       0)'),
 ('ADJ_LI_REG_DED',
  'DECODE(TRUE,\r\n'
  '\r\n'
  "\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'WH' AND PYF_ADJ_RSN_IDC = 'N')),\r\n"
  '\r\n'
  "            SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'WH' AND PYF_ADJ_RSN_IDC = 'N'),\r\n"
  '\r\n'
  '                       0)'),
 ('CPP_LI_EMPLR', "DECODE(TRUE,\r\n\r\n\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'UG')),\r\n\r\n\t\tSUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'UG'),\r\n\r\n                       0)"),
 ('CPP_LI_OPT_DED', "DECODE(TRUE,\r\n\r\n\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'WI')),\r\n\r\n            SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'WI'),\r\n\r\n                       0)"),
 ('ADJ_LI_OPT_DED',
  'DECODE(TRUE,\r\n'
  '\r\n'
  "\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'WI' AND PYF_ADJ_RSN_IDC = 'N')),\r\n"
  '\r\n'
  "            SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'WI' AND PYF_ADJ_RSN_IDC = 'N'),\r\n"
  '\r\n'
  '                       0)'),
 ('CPP_FEGLI_OPTB', "DECODE(TRUE,\r\n\r\n\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'WJ')),\r\n\r\n            SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'WJ'),\r\n\r\n                       0)"),
 ('ADJ_FEGLI_OPTB',
  'DECODE(TRUE,\r\n'
  '\r\n'
  "\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'WJ' AND PYF_ADJ_RSN_IDC = 'N')),\r\n"
  '\r\n'
  "            SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'WJ' AND PYF_ADJ_RSN_IDC = 'N'),\r\n"
  '\r\n'
  '                       0)'),
 ('CPP_FEGLI_OPTC', "DECODE(TRUE,\r\n\r\n\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'WK')),\r\n\r\n            SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'WK'),\r\n\r\n                       0)"),
 ('ADJ_FEGLI_OPTC',
  'DECODE(TRUE,\r\n'
  '\r\n'
  "\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'WK' AND PYF_ADJ_RSN_IDC = 'N')),\r\n"
  '\r\n'
  "            SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'WK' AND PYF_ADJ_RSN_IDC = 'N'),\r\n"
  '\r\n'
  '                       0)'),
 ('CPP_CHAR_DED', "DECODE(TRUE,\r\n\r\n\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'XQ')),\r\n\r\n             SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'XQ'),\r\n\r\n                       0)"),
 ('ADJ_CHAR_DED',
  'DECODE(TRUE,\r\n'
  '\r\n'
  "\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'XQ' AND PYF_ADJ_RSN_IDC = 'N')),\r\n"
  '\r\n'
  "             SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'XQ' AND PYF_ADJ_RSN_IDC = 'N'),\r\n"
  '\r\n'
  '                       0)'),
 ('CPP_UNION_1_DED',
  "DECODE(TRUE,\r\n\r\n\t\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'XR')),\r\n\r\n\t             SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'XR'),\r\n\r\n                       0)"),
 ('ADJ_UNION_DED',
  'DECODE(TRUE,\r\n'
  '\r\n'
  "\t\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'XR' AND PYF_ADJ_RSN_IDC = 'N')),\r\n"
  '\r\n'
  "                   SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'XR' AND PYF_ADJ_RSN_IDC = 'N'),\r\n"
  '\r\n'
  '                       0)'),
 ('CPP_QUARTERS_DED',
  'DECODE(TRUE,\r\n'
  '\r\n'
  '\t\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, \r\n'
  "\t\t\t\tPYF_PAY_DET_CD = 'XU' AND \r\n"
  "\t\t\t\t\t\t(PFY_ID_BREAK_CODE  != 'MEAL'  OR ISNULL(PFY_ID_BREAK_CODE) ))),\r\n"
  '\r\n'
  '                   SUM(PYF_ACTUAL_AMT, \r\n'
  "\t\t\t\tPYF_PAY_DET_CD = 'XU' AND \r\n"
  "\t\t\t\t\t\t(PFY_ID_BREAK_CODE  != 'MEAL' OR ISNULL(PFY_ID_BREAK_CODE))),\r\n"
  '\r\n'
  '                      0)'),
 ('ADJ_QUARTERS_DED',
  'DECODE(TRUE,\r\n'
  '\r\n'
  '\t\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, \r\n'
  "\t\t\t\tPYF_PAY_DET_CD = 'XU' AND \r\n"
  "                                  (PFY_ID_BREAK_CODE  != 'MEAL'  OR ISNULL(PFY_ID_BREAK_CODE)) AND \r\n"
  "                                  PYF_ADJ_RSN_IDC = 'N')),\r\n"
  '\r\n'
  '\t            SUM(PYF_ACTUAL_AMT, \r\n'
  "\t\t\t\tPYF_PAY_DET_CD = 'XU' AND \r\n"
  "                                    (PFY_ID_BREAK_CODE  != 'MEAL' OR ISNULL(PFY_ID_BREAK_CODE)) AND \r\n"
  "                                    PYF_ADJ_RSN_IDC = 'N'),\r\n"
  '\r\n'
  '                      0)'),
 ('CPP_SUBSIST_DED',
  'DECODE(TRUE,\r\n'
  '\r\n'
  '\t\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, \r\n'
  "\t\t\t\tPYF_PAY_DET_CD = 'XU' AND PFY_ID_BREAK_CODE  = 'MEAL')),\r\n"
  '\r\n'
  '                   SUM(PYF_ACTUAL_AMT, \r\n'
  "\t\t\t\tPYF_PAY_DET_CD = 'XU' AND PFY_ID_BREAK_CODE  = 'MEAL'),\r\n"
  '\r\n'
  '                      0)'),
 ('ADJ_SUBSIST_DED',
  'DECODE(TRUE,\r\n'
  '\r\n'
  '\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, \r\n'
  "\t\t\tPYF_PAY_DET_CD = 'XU' AND PFY_ID_BREAK_CODE  = 'MEAL' AND PYF_ADJ_RSN_IDC = 'N')),\r\n"
  '\r\n'
  '             SUM(PYF_ACTUAL_AMT, \r\n'
  "\t\t\tPYF_PAY_DET_CD = 'XU' AND PFY_ID_BREAK_CODE  = 'MEAL' AND PYF_ADJ_RSN_IDC = 'N'),\r\n"
  '\r\n'
  '                      0)'),
 ('CPP_SLRP', "DECODE(TRUE,\r\n\r\n\t\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD  = 'JS')),\r\n\r\n\t             SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD  = 'JS'),\r\n\r\n                      0)"),
 ('ADJ_SLRP',
  'DECODE(TRUE,\r\n'
  '\r\n'
  "\t\t\t NOT ISNULL(SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD  = 'JS' AND PYF_ADJ_RSN_IDC = 'N')),\r\n"
  '\r\n'
  "                     SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD  = 'JS' AND PYF_ADJ_RSN_IDC = 'N'),\r\n"
  '\r\n'
  '                       0)\r\n'),
 ('CPP_NET_PAY',
  'DECODE(TRUE,\r\n'
  '\r\n'
  '\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, \r\n'
  "\t\t\t\t                          (PYF_PAY_DET_CD  = 'AB' OR PYF_PAY_DET_CD = 'AD' OR\r\n"
  "\t\t\t\t                           PYF_PAY_DET_CD = 'AC') AND\r\n"
  '\t\t\t\t                           v_EFT_ROUT_ID_EXISTS_FLAG = FALSE)),\r\n'
  '\r\n'
  '\t       SUM(PYF_ACTUAL_AMT,\r\n'
  "\t\t\t\t                          (PYF_PAY_DET_CD  = 'AB' OR PYF_PAY_DET_CD = 'AD' OR\r\n"
  "\t\t\t\t                           PYF_PAY_DET_CD = 'AC') AND\r\n"
  '\t\t\t\t                           v_EFT_ROUT_ID_EXISTS_FLAG = FALSE),\r\n'
  '\r\n'
  '                       0)'),
 ('CPP_NET_PAY_TEST',
  'DECODE(TRUE,\r\n'
  "\t                          (PYF_PAY_DET_CD  = 'AB' OR PYF_PAY_DET_CD = 'AD' OR\r\n"
  "\t                           PYF_PAY_DET_CD = 'AC') AND\r\n"
  '\t                           v_EFT_ROUT_ID_EXISTS_FLAG = FALSE,\r\n'
  '\t                                  SUM(PYF_ACTUAL_AMT),\r\n'
  '                       0)'),
 ('ADJ_NET_PAY',
  'DECODE(TRUE,\r\n'
  '\r\n'
  '\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, \r\n'
  "\t\t\t\t\t                      (PYF_PAY_DET_CD  = 'AB' OR PYF_PAY_DET_CD = 'AD' OR PYF_PAY_DET_CD = 'AC') \r\n"
  '\t\t\t\t\t\tAND\r\n'
  '\t\t\t\t\t                       v_EFT_ROUT_ID_EXISTS_FLAG = FALSE AND \r\n'
  "\t\t\t\t\t\t\t\t    PYF_ADJ_RSN_IDC = 'N')),\r\n"
  '\r\n'
  '\t     SUM(PYF_ACTUAL_AMT, \r\n'
  "\t\t\t\t\t        (PYF_PAY_DET_CD  = 'AB' OR PYF_PAY_DET_CD = 'AD' OR PYF_PAY_DET_CD = 'AC') \r\n"
  '\t\t\t\t\t\tAND\r\n'
  '\t\t\t\t\t                         v_EFT_ROUT_ID_EXISTS_FLAG = FALSE AND \r\n'
  "\t\t\t\t\t\t\t\t      PYF_ADJ_RSN_IDC = 'N'),\r\n"
  '\r\n'
  '                       0)'),
 ('CPP_NET_ALT_DED',
  'DECODE(TRUE,\r\n'
  '\r\n'
  '\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT,\r\n'
  " \t                          (PYF_PAY_DET_CD  = 'AB' OR PYF_PAY_DET_CD = 'AD' OR\r\n"
  "\t                           PYF_PAY_DET_CD = 'AC') AND\r\n"
  '\t                           v_EFT_ROUT_ID_EXISTS_FLAG = TRUE)),\r\n'
  '\r\n'
  '\t\tSUM(PYF_ACTUAL_AMT,\r\n'
  "\t                          (PYF_PAY_DET_CD  = 'AB' OR PYF_PAY_DET_CD = 'AD' OR\r\n"
  "\t                           PYF_PAY_DET_CD = 'AC') AND\r\n"
  '\t                           v_EFT_ROUT_ID_EXISTS_FLAG = TRUE),\r\n'
  '\r\n'
  '                       0)'),
 ('CPP_CSA_DED',
  'DECODE(TRUE,\r\n'
  '\r\n'
  '\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, \r\n'
  "\t\t\t\t(PYF_PAY_DET_CD  = 'XA' OR PYF_PAY_DET_CD = 'XB'))),\r\n"
  '\r\n'
  "            SUM(PYF_ACTUAL_AMT, (PYF_PAY_DET_CD  = 'XA' OR PYF_PAY_DET_CD = 'XB')),\r\n"
  '\r\n'
  '                      0)'),
 ('CSA_RECIPIENT_NAME',
  'DECODE(TRUE,\r\n'
  '\r\n'
  '\t\tNOT ISNULL(FIRST(SUBSTR(PYF_DDU_PYE, 1, 5), \r\n'
  "\t\t\t\t\t(PYF_PAY_DET_CD  = 'XA' OR PYF_PAY_DET_CD = 'XB'))),\r\n"
  '\r\n'
  '             FIRST(SUBSTR(PYF_DDU_PYE, 1, 5), \r\n'
  "\t\t\t\t\t(PYF_PAY_DET_CD  = 'XA' OR PYF_PAY_DET_CD = 'XB')),\r\n"
  '\r\n'
  "                      ' ')"),
 ('CSA_RECIPIENT_ACCT_NO',
  'DECODE(TRUE,\r\n'
  '\r\n'
  '\t\tNOT ISNULL(FIRST(PFY_ID_BREAK_SSN || PFY_ID_BREAK_CODE  || SUBSTR(PFY_ID_FILLER, 1, 4),\r\n'
  "\t\t\t(PYF_PAY_DET_CD  = 'XA' OR PYF_PAY_DET_CD = 'XB'))),\r\n"
  '\r\n'
  '\r\n'
  '\t\tFIRST(PFY_ID_BREAK_SSN || PFY_ID_BREAK_CODE  || SUBSTR(PFY_ID_FILLER, 1, 4),\r\n'
  "                             (PYF_PAY_DET_CD  = 'XA' OR PYF_PAY_DET_CD = 'XB')),\r\n"
  '\r\n'
  "                      ' ')"),
 ('EIC_CPP_PAY',
  "DECODE(TRUE,\r\n\r\n\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'WN') * -1),\r\n\r\n             SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'WN') * -1,\r\n\r\n                       0)"),
 ('EIC_ADJ_PAY',
  'DECODE(TRUE,\r\n'
  '\r\n'
  "\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'WN' AND PYF_ADJ_RSN_IDC = 'N') * -1),\r\n"
  '\r\n'
  "             SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'WN' AND PYF_ADJ_RSN_IDC = 'N') * -1,\r\n"
  '\r\n'
  '                       0)'),
 ('PCA_CPP_PAY', "DECODE(TRUE, \r\n\r\n\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'YM')),\r\n\r\n             SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'YM'),\r\n\r\n                       0)"),
 ('PCA_ADJ_PAY',
  'DECODE(TRUE, \r\n'
  '\r\n'
  "\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'YM' AND PYF_ADJ_RSN_IDC = 'N')),\r\n"
  '\r\n'
  "             SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'YM' AND PYF_ADJ_RSN_IDC = 'N'),\r\n"
  '\r\n'
  '                      0)'),
 ('CPP_TSPA_PAY_SUB',
  "DECODE(TRUE,\r\n\r\n\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'VH')),\r\n\r\n            SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'VH'),\r\n\r\n                       0)"),
 ('ADJ_TSPA_PAY_SUB',
  'DECODE(TRUE,\r\n'
  '\r\n'
  "\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'VH' AND PYF_ADJ_RSN_IDC = 'N')),\r\n"
  '\r\n'
  "             SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'VH' AND PYF_ADJ_RSN_IDC = 'N'),\r\n"
  '\r\n'
  '                      0)'),
 ('CPP_TSPG_GBADIST',
  'DECODE(TRUE,\r\n'
  '\r\n'
  '\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, \r\n'
  "\t\t                             (PYF_PAY_DET_CD = 'UD' OR PYF_PAY_DET_CD = 'UM' OR \r\n"
  "\t\t                              PYF_PAY_DET_CD = 'UN'))),\r\n"
  '\r\n'
  '              SUM(PYF_ACTUAL_AMT,\r\n'
  "                             (PYF_PAY_DET_CD = 'UD' OR PYF_PAY_DET_CD = 'UM' OR \r\n"
  "                              PYF_PAY_DET_CD = 'UN')),\r\n"
  '\r\n'
  '                       0)'),
 ('ADJ_TSPG_GBADIST',
  'DECODE(TRUE,\r\n'
  '\r\n'
  '\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT,\r\n'
  "                              (PYF_PAY_DET_CD = 'UD' OR PYF_PAY_DET_CD = 'UM' OR \r\n"
  "                               PYF_PAY_DET_CD = 'UN') AND PYF_ADJ_RSN_IDC = 'N')),\r\n"
  '\r\n'
  '               SUM(PYF_ACTUAL_AMT,\r\n'
  "                             (PYF_PAY_DET_CD = 'UD' OR PYF_PAY_DET_CD = 'UM' OR \r\n"
  "                              PYF_PAY_DET_CD = 'UN') AND PYF_ADJ_RSN_IDC = 'N'),\r\n"
  '\r\n'
  '                      0)'),
 ('CPP_TSPG_EADIST',
  'DECODE(TRUE,\r\n'
  '\r\n'
  '\t\t  NOT ISNULL(SUM(PYF_ACTUAL_AMT, \r\n'
  "\t\t\t\t\t\t\t\t(PYF_PAY_DET_CD = 'XV' OR PYF_PAY_DET_CD = 'WU' OR \r\n"
  "\t\t\t                                 PYF_PAY_DET_CD = 'X7'  OR PYF_PAY_DET_CD = 'JR' OR \r\n"
  "\t\t\t\t\t\t\t\t PYF_PAY_DET_CD = 'JW'))),\r\n"
  '\r\n'
  '               SUM(PYF_ACTUAL_AMT,\r\n'
  "\t\t\t\t\t\t(PYF_PAY_DET_CD = 'XV' OR PYF_PAY_DET_CD = 'WU' OR \r\n"
  "\t\t\t\t\t\t PYF_PAY_DET_CD = 'X7'  OR PYF_PAY_DET_CD = 'JR' OR \r\n"
  "\t\t\t\t\t\t PYF_PAY_DET_CD = 'JW')),\r\n"
  '\r\n'
  '                       0)'),
 ('ADJ_TSPG_EADIST',
  'DECODE(TRUE,\r\n'
  '\r\n'
  '\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT,\r\n'
  "                              (PYF_PAY_DET_CD = 'XV' OR PYF_PAY_DET_CD = 'WU' OR \r\n"
  "                               PYF_PAY_DET_CD = 'X7' OR PYF_PAY_DET_CD = 'JR' OR \r\n"
  "\t\t\t\t      PYF_PAY_DET_CD = 'JW') AND PYF_ADJ_RSN_IDC = 'N')),\r\n"
  '\r\n'
  '             SUM(PYF_ACTUAL_AMT,\r\n'
  "                             (PYF_PAY_DET_CD = 'XV' OR PYF_PAY_DET_CD = 'WU' OR \r\n"
  "                              PYF_PAY_DET_CD = 'X7' OR PYF_PAY_DET_CD = 'JR' OR \r\n"
  "\t\t\t\t    PYF_PAY_DET_CD = 'JW') AND PYF_ADJ_RSN_IDC = 'N'),\r\n"
  '\r\n'
  '                       0)'),
 ('CPP_TSPG_GMADIST',
  'DECODE(TRUE,\r\n'
  '\r\n'
  "\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, (PYF_PAY_DET_CD = 'UI' OR PYF_PAY_DET_CD = 'UU'))),\r\n"
  '\r\n'
  "            SUM(PYF_ACTUAL_AMT, (PYF_PAY_DET_CD = 'UI' OR PYF_PAY_DET_CD = 'UU')),\r\n"
  '\r\n'
  '                       0)'),
 ('ADJ_TSPG_GMADIST',
  'DECODE(TRUE,\r\n'
  '\r\n'
  '\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT,\r\n'
  "                              (PYF_PAY_DET_CD = 'UI' OR PYF_PAY_DET_CD = 'UU') AND\r\n"
  "                              PYF_ADJ_RSN_IDC = 'N')),\r\n"
  '\r\n'
  '             SUM(PYF_ACTUAL_AMT,\r\n'
  "                             (PYF_PAY_DET_CD = 'UI' OR PYF_PAY_DET_CD = 'UU') AND\r\n"
  "                              PYF_ADJ_RSN_IDC = 'N'),\r\n"
  '\r\n'
  '                       0)'),
 ('HRS_ND_2', "DECODE(TRUE,\r\n\r\n\t\tNOT ISNULL(SUM(PYF_HRS_SCD_AMT, PYF_PAY_DET_CD = 'ZG')),\r\n\r\n             SUM(PYF_HRS_SCD_AMT, PYF_PAY_DET_CD = 'ZG'),\r\n\r\n                       0)"),
 ('HRS_ND_3', "DECODE(TRUE,\r\n\r\n\t\tNOT ISNULL(SUM(PYF_HRS_SCD_AMT, PYF_PAY_DET_CD = 'ZH')),\r\n\r\n            SUM(PYF_HRS_SCD_AMT, PYF_PAY_DET_CD = 'ZH'),\r\n\r\n                      0)"),
 ('HRS_SD_1', "DECODE(TRUE,\r\n\r\n\t\tNOT ISNULL(SUM(PYF_HRS_SCD_AMT, PYF_PAY_DET_CD = 'ZE')),\r\n\r\n             SUM(PYF_HRS_SCD_AMT, PYF_PAY_DET_CD = 'ZE'),\r\n\r\n                       0)"),
 ('HRS_HOL_1', "DECODE(TRUE,\r\n\r\n\t\tNOT ISNULL(SUM(PYF_HRS_SCD_AMT, PYF_PAY_DET_CD = 'ZF')),\r\n\r\n             SUM(PYF_HRS_SCD_AMT, PYF_PAY_DET_CD = 'ZF'),\r\n\r\n                       0)"),
 ('CPP_INST_AGY_PAID',
  "DECODE(TRUE,\r\n\r\n\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'YB')),\r\n\r\n            SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'YB'),\r\n\r\n                      0)"),
 ('CPP_ON_CALL_PAY',
  'DECODE(TRUE,\r\n'
  '\r\n'
  "\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, (PYF_PAY_DET_CD = 'ZT' OR PYF_PAY_DET_CD = 'ZX'))),\r\n"
  '\r\n'
  "            SUM(PYF_ACTUAL_AMT, (PYF_PAY_DET_CD = 'ZT' OR PYF_PAY_DET_CD = 'ZX')),\r\n"
  '\r\n'
  '                       0)'),
 ('CPP_T38_ONCALL_PAY',
  'DECODE(TRUE,\r\n'
  '\r\n'
  "\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, (PYF_PAY_DET_CD = 'ZT' OR PYF_PAY_DET_CD = 'ZX'))),\r\n"
  '\r\n'
  "            SUM(PYF_ACTUAL_AMT, (PYF_PAY_DET_CD = 'ZT' OR PYF_PAY_DET_CD = 'ZX')),\r\n"
  '\r\n'
  '                       0)'),
 ('CPP_ON_CALL_HRS',
  'DECODE(TRUE,\r\n'
  '\r\n'
  "\t\tNOT ISNULL(SUM(PYF_HRS_SCD_AMT, (PYF_PAY_DET_CD = 'ZT' OR PYF_PAY_DET_CD = 'ZX'))),\r\n"
  '\r\n'
  "            SUM(PYF_HRS_SCD_AMT, (PYF_PAY_DET_CD = 'ZT' OR PYF_PAY_DET_CD = 'ZX')),\r\n"
  '\r\n'
  '                       0)'),
 ('T38_ONCALL_HRS_CPP',
  'DECODE(TRUE,\r\n'
  '\r\n'
  "\t\tNOT ISNULL(SUM(PYF_HRS_SCD_AMT, (PYF_PAY_DET_CD = 'ZT' OR PYF_PAY_DET_CD = 'ZX'))),\r\n"
  '\r\n'
  "             SUM(PYF_HRS_SCD_AMT, (PYF_PAY_DET_CD = 'ZT' OR PYF_PAY_DET_CD = 'ZX')),\r\n"
  '\r\n'
  '                       0)'),
 ('ADJ_ON_CALL_PAY',
  'DECODE(TRUE,\r\n'
  '\r\n'
  "\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, (PYF_PAY_DET_CD = 'ZT' OR PYF_PAY_DET_CD = 'ZX') AND\r\n"
  "\t\t                               PYF_ADJ_RSN_IDC = 'N')),\r\n"
  '\r\n'
  '             SUM(PYF_ACTUAL_AMT,\r\n'
  "                             (PYF_PAY_DET_CD = 'ZT' OR PYF_PAY_DET_CD = 'ZX') AND\r\n"
  "\t\t\t\t    PYF_ADJ_RSN_IDC = 'N'),\r\n"
  '\r\n'
  '                     0)'),
 ('T38_OT_HRS_CPP',
  "DECODE(TRUE,\r\n\r\n\t\t\tNOT ISNULL(SUM(PYF_HRS_SCD_AMT, PYF_PAY_DET_CD = 'OT')),\r\n\r\n\t             SUM(PYF_HRS_SCD_AMT, PYF_PAY_DET_CD = 'OT'),\r\n\r\n                      0)"),
 ('T38_HOL_OT_HRS_CPP',
  "DECODE(TRUE,\r\n\r\n\t\tNOT ISNULL(SUM(PYF_HRS_SCD_AMT, PYF_PAY_DET_CD = 'ZV')),\r\n\r\n            SUM(PYF_HRS_SCD_AMT, PYF_PAY_DET_CD = 'ZV'),\r\n\r\n                      0)"),
 ('T38_ND_HRS_CPP',
  "DECODE(TRUE,\r\n\r\n\t\t\tNOT ISNULL(SUM(PYF_HRS_SCD_AMT, PYF_PAY_DET_CD = 'NT')),\r\n\r\n            \t\tSUM(PYF_HRS_SCD_AMT, PYF_PAY_DET_CD = 'NT'),\r\n\r\n                      0)"),
 ('T38_SAT_DIF_HRS_CPP',
  "DECODE(TRUE,\r\n\r\n\t\tNOT ISNULL(SUM(PYF_HRS_SCD_AMT, PYF_PAY_DET_CD = 'ZW')),\r\n\r\n            SUM(PYF_HRS_SCD_AMT, PYF_PAY_DET_CD = 'ZW'),\r\n\r\n                      0)"),
 ('T38_SUN_DIF_HRS_CPP',
  "DECODE(TRUE,\r\n\r\n\t\tNOT ISNULL(SUM(PYF_HRS_SCD_AMT, PYF_PAY_DET_CD = 'ZS')),\r\n\r\n             SUM(PYF_HRS_SCD_AMT, PYF_PAY_DET_CD = 'ZS'),\r\n\r\n                       0)"),
 ('CPP_UND_DED_G_PRYR_1',
  "DECODE(TRUE,\r\n\r\n\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'XW')),\r\n\r\n            SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'XW'),\r\n\r\n                       0)"),
 ('CPP_SEP_INCENT',
  'DECODE(TRUE,\r\n'
  '\r\n'
  "\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, (PYF_PAY_DET_CD = 'YS' OR PYF_PAY_DET_CD = 'Z9'))),\r\n"
  '\r\n'
  "             SUM(PYF_ACTUAL_AMT, (PYF_PAY_DET_CD = 'YS' OR PYF_PAY_DET_CD = 'Z9')),\r\n"
  '\r\n'
  '                      0)'),
 ('CPP_RECRUIT',
  'DECODE(TRUE,\r\n'
  '\r\n'
  "\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, (PYF_PAY_DET_CD = 'Y6' OR PYF_PAY_DET_CD = 'Z6'))),\r\n"
  '\r\n'
  "             SUM(PYF_ACTUAL_AMT, (PYF_PAY_DET_CD = 'Y6' OR PYF_PAY_DET_CD = 'Z6')),\r\n"
  '\r\n'
  '                      0)'),
 ('ADJ_RECRUIT',
  'DECODE(TRUE,\r\n'
  '\r\n'
  '\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT,\r\n'
  "                             (PYF_PAY_DET_CD = 'Y6' OR PYF_PAY_DET_CD = 'Z6') AND\r\n"
  "                              PYF_ADJ_RSN_IDC = 'N')),\r\n"
  '\r\n'
  '            SUM(PYF_ACTUAL_AMT,\r\n'
  "                             (PYF_PAY_DET_CD = 'Y6' OR PYF_PAY_DET_CD = 'Z6') AND\r\n"
  "                              PYF_ADJ_RSN_IDC = 'N'),\r\n"
  '\r\n'
  '                      0)'),
 ('CPP_RELOC',
  'DECODE(TRUE,\r\n'
  '\r\n'
  "\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, (PYF_PAY_DET_CD = 'Y7' OR PYF_PAY_DET_CD = 'Z7'))),\r\n"
  '\r\n'
  "            SUM(PYF_ACTUAL_AMT, (PYF_PAY_DET_CD = 'Y7' OR PYF_PAY_DET_CD = 'Z7')),\r\n"
  '\r\n'
  '                      0)'),
 ('ADJ_RELOC',
  'DECODE(TRUE,\r\n'
  '\r\n'
  '\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT,\r\n'
  "                             (PYF_PAY_DET_CD = 'Y7' OR PYF_PAY_DET_CD = 'Z7') AND\r\n"
  "                              PYF_ADJ_RSN_IDC = 'N')),\r\n"
  '\r\n'
  '             SUM(PYF_ACTUAL_AMT,\r\n'
  "                             (PYF_PAY_DET_CD = 'Y7' OR PYF_PAY_DET_CD = 'Z7') AND\r\n"
  "                              PYF_ADJ_RSN_IDC = 'N'),\r\n"
  '\r\n'
  '                      0)'),
 ('CPP_RETENT',
  'DECODE(TRUE,\r\n'
  '\r\n'
  '\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, \r\n'
  "\t\t\t\t(PYF_PAY_DET_CD = 'Y4' OR PYF_PAY_DET_CD = 'Z8'))),\r\n"
  '\r\n'
  '            SUM(PYF_ACTUAL_AMT,\r\n'
  "\t\t\t\t(PYF_PAY_DET_CD = 'Y4' OR PYF_PAY_DET_CD = 'Z8')),\r\n"
  '\r\n'
  '                      0)'),
 ('ADJ_RETENT',
  'DECODE(TRUE,\r\n'
  '\r\n'
  '\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT,\r\n'
  "                            (PYF_PAY_DET_CD = 'Y4' OR PYF_PAY_DET_CD = 'Z8') AND\r\n"
  "                             PYF_ADJ_RSN_IDC = 'N')),\r\n"
  '\r\n'
  '             SUM(PYF_ACTUAL_AMT,\r\n'
  "                            (PYF_PAY_DET_CD = 'Y4' OR PYF_PAY_DET_CD = 'Z8') AND\r\n"
  "                             PYF_ADJ_RSN_IDC = 'N'),\r\n"
  '\r\n'
  '                      0)'),
 ('SUSP_HRS_CPP', "DECODE(TRUE,\r\n\r\n\t\tNOT ISNULL(SUM(PYF_HRS_SCD_AMT, PYF_PAY_DET_CD = 'KB')),\r\n\r\n             SUM(PYF_HRS_SCD_AMT, PYF_PAY_DET_CD = 'KB'),\r\n\r\n                      0)"),
 ('REL_COMP_LS_PAY_CPP',
  'DECODE(TRUE,\r\n'
  '\r\n'
  "\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, (PYF_PAY_DET_CD = 'PT' OR PYF_PAY_DET_CD = 'PU'))),\r\n"
  '\r\n'
  "            SUM(PYF_ACTUAL_AMT, (PYF_PAY_DET_CD = 'PT' OR PYF_PAY_DET_CD = 'PU')),\r\n"
  '\r\n'
  '                      0)'),
 ('REL_COMP_LS_PAY_ADJ',
  'DECODE(TRUE,\r\n'
  '\r\n'
  '\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT,\r\n'
  "                             (PYF_PAY_DET_CD = 'PT' OR PYF_PAY_DET_CD = 'PU') AND\r\n"
  "                              PYF_ADJ_RSN_IDC = 'N')),\r\n"
  '\r\n'
  '             SUM(PYF_ACTUAL_AMT,\r\n'
  "                            (PYF_PAY_DET_CD = 'PT' OR PYF_PAY_DET_CD = 'PU') AND\r\n"
  "                             PYF_ADJ_RSN_IDC = 'N'),\r\n"
  '\r\n'
  '                      0)'),
 ('REL_COMP_LS_HRS',
  'DECODE(TRUE,\r\n'
  '\r\n'
  "\t\tNOT ISNULL(SUM(PYF_HRS_SCD_AMT, (PYF_PAY_DET_CD = 'PT' OR PYF_PAY_DET_CD = 'PU'))),\r\n"
  '\r\n'
  "             SUM(PYF_HRS_SCD_AMT, (PYF_PAY_DET_CD = 'PT' OR PYF_PAY_DET_CD = 'PU')),\r\n"
  '\r\n'
  '                      0)'),
 ('CR_HRS_LS_PAY_CPP',
  "DECODE(TRUE,\r\n\r\n\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'PR')),\r\n\r\n             SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'PR'),\r\n\r\n                      0)"),
 ('CR_HRS_LS_PAY_ADJ',
  'DECODE(TRUE,\r\n'
  '\r\n'
  "\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'PR' AND PYF_ADJ_RSN_IDC = 'N')),\r\n"
  '\r\n'
  "            SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'PR' AND PYF_ADJ_RSN_IDC = 'N'),\r\n"
  '\r\n'
  '                      0)'),
 ('CR_HRS_LS_HRS', "DECODE(TRUE,\r\n\r\n\t\tNOT ISNULL(SUM(PYF_HRS_SCD_AMT, PYF_PAY_DET_CD = 'PR')),\r\n\r\n             SUM(PYF_HRS_SCD_AMT, PYF_PAY_DET_CD = 'PR'),\r\n\r\n                      0)"),
 ('CPP_TEA_GVT_PK_CONT',
  "DECODE(TRUE,\r\n\r\n\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'W4')),\r\n\r\n             SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'W4'),\r\n\r\n                      0)"),
 ('CPP_LOAN_1_DED', "DECODE(TRUE,\r\n\r\n\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'WO')),\r\n\r\n             SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'WO'),\r\n\r\n                      0)"),
 ('ADJ_LOAN_1_DED',
  'DECODE(TRUE,\r\n'
  '\r\n'
  "\t\t\t\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'WO' AND PYF_ADJ_RSN_IDC = 'N')),\r\n"
  '\r\n'
  "                                     SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'WO' AND PYF_ADJ_RSN_IDC = 'N'),\r\n"
  '\r\n'
  '                      0)'),
 ('HRS_HAZARD_CPP',
  'DECODE(TRUE,\r\n'
  '\r\n'
  '\t\tNOT ISNULL(SUM(PYF_HRS_SCD_AMT,\r\n'
  "                             (lkp_POSITION_1  != 'W' AND lkp_POSITION_1 != 'X') AND\r\n"
  "                              (SUBSTR(PYF_PAY_DET_CD, 1, 1) = 'E' OR SUBSTR(PYF_PAY_DET_CD, 1, 1) = 'F'))),\r\n"
  '\r\n'
  '\t\t  SUM(PYF_HRS_SCD_AMT,\r\n'
  "                             (lkp_POSITION_1  != 'W' AND lkp_POSITION_1 != 'X') AND\r\n"
  "                              (SUBSTR(PYF_PAY_DET_CD, 1, 1) = 'E' OR SUBSTR(PYF_PAY_DET_CD, 1, 1) = 'F')),\r\n"
  '\r\n'
  '                      0)'),
 ('CPP_ST_TAX_GROSS',
  "DECODE(TRUE,\r\n\r\n\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'VD')),\r\n\r\n             SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'VD'),\r\n\r\n                      0)"),
 ('FURLO_HRS_CPP', "DECODE(TRUE,\r\n\r\n\t\tNOT ISNULL(SUM(PYF_HRS_SCD_AMT, PYF_PAY_DET_CD = 'KE')),\r\n\r\n             SUM(PYF_HRS_SCD_AMT, PYF_PAY_DET_CD = 'KE'),\r\n\r\n                      0)"),
 ('VIS_DENT_1_CDE',
  'DECODE(TRUE,\r\n'
  '\r\n'
  "\t\t\tNOT ISNULL(FIRST(PYF_PAY_DET_CD, PYF_PAY_DET_CD = 'JF')),\r\n"
  '                             \r\n'
  "           \t\tFIRST(PYF_PAY_DET_CD, PYF_PAY_DET_CD = 'JF'),\r\n"
  '\r\n'
  "                      ' ')"),
 ('VIS_DENT_1_CPP', "DECODE(TRUE,\r\n\r\n\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'JF')),\r\n\r\n             SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'JF'),\r\n\r\n                      0)"),
 ('VIS_DENT_2_CDE', "DECODE(TRUE,\r\n\r\n\t\tNOT ISNULL(FIRST(PYF_PAY_DET_CD, PYF_PAY_DET_CD = 'JG')),\r\n\r\n\t\tFIRST(PYF_PAY_DET_CD, PYF_PAY_DET_CD = 'JG'),\r\n\r\n                      ' ')"),
 ('VIS_DENT_2_CPP', "DECODE(TRUE,\r\n\r\n\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'JG')),\r\n\r\n             SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'JG'),\r\n\r\n                      0)"),
 ('VIS_DENT_3_CDE', "DECODE(TRUE,\r\n\r\n\t\tNOT ISNULL(FIRST(PYF_PAY_DET_CD, PYF_PAY_DET_CD = 'JH')),\r\n\r\n\t\tFIRST(PYF_PAY_DET_CD, PYF_PAY_DET_CD = 'JH'),\r\n\r\n                      ' ')"),
 ('VIS_DENT_3_CPP', "DECODE(TRUE,\r\n\r\n\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'JH')),\r\n\r\n             SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'JH'),\r\n\r\n                      0)"),
 ('CPP_HEALTH_SAVINGS',
  "DECODE(TRUE,\r\n\r\n\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'JX')),\r\n\r\n             SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'JX'),\r\n\r\n                      0)"),
 ('MANUAL_PAYMENTS', "DECODE(TRUE,\r\n\r\n\t\tNOT ISNULL(COUNT(*, PYF_PAY_DET_CD = 'AC')),\r\n\r\n             COUNT(*, PYF_PAY_DET_CD = 'AC'),\r\n\r\n                      0)"),
 ('COMP_HRS_ERND_CPP',
  "DECODE(TRUE,\r\n\r\n\t\tNOT ISNULL(SUM(PYF_HRS_SCD_AMT, PYF_PAY_DET_CD = 'CE')),\r\n\r\n             SUM(PYF_HRS_SCD_AMT, PYF_PAY_DET_CD = 'CE'),\r\n\r\n                      0)"),
 ('COMP_HRS_USED_CPP',
  "DECODE(TRUE,\r\n\r\n\t\tNOT ISNULL(SUM(PYF_HRS_SCD_AMT, PYF_PAY_DET_CD = 'CT')),\r\n\r\n             SUM(PYF_HRS_SCD_AMT, PYF_PAY_DET_CD = 'CT'),\r\n\r\n                      0)"),
 ('COMP_PAID_CPP', "DECODE(TRUE,\r\n\r\n\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'P3')),\r\n\r\n             SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'P3'),\r\n\r\n                      0)"),
 ('TRAVEL_COMP_HRS_ERND_CPP',
  "DECODE(TRUE,\r\n\r\n\t\tNOT ISNULL(SUM(PYF_HRS_SCD_AMT, PYF_PAY_DET_CD = 'CB')),\r\n\r\n             SUM(PYF_HRS_SCD_AMT, PYF_PAY_DET_CD = 'CB'),\r\n\r\n                      0)"),
 ('TRAVEL_COMP_HRS_USED_CPP',
  "DECODE(TRUE,\r\n\r\n\t\tNOT ISNULL(SUM(PYF_HRS_SCD_AMT, PYF_PAY_DET_CD = 'CF')),\r\n\r\n             SUM(PYF_HRS_SCD_AMT, PYF_PAY_DET_CD = 'CF'),\r\n\r\n                      0)"))

TYPE3_GROUP_BY = ('PP_END_YEAR', 'PP_NUM', 'PYF_EYE_ID_PDT3')

TYPE3_AGGREGATIONS = (('PYF_PAY_TAC_TYP_LINE', 'PYF_PAY_TAC_TYP_LINE'),
 ('PYF_PAY_DET_CD', 'PYF_PAY_DET_CD'),
 ('MP_POOL_DES', 'MP_POOL_DES'),
 ('ADJ_NO', 'DECODE(TRUE,\r\n\tNOT ISNULL(FIRST(ADJ_NO, ADJ_NO  != 0)),\r\n\r\n      FIRST(ADJ_NO, ADJ_NO != 0),\r\n\r\n                      0)'),
 ('lkp_HRLY_RATE', 'lkp_HRLY_RATE'),
 ('CPP_GROSS_PAY', 'DECODE(TRUE,\r\n                          NOT ISNULL(SUM(CPP_GROSS_PAY)),\r\n\r\n                                                 SUM(CPP_GROSS_PAY),\r\n                      0)'),
 ('CPP_GROSS_PAY_MINUS',
  '0\r\n'
  '\r\n'
  '--DECODE(TRUE,\r\n'
  ' --                         NOT ISNULL(\r\n'
  '--\t\t\t\t\t\t\tSUM(PYF_ACTUAL_AMT,\r\n'
  "--   \t\t\t\t                              (PYF_PAY_DET_CD = 'YC' OR PYF_PAY_DET_CD = 'ZP'))),\r\n"
  '\r\n'
  '--                                                 SUM(PYF_ACTUAL_AMT,\r\n'
  "--\t\t\t\t                                  (PYF_PAY_DET_CD = 'YC' OR PYF_PAY_DET_CD = 'ZP')),\r\n"
  '--                          0)\r\n'),
 ('ADJ_GROSS_PAY', 'DECODE(TRUE,\r\n\r\n                           NOT ISNULL(SUM(ADJ_GROSS_PAY)),\r\n\r\n\t\t\t\t SUM(ADJ_GROSS_PAY),\r\n\r\n\t\t          0)'),
 ('CPP_REF_DED_CDE',
  'DECODE(TRUE,\r\n'
  '\r\n'
  "                            NOT ISNULL(FIRST(CPP_REF_DED_CDE, MP_POOL_DES = 'REG')),\r\n"
  '\r\n'
  "       \t               \tFIRST(CPP_REF_DED_CDE,  MP_POOL_DES = 'REG'),\r\n"
  '\r\n'
  "                      ' ')"),
 ('CPP_REF_DED_AMT',
  'DECODE(TRUE,\r\n                               NOT ISNULL(SUM(CPP_REF_DED_AMT)),\r\n\r\n                      \t                SUM(CPP_REF_DED_AMT) ,\r\n                     0)'),
 ('CPP_HLTH_EMPLR', 'DECODE(TRUE,\r\n\r\n                        NOT ISNULL(SUM(CPP_HLTH_EMPLR)),\r\n\r\n                        SUM(CPP_HLTH_EMPLR),\r\n\r\n                       0)'),
 ('ADJ_HLTH_EMPLR', 'DECODE(TRUE,\r\n                         NOT ISNULL(SUM(ADJ_HLTH_EMPLR)),\r\n\r\n                         SUM(ADJ_HLTH_EMPLR),\r\n\r\n                      0)'),
 ('ADJ_REFUND_CDE',
  'DECODE(TRUE,\r\n'
  '\r\n'
  "                           NOT ISNULL(FIRST(ADJ_REFUND_CDE,  MP_POOL_DES = 'REG')),\r\n"
  '\r\n'
  "\t                    \tFIRST(ADJ_REFUND_CDE,  MP_POOL_DES = 'REG'),\r\n"
  '\r\n'
  "                       ' ')"),
 ('ADJ_REFUND_DED', 'DECODE(TRUE,\r\n                              NOT ISNULL(SUM(ADJ_REFUND_DED)),\r\n\r\n       \t                  SUM(ADJ_REFUND_DED),\r\n\r\n                      0)'),
 ('CPP_DCS_DEBT_AMT', 'DECODE (TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(CPP_DCS_DEBT_AMT)),\r\n\r\n\t\t\t\tSUM(CPP_DCS_DEBT_AMT),\r\n\r\n      \t\t\t    0)\r\n'),
 ('CPP_DCS_DEBT_AMT_MINUS',
  '0\r\n'
  '\r\n'
  '--DECODE (TRUE,\r\n'
  '--\tNOT ISNULL (SUM(PYF_ACTUAL_AMT, \r\n'
  "--\t\t\t\t\t\tPYF_PAY_DET_CD = 'QA' AND (SUBSTR(PFY_ID_BREAK_SSN, 4, 1) = 'B'))),\r\n"
  '\r\n'
  '--       SUM(PYF_ACTUAL_AMT, \r\n'
  "--\t\t\t\t\t\tPYF_PAY_DET_CD = 'QA' AND (SUBSTR(PFY_ID_BREAK_SSN, 4, 1)  = 'B' )),\r\n"
  '\r\n'
  '--      0)\r\n'),
 ('CPP_DCS_DEBT_AMT_PRIOR_YR',
  '0\r\n'
  '\r\n'
  '--DECODE (TRUE,\r\n'
  '\r\n'
  "--\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'Q2' AND PYF_ACTUAL_AMT  != 0) * -1),\r\n"
  '      \r\n'
  "--      SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'Q2' AND PYF_ACTUAL_AMT  != 0) * -1,\r\n"
  '\r\n'
  '--                       0)'),
 ('DCS_NBR_DEBTS', 'DECODE(TRUE,\r\n\r\n\t\t\tNOT ISNULL(SUM(DCS_NBR_DEBTS)),\r\n\r\n\t\t\tSUM(DCS_NBR_DEBTS) , \r\n\r\n\r\n     \t \t\t0)'),
 ('DCS_NBR_DEBTS_MINUS',
  '0\r\n'
  '\r\n'
  '--DECODE (TRUE,\r\n'
  '\r\n'
  "--\tNOT ISNULL (COUNT(*, PYF_PAY_DET_CD = 'QA' AND (SUBSTR(PFY_ID_BREAK_SSN, 4, 1) = 'B'))),\r\n"
  '\r\n'
  "--       COUNT(*,  PYF_PAY_DET_CD = 'QA' AND (SUBSTR(PFY_ID_BREAK_SSN, 4, 1)  = 'B' )),\r\n"
  '\r\n'
  '--      0)'),
 ('DCS_NBR_DEBTS_PRIOR_YR',
  '0\r\n'
  '\r\n'
  '--DECODE(TRUE,\r\n'
  '\r\n'
  "--\t\t      NOT ISNULL(COUNT(*, PYF_PAY_DET_CD = 'Q2' AND PYF_ACTUAL_AMT  != 0)),\r\n"
  '\r\n'
  "--\t            COUNT(*, PYF_PAY_DET_CD = 'Q2' AND PYF_ACTUAL_AMT  != 0),\r\n"
  '\r\n'
  '--      0)'),
 ('DCS_NBR_DEBTS_PREPAID_FEHB_PREM',
  '0\r\n'
  '\r\n'
  '--DECODE(TRUE,\r\n'
  '\r\n'
  "--\t\t      NOT ISNULL(COUNT(*, PYF_PAY_DET_CD = 'JO' AND PYF_ACTUAL_AMT  != 0)),\r\n"
  '\r\n'
  "--\t            COUNT(*, PYF_PAY_DET_CD = 'JO' AND PYF_ACTUAL_AMT  != 0),\r\n"
  '\r\n'
  '--      0)'),
 ('ADJ_DCS_DEBT_AMT', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(ADJ_DCS_DEBT_AMT)), \r\n\r\n\t\t\t\tSUM(ADJ_DCS_DEBT_AMT),\r\n\r\n\t\t      \t0)'),
 ('ADJ_DCS_DEBT_AMT_MINUS',
  '0\r\n'
  '\r\n'
  '--DECODE(TRUE,\r\n'
  '\r\n'
  '--\tNOT ISNULL (SUM(PYF_ACTUAL_AMT, \r\n'
  "--\t\t\t\t\t\tPYF_PAY_DET_CD = 'QA' AND SUBSTR(PFY_ID_BREAK_SSN, 4, 1) = 'B' AND       \r\n"
  "--                                                     PYF_ADJ_RSN_IDC = 'N')),\r\n"
  '\r\n'
  '--\t\t\t\t\t      SUM(PYF_ACTUAL_AMT, \r\n'
  "--\t\t\t\t\t\tPYF_PAY_DET_CD = 'QA' AND SUBSTR(PFY_ID_BREAK_SSN, 4, 1) = 'B' AND \t\t\t--\t\t\t\t\t\t\t\tPYF_ADJ_RSN_IDC = 'N'),\r\n"
  '\r\n'
  '--      0)'),
 ('ADJ_DCS_DEBT_AMT_PRIOR_YR',
  '0\r\n'
  '\r\n'
  '--DECODE(TRUE,\r\n'
  '\r\n'
  "--NOT ISNULL(SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'Q2' AND PYF_ACTUAL_AMT  != 0 AND \t--\t\t\t\t\t\t   PYF_ADJ_RSN_IDC = 'N') *-1),\r\n"
  '\r\n'
  "--\t            SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'Q2' AND PYF_ACTUAL_AMT  != 0 AND \t\t\t\t-\t\t\t     PYF_ADJ_RSN_IDC = 'N') *-1,\r\n"
  '\r\n'
  '--      0)'),
 ('CPP_OTHER_PAY', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(CPP_OTHER_PAY)),\r\n\r\n\t\t\t\tSUM(CPP_OTHER_PAY),\r\n                                  \r\n                      0)'),
 ('ADJ_OTHER_PAY', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(ADJ_OTHER_PAY)),\r\n\r\n       \t\t\tSUM(ADJ_OTHER_PAY),\r\n\r\n                      0)'),
 ('OC_1217_TOT', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(OC_1217_TOT)),\r\n\r\n      \t\t\t\t\tSUM(OC_1217_TOT),\r\n\r\n                      0)'),
 ('FED_OPT_TAX_DED',
  'DECODE(TRUE,\r\n'
  '\t\r\n'
  "\t\t\t\tNOT ISNULL(FIRST(FED_OPT_TAX_DED, MP_POOL_DES = 'REG')), \r\n"
  '\r\n'
  "      \t\t\t\t\tFIRST(FED_OPT_TAX_DED, MP_POOL_DES = 'REG'),\r\n"
  '                                \r\n'
  '                       0)'),
 ('CPP_FED_WITH_DED', 'DECODE(TRUE,\r\n\r\n\t\t\tNOT ISNULL(SUM(CPP_FED_WITH_DED)),\r\n                       \r\n       \t\t\tSUM(CPP_FED_WITH_DED),\r\n\r\n                      0)'),
 ('ADJ_FED_WITH_DED', 'DECODE(TRUE, \r\n\r\n\t\t\t\tNOT ISNULL(SUM(ADJ_FED_WITH_DED)),\r\n\r\n      \t\t\t\t\tSUM(ADJ_FED_WITH_DED),\r\n\r\n                       0)'),
 ('ST_TAX_MAR_STAT',
  'DECODE(TRUE,\r\n'
  '\t\r\n'
  "\t\t\t\tNOT ISNULL(FIRST(ST_TAX_MAR_STAT, MP_POOL_DES = 'REG')),\r\n"
  '\r\n'
  "\t\t\t\t\tFIRST(ST_TAX_MAR_STAT, MP_POOL_DES = 'REG'),\r\n"
  '                                 \r\n'
  "                      ' ')"),
 ('ST_TAX_EXEMP', "DECODE(TRUE,\r\n\r\n\t\t\tNOT ISNULL(FIRST(ST_TAX_EXEMP, MP_POOL_DES = 'REG')),\r\n\r\n              \t\tFIRST(ST_TAX_EXEMP, MP_POOL_DES = 'REG'),\r\n\r\n\t\t\t   0)"),
 ('ST_TAX_OPT_DED',
  'DECODE(TRUE,\r\n'
  '\t\r\n'
  "\t\t\t\tNOT ISNULL(FIRST(ST_TAX_OPT_DED, MP_POOL_DES = 'REG')), \r\n"
  '\r\n'
  "      \t\t\t\t\tFIRST(ST_TAX_OPT_DED, MP_POOL_DES = 'REG'),\r\n"
  '                                \r\n'
  '                       0)'),
 ('ST_TAX_CDE',
  'DECODE(TRUE,\r\n'
  '\r\n'
  "\t\t\t\tNOT ISNULL(FIRST(ST_TAX_CDE, MP_POOL_DES = 'REG')),\r\n"
  '\r\n'
  "\t\t\t\t\tFIRST(ST_TAX_CDE, MP_POOL_DES = 'REG'),\r\n"
  '                                  \r\n'
  "                      ' ')"),
 ('CPP_ST_TAX_DED', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(CPP_ST_TAX_DED)),\r\n                       \r\n       \t\t\t\tSUM(CPP_ST_TAX_DED),\r\n\r\n                      0)'),
 ('ADJ_ST_TAX_DED', 'DECODE(TRUE, \r\n\r\n\t\t\t\tNOT ISNULL(SUM(ADJ_ST_TAX_DED)),\r\n\r\n      \t\t\t\t\tSUM(ADJ_ST_TAX_DED),\r\n\r\n                       0)'),
 ('CITY_ST_CDE',
  'DECODE(TRUE,\r\n'
  '\r\n'
  "\t\t\tNOT ISNULL(FIRST(CITY_ST_CDE, MP_POOL_DES = 'REG')),\r\n"
  '\r\n'
  "\t\t\t\tFIRST(CITY_ST_CDE, MP_POOL_DES = 'REG'),\r\n"
  '                                  \r\n'
  "                      ' ')"),
 ('CITY_ID_CDE', "DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(FIRST(CITY_ID_CDE, MP_POOL_DES = 'REG')),\r\n\r\n      \t\t\t\t\tFIRST(CITY_ID_CDE, MP_POOL_DES = 'REG'),\r\n\r\n                      ' ')"),
 ('CITY_MAR_STAT',
  'DECODE(TRUE,\r\n'
  '\t\r\n'
  "\t\t\t\tNOT ISNULL(FIRST(CITY_MAR_STAT, MP_POOL_DES = 'REG')),\r\n"
  '\r\n'
  "\t\t\t\t\tFIRST(CITY_MAR_STAT, MP_POOL_DES = 'REG'),\r\n"
  '                                 \r\n'
  "                      ' ')"),
 ('CITY_EXEMP', "DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(FIRST(CITY_EXEMP, MP_POOL_DES = 'REG')),\r\n\r\n              \t\t\tFIRST(CITY_EXEMP, MP_POOL_DES = 'REG'),\r\n\r\n\t\t\t   0)"),
 ('CPP_CITY_DED', 'DECODE(TRUE,\r\n\t\r\n\t\t\t\tNOT ISNULL( SUM(CPP_CITY_DED)),\r\n\r\n            \t\t\t\tSUM(CPP_CITY_DED),\r\n\r\n                      0)'),
 ('ADJ_CITY_DED', 'DECODE(TRUE,\r\n\t\t\r\n\t\t\t\tNOT ISNULL(SUM(ADJ_CITY_DED)),\r\n\r\n       \t\t\t\tSUM(ADJ_CITY_DED),\r\n\r\n                       0)'),
 ('CPP_LUMPSUM_LVPY', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(CPP_LUMPSUM_LVPY)),\r\n\r\n\t\t\t\t\tSUM(CPP_LUMPSUM_LVPY),\r\n\r\n                      0)'),
 ('ADJ_LUMP_SUM', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(ADJ_LUMP_SUM)),\r\n\r\n\t\t\t\t\tSUM(ADJ_LUMP_SUM),\r\n\r\n                      0)'),
 ('RESTOR_AL_PAID_CPP', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(RESTOR_AL_PAID_CPP)),\r\n\r\n\t\t\t\t\tSUM(RESTOR_AL_PAID_CPP),\r\n\r\n                      0)'),
 ('RESTOR_AL_PAID_ADJ', 'DECODE(TRUE,\r\n\t\t\r\n\t\t\t\tNOT ISNULL(SUM(RESTOR_AL_PAID_ADJ)),\r\n\r\n\t\t\t\t\tSUM(RESTOR_AL_PAID_ADJ),\r\n\r\n                      0)'),
 ('BASE_HRS', 'DECODE(TRUE,\r\n\r\n\t\t\t   NOT ISNULL(SUM(BASE_HRS)),\r\n\r\n            \t\t             SUM(BASE_HRS),\r\n\r\n                      0)'),
 ('REG_HRS_CPP', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(REG_HRS_CPP)),\r\n\r\n                          \tSUM(REG_HRS_CPP),\r\n\r\n                      0)'),
 ('REEMMP_ANNU_SWITCH',
  "'N'\r\n\r\n--DECODE(TRUE,\r\n\r\n--\t\t\t\tNOT ISNULL(FIRST(PYF_PAY_DET_CD, PYF_PAY_DET_CD = 'UA')),\r\n\r\n--                          'Y',\r\n\r\n--                         'N')"),
 ('WORK_REEMP_OFFSET',
  '0\r\n'
  '\r\n'
  '--DECODE(TRUE,\r\n'
  '\r\n'
  "--\t\t\t\tNOT ISNULL(SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'UA')),\r\n"
  '\r\n'
  "--                          SUM(PYF_ACTUAL_AMT, PYF_PAY_DET_CD = 'UA'),\r\n"
  '\r\n'
  '--                      0)'),
 ('CPP_BASE_PAY', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(CPP_BASE_PAY)),\r\n\r\n                        \t\tSUM(CPP_BASE_PAY),\r\n\r\n                      0)'),
 ('ADJ_BASE_PAY', 'DECODE(TRUE,\r\n\t\t\r\n\t\t\t\tNOT ISNULL(SUM(ADJ_BASE_PAY)),\r\n\r\n             \t\t\tSUM(ADJ_BASE_PAY),\r\n\r\n                      0)\r\n\r\n\r\n'),
 ('MP_POOL_DES', "' '"),
 ('CPP_CASH_AWARD', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(CPP_CASH_AWARD)),\r\n\r\n\t            \t\t\tSUM(CPP_CASH_AWARD),\r\n\r\n                      0)'),
 ('ADJ_CAS_AWARD', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(ADJ_CAS_AWARD)),\r\n\r\n\t      \t\t\t\tSUM(ADJ_CAS_AWARD),\r\n\r\n                       0)'),
 ('RPT_CDE', "DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(FIRST(RPT_CDE, MP_POOL_DES = 'REG')),\r\n\r\n\t      \t\t\t\tFIRST(RPT_CDE, MP_POOL_DES = 'REG'),\r\n\r\n                       0)"),
 ('REEMPLED', "DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(FIRST(REEMPLED, REEMPLED = 'Y')),\r\n\r\n\t      \t\t\t\tFIRST(REEMPLED, REEMPLED = 'Y'),\r\n\r\n                       'N')"),
 ('HRLY_RATE_UA',
  "DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(FIRST(HRLY_RATE_UA, MP_POOL_DES = 'REG')),\r\n\r\n\t      \t\t\t\tFIRST(HRLY_RATE_UA, MP_POOL_DES = 'REG'),\r\n\r\n                       0)"),
 ('REEMP_ANN_CDE',
  "DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(FIRST(REEMP_ANN_CDE, MP_POOL_DES = 'REG')),\r\n\r\n\t      \t\t\t\tFIRST(REEMP_ANN_CDE, MP_POOL_DES = 'REG'),\r\n\r\n                       ' ')"),
 ('REEMP_ANU_HR_RTE',
  "DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(FIRST(REEMP_ANU_HR_RTE, MP_POOL_DES = 'REG')),\r\n\r\n\t      \t\t\t\tFIRST(REEMP_ANU_HR_RTE, MP_POOL_DES = 'REG'),\r\n\r\n                       0)"),
 ('CPP_LTC_DED', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(CPP_LTC_DED)),\r\n\r\n            \t\t\t\tSUM(CPP_LTC_DED),\r\n\r\n                      0)'),
 ('ADJ_LTC_DED', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(ADJ_LTC_DED)),\r\n\r\n            \t\t\t\tSUM(ADJ_LTC_DED),\r\n\r\n                      0)'),
 ('CPP_PSP_PAY', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(CPP_PSP_PAY)),\r\n\r\n            \t\t\t\tSUM(CPP_PSP_PAY),\r\n\r\n                      0)'),
 ('ADJ_PSP_PAY', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(ADJ_PSP_PAY)),\r\n\r\n            \t\t\t\tSUM(ADJ_PSP_PAY),\r\n\r\n                      0)'),
 ('HLTH_ENROL_CDE_1_2',
  "DECODE(TRUE, \r\n\r\n\t\t\t\tNOT ISNULL(FIRST(HLTH_ENROL_CDE_1_2, MP_POOL_DES = 'REG')), \r\n\r\n\t\t\t\t\tFIRST(HLTH_ENROL_CDE_1_2, MP_POOL_DES = 'REG'),\r\n\r\n                       ' ')"),
 ('HLTH_ENROL_CDE_3',
  'DECODE(TRUE, \r\n'
  '\r\n'
  "\t\t\t\tNOT ISNULL(FIRST(HLTH_ENROL_CDE_3, MP_POOL_DES = 'REG')),\r\n"
  '\r\n'
  "\t\t\t\t\tFIRST(HLTH_ENROL_CDE_3, MP_POOL_DES = 'REG'),\r\n"
  '                     \r\n'
  "                       ' ')"),
 ('CPP_HLTH_DED', 'DECODE(TRUE, \r\n\r\n\t\t\t\tNOT ISNULL(SUM(CPP_HLTH_DED)),\r\n\r\n            \t\t\t\tSUM(CPP_HLTH_DED),\r\n\r\n                       0)'),
 ('ADJ_HLTH_DED', 'DECODE(TRUE, \r\n\r\n\t\t\t\tNOT ISNULL(SUM(ADJ_HLTH_DED)),\r\n\r\n            \t\t\t\tSUM(ADJ_HLTH_DED),\r\n\r\n                       0)'),
 ('COMP_HRS_PAID', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(COMP_HRS_PAID)),\r\n\r\n             \t\t\tSUM(COMP_HRS_PAID),\r\n\r\n                      0)'),
 ('COMP_TIME_HRLY_RATE',
  'DECODE(TRUE,\r\n'
  '\r\n'
  "\t\t\t\tNOT ISNULL(FIRST(COMP_TIME_HRLY_RATE, MP_POOL_DES = 'REG')),\r\n"
  '\r\n'
  "             \t\t\tFIRST(COMP_TIME_HRLY_RATE, MP_POOL_DES = 'REG'),\r\n"
  '\r\n'
  '                      0)\r\n'),
 ('CPP_STAFFING', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(CPP_STAFFING)),\r\n\r\n\t      \t\t\t\tSUM(CPP_STAFFING),\r\n\r\n                     0)'),
 ('CPP_COUNTY_TAX_GROSS', 'DECODE(TRUE, \r\n\r\n\t\t\t\tNOT ISNULL(SUM(CPP_COUNTY_TAX_GROSS)),\r\n\r\n\t      \t\t\t\tSUM(CPP_COUNTY_TAX_GROSS),\r\n\r\n                      0)'),
 ('CPP_TEA_GVT_TV_CONT', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(CPP_TEA_GVT_TV_CONT)),\r\n\r\n             \t\t\tSUM(CPP_TEA_GVT_TV_CONT),\r\n\r\n                      0)'),
 ('ADJ_TEA_GVT_TV_CONT', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(ADJ_TEA_GVT_TV_CONT)),\r\n\r\n\t      \t\t\t\tSUM(ADJ_TEA_GVT_TV_CONT),\r\n\r\n                      0)'),
 ('CPP_TEA_EMP_DED', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(CPP_TEA_EMP_DED)),\r\n\r\n            \t\t\t\tSUM(CPP_TEA_EMP_DED),\r\n\r\n                      0)'),
 ('ADJ_TEA_EMP_DED', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(ADJ_TEA_EMP_DED)),\r\n\r\n            \t\t\t\tSUM(ADJ_TEA_EMP_DED),\r\n\r\n                      0)'),
 ('CPP_FSAHC_DED', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(CPP_FSAHC_DED)),\r\n\r\n             \t\t\tSUM(CPP_FSAHC_DED),\r\n\r\n                       0)'),
 ('ADJ_FSAHC_DED', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(ADJ_FSAHC_DED)),\r\n\r\n            \t\t\t\tSUM(ADJ_FSAHC_DED),\r\n\r\n                      0)'),
 ('CPP_FSADC_DED', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(CPP_FSADC_DED)),\r\n\r\n            \t\t\t\tSUM(CPP_FSADC_DED),\r\n\r\n                      0)'),
 ('ADJ_FSADC_DED', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(ADJ_FSADC_DED)),\r\n\r\n            \t\t\t\tSUM(ADJ_FSADC_DED),\r\n\r\n                      0)'),
 ('CPP_TSP_OVER50', 'DECODE(TRUE, \r\n\r\n\t\t\tNOT ISNULL(SUM(CPP_TSP_OVER50)),\r\n\r\n             \t\tSUM(CPP_TSP_OVER50),\r\n\r\n                      0)'),
 ('ADJ_TSP_OVER50', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(ADJ_TSP_OVER50)),\r\n\r\n             \t\t\tSUM(ADJ_TSP_OVER50),\r\n\r\n                      0)'),
 ('CPP_OT_PAY', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(CPP_OT_PAY)),\r\n\r\n\t       \t\t\tSUM(CPP_OT_PAY),\r\n\r\n                       0)'),
 ('ADJ_OT_PAY', 'DECODE(TRUE,\r\n\t\t\r\n\t\t\t\tNOT ISNULL(SUM(ADJ_OT_PAY)),\r\n\r\n\t       \t\t\tSUM(ADJ_OT_PAY),\r\n\r\n                      0)'),
 ('HRS_OT_1', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(HRS_OT_1)),\r\n\r\n\t      \t\t\t\tSUM(HRS_OT_1),\r\n\r\n                     0)'),
 ('HRS_OT_PL', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(HRS_OT_PL)),\r\n\r\n\t       \t\t\tSUM(HRS_OT_PL),\r\n\r\n                     0)'),
 ('CPP_ND_PAY', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(CPP_ND_PAY)),\r\n\r\n\t \t\t\t\tSUM(CPP_ND_PAY),\r\n\r\n                       0)'),
 ('ADJ_ND_PAY', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(ADJ_ND_PAY)),\r\n\r\n\t        \t\t\tSUM(ADJ_ND_PAY),\r\n\r\n                     0)'),
 ('HRS_ND_1', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(HRS_ND_1)),\r\n\t                          \r\n\t     \t\t\t\tSUM(HRS_ND_1),\r\n\r\n                      0)'),
 ('CPP_SD_PAY', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(CPP_SD_PAY)),\r\n\r\n\t       \t\t\tSUM(CPP_SD_PAY),\r\n\r\n                      0)'),
 ('ADJ_SD_PAY', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(ADJ_SD_PAY)),\r\n\r\n\t      \t\t\t\tSUM(ADJ_SD_PAY),\r\n\r\n                      0)'),
 ('CPP_HOL_PAY', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(CPP_HOL_PAY)),\r\n\r\n\t       \t\t\tSUM(CPP_HOL_PAY),\r\n\r\n                      0)'),
 ('ADJ_HOL_PAY', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(ADJ_HOL_PAY)),\r\n\r\n\t        \t\t\tSUM(ADJ_HOL_PAY),\r\n\r\n                      0)'),
 ('CPP_PD_PAY', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(CPP_PD_PAY)),\r\n\t                        \r\n\t     \t\t\t\tSUM(CPP_PD_PAY),\r\n\r\n                       0)'),
 ('ADJ_PD_PAY', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(ADJ_PD_PAY)),\r\n\r\n\t        \t\t\tSUM(ADJ_PD_PAY),\r\n\r\n                      0)'),
 ('CPP_COLA_PAY', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(CPP_COLA_PAY)),\r\n\r\n            \t\t\t\tSUM(CPP_COLA_PAY),\r\n\r\n                      0)'),
 ('ADJ_COLA_PAY', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(ADJ_COLA_PAY)),\r\n\r\n\t      \t\t\t\tSUM(ADJ_COLA_PAY),\r\n\r\n                      0)'),
 ('CPP_UNIF_ALLOW', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(CPP_UNIF_ALLOW)),\r\n\t                        \r\n\t       \t\t\tSUM(CPP_UNIF_ALLOW),\r\n\r\n                      0)'),
 ('ADJ_UNIF_ALLOW', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(ADJ_UNIF_ALLOW)),\r\n                          \r\n              \t\t\tSUM(ADJ_UNIF_ALLOW),\r\n\r\n                       0)'),
 ('CPP_SEV_PAY', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(CPP_SEV_PAY)),\r\n                          \r\n             \t\t\tSUM(CPP_SEV_PAY),\r\n\r\n                      0)'),
 ('ADJ_SEV_PAY', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(ADJ_SEV_PAY)),\r\n\r\n\t              \t\tSUM(ADJ_SEV_PAY),\r\n\r\n                       0)'),
 ('CPP_PAY_NS_FWIT', 'DECODE(TRUE,\r\n\r\n\t\t\tNOT ISNULL(SUM(CPP_PAY_NS_FWIT)),\r\n\r\n           \t \t\tSUM(CPP_PAY_NS_FWIT),\r\n\r\n                      0)'),
 ('ADJ_PAY_NS_FWIT', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(ADJ_PAY_NS_FWIT)) ,\r\n\r\n\t      \t\t\t\tSUM(ADJ_PAY_NS_FWIT),\r\n\r\n                      0)'),
 ('CPP_PAY_S_FEDTX', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(CPP_PAY_S_FEDTX)),\r\n\r\n\t      \t\t\t\tSUM(CPP_PAY_S_FEDTX),\r\n\r\n                       0)'),
 ('CPP_CSR_DED', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(CPP_CSR_DED)),\r\n\r\n\t      \t\t\t\tSUM(CPP_CSR_DED),\r\n\r\n                       0)'),
 ('ADJ_CSR_DED', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(ADJ_CSR_DED)),\r\n\r\n\t    \t\t\t\tSUM(ADJ_CSR_DED),\r\n\r\n                       0)'),
 ('CPP_CSR_EMPLR', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(CPP_CSR_EMPLR)),\r\n\r\n\t      \t\t\t\tSUM(CPP_CSR_EMPLR),\r\n\r\n                       0)'),
 ('ADJ_CSR_EMPL_DED', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(ADJ_CSR_EMPL_DED)),\r\n\r\n\t      \t\t\t\tSUM(ADJ_CSR_EMPL_DED),\r\n\r\n                       0)'),
 ('CPP_PAY_S_CSR', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(CPP_PAY_S_CSR)),\r\n\r\n\t      \t\t\t\tSUM(CPP_PAY_S_CSR),\r\n\r\n                       0)'),
 ('CPP_FICA_DED', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(CPP_FICA_DED)),\r\n\r\n\t\t\t\t\tSUM(CPP_FICA_DED),\r\n\r\n                       0)'),
 ('ADJ_FICA_DED', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(ADJ_FICA_DED)),\r\n\r\n             \t\t\tSUM(ADJ_FICA_DED),\r\n\r\n                       0)'),
 ('CPP_FICA_EMPLR', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(CPP_FICA_EMPLR)),\r\n\r\n\t\t\t\t\tSUM(CPP_FICA_EMPLR),\r\n\r\n                     0)'),
 ('ADJ_FICA_EMPL_DED', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(ADJ_FICA_EMPL_DED)),\r\n\r\n\t      \t\t\t\tSUM(ADJ_FICA_EMPL_DED),\r\n\r\n                      0)'),
 ('CPP_PAY_S_FICA', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(CPP_PAY_S_FICA)),\r\n\r\n            \t\t\t\tSUM(CPP_PAY_S_FICA),\r\n\r\n                      0)'),
 ('ADJ_FICA_WAGES', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(ADJ_FICA_WAGES)),\r\n\r\n            \t\t\t\tSUM(ADJ_FICA_WAGES),\r\n\r\n                      0)'),
 ('CPP_MEDC_DED', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(CPP_MEDC_DED)),\r\n\r\n\t      \t\t\t\tSUM(CPP_MEDC_DED),\r\n\r\n                      0)'),
 ('ADJ_MEDC_DED', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(ADJ_MEDC_DED)),\r\n\r\n\t      \t\t\t\tSUM(ADJ_MEDC_DED),\r\n\r\n                      0)'),
 ('CPP_MEDC_EMPLR', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(CPP_MEDC_EMPLR)),\r\n\r\n\t      \t\t\t\tSUM(CPP_MEDC_EMPLR),\r\n\r\n                      0)'),
 ('ADJ_MEDC_EMPL_DED', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(ADJ_MEDC_EMPL_DED)),\r\n\r\n\t      \t\t\t\tSUM(ADJ_MEDC_EMPL_DED),\r\n\r\n                      0)'),
 ('CPP_PAY_S_MEDC', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(CPP_PAY_S_MEDC)),\r\n\r\n\t       \t\t\tSUM(CPP_PAY_S_MEDC),\r\n\r\n                      0)'),
 ('ADJ_MEDC_WAGES', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(ADJ_MEDC_WAGES)),\r\n\r\n\t      \t\t\t\tSUM(ADJ_MEDC_WAGES),\r\n\r\n                      0)'),
 ('CPP_FERS_EMP_DED', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(CPP_FERS_EMP_DED)),\r\n\r\n\t      \t\t\t\tSUM(CPP_FERS_EMP_DED),\r\n\r\n                      0)'),
 ('ADJ_FERS_EMP_DED', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(ADJ_FERS_EMP_DED)),\r\n\r\n\t      \t\t\t\tSUM(ADJ_FERS_EMP_DED),\r\n\r\n                      0)'),
 ('CPP_FERS_AGY_DED', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(CPP_FERS_AGY_DED)),\r\n\r\n\t       \t\t\tSUM(CPP_FERS_AGY_DED),\r\n\r\n                       0)'),
 ('ADJ_FERS_AGY_DED', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(ADJ_FERS_AGY_DED)),\r\n\r\n\t      \t\t\t\tSUM(ADJ_FERS_AGY_DED),\r\n\r\n                      0)'),
 ('CPP_FERS_PAY_SUB', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(CPP_FERS_PAY_SUB)),\r\n\r\n             \t\t\tSUM(CPP_FERS_PAY_SUB),\r\n\r\n                       0)'),
 ('ADJ_FERS_WAGES', 'DECODE(TRUE, \r\n\r\n\t\t\t\tNOT ISNULL(SUM(ADJ_FERS_WAGES)),\r\n\r\n             \t\t\tSUM(ADJ_FERS_WAGES),\r\n\r\n                       0)'),
 ('CPP_BOND_DED', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(CPP_BOND_DED)),\r\n\r\n             \t\t\tSUM(CPP_BOND_DED),\r\n\r\n                       0)'),
 ('ADJ_BOND_DED', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(ADJ_BOND_DED)),\r\n\r\n            \t\t\t\tSUM(ADJ_BOND_DED),\r\n\r\n                       0)'),
 ('CPP_LI_REG_DED', 'DECODE(TRUE,\r\n\r\n                          NOT ISNULL(SUM(CPP_LI_REG_DED)),\r\n\r\n\t\t\t\t\tSUM(CPP_LI_REG_DED),\r\n\r\n\t\t         0)\r\n'),
 ('ADJ_LI_REG_DED', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(ADJ_LI_REG_DED)),\r\n\r\n            \t\t\t\tSUM(ADJ_LI_REG_DED),\r\n\r\n                       0)'),
 ('CPP_LI_EMPLR', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(CPP_LI_EMPLR)),\r\n\r\n\t\t\t\t\tSUM(CPP_LI_EMPLR),\r\n\r\n                       0)'),
 ('CPP_LI_OPT_DED', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(CPP_LI_OPT_DED)),\r\n\r\n            \t\t\t\tSUM(CPP_LI_OPT_DED),\r\n\r\n                       0)'),
 ('ADJ_LI_OPT_DED', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(ADJ_LI_OPT_DED)),\r\n\r\n            \t\t\t\tSUM(ADJ_LI_OPT_DED),\r\n\r\n                       0)'),
 ('CPP_FEGLI_OPTB', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(CPP_FEGLI_OPTB)),\r\n\r\n            \t\t\t\tSUM(CPP_FEGLI_OPTB),\r\n\r\n                       0)'),
 ('ADJ_FEGLI_OPTB', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(ADJ_FEGLI_OPTB)),\r\n\r\n            \t\t\t\tSUM(ADJ_FEGLI_OPTB),\r\n\r\n                       0)'),
 ('CPP_FEGLI_OPTC', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(CPP_FEGLI_OPTC)),\r\n\r\n            \t\t\t\tSUM(CPP_FEGLI_OPTC),\r\n\r\n                       0)'),
 ('ADJ_FEGLI_OPTC', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(ADJ_FEGLI_OPTC)),\r\n\r\n            \t\t\t\tSUM(ADJ_FEGLI_OPTC),\r\n\r\n                       0)'),
 ('CPP_CHAR_DED', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(CPP_CHAR_DED)),\r\n\r\n             \t\t\tSUM(CPP_CHAR_DED),\r\n\r\n                       0)'),
 ('ADJ_CHAR_DED', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(ADJ_CHAR_DED)),\r\n\r\n             \t\t\tSUM(ADJ_CHAR_DED),\r\n\r\n                       0)'),
 ('CPP_UNION_1_DED', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(CPP_UNION_1_DED)),\r\n\r\n\t             \t\tSUM(CPP_UNION_1_DED),\r\n\r\n                       0)'),
 ('ADJ_UNION_DED', 'DECODE(TRUE,\r\n\r\n\t\t\t\t\tNOT ISNULL(SUM(ADJ_UNION_DED)),\r\n\r\n                   \t\t\t\tSUM(ADJ_UNION_DED),\r\n\r\n                       0)'),
 ('CPP_QUARTERS_DED', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(CPP_QUARTERS_DED)),\r\n\r\n                   \t\t\tSUM(CPP_QUARTERS_DED),\r\n\r\n                      0)'),
 ('ADJ_QUARTERS_DED', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(ADJ_QUARTERS_DED)),\r\n\r\n\t            \t\t\tSUM(ADJ_QUARTERS_DED),\r\n\r\n                      0)'),
 ('CPP_SUBSIST_DED', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(CPP_SUBSIST_DED)),\r\n\r\n                   \t\t\tSUM(CPP_SUBSIST_DED),\r\n\r\n                      0)'),
 ('ADJ_SUBSIST_DED', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(ADJ_SUBSIST_DED)),\r\n\r\n             \t\t\tSUM(ADJ_SUBSIST_DED),\r\n\r\n                      0)'),
 ('CPP_SLRP', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(CPP_SLRP)),\r\n\r\n\t             \t\tSUM(CPP_SLRP),\r\n\r\n                      0)'),
 ('ADJ_SLRP', 'DECODE(TRUE,\r\n\r\n\t\t\t \tNOT ISNULL(SUM(ADJ_SLRP)),\r\n\r\n                     \t\tSUM(ADJ_SLRP),\r\n\r\n                       0)\r\n'),
 ('CPP_NET_PAY', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(CPP_NET_PAY)),\r\n\r\n\t       \t\t\tSUM(CPP_NET_PAY),\r\n\r\n                       0)'),
 ('ADJ_NET_PAY', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(ADJ_NET_PAY)),\r\n\r\n\t     \t\t\t\tSUM(ADJ_NET_PAY),\r\n\r\n                       0)'),
 ('CPP_NET_ALT_DED', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(CPP_NET_ALT_DED)),\r\n\r\n\t\t\t\t\tSUM(CPP_NET_ALT_DED),\r\n\r\n                       0)'),
 ('CPP_CSA_DED', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(CPP_CSA_DED)),\r\n\r\n            \t\t\t\tSUM(CPP_CSA_DED),\r\n\r\n                      0)'),
 ('CSA_RECIPIENT_NAME',
  'DECODE(TRUE,\r\n'
  '\r\n'
  "\t\t\t\tNOT ISNULL(FIRST(CSA_RECIPIENT_NAME, MP_POOL_DES = 'REG')),\r\n"
  '\r\n'
  "             \t\t\tFIRST(CSA_RECIPIENT_NAME, MP_POOL_DES = 'REG'),\r\n"
  '\r\n'
  "                      ' ')"),
 ('CSA_RECIPIENT_ACCT_NO',
  "DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(FIRST(CSA_RECIPIENT_ACCT_NO, MP_POOL_DES = 'REG')),\r\n\r\n\t\t\t\t\tFIRST(CSA_RECIPIENT_ACCT_NO, MP_POOL_DES = 'REG'),\r\n\r\n                      ' ')"),
 ('EIC_CPP_PAY', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(EIC_CPP_PAY)),\r\n\r\n             \t\t\tSUM(EIC_CPP_PAY),\r\n\r\n                       0)'),
 ('EIC_ADJ_PAY', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(EIC_ADJ_PAY)),\r\n\r\n             \t\t\tSUM(EIC_ADJ_PAY),\r\n\r\n                       0)'),
 ('PCA_CPP_PAY', 'DECODE(TRUE, \r\n\r\n\t\t\t\tNOT ISNULL(SUM(PCA_CPP_PAY)),\r\n\r\n             \t\t\tSUM(PCA_CPP_PAY),\r\n\r\n                       0)'),
 ('PCA_ADJ_PAY', 'DECODE(TRUE, \r\n\r\n\t\t\t\tNOT ISNULL(SUM(PCA_ADJ_PAY)),\r\n\r\n             \t\t\tSUM(PCA_ADJ_PAY),\r\n\r\n                      0)'),
 ('CPP_TSPA_PAY_SUB', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(CPP_TSPA_PAY_SUB)),\r\n\r\n            \t\t\t\tSUM(CPP_TSPA_PAY_SUB),\r\n\r\n                       0)'),
 ('ADJ_TSPA_PAY_SUB', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(ADJ_TSPA_PAY_SUB)),\r\n\r\n             \t\t\tSUM(ADJ_TSPA_PAY_SUB),\r\n\r\n                      0)'),
 ('CPP_TSPG_GBADIST', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(CPP_TSPG_GBADIST)),\r\n\r\n              \t\t\tSUM(CPP_TSPG_GBADIST),\r\n\r\n                       0)'),
 ('ADJ_TSPG_GBADIST', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(ADJ_TSPG_GBADIST)),\r\n\r\n               \t\t\tSUM(ADJ_TSPG_GBADIST),\r\n\r\n                      0)'),
 ('CPP_TSPG_EADIST', 'DECODE(TRUE,\r\n\r\n\t\t  \t\tNOT ISNULL(SUM(CPP_TSPG_EADIST)),\r\n\r\n              \t \t\tSUM(CPP_TSPG_EADIST),\r\n\r\n                       0)'),
 ('ADJ_TSPG_EADIST', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(ADJ_TSPG_EADIST)),\r\n\r\n             \t\t\tSUM(ADJ_TSPG_EADIST),\r\n\r\n                       0)'),
 ('CPP_TSPG_GMADIST', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(CPP_TSPG_GMADIST)),\r\n\r\n            \t\t\t\tSUM(CPP_TSPG_GMADIST),\r\n\r\n                       0)'),
 ('ADJ_TSPG_GMADIST', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(ADJ_TSPG_GMADIST)),\r\n\r\n             \t\t\tSUM(ADJ_TSPG_GMADIST),\r\n\r\n                       0)'),
 ('HRS_ND_2', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(HRS_ND_2)),\r\n\r\n             \t\t\tSUM(HRS_ND_2),\r\n\r\n                       0)'),
 ('HRS_ND_3', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(HRS_ND_3)),\r\n\r\n            \t\t\t\tSUM(HRS_ND_3),\r\n\r\n                      0)'),
 ('HRS_SD_1', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(HRS_SD_1)),\r\n\r\n             \t\t\tSUM(HRS_SD_1),\r\n\r\n                       0)'),
 ('HRS_HOL_1', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(HRS_HOL_1)),\r\n\r\n             \t\t\tSUM(HRS_HOL_1),\r\n\r\n                       0)'),
 ('CPP_INST_AGY_PAID', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(CPP_INST_AGY_PAID)),\r\n\r\n            \t\t\t\tSUM(CPP_INST_AGY_PAID),\r\n\r\n                      0)'),
 ('CPP_ON_CALL_PAY', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(CPP_ON_CALL_PAY)),\r\n\r\n            \t\t\t\tSUM(CPP_ON_CALL_PAY),\r\n\r\n                       0)'),
 ('CPP_T38_ONCALL_PAY', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(CPP_T38_ONCALL_PAY)),\r\n\r\n            \t\t\t\tSUM(CPP_T38_ONCALL_PAY),\r\n\r\n                       0)'),
 ('CPP_ON_CALL_HRS', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(CPP_ON_CALL_HRS)),\r\n\r\n            \t\t\t\tSUM(CPP_ON_CALL_HRS),\r\n\r\n                       0)'),
 ('T38_ONCALL_HRS_CPP', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(T38_ONCALL_HRS_CPP)),\r\n\r\n             \t\t\tSUM(T38_ONCALL_HRS_CPP),\r\n\r\n                       0)'),
 ('ADJ_ON_CALL_PAY', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(ADJ_ON_CALL_PAY)),\r\n\r\n             \t\t\tSUM(ADJ_ON_CALL_PAY),\r\n\r\n                     0)'),
 ('T38_OT_HRS_CPP', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(T38_OT_HRS_CPP)),\r\n\r\n\t             \t\tSUM(T38_OT_HRS_CPP),\r\n\r\n                      0)'),
 ('T38_HOL_OT_HRS_CPP', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(T38_HOL_OT_HRS_CPP)),\r\n\r\n            \t\t\t\tSUM(T38_HOL_OT_HRS_CPP),\r\n\r\n                      0)'),
 ('T38_ND_HRS_CPP', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(T38_ND_HRS_CPP)),\r\n\r\n            \t\t\t\tSUM(T38_ND_HRS_CPP),\r\n\r\n                      0)'),
 ('T38_SAT_DIF_HRS_CPP', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(T38_SAT_DIF_HRS_CPP)),\r\n\r\n            \t\t\t\tSUM(T38_SAT_DIF_HRS_CPP),\r\n\r\n                      0)'),
 ('T38_SUN_DIF_HRS_CPP', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(T38_SUN_DIF_HRS_CPP)),\r\n\r\n             \t\t\tSUM(T38_SUN_DIF_HRS_CPP),\r\n\r\n                       0)'),
 ('CPP_UND_DED_G_PRYR_1', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(CPP_UND_DED_G_PRYR_1)),\r\n\r\n            \t\t\t\tSUM(CPP_UND_DED_G_PRYR_1),\r\n\r\n                       0)'),
 ('CPP_SEP_INCENT', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(CPP_SEP_INCENT)),\r\n\r\n             \t\t\tSUM(CPP_SEP_INCENT),\r\n\r\n                      0)'),
 ('CPP_RECRUIT', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(CPP_RECRUIT)),\r\n\r\n             \t\t\tSUM(CPP_RECRUIT),\r\n\r\n                      0)'),
 ('ADJ_RECRUIT', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(ADJ_RECRUIT)),\r\n\r\n            \t\t\t\tSUM(ADJ_RECRUIT),\r\n\r\n                      0)'),
 ('CPP_RELOC', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(CPP_RELOC)),\r\n\r\n            \t\t\t\tSUM(CPP_RELOC),\r\n\r\n                      0)'),
 ('ADJ_RELOC', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(ADJ_RELOC)),\r\n\r\n             \t\t\tSUM(ADJ_RELOC),\r\n\r\n                      0)'),
 ('CPP_RETENT', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(CPP_RETENT)),\r\n\r\n            \t\t\t\tSUM(CPP_RETENT),\r\n\r\n                      0)'),
 ('ADJ_RETENT', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(ADJ_RETENT)),\r\n\r\n             \t\t\tSUM(ADJ_RETENT),\r\n\r\n                      0)'),
 ('SUSP_HRS_CPP', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(SUSP_HRS_CPP)),\r\n\r\n             \t\t\tSUM(SUSP_HRS_CPP),\r\n\r\n                      0)'),
 ('REL_COMP_LS_PAY_CPP', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(REL_COMP_LS_PAY_CPP)),\r\n\r\n            \t\t\t\tSUM(REL_COMP_LS_PAY_CPP),\r\n\r\n                      0)'),
 ('REL_COMP_LS_PAY_ADJ', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(REL_COMP_LS_PAY_ADJ)),\r\n\r\n             \t\t\tSUM(REL_COMP_LS_PAY_ADJ),\r\n\r\n                      0)'),
 ('REL_COMP_LS_HRS', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(REL_COMP_LS_HRS)),\r\n\r\n             \t\t\tSUM(REL_COMP_LS_HRS),\r\n\r\n                      0)'),
 ('CR_HRS_LS_PAY_CPP', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(CR_HRS_LS_PAY_CPP)),\r\n\r\n             \t\t\tSUM(CR_HRS_LS_PAY_CPP),\r\n\r\n                      0)'),
 ('CR_HRS_LS_PAY_ADJ', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(CR_HRS_LS_PAY_ADJ)),\r\n\r\n            \t\t\t\tSUM(CR_HRS_LS_PAY_ADJ),\r\n\r\n                      0)'),
 ('CR_HRS_LS_HRS', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(CR_HRS_LS_HRS)),\r\n\r\n             \t\t\tSUM(CR_HRS_LS_HRS),\r\n\r\n                      0)'),
 ('CPP_TEA_GVT_PK_CONT', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(CPP_TEA_GVT_PK_CONT)),\r\n\r\n            \t \t\t\tSUM(CPP_TEA_GVT_PK_CONT),\r\n\r\n                      0)'),
 ('CPP_LOAN_1_DED', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(CPP_LOAN_1_DED)),\r\n\r\n             \t\t\tSUM(CPP_LOAN_1_DED),\r\n\r\n                      0)'),
 ('ADJ_LOAN_1_DED',
  'DECODE(TRUE,\r\n\r\n                             NOT ISNULL(SUM(ADJ_LOAN_1_DED)),\r\n\r\n                                     SUM(ADJ_LOAN_1_DED),\r\n\r\n                      0)'),
 ('HRS_HAZARD_CPP', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(HRS_HAZARD_CPP)),\r\n\r\n\t\t  \t\t\tSUM(HRS_HAZARD_CPP),\r\n\r\n                      0)'),
 ('CPP_ST_TAX_GROSS', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(CPP_ST_TAX_GROSS)),\r\n\r\n             \t\t\tSUM(CPP_ST_TAX_GROSS),\r\n\r\n                      0)'),
 ('FURLO_HRS_CPP', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(FURLO_HRS_CPP)),\r\n\r\n             \t\t\tSUM(FURLO_HRS_CPP),\r\n\r\n                      0)'),
 ('VIS_DENT_1_CDE',
  'DECODE(TRUE,\r\n'
  '\r\n'
  "\t\t\t\tNOT ISNULL(FIRST(VIS_DENT_1_CDE, MP_POOL_DES = 'REG')),\r\n"
  '                             \r\n'
  "           \t\t\t\tFIRST(VIS_DENT_1_CDE, MP_POOL_DES = 'REG'),\r\n"
  '\r\n'
  "                      ' ')"),
 ('VIS_DENT_1_CPP', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(VIS_DENT_1_CPP)),\r\n\r\n             \t\t\tSUM(VIS_DENT_1_CPP),\r\n\r\n                      0)'),
 ('VIS_DENT_2_CDE',
  "DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(FIRST(VIS_DENT_2_CDE, MP_POOL_DES = 'REG')),\r\n\r\n\t\t\t\t\tFIRST(VIS_DENT_2_CDE, MP_POOL_DES = 'REG'),\r\n\r\n                      ' ')"),
 ('VIS_DENT_2_CPP', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(VIS_DENT_2_CPP)),\r\n\r\n             \t\t\tSUM(VIS_DENT_2_CPP),\r\n\r\n                      0)'),
 ('VIS_DENT_3_CDE',
  "DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(FIRST(VIS_DENT_3_CDE, MP_POOL_DES = 'REG')),\r\n\r\n\t\t\t\t\tFIRST(VIS_DENT_3_CDE, MP_POOL_DES = 'REG'),\r\n\r\n                      ' ')"),
 ('VIS_DENT_3_CPP', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(VIS_DENT_3_CPP)),\r\n\r\n             \t\t\tSUM(VIS_DENT_3_CPP),\r\n\r\n                      0)'),
 ('CPP_HEALTH_SAVINGS', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(CPP_HEALTH_SAVINGS)),\r\n\r\n             \t\t\tSUM(CPP_HEALTH_SAVINGS),\r\n\r\n                      0)'),
 ('MANUAL_PAYMENTS', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(MANUAL_PAYMENTS)),\r\n\r\n             \t\t\tSUM(MANUAL_PAYMENTS),\r\n\r\n                      0)'),
 ('COMP_HRS_ERND_CPP', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(COMP_HRS_ERND_CPP)),\r\n\r\n             \t\t\tSUM(COMP_HRS_ERND_CPP),\r\n\r\n                      0)'),
 ('COMP_HRS_USED_CPP', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(COMP_HRS_USED_CPP)),\r\n\r\n             \t\t\tSUM(COMP_HRS_USED_CPP),\r\n\r\n                      0)'),
 ('COMP_PAID_CPP', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(COMP_PAID_CPP)),\r\n\r\n             \t\t\tSUM(COMP_PAID_CPP),\r\n\r\n                      0)'),
 ('TRAVEL_COMP_HRS_ERND_CPP', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(TRAVEL_COMP_HRS_ERND_CPP)),\r\n\r\n             \t\t\tSUM(TRAVEL_COMP_HRS_ERND_CPP),\r\n\r\n                      0)'),
 ('TRAVEL_COMP_HRS_USED_CPP', 'DECODE(TRUE,\r\n\r\n\t\t\t\tNOT ISNULL(SUM(TRAVEL_COMP_HRS_USED_CPP)),\r\n\r\n             \t\t\tSUM(TRAVEL_COMP_HRS_USED_CPP),\r\n\r\n                      0)'))
