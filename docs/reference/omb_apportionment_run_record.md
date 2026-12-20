# OMB Apportionment ingest — run record

generated_at: 2026-12-20T01:15:30.904013+00:00
index_link_count: 33901  per_fy: {'2022': 6006, '2023': 6287, '2024': 6539, '2025': 6161, '2026': 6433, '2027': 2475}
files_fetched: 33901  files_failed: 0
rows: files=33901 lines=572883 footnotes=77080
amount_cols: ['approved_amount']  primary: approved_amount
line_kind mapping: 1000–1999→budgetary_resource, 6000–6999→application_of_resource, else→marker (validated by SF-132 identity gate)
discovery coverage: docs=33901 agencies=104 fys=['2022', '2023', '2024', '2025', '2026', '2027']
iteration gate: 32145/32145 filenames encode iteration and all match payload
indexes: {'files': ['BTREE:fiscal_year', 'BTREE:tafs', 'BTREE:iteration', 'BITMAP:agency_code'], 'lines': ['BTREE:fiscal_year', 'BTREE:tafs', 'BTREE:iteration', 'BTREE:line_number', 'BITMAP:line_kind'], 'footnotes': ['BTREE:fiscal_year', 'BTREE:tafs', 'BTREE:iteration']}

## ScheduleData key union (fill / numeric of non-null)
| key | non_null_rows | numeric_rows | numeric_pct |
|---|---:|---:|---:|
| budget_agency_title | 572883 | 0 | 0.0% |
| budget_bureau_title | 572883 | 0 | 0.0% |
| account_title | 572883 | 0 | 0.0% |
| cgac_agency | 572883 | 572883 | 100.0% |
| cgac_acct | 572883 | 558048 | 97.4% |
| schedule_iteration | 572883 | 572883 | 100.0% |
| tafs_iteration_id | 572883 | 572883 | 100.0% |
| line_number | 572883 | 450431 | 78.6% |
| approved_amount | 572883 | 572883 | 100.0% |
| line_description | 572862 | 0 | 0.0% |
| begin_poa | 301583 | 301583 | 100.0% |
| end_poa | 301583 | 301583 | 100.0% |
| availability_type_code | 271300 | 0 | 0.0% |
| line_split | 235872 | 80812 | 34.3% |
| footnote_number | 82569 | 0 | 0.0% |
| allocation_agency_code | 20593 | 20593 | 100.0% |
| allocation_subacct | 2888 | 2888 | 100.0% |

## FootnoteData key union
- footnote_number: 77080
- footnote_text: 77080

## FundsProvidedBy — 4573 distinct values across 33901 files
**P.L. 119-21 (OBBA) present: YES — ['Funds provided by Public Law 118-22, 119-4, 119-21 and 119-37', 'Funds Provided by Public Law 115-334,118-158,119-21', 'Funds Provided by Public Law 115-334, 118-158, and 119-21', 'Funds Provided by Public Law 115-334, 118-22, and 119-21', 'Funds Provided by Public Law 119-21, 139 STAT 110, Section 10606(c)', 'Funds Provided by Public Law 113-79, 115-334, 118-22, 119-21, and 7 U.S. Code 1416', 'Funds provided by Public Law 115-334 & 119-21', 'Funds Provided by Public Law 113-79, 115-334 and 119-21', 'Funds Provided by Public Law 113-79, 115-334, and 119-21', 'Funds Provided by Public Law 108-358, 115-334, 118-22, and 119-21', 'Funds Provided by Public Law 115-334, 118-22,118-158, and 119-21', 'Funds provided by Public Law 116-94, 116-136, 116-260, 117-103, 117-328, 118-42, 119-4, 119-21, and', 'Funds Provided by Public Law 115-334, 116-260, 117-2, 117-103, 117-328, 118-42, 119-21, and 119-37', 'Funds Provided by Public Law 119-21', 'Funds Provided by Public Law 115-334, 118-42, 119-4 and 119-21', 'Funds Provided by Public Laws 42 U.S.C. 3030a(d)(3); PL 119-21', 'Funds Provided by Public Law 7 USC 3007(a); 42 USC 3030a(e); 119-21 (139 STAT 108) Sec.10603; 119-37', 'Funds Provided by Public Law 115-334, 116-260, 117-2, 117-103, 117-328, 118-42, 119-21,119-37, 119-1', 'Funds Provided by Public Law 111-152; 119-21; 119-75 (ED 27-033)', 'Funds Provided by Public Law 119-21 (OB3) and Public Law 101-508 (TEPSLF) (ED Log Number 27-010)', 'Funds Provided by Public Law 119-21 (OB3) and Public Law 101-508 (TEPSLF) (ED Log Number 27-073)', 'Funds Provided by Public Law 119-21 (OB3) and Public Law 101-508 (TEPSLF) (ED Log Number 27-079)', 'Funds provided by PL 119-21', 'Funds provided by PL 111-5, PL 117-169, and PL 119-21', 'Funds Provided by Public Law 117-328, 119-4, 114-254, 119-21, 119-75', 'Funds Provided by Public Law 109-171, 115-271, 117-328, 117-159, 118-42, 119-21, and 119-75', 'Funds Provided by Public Law 117-328, 119-4, 114-254, 119-21, 119-75, 119-103', 'Funds Provided by Public Law 118-158, 119-4, and 119-21', 'Funds Provided by Public Law 107-107, 108-447, 119-21', 'Funds Provided by Public Law  119-21', 'Funds Provided by Public Law 116-6, 116-93, 116-260, 119-21', 'Funds Provided by Public Law 115-63, 31 U.S.C 1324 and 119-21', 'Funds Provided by Public Law 119-74 and 119-21', 'Funds Provided by Public Law 111-145, 113-235, 116-94, 117-103, 119-21', 'Funds Provided by Public Law 116-136 and 119-21', 'Funds Provided by P.L. 113-79 Sec. 10007, P.L. 119-21 139 STAT 110 Sec. 10606, 7 U.S. Code §7721', 'Funds provided by Public Law 119-21', 'Funds provided by Public Law 115-334, 119-4, and 119-21', 'Funds Provided by Public Law 115-334, 118-158, 119-4 and 119-21', 'Funds provided by Public Law 115-334, 118-42, 119-4, 119-21 and Estimated Carryover', 'Funds Provided by Public Law 119-21, H.R. 5371', 'Funds Provided by Public Law 115-334, 119-21, 119-37, and Actual Carryover', 'Funds Provided by Public Law 115-334, 118-158, 119-4, 119-21 and 119-37', 'Funds provided by Public Law  119-21 and 119-37', 'Funds provided by Public Law 119-21 and 119-37', 'Funds Provided by Public Law 113-79, 115-334, 118-22, 119-21', 'Funds provided by FY 2026 Carryover Balances, Est. Recoveries, P.L. 119-21', 'Funds Provided by Public Law P.L. 117-169; 119-21', 'Funds Provided by Public Law 116-260; 119-21 (ED 26-023)', 'Funds Provided by Public Law 119-21 (OB3) and Public Law 101-508 (TEPSLF) (ED Log Number 26-053)', 'Funds Provided by Public Law 116-260; 119-21 (ED 26-102)', 'Funds Provided by Public Law 116-260; 119-21; 119-75 (ED 26-137)', 'Funds Provided by Public Law 116-260; 119-21; 119-75 (ED 26-190)', 'Funds Provided by Public Law 119-21 (OB3) and Public Law 101-508 (TEPSLF) (ED Log Number 26-284)', 'Funds provided by PL 119-4 and PL 119-21', 'Funds Provided by Public Law 109-171, 115-271, 117-328, 117-159, 118-42, and 119-21', 'Funds Provided by Public Law 118-47, 119-4, 119-21, 114-254', 'Funds Provided by Public Law Section 100015 of P.L. 119-21', 'Funds Provided by Public Laws 118-158, 119-4, and 119-21', 'Funds Provided by Public Law 119-4, 119-21, 999-999, 118-47', 'Funds Provided by Public Law 119-4 & 119-21', 'Funds Provided by P.L. 119-21', 'Funds Provided by Public Law 119-21, 119-75', 'Funds Provided by Public Laws 116-136 and 119-21', 'Funds Provided by Public Law 115-334, 118-158 and 119-21', 'Funds Provided by Public Law 118-158 & 119-21', 'Funds provided by Public Law 118-22, 119-4 and 119-21', 'Funds Provided by Public Law by 113-79, 118-22 , 119-4, and 119-21', 'Funds Provided by Public Laws 115-334 and PL 119-21, 139 STAT 107-108 Sec. 10601(f)', 'Funds Provided by Public Law 113-79, 115-334, 118-22, 118-158, 119-4, and 119-21', 'Funds Provided by Public Law 115-334, 119-21', 'Funds provided by Public Law 113-79, 115-334 & 119-21', 'Funds Provided by Public Laws 7 U.S.C. 2257, 101-508, 115-334, 119-4, and 119-21', 'Funds provided by FY 2025 Carryover Balances, Est. Recoveries, P.L. 119-21', 'Funds Provided by Public Law 101-508, 110-84,119-21 (25-310)', 'Funds provided by PL 117-169 & PL 119-21', 'Funds provided by PL 117-169 and PL 119-21', 'Funds provided by PL 117-169 & 119-21', 'Funds provided by PL 117-169 and 119-21', 'Funds provided by 117-169 and 119-21', 'Funds Provided by Public Laws 119-4 and 119-21', 'Funds Provided by Public Law 107-107, 108-447, 117-139, 119-21', 'Funds Provided by Public Law 117-169, 119-21']**

Top 30 by file count:
| count | FundsProvidedBy |
|---:|---|
| 1544 | 'Funds provided by Public Law 117-328' |
| 1522 | 'Funds provided by Public Law 117-103' |
| 1492 | 'Funds Provided by Public Law 119-4' |
| 1030 | 'Funds Provided by Public Law Various' |
| 895 | 'Funds Provided by Public Law 119-75' |
| 771 | 'Funds provided by Public Law N/A' |
| 721 | 'Funds Provided by Public Law 118-47' |
| 711 | 'Funds Provided by Public Law' |
| 705 | 'Funds provided by Public Law 116-260' |
| 704 | 'Funds Provided by Public Law N/A' |
| 686 | 'Funds provided by Public Law' |
| 669 | 'Funds Provided by Public Law 000-000' |
| 626 | 'Funds Provided by Public Law 117-328' |
| 517 | 'Funds Provided by Public Law 119-21' |
| 493 | 'Funds provided by Public Law 118-47' |
| 458 | 'Funds Provided by Public Law 118-42' |
| 456 | 'Funds provided by Public Law Various' |
| 424 | 'Funds Provided by Public Law (Various)' |
| 367 | 'Funds provided by Public Law 000-000' |
| 319 | 'Funds Provided by Public Law 119-74' |
| 311 | 'Funds Provided by Public Law 117-103' |
| 308 | 'Funds provided by Public Law (Various)' |
| 299 | 'Funds provided by Public Law 118-42' |
| 292 | 'Funds provided by Public Law NA' |
| 288 | 'Funds Provided by Public Law 117-58' |
| 238 | 'Funds provided by Public Law 117-58' |
| 227 | 'Funds Provided by Public Law 119-37' |
| 206 | 'Funds Provided by Public Law NA' |
| 202 | 'Funds provided by Public Law 117-2' |
| 201 | 'Funds provided by PL 117-328' |
