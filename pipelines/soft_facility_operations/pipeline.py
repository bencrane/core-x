"""Soft & Hard Facility Operations Public Data Pipelines (Gen-3 Lance v2.1).

Modal app: ``soft-facility-operations-pipelines``
Ops ledger: ``ops.soft_facility_operations_runs`` (``FEED = "soft_facility_operations"``)

Materializes three 100% brand-neutral Gen-3 Lance v2.1 datasets under ``s3://data-sink/active/``
with ``BTREE`` and ``BITMAP`` scalar indices:

  1. ``dol_h2b_seasonal_labor_disclosures``
     Discovers and ingests U.S. Department of Labor (DOL) ETA Office of Foreign Labor
     Certification (OFLC) H-2B Disclosure Data bulk ``.xlsx`` workbooks across recent fiscal
     years (FY2022 through latest published FY2026+) from
     ``https://www.dol.gov/agencies/eta/foreign-labor/performance``, normalized via ``fastexcel``
     and DuckDB with facility-trade SOC classification.

  2. ``metro_sanitary_and_pest_violations``
     Ingests commercial rodent, pest, sanitary, ventilation/HVAC/grease, and plumbing/sewage
     inspection triggers (``>= 2022-01-01``) from public Socrata SODA endpoints across five
     major U.S. metros: New York City (DOHMH Rodent + DOHMH Commercial/Restaurant Sanitary),
     Chicago (Food/Facility Sanitary + Building Mechanical/Plumbing/Sanitary Violations),
     Seattle / King County (Food & Commercial Establishment Inspections), San Francisco
     (Environmental Health Facility Inspections + Building Inspection NOVs), and Austin
     (Public Health Facility Inspections + Code Property Deficiencies).

  3. ``public_facility_services_contracts_mart``
     Cross-dataset analytical mart built in DuckDB with strict column projection over existing
     R2 Lance datasets (``sled_solicitations``, ``sled_active_and_expiring_contracts``,
     ``sled_bid_pricing_lines``, and ``usaspending_award_canonical``), classifying every federal
     and SLED facility-services award or solicitation by ``fm_segment``
     (``'hard_fm'``, ``'soft_fm'``, ``'integrated_fm'``), 13-category ``trade_subcategory``,
     ``government_tier``, buyer/agency, state, vendor/incumbent, value, dates, and
     ``expiring_within_180d``.
"""

from __future__ import annotations

import concurrent.futures
import datetime as dt
import json
import os
import re
import shutil
import tempfile
from typing import Any
from urllib.parse import urljoin

import modal

from core.name_norm import name_norm
from pipelines._shared.public_ingest_common import (
    ACTIVE_BASE,
    MODAL_SECRETS,
    build_ingest_image,
    curl_download_to_file,
    download_socrata_soda_csv,
    download_socrata_soda_parallel_csv,
    ledger_finish,
    ledger_start,
    post_trigger_callback,
    publish_duckdb_query_to_lance,
    r2_storage_options,
    sql_ident,
    utc_watermark,
)

APP_NAME = "soft-facility-operations-pipelines"
FEED = "soft_facility_operations"
LEDGER_TABLE = "soft_facility_operations_runs"

H2B_DATASET = "dol_h2b_seasonal_labor_disclosures"
METRO_DATASET = "metro_sanitary_and_pest_violations"
FM_MART_DATASET = "public_facility_services_contracts_mart"

H2B_URI = ACTIVE_BASE + H2B_DATASET + "/"
METRO_URI = ACTIVE_BASE + METRO_DATASET + "/"
FM_MART_URI = ACTIVE_BASE + FM_MART_DATASET + "/"

DOL_OFLC_PERFORMANCE_URL = "https://www.dol.gov/agencies/eta/foreign-labor/performance"
MIN_H2B_FISCAL_YEAR = 2022

# Live-probed official DOL OFLC H-2B Disclosure Data .xlsx URLs used as deterministic merge
# fallbacks alongside dynamic HTML link discovery on DOL_OFLC_PERFORMANCE_URL (so new FYs or
# quarterly updates published on the page are picked up automatically).
VERIFIED_DOL_H2B_FALLBACK_URLS: dict[int, str] = {
    2022: "https://www.dol.gov/sites/dolgov/files/ETA/oflc/pdfs/H-2B_Disclosure_Data_FY2022_Q4.xlsx",
    2023: "https://www.dol.gov/sites/dolgov/files/ETA/oflc/pdfs/H-2B_Disclosure_Data_FY2023_Q4.xlsx",
    2024: "https://www.dol.gov/sites/dolgov/files/ETA/oflc/pdfs/H-2B_Disclosure_FY2024_Q4.xlsx",
    2025: "https://www.dol.gov/sites/dolgov/files/ETA/oflc/pdfs/H-2B_Disclosure_Data_FY2025_Q4.xlsx",
    2026: "https://www.dol.gov/media/H-2B_Disclosure_Data_FY2026_Q4.xlsx",
}

H2B_BTREE_COLS = (
    "case_number",
    "normalized_employer_name",
    "naics_code",
    "soc_code",
    "decision_date",
    "employment_begin_date",
    "employer_postal_code",
)
H2B_BITMAP_COLS = (
    "fiscal_year",
    "case_status",
    "facility_trade_bucket",
    "employer_state",
    "worksite_state",
    "pay_unit",
)

METRO_BTREE_COLS = (
    "inspection_uid",
    "facility_name",
    "postal_code",
    "inspection_date",
)
METRO_BITMAP_COLS = (
    "metro",
    "state",
    "has_rodent_or_pest_flag",
    "has_ventilation_or_hvac_flag",
    "has_plumbing_or_sewage_flag",
    "source_dataset_id",
)

FM_MART_BTREE_COLS = (
    "record_uid",
    "native_record_id",
    "contract_or_solicitation_number",
    "normalized_buyer_name",
    "normalized_vendor_name",
    "vendor_uei",
    "naics_code",
    "psc_or_commodity_code",
    "start_date",
    "expiration_or_due_date",
)
FM_MART_BITMAP_COLS = (
    "government_tier",
    "fm_segment",
    "trade_subcategory",
    "record_kind",
    "source_dataset",
    "state",
    "expiring_within_180d",
)

RODENT_PEST_REGEX = (
    r"(?i)\b(rodents?|rats?|mice|mouse|roach(es)?|cockroach(es)?|vermin|pests?|insects?|"
    r"filth\s+fl(y|ies)|infest(ation|ed)?|droppings?|gnaw(ing|ed)?|harborage|bait(ing)?|"
    r"exterminat(or|ion|ing)|bed\s*bugs?|termites?|mosquito(es)?|04K|04L|04M|04N|08A|309\.1)\b"
)

VENT_HVAC_REGEX = (
    r"(?i)\b(ventilat(ion|ing|ed)|hvac|exhaust\s+hood|kitchen\s+hood|grease\s+(hood|duct|filter|baffle)|"
    r"make[\s-]+up\s+air|air\s+condition(ing|er)|heating\s+(system|unit|plant|equipment|facility)|"
    r"furnaces?|boilers?|refrigeration\s+(system|unit|mechanical|reinspection)|duct\s*work|flue|603\.1|403\.)\b"
)

PLUMBING_SEWAGE_REGEX = (
    r"(?i)\b(plumbing|sewage|sewer|back\s*flow|siphonage|cross[\s-]+connection|"
    r"grease\s+(trap|interceptor)|waste\s*water|floor\s+drain|drainage|leaking\s+pipe|"
    r"hot\s+water\s+supply|water\s+supply\s+contaminated|sanitary\s+drain|504\.1|505\.|506\.)\b"
)

FEDERAL_FM_PSCS = (
    "S201",
    "S202",
    "S205",
    "S207",
    "S208",
    "S216",
    "J041",
    "J045",
    "J039",
    "Z1AA",
    "Z1AZ",
)

FEDERAL_FM_NAICS = (
    "561710",
    "561720",
    "561730",
    "561790",
    "561210",
    "561612",
    "238210",
    "238220",
    "238290",
)

image = build_ingest_image(local_packages=("pipelines.soft_facility_operations",))
app = modal.App(APP_NAME, image=image)


def _new_duckdb(stage: str):
    import duckdb

    spill = os.path.join(stage, "duckdb_spill")
    os.makedirs(spill, exist_ok=True)
    con = duckdb.connect(":memory:")
    con.execute("PRAGMA threads=8;")
    con.execute(f"PRAGMA temp_directory='{spill}';")
    return con


def _utc_now_iso() -> str:
    return dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


# ─────────────────────────────────────────────────────────────────────────────
# 1. DOL OFLC H-2B Seasonal Labor Disclosures (FY2022 .. latest FY2026+)
# ─────────────────────────────────────────────────────────────────────────────


def discover_dol_h2b_xlsx_urls(min_fy: int = MIN_H2B_FISCAL_YEAR) -> dict[int, str]:
    """Scrape official DOL OFLC Performance Data HTML for H-2B Disclosure Data .xlsx links."""
    from curl_cffi import requests as creq

    discovered: dict[int, tuple[int, str]] = {}
    try:
        resp = creq.get(
            DOL_OFLC_PERFORMANCE_URL,
            impersonate="chrome",
            allow_redirects=True,
            timeout=45,
        )
        if resp.status_code >= 400:
            raise RuntimeError(f"HTTP {resp.status_code} fetching {DOL_OFLC_PERFORMANCE_URL}")

        hrefs = re.findall(r'href=["\']([^"\']+?\.xlsx[^"\']*)["\']', resp.text, re.I)
        for raw_href in hrefs:
            clean_href = raw_href.strip()
            fname = clean_href.rsplit("/", 1)[-1].split("?", 1)[0]
            low = fname.lower()
            # Match main H-2B Disclosure Data workbooks; exclude appendices, worksites, PW, layouts
            if not ("h-2b" in low or "h2b" in low):
                continue
            if any(
                excl in low
                for excl in (
                    "appendix",
                    "worksite",
                    "layout",
                    "statistic",
                    "factsheet",
                    "pw_",
                    "pwd",
                    "faq",
                )
            ):
                continue
            if "disclosure" not in low and not re.search(r"h-?2b_fy\d{2,4}", low):
                continue

            m_fy = re.search(r"fy\s*(20\d{2}|\d{2})", low)
            if not m_fy:
                continue
            fy_raw = int(m_fy.group(1))
            fy = fy_raw + 2000 if fy_raw < 100 else fy_raw
            if fy < min_fy:
                continue

            # Prefer Q4 > Q3 > Q2 > Q1 > EOY/annual cumulative file within a fiscal year
            m_q = re.search(r"q([1-4])", low)
            rank = int(m_q.group(1)) if m_q else (5 if "eoy" in low else 4)
            full_url = urljoin(DOL_OFLC_PERFORMANCE_URL, clean_href)
            prev = discovered.get(fy)
            if prev is None or rank >= prev[0]:
                discovered[fy] = (rank, full_url)
        print(
            f"[h2b] HTML discovery on {DOL_OFLC_PERFORMANCE_URL} found {len(discovered)} FY file(s): "
            f"{sorted(discovered.keys())}",
            flush=True,
        )
    except Exception as exc:  # noqa: BLE001
        print(f"WARN [h2b] HTML link scrape failed ({exc}); using verified DOL fallback URLs", flush=True)

    final_urls: dict[int, str] = {}
    for fy, url in VERIFIED_DOL_H2B_FALLBACK_URLS.items():
        if fy >= min_fy:
            final_urls[fy] = url
    for fy, (_rank, url) in discovered.items():
        final_urls[fy] = url
    return dict(sorted(final_urls.items()))


def _pick_col(col_map: dict[str, str], *candidates: str) -> str | None:
    for cand in candidates:
        actual = col_map.get(cand.lower())
        if actual:
            return sql_ident(actual)
    return None


def _sql_varchar_expr(expr: str | None) -> str:
    if not expr:
        return "CAST(NULL AS VARCHAR)"
    return f"NULLIF(TRIM(CAST({expr} AS VARCHAR)), '')"


def _sql_code_expr(expr: str | None) -> str:
    if not expr:
        return "CAST(NULL AS VARCHAR)"
    return f"NULLIF(REGEXP_REPLACE(TRIM(CAST({expr} AS VARCHAR)), '\\.0$', ''), '')"


def _sql_date_expr(expr: str | None) -> str:
    if not expr:
        return "CAST(NULL AS DATE)"
    return (
        f"COALESCE("
        f"TRY_CAST({expr} AS DATE), "
        f"TRY_CAST(TRY_STRPTIME(NULLIF(TRIM(CAST({expr} AS VARCHAR)), ''), '%m/%d/%Y') AS DATE), "
        f"TRY_CAST(TRY_STRPTIME(NULLIF(TRIM(CAST({expr} AS VARCHAR)), ''), '%Y-%m-%d') AS DATE)"
        f")"
    )


def _sql_int_expr(expr: str | None) -> str:
    if not expr:
        return "CAST(NULL AS INTEGER)"
    return f"CAST(ROUND(TRY_CAST(REGEXP_REPLACE(CAST({expr} AS VARCHAR), '[,$ ]', '', 'g') AS DOUBLE)) AS INTEGER)"


def _sql_double_expr(expr: str | None) -> str:
    if not expr:
        return "CAST(NULL AS DOUBLE)"
    return f"TRY_CAST(REGEXP_REPLACE(CAST({expr} AS VARCHAR), '[,$ ]', '', 'g') AS DOUBLE)"


def _ingest_dol_h2b(con, stage: str, ingested_at_utc: str) -> tuple[int, list[str], dict[str, Any]]:
    import fastexcel

    fy_urls = discover_dol_h2b_xlsx_urls(min_fy=MIN_H2B_FISCAL_YEAR)
    if not fy_urls:
        raise RuntimeError("No DOL H-2B Disclosure Data .xlsx URLs discovered")

    dl_dir = os.path.join(stage, "h2b_xlsx")
    os.makedirs(dl_dir, exist_ok=True)

    def _download_fy(item: tuple[int, str]) -> tuple[int, str, str, int]:
        fy, url = item
        dest = os.path.join(dl_dir, f"h2b_fy{fy}.xlsx")
        last_err: Exception | None = None
        for attempt in range(3):
            nbytes = curl_download_to_file(url, dest, timeout=900, retries=3)
            with open(dest, "rb") as fh:
                magic = fh.read(4)
            if magic == b"PK\x03\x04" and (nbytes or 0) > 100_000:
                print(f"[h2b] downloaded FY{fy}: {(nbytes or 0) / 1e6:.2f} MB ({url})", flush=True)
                return fy, url, dest, int(nbytes or 0)
            last_err = RuntimeError(f"Invalid XLSX magic={magic!r} bytes={nbytes} from {url}")
            if os.path.exists(dest):
                os.unlink(dest)
        raise RuntimeError(f"Failed valid XLSX download for FY{fy}: {last_err}")

    downloaded: list[tuple[int, str, str, int]] = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=5) as ex:
        futs = [ex.submit(_download_fy, item) for item in fy_urls.items()]
        for fut in concurrent.futures.as_completed(futs):
            downloaded.append(fut.result())
    downloaded.sort(key=lambda t: t[0])

    union_views: list[str] = []
    per_fy_counts: dict[str, int] = {}

    for fy, url, xlsx_path, _nbytes in downloaded:
        raw_view = f"_h2b_raw_{fy}"
        norm_table = f"_h2b_norm_{fy}"
        try:
            wb = fastexcel.read_excel(xlsx_path)
            sheet = wb.load_sheet(0, dtypes="string")
            arrow_tbl = (
                sheet.to_arrow_with_errors()[0]
                if hasattr(sheet, "to_arrow_with_errors")
                else sheet.to_arrow()
            )
            con.register(raw_view, arrow_tbl)
            col_names = list(arrow_tbl.schema.names)
        except Exception as xl_exc:  # noqa: BLE001
            import csv
            import openpyxl

            print(f"[h2b] fastexcel fallback to openpyxl on FY{fy} ({xl_exc})", flush=True)
            csv_path = os.path.join(dl_dir, f"h2b_fy{fy}.csv")
            owb = openpyxl.load_workbook(xlsx_path, read_only=True, data_only=True)
            ws = owb.worksheets[0]
            with open(csv_path, "w", encoding="utf-8", newline="") as cfh:
                writer = csv.writer(cfh)
                for row in ws.iter_rows(values_only=True):
                    writer.writerow(
                        [
                            ""
                            if (v is None or (isinstance(v, str) and v.startswith("#")))
                            else str(v)
                            for v in row
                        ]
                    )
            owb.close()
            esc_csv = csv_path.replace("'", "''")
            con.execute(
                f"CREATE OR REPLACE TEMP VIEW {raw_view} AS "
                f"SELECT * FROM read_csv('{esc_csv}', header=true, all_varchar=true, null_padding=true, ignore_errors=true)"
            )
            col_names = [r[0] for r in con.execute(f"DESCRIBE {raw_view}").fetchall()]
        col_map = {c.strip().lower(): c for c in col_names}

        c_case = _pick_col(col_map, "case_number", "eta_case_number")
        c_status = _pick_col(col_map, "case_status", "status")
        c_recv = _pick_col(col_map, "received_date", "case_submitted")
        c_dec = _pick_col(col_map, "decision_date")
        c_emp = _pick_col(col_map, "employer_name")
        c_dba = _pick_col(col_map, "trade_name_dba", "employer_dba", "dba_name")
        c_ecity = _pick_col(col_map, "employer_city")
        c_estate = _pick_col(col_map, "employer_state")
        c_ezip = _pick_col(col_map, "employer_postal_code", "employer_zip")
        c_naics = _pick_col(col_map, "naics_code", "naics")
        c_soc = _pick_col(col_map, "soc_code")
        c_soc_title = _pick_col(col_map, "soc_title", "soc_name")
        c_job = _pick_col(col_map, "job_title")
        c_req_w = _pick_col(col_map, "total_workers_requested", "nbr_workers_requested")
        c_cert_w = _pick_col(col_map, "total_workers_certified", "nbr_workers_certified")
        c_wage_from = _pick_col(col_map, "basic_wage_rate_from", "wage_offer_from_9089", "wage_rate_of_pay_from")
        c_wage_to = _pick_col(col_map, "basic_wage_rate_to", "wage_rate_of_pay_to")
        c_pw = _pick_col(col_map, "prevailing_wage", "pwd_wage_rate", "pw_wage_rate")
        c_per = _pick_col(col_map, "per", "pay_unit", "pw_unit_of_pay", "wage_unit_of_pay")
        c_hours = _pick_col(col_map, "anticipated_number_of_hours")
        c_ot_from = _pick_col(col_map, "overtime_rate_from")
        c_pwd_case = _pick_col(col_map, "1st_pwd_case_number", "pwd_case_number")
        c_need = _pick_col(col_map, "nature_of_temporary_need")
        c_wcity = _pick_col(col_map, "worksite_city")
        c_wcounty = _pick_col(col_map, "worksite_county")
        c_wstate = _pick_col(col_map, "worksite_state")
        c_wzip = _pick_col(col_map, "worksite_postal_code")
        c_begin = _pick_col(col_map, "employment_begin_date", "requested_begin_date", "begin_date")
        c_end = _pick_col(col_map, "employment_end_date", "requested_end_date", "end_date")

        src_fname = url.rsplit("/", 1)[-1]
        con.execute(
            f"""
            CREATE OR REPLACE TEMP TABLE {norm_table} AS
            WITH base AS (
                SELECT
                    {_sql_varchar_expr(c_case)} AS case_number,
                    CAST({fy} AS INTEGER) AS fiscal_year,
                    {_sql_varchar_expr(c_status)} AS case_status,
                    {_sql_date_expr(c_recv)} AS received_date,
                    {_sql_date_expr(c_dec)} AS decision_date,
                    {_sql_varchar_expr(c_emp)} AS employer_name,
                    {_sql_varchar_expr(c_dba)} AS employer_dba,
                    {_sql_varchar_expr(c_ecity)} AS employer_city,
                    UPPER({_sql_varchar_expr(c_estate)}) AS employer_state,
                    {_sql_code_expr(c_ezip)} AS employer_postal_code,
                    {_sql_code_expr(c_naics)} AS naics_code,
                    {_sql_varchar_expr(c_soc)} AS soc_code,
                    {_sql_varchar_expr(c_soc_title)} AS soc_title,
                    {_sql_varchar_expr(c_job)} AS job_title,
                    {_sql_int_expr(c_req_w)} AS total_workers_requested,
                    {_sql_int_expr(c_cert_w)} AS total_workers_certified,
                    {_sql_double_expr(c_wage_from)} AS basic_wage_rate_from_usd,
                    {_sql_double_expr(c_wage_to)} AS basic_wage_rate_to_usd,
                    {_sql_double_expr(c_pw)} AS prevailing_wage_usd,
                    {_sql_varchar_expr(c_per)} AS pay_unit,
                    {_sql_double_expr(c_hours)} AS anticipated_weekly_hours,
                    {_sql_double_expr(c_ot_from)} AS overtime_rate_from_usd,
                    {_sql_varchar_expr(c_pwd_case)} AS pwd_case_number,
                    {_sql_varchar_expr(c_need)} AS nature_of_temporary_need,
                    {_sql_varchar_expr(c_wcity)} AS worksite_city,
                    {_sql_varchar_expr(c_wcounty)} AS worksite_county,
                    UPPER({_sql_varchar_expr(c_wstate)}) AS worksite_state,
                    {_sql_code_expr(c_wzip)} AS worksite_postal_code,
                    {_sql_date_expr(c_begin)} AS employment_begin_date,
                    {_sql_date_expr(c_end)} AS employment_end_date,
                    '{src_fname}' AS source_file
                FROM {raw_view}
            )
            SELECT * FROM base
            WHERE case_number IS NOT NULL
            """
        )
        con.unregister(raw_view)
        del arrow_tbl
        del wb
        if os.path.exists(xlsx_path):
            os.unlink(xlsx_path)

        fy_cnt = int(con.execute(f"SELECT count(*) FROM {norm_table}").fetchone()[0])
        per_fy_counts[f"FY{fy}"] = fy_cnt
        union_views.append(f"SELECT * FROM {norm_table}")
        print(f"[h2b] normalized FY{fy}: {fy_cnt:,} rows", flush=True)

    union_sql = " UNION ALL ".join(union_views)
    emp_norm_expr = name_norm("employer_name")

    final_sql = f"""
        WITH all_fys AS (
            {union_sql}
        ),
        enriched AS (
            SELECT
                case_number,
                fiscal_year,
                case_status,
                received_date,
                decision_date,
                employer_name,
                {emp_norm_expr} AS normalized_employer_name,
                employer_dba,
                employer_city,
                employer_state,
                employer_postal_code,
                naics_code,
                soc_code,
                soc_title,
                job_title,
                CASE
                    WHEN regexp_replace(COALESCE(soc_code, ''), '[^0-9-]', '', 'g') LIKE '37-301%'
                      OR regexp_replace(COALESCE(soc_code, ''), '[^0-9-]', '', 'g') LIKE '37-1012%'
                        THEN 'landscaping_grounds_snow'
                    WHEN regexp_replace(COALESCE(soc_code, ''), '[^0-9-]', '', 'g') LIKE '37-2011%'
                      OR regexp_replace(COALESCE(soc_code, ''), '[^0-9-]', '', 'g') LIKE '37-2012%'
                      OR regexp_replace(COALESCE(soc_code, ''), '[^0-9-]', '', 'g') LIKE '37-2019%'
                      OR regexp_replace(COALESCE(soc_code, ''), '[^0-9-]', '', 'g') LIKE '37-1011%'
                        THEN 'janitorial_housekeeping'
                    WHEN regexp_replace(COALESCE(soc_code, ''), '[^0-9-]', '', 'g') LIKE '37-2021%'
                        THEN 'pest_control'
                    WHEN regexp_replace(COALESCE(soc_code, ''), '[^0-9-]', '', 'g') LIKE '47-%'
                        THEN 'construction_roofing_exterior'
                    WHEN regexp_replace(COALESCE(soc_code, ''), '[^0-9-]', '', 'g') LIKE '49-%'
                        THEN 'hvac_maintenance'
                    WHEN regexp_replace(COALESCE(soc_code, ''), '[^0-9-]', '', 'g') LIKE '33-9032%'
                        THEN 'security'
                    ELSE 'other'
                END AS facility_trade_bucket,
                total_workers_requested,
                total_workers_certified,
                CASE
                    WHEN basic_wage_rate_from_usd IS NULL OR basic_wage_rate_from_usd <= 0 THEN NULL
                    WHEN LOWER(COALESCE(pay_unit, 'hour')) IN ('hour', 'hr') THEN ROUND(basic_wage_rate_from_usd, 2)
                    WHEN LOWER(COALESCE(pay_unit, '')) = 'week'
                        THEN ROUND(basic_wage_rate_from_usd / COALESCE(NULLIF(anticipated_weekly_hours, 0), 40.0), 2)
                    WHEN LOWER(COALESCE(pay_unit, '')) IN ('bi-weekly', 'biweekly')
                        THEN ROUND(basic_wage_rate_from_usd / (2.0 * COALESCE(NULLIF(anticipated_weekly_hours, 0), 40.0)), 2)
                    WHEN LOWER(COALESCE(pay_unit, '')) = 'month'
                        THEN ROUND(basic_wage_rate_from_usd / (4.3333 * COALESCE(NULLIF(anticipated_weekly_hours, 0), 40.0)), 2)
                    WHEN LOWER(COALESCE(pay_unit, '')) = 'year'
                        THEN ROUND(basic_wage_rate_from_usd / (52.0 * COALESCE(NULLIF(anticipated_weekly_hours, 0), 40.0)), 2)
                    WHEN basic_wage_rate_from_usd <= 250.0 THEN ROUND(basic_wage_rate_from_usd, 2)
                    ELSE NULL
                END AS basic_hourly_wage_usd,
                prevailing_wage_usd,
                pay_unit,
                basic_wage_rate_from_usd,
                basic_wage_rate_to_usd,
                overtime_rate_from_usd,
                pwd_case_number,
                nature_of_temporary_need,
                worksite_city,
                worksite_county,
                worksite_state,
                worksite_postal_code,
                employment_begin_date,
                employment_end_date,
                source_file,
                '{ingested_at_utc}' AS ingested_at_utc
            FROM all_fys
        )
        SELECT *
        FROM enriched
        QUALIFY row_number() OVER (
            PARTITION BY case_number, fiscal_year
            ORDER BY decision_date DESC NULLS LAST, total_workers_certified DESC NULLS LAST
        ) = 1
    """

    con.execute(f"CREATE OR REPLACE TEMP TABLE t_h2b_final AS {final_sql}")
    bucket_dist = dict(
        con.execute("SELECT facility_trade_bucket, count(*) FROM t_h2b_final GROUP BY 1 ORDER BY 2 DESC").fetchall()
    )
    rows, idxs = publish_duckdb_query_to_lance(
        con,
        "SELECT * FROM t_h2b_final ORDER BY fiscal_year DESC, decision_date DESC NULLS LAST, case_number",
        H2B_URI,
        btree_cols=list(H2B_BTREE_COLS),
        bitmap_cols=list(H2B_BITMAP_COLS),
        stage_root=stage,
    )
    meta = {
        "fiscal_years": per_fy_counts,
        "facility_trade_bucket_distribution": bucket_dist,
        "urls": {str(k): v for k, v in fy_urls.items()},
    }
    return rows, idxs, meta


# ─────────────────────────────────────────────────────────────────────────────
# 2. Metro Sanitary, Rodent, Pest, Ventilation/HVAC & Plumbing Violations
# ─────────────────────────────────────────────────────────────────────────────


def _fetch_socrata_csv_resilient(
    domain: str,
    view_id: str,
    dest: str,
    *,
    where: str | None = None,
    page_size: int = 50_000,
) -> int:
    """Download Socrata view via parallel SODA CSV with sequential fallback."""
    try:
        nrows, _nbytes = download_socrata_soda_parallel_csv(
            domain,
            view_id,
            dest,
            page_size=page_size,
            workers=4,
            where=where,
            timeout=(30, 240),
        )
        return nrows
    except Exception as exc:  # noqa: BLE001
        print(f"WARN [metro] parallel SODA {domain}/{view_id} fallback to sequential: {exc}", flush=True)
        return download_socrata_soda_csv(
            domain,
            view_id,
            dest,
            where=where,
            page_size=page_size,
            max_rows=1_500_000,
            timeout=(30, 240),
        )


def _read_csv_sql(csv_path: str) -> str:
    # parallel=false prevents split-row corruption on Socrata multi-line quoted WKT/location columns
    return (
        f"read_csv('{csv_path}', all_varchar=true, header=true, quote='\"', escape='\"', "
        f"parallel=false, strict_mode=false, null_padding=true, ignore_errors=true)"
    )


def _ingest_metro_sanitary_and_pest(con, stage: str, ingested_at_utc: str) -> tuple[int, list[str], dict[str, Any]]:
    csv_dir = os.path.join(stage, "metro_soda")
    os.makedirs(csv_dir, exist_ok=True)

    # All 9 Socrata views live-probed with HTTP 200 across NYC, Chicago, Seattle/King County, SF, and Austin
    sources: list[tuple[str, str, str, str]] = [
        (
            "nyc_rodent",
            "data.cityofnewyork.us",
            "p937-wjvj",
            "inspection_date >= '2022-01-01T00:00:00' AND result IS NOT NULL AND result != 'Passed'",
        ),
        (
            "nyc_restaurant",
            "data.cityofnewyork.us",
            "43nn-pn8j",
            "inspection_date >= '2022-01-01T00:00:00' AND violation_code IS NOT NULL",
        ),
        (
            "chi_food",
            "data.cityofchicago.org",
            "4ijn-s7e5",
            "inspection_date >= '2022-01-01T00:00:00' AND (violations IS NOT NULL OR results IN ('Fail', 'Pass w/ Conditions'))",
        ),
        (
            "chi_bldg",
            "data.cityofchicago.org",
            "22u3-xenr",
            "violation_date >= '2022-01-01T00:00:00'",
        ),
        (
            "kc_food",
            "data.kingcounty.gov",
            "r878-4sxa",
            "inspection_date >= '2022-01-01T00:00:00' AND (violation_description IS NOT NULL OR inspection_result != 'Satisfactory')",
        ),
        (
            "sf_health_22_23",
            "data.sf.gov",
            "5tti-66ds",
            "date >= '2022-01-01T00:00:00' AND (description IS NOT NULL OR facility_status != 'PASS')",
        ),
        (
            "sf_health_24_pres",
            "data.sf.gov",
            "tvy3-wexg",
            "inspection_date >= '2022-01-01T00:00:00' AND (violation_codes IS NOT NULL OR facility_rating_status != 'Pass')",
        ),
        (
            "sf_bldg_nov",
            "data.sf.gov",
            "nbtm-fbw5",
            "date_filed >= '2022-01-01T00:00:00'",
        ),
        (
            "aus_food",
            "data.austintexas.gov",
            "ecmv-9xxi",
            "inspection_date >= '2022-01-01T00:00:00'",
        ),
        (
            "aus_defic",
            "data.austintexas.gov",
            "ge82-ij4h",
            "deficiencyindate >= '2022-01-01T00:00:00'",
        ),
    ]

    csv_paths: dict[str, str] = {}
    source_counts: dict[str, int] = {}
    source_errors: dict[str, str] = {}

    for tag, dom, vid, wh in sources:
        dest = os.path.join(csv_dir, f"{tag}.csv")
        try:
            cnt = _fetch_socrata_csv_resilient(dom, vid, dest, where=wh)
            if cnt > 0 and os.path.exists(dest) and os.path.getsize(dest) > 0:
                csv_paths[tag] = dest
                source_counts[f"{dom}/{vid}"] = cnt
                print(f"[metro] {tag} ({dom}/{vid}) downloaded {cnt:,} raw rows", flush=True)
            else:
                print(f"WARN [metro] {tag} ({dom}/{vid}) returned 0 rows", flush=True)
        except Exception as exc:  # noqa: BLE001
            source_errors[f"{dom}/{vid}"] = f"{type(exc).__name__}: {exc}"
            print(f"WARN [metro] {tag} ({dom}/{vid}) skipped due to error: {exc}", flush=True)

    if len(csv_paths) < 5:
        raise RuntimeError(f"Too few metro Socrata feeds succeeded ({len(csv_paths)}/10): {source_errors}")

    branches: list[str] = []

    if "nyc_rodent" in csv_paths:
        branches.append(
            f"""
            SELECT
                'nyc_rodent::' || COALESCE(NULLIF(TRIM(job_id), ''), '') || '::'
                    || COALESCE(SUBSTR(TRIM(inspection_date), 1, 19), '') || '::'
                    || COALESCE(NULLIF(TRIM(bbl), ''), '') AS raw_uid,
                'new_york_city' AS metro,
                'NY' AS state,
                COALESCE(
                    NULLIF(TRIM( COALESCE(house_number, '') || ' ' || COALESCE(street_name, '') ), ''),
                    'BBL ' || NULLIF(TRIM(bbl), '')
                ) AS facility_name,
                'Commercial / Multi-Unit Parcel (DOHMH Rodent)' AS facility_type,
                NULLIF(TRIM(COALESCE(house_number, '') || ' ' || COALESCE(street_name, '')), '') AS address,
                COALESCE(NULLIF(TRIM(borough), ''), 'New York') AS city,
                NULLIF(TRIM(zip_code), '') AS postal_code,
                TRY_CAST(latitude AS DOUBLE) AS latitude,
                TRY_CAST(longitude AS DOUBLE) AS longitude,
                TRY_CAST(SUBSTR(TRIM(inspection_date), 1, 10) AS DATE) AS inspection_date,
                NULLIF(TRIM(inspection_type), '') AS inspection_type,
                NULLIF(TRIM(result), '') AS result_status,
                NULLIF(TRIM(letter_type), '') AS violation_codes,
                NULLIF(
                    TRIM(
                        COALESCE(result, '')
                        || CASE WHEN NULLIF(TRIM(observations), '') IS NOT NULL THEN ' — ' || TRIM(observations) ELSE '' END
                    ),
                    ''
                ) AS violation_description,
                TRUE AS force_rodent_flag,
                'data.cityofnewyork.us' AS source_portal,
                'p937-wjvj' AS source_dataset_id
            FROM {_read_csv_sql(csv_paths['nyc_rodent'])}
            """
        )

    if "nyc_restaurant" in csv_paths:
        branches.append(
            f"""
            SELECT
                'nyc_dohmh_rest::' || COALESCE(TRIM(camis), '') || '::'
                    || COALESCE(SUBSTR(TRIM(inspection_date), 1, 10), '') || '::'
                    || COALESCE(TRIM(inspection_type), '') AS raw_uid,
                'new_york_city' AS metro,
                'NY' AS state,
                MAX(NULLIF(TRIM(dba), '')) AS facility_name,
                COALESCE('Food / Hospitality (' || MAX(NULLIF(TRIM(cuisine_description), '')) || ')', 'Food / Hospitality Establishment') AS facility_type,
                MAX(NULLIF(TRIM(COALESCE(building, '') || ' ' || COALESCE(street, '')), '')) AS address,
                COALESCE(MAX(NULLIF(TRIM(boro), '')), 'New York') AS city,
                MAX(NULLIF(TRIM(zipcode), '')) AS postal_code,
                MAX(TRY_CAST(latitude AS DOUBLE)) AS latitude,
                MAX(TRY_CAST(longitude AS DOUBLE)) AS longitude,
                TRY_CAST(SUBSTR(MAX(TRIM(inspection_date)), 1, 10) AS DATE) AS inspection_date,
                MAX(NULLIF(TRIM(inspection_type), '')) AS inspection_type,
                COALESCE(MAX(NULLIF(TRIM(grade), '')), MAX(NULLIF(TRIM(critical_flag), '')), MAX(NULLIF(TRIM(action), ''))) AS result_status,
                STRING_AGG(DISTINCT NULLIF(TRIM(violation_code), ''), '; ' ORDER BY NULLIF(TRIM(violation_code), '')) AS violation_codes,
                STRING_AGG(DISTINCT NULLIF(TRIM(violation_description), ''), ' | ') AS violation_description,
                FALSE AS force_rodent_flag,
                'data.cityofnewyork.us' AS source_portal,
                '43nn-pn8j' AS source_dataset_id
            FROM {_read_csv_sql(csv_paths['nyc_restaurant'])}
            WHERE NULLIF(TRIM(camis), '') IS NOT NULL
            GROUP BY 1
            """
        )

    if "chi_food" in csv_paths:
        branches.append(
            f"""
            SELECT
                'chi_food::' || COALESCE(NULLIF(TRIM(inspection_id), ''), md5(COALESCE(dba_name, '') || COALESCE(address, '') || COALESCE(inspection_date, ''))) AS raw_uid,
                'chicago' AS metro,
                'IL' AS state,
                COALESCE(NULLIF(TRIM(dba_name), ''), NULLIF(TRIM(aka_name), '')) AS facility_name,
                COALESCE(NULLIF(TRIM(facility_type), ''), 'Food / Commercial Facility') AS facility_type,
                NULLIF(TRIM(address), '') AS address,
                COALESCE(NULLIF(TRIM(city), ''), 'CHICAGO') AS city,
                NULLIF(TRIM(zip), '') AS postal_code,
                TRY_CAST(latitude AS DOUBLE) AS latitude,
                TRY_CAST(longitude AS DOUBLE) AS longitude,
                TRY_CAST(SUBSTR(TRIM(inspection_date), 1, 10) AS DATE) AS inspection_date,
                NULLIF(TRIM(inspection_type), '') AS inspection_type,
                NULLIF(TRIM(results), '') AS result_status,
                NULLIF(ARRAY_TO_STRING(REGEXP_EXTRACT_ALL(COALESCE(violations, ''), '(?:^|\\|\\s*)([0-9]{{1,2}})\\.', 1), '; '), '') AS violation_codes,
                NULLIF(TRIM(violations), '') AS violation_description,
                FALSE AS force_rodent_flag,
                'data.cityofchicago.org' AS source_portal,
                '4ijn-s7e5' AS source_dataset_id
            FROM {_read_csv_sql(csv_paths['chi_food'])}
            """
        )

    if "chi_bldg" in csv_paths:
        branches.append(
            f"""
            SELECT
                'chi_bldg::' || COALESCE(NULLIF(TRIM(id), ''), COALESCE(TRIM(inspection_number), '') || '::' || COALESCE(TRIM(violation_code), '')) AS raw_uid,
                'chicago' AS metro,
                'IL' AS state,
                COALESCE(NULLIF(TRIM(address), ''), 'Chicago Commercial/Building Parcel') AS facility_name,
                'Building / Mechanical (' || COALESCE(NULLIF(TRIM(department_bureau), ''), 'CODE') || ')' AS facility_type,
                NULLIF(TRIM(address), '') AS address,
                'CHICAGO' AS city,
                CAST(NULL AS VARCHAR) AS postal_code,
                TRY_CAST(latitude AS DOUBLE) AS latitude,
                TRY_CAST(longitude AS DOUBLE) AS longitude,
                TRY_CAST(SUBSTR(TRIM(violation_date), 1, 10) AS DATE) AS inspection_date,
                NULLIF(TRIM(inspection_category), '') AS inspection_type,
                COALESCE(NULLIF(TRIM(inspection_status), ''), NULLIF(TRIM(violation_status), '')) AS result_status,
                NULLIF(TRIM(violation_code), '') AS violation_codes,
                NULLIF(
                    TRIM(
                        COALESCE(violation_description, '')
                        || CASE WHEN NULLIF(TRIM(violation_ordinance), '') IS NOT NULL THEN ' — ' || TRIM(violation_ordinance) ELSE '' END
                        || CASE WHEN NULLIF(TRIM(violation_inspector_comments), '') IS NOT NULL THEN ' [' || SUBSTR(TRIM(violation_inspector_comments), 1, 400) || ']' ELSE '' END
                    ),
                    ''
                ) AS violation_description,
                FALSE AS force_rodent_flag,
                'data.cityofchicago.org' AS source_portal,
                '22u3-xenr' AS source_dataset_id
            FROM {_read_csv_sql(csv_paths['chi_bldg'])}
            WHERE UPPER(COALESCE(department_bureau, '')) IN ('REFRIGERATION', 'VENTILATION', 'PLUMBING', 'WATER', 'BOILER')
               OR regexp_matches(COALESCE(violation_description, '') || ' ' || COALESCE(violation_ordinance, '') || ' ' || COALESCE(violation_inspector_comments, ''), '{RODENT_PEST_REGEX}')
               OR regexp_matches(COALESCE(violation_description, '') || ' ' || COALESCE(violation_ordinance, '') || ' ' || COALESCE(violation_inspector_comments, ''), '{VENT_HVAC_REGEX}')
               OR regexp_matches(COALESCE(violation_description, '') || ' ' || COALESCE(violation_ordinance, '') || ' ' || COALESCE(violation_inspector_comments, ''), '{PLUMBING_SEWAGE_REGEX}')
            """
        )

    if "kc_food" in csv_paths:
        branches.append(
            f"""
            SELECT
                'kc_food::' || COALESCE(
                    NULLIF(TRIM(inspection_serial_num), ''),
                    COALESCE(TRIM(business_id), '') || '::' || COALESCE(SUBSTR(TRIM(inspection_date), 1, 10), '')
                ) AS raw_uid,
                'seattle_king_county' AS metro,
                'WA' AS state,
                MAX(COALESCE(NULLIF(TRIM(name), ''), NULLIF(TRIM(program_identifier), ''))) AS facility_name,
                COALESCE(MAX(NULLIF(TRIM(classification), '')), 'Food Establishment') AS facility_type,
                MAX(NULLIF(TRIM(address), '')) AS address,
                COALESCE(MAX(NULLIF(UPPER(TRIM(city)), '')), 'SEATTLE') AS city,
                MAX(NULLIF(TRIM(zip_code), '')) AS postal_code,
                CAST(NULL AS DOUBLE) AS latitude,
                CAST(NULL AS DOUBLE) AS longitude,
                TRY_CAST(SUBSTR(MAX(TRIM(inspection_date)), 1, 10) AS DATE) AS inspection_date,
                MAX(NULLIF(TRIM(inspection_type), '')) AS inspection_type,
                MAX(NULLIF(TRIM(inspection_result), '')) AS result_status,
                STRING_AGG(
                    DISTINCT NULLIF(REGEXP_EXTRACT(COALESCE(violation_description, ''), '^([0-9]{{3,4}})', 1), ''),
                    '; '
                ) AS violation_codes,
                STRING_AGG(DISTINCT NULLIF(TRIM(violation_description), ''), ' | ') AS violation_description,
                FALSE AS force_rodent_flag,
                'data.kingcounty.gov' AS source_portal,
                'r878-4sxa' AS source_dataset_id
            FROM {_read_csv_sql(csv_paths['kc_food'])}
            GROUP BY 1
            """
        )

    if "sf_health_22_23" in csv_paths:
        branches.append(
            f"""
            SELECT
                'sf_eh_22_23::' || COALESCE(
                    NULLIF(TRIM(inspection_id), ''),
                    md5(COALESCE(name, '') || COALESCE(address, '') || COALESCE(date, ''))
                ) AS raw_uid,
                'san_francisco' AS metro,
                'CA' AS state,
                MAX(NULLIF(TRIM(name), '')) AS facility_name,
                'Food / Commercial Facility (SFDPH)' AS facility_type,
                MAX(NULLIF(TRIM(address), '')) AS address,
                COALESCE(MAX(NULLIF(TRIM(city), '')), 'San Francisco') AS city,
                MAX(NULLIF(TRIM(postal_code), '')) AS postal_code,
                MAX(TRY_CAST(latitude AS DOUBLE)) AS latitude,
                MAX(TRY_CAST(longitude AS DOUBLE)) AS longitude,
                TRY_CAST(SUBSTR(MAX(TRIM(date)), 1, 10) AS DATE) AS inspection_date,
                MAX(NULLIF(TRIM(inspection_type), '')) AS inspection_type,
                MAX(NULLIF(TRIM(facility_status), '')) AS result_status,
                MAX(NULLIF(TRIM(violation_observed), '')) AS violation_codes,
                STRING_AGG(DISTINCT NULLIF(TRIM(description), ''), ' | ') AS violation_description,
                FALSE AS force_rodent_flag,
                'data.sf.gov' AS source_portal,
                '5tti-66ds' AS source_dataset_id
            FROM {_read_csv_sql(csv_paths['sf_health_22_23'])}
            GROUP BY 1
            """
        )

    if "sf_health_24_pres" in csv_paths:
        branches.append(
            f"""
            SELECT
                'sf_eh_24::' || COALESCE(NULLIF(TRIM(permit_number), ''), COALESCE(TRIM(dba), ''))
                    || '::' || COALESCE(SUBSTR(TRIM(inspection_date), 1, 10), '')
                    || '::' || COALESCE(TRIM(inspection_type), '') AS raw_uid,
                'san_francisco' AS metro,
                'CA' AS state,
                MAX(NULLIF(TRIM(dba), '')) AS facility_name,
                COALESCE(MAX(NULLIF(TRIM(permit_type), '')), 'Food / Commercial Facility (SFDPH)') AS facility_type,
                MAX(COALESCE(NULLIF(TRIM(street_address_clean), ''), NULLIF(TRIM(street_address), ''))) AS address,
                'San Francisco' AS city,
                CAST(NULL AS VARCHAR) AS postal_code,
                MAX(TRY_CAST(latitude AS DOUBLE)) AS latitude,
                MAX(TRY_CAST(longitude AS DOUBLE)) AS longitude,
                TRY_CAST(SUBSTR(MAX(TRIM(inspection_date)), 1, 10) AS DATE) AS inspection_date,
                MAX(NULLIF(TRIM(inspection_type), '')) AS inspection_type,
                MAX(NULLIF(TRIM(facility_rating_status), '')) AS result_status,
                NULLIF(
                    ARRAY_TO_STRING(
                        REGEXP_EXTRACT_ALL(STRING_AGG(COALESCE(violation_codes, ''), '; '), '(11[34][0-9]{{3}}(?:\\.[0-9]+)?)', 1),
                        '; '
                    ),
                    ''
                ) AS violation_codes,
                STRING_AGG(
                    DISTINCT NULLIF(
                        TRIM(
                            COALESCE(violation_codes, '')
                            || CASE WHEN NULLIF(TRIM(inspection_notes), '') IS NOT NULL THEN ' [' || SUBSTR(TRIM(inspection_notes), 1, 300) || ']' ELSE '' END
                        ),
                        ''
                    ),
                    ' | '
                ) AS violation_description,
                FALSE AS force_rodent_flag,
                'data.sf.gov' AS source_portal,
                'tvy3-wexg' AS source_dataset_id
            FROM {_read_csv_sql(csv_paths['sf_health_24_pres'])}
            GROUP BY 1
            """
        )

    if "sf_bldg_nov" in csv_paths:
        branches.append(
            f"""
            SELECT
                'sf_dbi_nov::' || COALESCE(NULLIF(TRIM(primary_key), ''), COALESCE(TRIM(complaint_number), '') || '::' || COALESCE(TRIM(item_sequence_number), '')) AS raw_uid,
                'san_francisco' AS metro,
                'CA' AS state,
                NULLIF(TRIM(COALESCE(street_number, '') || ' ' || COALESCE(street_name, '') || ' ' || COALESCE(street_suffix, '')), '') AS facility_name,
                'Building Inspection NOV (' || COALESCE(NULLIF(TRIM(receiving_division), ''), 'DBI') || ')' AS facility_type,
                NULLIF(TRIM(COALESCE(street_number, '') || ' ' || COALESCE(street_name, '') || ' ' || COALESCE(street_suffix, '')), '') AS address,
                'San Francisco' AS city,
                NULLIF(TRIM(zipcode), '') AS postal_code,
                TRY_CAST(REGEXP_EXTRACT(COALESCE(location, ''), 'POINT\\s*\\(\\s*[-0-9.]+\\s+([-0-9.]+)\\s*\\)', 1) AS DOUBLE) AS latitude,
                TRY_CAST(REGEXP_EXTRACT(COALESCE(location, ''), 'POINT\\s*\\(\\s*([-0-9.]+)\\s+[-0-9.]+\\s*\\)', 1) AS DOUBLE) AS longitude,
                TRY_CAST(SUBSTR(TRIM(date_filed), 1, 10) AS DATE) AS inspection_date,
                COALESCE(NULLIF(TRIM(nov_category_description), ''), 'Notice of Violation') AS inspection_type,
                NULLIF(TRIM(status), '') AS result_status,
                NULLIF(TRIM(item), '') AS violation_codes,
                NULLIF(
                    TRIM(
                        COALESCE(item, '')
                        || CASE WHEN NULLIF(TRIM(nov_item_description), '') IS NOT NULL THEN ' — ' || TRIM(nov_item_description) ELSE '' END
                        || CASE WHEN NULLIF(TRIM(code_violation_desc), '') IS NOT NULL THEN ' (' || TRIM(code_violation_desc) || ')' ELSE '' END
                    ),
                    ''
                ) AS violation_description,
                FALSE AS force_rodent_flag,
                'data.sf.gov' AS source_portal,
                'nbtm-fbw5' AS source_dataset_id
            FROM {_read_csv_sql(csv_paths['sf_bldg_nov'])}
            WHERE regexp_matches(COALESCE(item, '') || ' ' || COALESCE(nov_item_description, '') || ' ' || COALESCE(code_violation_desc, ''), '{RODENT_PEST_REGEX}')
               OR regexp_matches(COALESCE(item, '') || ' ' || COALESCE(nov_item_description, '') || ' ' || COALESCE(code_violation_desc, ''), '{VENT_HVAC_REGEX}')
               OR regexp_matches(COALESCE(item, '') || ' ' || COALESCE(nov_item_description, '') || ' ' || COALESCE(code_violation_desc, ''), '{PLUMBING_SEWAGE_REGEX}')
            """
        )

    if "aus_food" in csv_paths:
        branches.append(
            f"""
            SELECT
                'aus_food::' || COALESCE(NULLIF(TRIM(inspectionid), ''), COALESCE(TRIM(facility_id), '') || '::' || COALESCE(SUBSTR(TRIM(inspection_date), 1, 10), '')) AS raw_uid,
                'austin' AS metro,
                'TX' AS state,
                NULLIF(TRIM(restaurant_name), '') AS facility_name,
                'Food / Hospitality Establishment' AS facility_type,
                NULLIF(TRIM(address), '') AS address,
                'AUSTIN' AS city,
                NULLIF(TRIM(zip_code), '') AS postal_code,
                TRY_CAST(lat AS DOUBLE) AS latitude,
                TRY_CAST(lng AS DOUBLE) AS longitude,
                TRY_CAST(SUBSTR(TRIM(inspection_date), 1, 10) AS DATE) AS inspection_date,
                NULLIF(TRIM(process_description), '') AS inspection_type,
                COALESCE(NULLIF(TRIM(inspectionscorecategory), ''), 'Score ' || COALESCE(TRIM(score), '')) AS result_status,
                CAST(NULL AS VARCHAR) AS violation_codes,
                'Austin Public Health ' || COALESCE(TRIM(process_description), 'Inspection')
                    || ' — Score: ' || COALESCE(TRIM(score), 'N/A')
                    || COALESCE(' (' || NULLIF(TRIM(inspectionscorecategory), '') || ')', '') AS violation_description,
                FALSE AS force_rodent_flag,
                'data.austintexas.gov' AS source_portal,
                'ecmv-9xxi' AS source_dataset_id
            FROM {_read_csv_sql(csv_paths['aus_food'])}
            WHERE COALESCE(TRY_CAST(score AS DOUBLE), 100.0) < 90.0
               OR COALESCE(TRIM(process_description), 'Routine Inspection') != 'Routine Inspection'
            """
        )

    if "aus_defic" in csv_paths:
        branches.append(
            f"""
            SELECT
                'aus_code_defic::' || COALESCE(TRIM(registrationnumber), '') || '::'
                    || COALESCE(SUBSTR(TRIM(deficiencyindate), 1, 10), '') || '::'
                    || md5(COALESCE(deficiencycategory, '') || COALESCE(deficiencydescription, ''))[1:12] AS raw_uid,
                'austin' AS metro,
                'TX' AS state,
                COALESCE(NULLIF(TRIM(registeredaddress), ''), NULLIF(TRIM(owner), '')) AS facility_name,
                'Commercial / Multi-Family Property (' || COALESCE(NULLIF(TRIM(violationcategory), ''), 'Code Enforcement') || ')' AS facility_type,
                NULLIF(TRIM(registeredaddress), '') AS address,
                COALESCE(NULLIF(UPPER(TRIM(city)), ''), 'AUSTIN') AS city,
                NULLIF(TRIM(zipcode), '') AS postal_code,
                TRY_CAST(REGEXP_EXTRACT(COALESCE(deficiencylocation, ''), '\\(\\s*([-0-9.]+)\\s*,\\s*[-0-9.]+\\s*\\)', 1) AS DOUBLE) AS latitude,
                TRY_CAST(REGEXP_EXTRACT(COALESCE(deficiencylocation, ''), '\\(\\s*[-0-9.]+\\s*,\\s*([-0-9.]+)\\s*\\)', 1) AS DOUBLE) AS longitude,
                TRY_CAST(SUBSTR(TRIM(deficiencyindate), 1, 10) AS DATE) AS inspection_date,
                COALESCE(NULLIF(TRIM(violationcategory), ''), 'Code Deficiency Inspection') AS inspection_type,
                NULLIF(TRIM(deficiencystatus), '') AS result_status,
                NULLIF(TRIM(deficiencycategory), '') AS violation_codes,
                NULLIF(
                    TRIM(
                        COALESCE(deficiencycategory, '')
                        || CASE WHEN NULLIF(TRIM(deficiencydescription), '') IS NOT NULL THEN ' — ' || TRIM(deficiencydescription) ELSE '' END
                    ),
                    ''
                ) AS violation_description,
                FALSE AS force_rodent_flag,
                'data.austintexas.gov' AS source_portal,
                'ge82-ij4h' AS source_dataset_id
            FROM {_read_csv_sql(csv_paths['aus_defic'])}
            """
        )

    union_sql = " UNION ALL ".join(branches)
    metro_sql = f"""
        WITH raw_union AS (
            {union_sql}
        ),
        cleaned AS (
            SELECT
                md5(raw_uid)[1:24] AS inspection_uid,
                metro,
                state,
                facility_name,
                facility_type,
                address,
                city,
                postal_code,
                CASE
                    WHEN latitude BETWEEN -90.0 AND 90.0 AND ABS(latitude) > 0.01 THEN ROUND(latitude, 6)
                    ELSE NULL
                END AS latitude,
                CASE
                    WHEN longitude BETWEEN -180.0 AND 180.0 AND ABS(longitude) > 0.01 THEN ROUND(longitude, 6)
                    ELSE NULL
                END AS longitude,
                inspection_date,
                inspection_type,
                result_status,
                COALESCE(
                    force_rodent_flag
                    OR regexp_matches(COALESCE(violation_codes, '') || ' ' || COALESCE(violation_description, '') || ' ' || COALESCE(result_status, ''), '{RODENT_PEST_REGEX}'),
                    FALSE
                ) AS has_rodent_or_pest_flag,
                COALESCE(
                    regexp_matches(COALESCE(violation_codes, '') || ' ' || COALESCE(violation_description, ''), '{VENT_HVAC_REGEX}'),
                    FALSE
                ) AS has_ventilation_or_hvac_flag,
                COALESCE(
                    regexp_matches(COALESCE(violation_codes, '') || ' ' || COALESCE(violation_description, ''), '{PLUMBING_SEWAGE_REGEX}'),
                    FALSE
                ) AS has_plumbing_or_sewage_flag,
                violation_codes,
                SUBSTR(violation_description, 1, 4000) AS violation_description,
                source_portal,
                source_dataset_id,
                '{ingested_at_utc}' AS ingested_at_utc
            FROM raw_union
            WHERE inspection_date >= DATE '2022-01-01'
              AND inspection_date <= (CURRENT_DATE + INTERVAL '7 days')
        )
        SELECT *
        FROM cleaned
        QUALIFY row_number() OVER (
            PARTITION BY inspection_uid
            ORDER BY
                (CAST(has_rodent_or_pest_flag AS INT) + CAST(has_ventilation_or_hvac_flag AS INT) + CAST(has_plumbing_or_sewage_flag AS INT)) DESC,
                LENGTH(COALESCE(violation_description, '')) DESC
        ) = 1
    """

    con.execute(f"CREATE OR REPLACE TEMP TABLE t_metro_final AS {metro_sql}")
    metro_dist = dict(
        con.execute("SELECT metro, count(*) FROM t_metro_final GROUP BY 1 ORDER BY 2 DESC").fetchall()
    )
    flag_counts = con.execute(
        """
        SELECT
            count(*) FILTER (WHERE has_rodent_or_pest_flag) AS rodent_or_pest_rows,
            count(*) FILTER (WHERE has_ventilation_or_hvac_flag) AS ventilation_or_hvac_rows,
            count(*) FILTER (WHERE has_plumbing_or_sewage_flag) AS plumbing_or_sewage_rows
        FROM t_metro_final
        """
    ).fetchone()

    rows, idxs = publish_duckdb_query_to_lance(
        con,
        "SELECT * FROM t_metro_final ORDER BY metro, inspection_date DESC, inspection_uid",
        METRO_URI,
        btree_cols=list(METRO_BTREE_COLS),
        bitmap_cols=list(METRO_BITMAP_COLS),
        stage_root=stage,
    )
    shutil.rmtree(csv_dir, ignore_errors=True)
    meta = {
        "metro_distribution": metro_dist,
        "flag_counts": {
            "rodent_or_pest": int(flag_counts[0]),
            "ventilation_or_hvac": int(flag_counts[1]),
            "plumbing_or_sewage": int(flag_counts[2]),
        },
        "source_raw_counts": source_counts,
        "source_warnings": source_errors,
    }
    return rows, idxs, meta


# ─────────────────────────────────────────────────────────────────────────────
# 3. Cross-Dataset Public Facility Services Contracts Mart (SLED + Federal)
# ─────────────────────────────────────────────────────────────────────────────


def _fm_subcategory_case_sql(
    *,
    txt_col: str,
    naics_col: str,
    psc_col: str,
    nigp_col: str,
    allow_code_fallback: bool,
) -> str:
    """Deterministic 13-bucket Hard/Soft/Integrated FM classifier SQL."""
    fallback_sql = ""
    if allow_code_fallback:
        fallback_sql = f"""
        WHEN {psc_col} = 'S207' OR {naics_col} = '561710' THEN 'pest_control'
        WHEN {naics_col} = '561612' THEN 'security_guarding'
        WHEN {psc_col} = 'S201' OR {naics_col} = '561720' THEN 'janitorial_custodial'
        WHEN {psc_col} = 'S208' OR {naics_col} = '561730' THEN 'landscaping_grounds'
        WHEN {psc_col} = 'S202' THEN 'fire_life_safety'
        WHEN {psc_col} = 'J039' THEN 'elevator'
        WHEN {psc_col} = 'J041' THEN 'hvac_mechanical'
        WHEN {psc_col} = 'J045' THEN 'boiler_plumbing'
        WHEN {naics_col} = '238210' THEN 'electrical_generator'
        WHEN {naics_col} IN ('238220', '238290') THEN 'hvac_mechanical'
        WHEN {psc_col} IN ('S216', 'Z1AA', 'Z1AZ') OR {naics_col} = '561210' THEN 'multi_trade_ifm'
        WHEN {psc_col} = 'S205' OR {naics_col} = '561790' THEN 'janitorial_custodial'
        """

    return f"""
    CASE
        -- Guard against IT/cyber/software false positives on words like 'security', 'window', 'cleaning', 'generator'
        WHEN regexp_matches({txt_col}, '\\b(cyber\\s*security|information\\s*security|network\\s*security|endpoint\\s*security|cloud\\s*security|application\\s*security|data\\s*cleaning|software\\s*license|saas)\\b')
             AND NOT regexp_matches({txt_col}, '\\b(janitorial|custodial|hvac|landscaping|snow\\s*removal|pest\\s*control|elevator|roofing|boiler|chiller|security\\s*guard)\\b')
             AND {psc_col} NOT IN ('S201', 'S202', 'S205', 'S207', 'S208', 'S216', 'J041', 'J045', 'J039', 'Z1AA', 'Z1AZ')
             AND {naics_col} NOT IN ('561710', '561720', '561730', '561790', '561210', '561612', '238210', '238220', '238290')
            THEN NULL

        -- 1. Integrated FM
        WHEN regexp_matches({txt_col}, '\\b(integrated\\s+facilit(y|ies)|facilities\\s+management\\s+services?|facility\\s+management\\s+services?|facilities\\s+operations\\s+and\\s+maintenance|base\\s+operations\\s+(and\\s+)?support|total\\s+facilities\\s+maintenance|building\\s+operations\\s+and\\s+maintenance|multi[-\\s]+trade\\s+facilit)\\b')
          OR regexp_matches({nigp_col}, '\\b958[-]?15\\b')
            THEN 'multi_trade_ifm'

        -- 2. Window & Facade Cleaning (before generic janitorial)
        WHEN regexp_matches({txt_col}, '\\b(window\\s+wash(ing)?|window\\s+clean(ing)?|facade\\s+clean(ing)?|exterior\\s+glass\\s+clean|building\\s+pressure\\s+wash|exterior\\s+building\\s+wash|pressure\\s+wash(ing)?\\s+services?)\\b')
          OR regexp_matches({nigp_col}, '\\b910[-]?81\\b')
            THEN 'window_facade_cleaning'

        -- 3. Snow & Ice Removal (before generic grounds/landscaping)
        WHEN regexp_matches({txt_col}, '\\b(snow\\s+removal|snow\\s+plow(ing)?|snow\\s+and\\s+ice|ice\\s+removal|de[-\\s]?icing\\s+service|winter\\s+grounds|snow\\s+hauling|salting\\s+and\\s+plowing)\\b')
          OR regexp_matches({nigp_col}, '\\b968[-]?72\\b')
            THEN 'snow_ice_removal'

        -- 4. Pest Control
        WHEN regexp_matches({txt_col}, '\\b(pest\\s+control|exterminat(ing|ion|or)|rodent\\s+control|termite\\s+control|vector\\s+control|mosquito\\s+(abatement|control)|vermin\\s+control)\\b')
          OR regexp_matches({nigp_col}, '\\b910[-]?59\\b')
          OR ({naics_col} = '561710' AND NOT allow_only_text)
            THEN 'pest_control'

        -- 5. Security Guarding
        WHEN regexp_matches({txt_col}, '\\b(security\\s+guards?|unarmed\\s+guards?|armed\\s+guards?|guard\\s+services?|security\\s+officer\\s+services?|security\\s+patrol|patrol\\s+guards?|uniformed\\s+guards?)\\b')
          OR regexp_matches({nigp_col}, '\\b990[-]?46\\b')
          OR ({naics_col} = '561612' AND NOT allow_only_text)
            THEN 'security_guarding'

        -- 6. Elevator / Vertical Transportation
        WHEN regexp_matches({txt_col}, '\\b(elevators?|escalators?|dumbwaiters?|vertical\\s+transportation|wheelchair\\s+lifts?|chair\\s*lifts?)\\b')
          OR regexp_matches({nigp_col}, '\\b910[-]?17\\b')
            THEN 'elevator'

        -- 7. Fire & Life Safety
        WHEN regexp_matches({txt_col}, '\\b(fire\\s+alarms?|fire\\s+sprinklers?|fire\\s+suppression|fire\\s+protection\\s+systems?|fire\\s+extinguishers?|life\\s+safety\\s+systems?|ansul\\s+system|wet\\s+chemical\\s+suppression)\\b')
          OR regexp_matches({nigp_col}, '\\b(936[-]?33|990[-]?42)\\b')
            THEN 'fire_life_safety'

        -- 8. Roofing & Building Envelope
        WHEN regexp_matches({txt_col}, '\\b(roofing|roof\\s+replacement|roof\\s+repair|roof\\s+maintenance|roof\\s+restoration|building\\s+envelope|waterproofing\\s+membrane|tuckpointing)\\b')
          OR regexp_matches({nigp_col}, '\\b(910[-]?66|914[-]?73)\\b')
            THEN 'roofing_envelope'

        -- 9. Boiler & Plumbing
        WHEN regexp_matches({txt_col}, '\\b(boilers?|steam\\s+plant|water\\s+heaters?|plumbing\\s+(maintenance|repair|services?|contractors?|systems?)|backflow\\s+(testing|prevention|preventer)|grease\\s+(trap|interceptor)|sanitary\\s+sewer\\s+cleaning)\\b')
          OR regexp_matches({nigp_col}, '\\b(910[-]?65|914[-]?68)\\b')
            THEN 'boiler_plumbing'

        -- 10. HVAC & Mechanical
        WHEN regexp_matches({txt_col}, '\\b(hvac|chillers?|cooling\\s+towers?|air\\s+conditioning|air\\s+handlers?|heat\\s+pumps?|building\\s+automation|mechanical\\s+hvac|ventilation\\s+system|exhaust\\s+hood\\s+cleaning|kitchen\\s+hood)\\b')
          OR regexp_matches({nigp_col}, '\\b(910[-]?36|914[-]?50)\\b')
            THEN 'hvac_mechanical'

        -- 11. Electrical & Standby Generators
        WHEN regexp_matches({txt_col}, '\\b(standby\\s+generators?|emergency\\s+generators?|backup\\s+generators?|diesel\\s+generators?|generator\\s+(maintenance|repair|services?|installation)|switchgear|uninterruptible\\s+power|electrical\\s+(maintenance|repair|services?|contractors?|upgrades?))\\b')
          OR regexp_matches({nigp_col}, '\\b(914[-]?38|936[-]?39)\\b')
            THEN 'electrical_generator'

        -- 12. Janitorial & Custodial
        WHEN regexp_matches({txt_col}, '\\b(janitorial|custodial|housekeeping\\s+services?|day\\s+porter|porter\\s+services?|building\\s+cleaning|facility\\s+cleaning|office\\s+cleaning|school\\s+cleaning|carpet\\s+cleaning|floor\\s+care|restroom\\s+cleaning)\\b')
          OR regexp_matches({nigp_col}, '\\b910[-]?39\\b')
          OR ({naics_col} = '561720' AND NOT allow_only_text)
            THEN 'janitorial_custodial'

        -- 13. Landscaping, Grounds & Sweeping
        WHEN regexp_matches({txt_col}, '\\b(landscap(ing|e\\s+maintenance)|grounds\\s+maintenance|grounds\\s*keeping|grounds\\s+care|lawn\\s+care|lawn\\s+mowing|turf\\s+maintenance|mowing\\s+services?|parking\\s+lot\\s+sweep(ing)?|street\\s+sweep(ing)?|tree\\s+trimming|vegetation\\s+management)\\b')
          OR regexp_matches({nigp_col}, '\\b(988[-]?52|988[-]?36|968[-]?74)\\b')
          OR ({naics_col} = '561730' AND NOT allow_only_text)
            THEN 'landscaping_grounds'

        {fallback_sql}
        ELSE NULL
    END
    """


def _build_public_facility_services_contracts_mart(
    con,
    stage: str,
    ingested_at_utc: str,
) -> tuple[int, list[str], dict[str, Any]]:
    import lance

    so = r2_storage_options()

    # 1. Register SLED datasets with strict column projection
    ds_sol = lance.dataset(ACTIVE_BASE + "sled_solicitations/", storage_options=so)
    con.register(
        "sled_sol_raw",
        ds_sol.scanner(
            columns=[
                "solicitation_uid",
                "solicitation_number",
                "source_url",
                "buyer_name",
                "normalized_buyer_name",
                "buyer_department",
                "jurisdiction_level",
                "state",
                "status",
                "posted_date",
                "response_deadline",
                "letting_date",
                "naics_code",
                "nigp_codes",
                "native_category_raw",
                "title",
                "description_excerpt",
                "estimate_min",
                "estimate_max",
                "set_aside_or_goal_label",
            ],
            batch_size=131_072,
        ).to_reader(),
    )

    ds_con = lance.dataset(ACTIVE_BASE + "sled_active_and_expiring_contracts/", storage_options=so)
    con.register(
        "sled_con_raw",
        ds_con.scanner(
            columns=[
                "contract_uid",
                "contract_number",
                "source_url",
                "buyer_name",
                "normalized_buyer_name",
                "jurisdiction_level",
                "state",
                "commodity_code",
                "commodity_description",
                "title",
                "incumbent_vendor_name",
                "normalized_incumbent_name",
                "award_or_ceiling_amount",
                "spend_to_date_amount",
                "effective_date",
                "expiration_date",
            ],
            batch_size=131_072,
        ).to_reader(),
    )

    ds_pl = lance.dataset(ACTIVE_BASE + "sled_bid_pricing_lines/", storage_options=so)
    con.register(
        "sled_pl_raw",
        ds_pl.scanner(
            columns=[
                "line_uid",
                "solicitation_uid",
                "state",
                "source_file_name",
                "sheet_or_section_name",
                "item_or_clin_code",
                "line_description",
                "quantity",
                "benchmark_or_ceiling_unit_price",
                "extended_or_budget_amount",
            ],
            batch_size=131_072,
        ).to_reader(),
    )

    # 2. Register Federal facility-service awards from usaspending_award_canonical with strict projection + filter pushdown
    ds_usa = lance.dataset(ACTIVE_BASE + "usaspending_award_canonical/", storage_options=so)
    usa_filter = (
        f"(product_or_service_code IN {FEDERAL_FM_PSCS} OR naics_code IN {FEDERAL_FM_NAICS}) "
        f"AND (period_of_performance_current_end_date >= date '2024-01-01' "
        f"OR ordering_period_end_date >= date '2024-01-01' "
        f"OR action_date >= date '2024-01-01')"
    )
    con.register(
        "usa_fm_raw",
        ds_usa.scanner(
            columns=[
                "generated_unique_award_id",
                "contract_award_unique_key",
                "award_id_piid",
                "awarding_agency_name",
                "awarding_sub_agency_name",
                "recipient_name",
                "recipient_uei",
                "primary_place_of_performance_state_code",
                "recipient_state_code",
                "product_or_service_code",
                "product_or_service_description",
                "naics_code",
                "naics_description",
                "description",
                "total_obligation",
                "current_total_value_of_award",
                "base_and_all_options_value",
                "action_date",
                "period_of_performance_start_date",
                "period_of_performance_current_end_date",
                "ordering_period_end_date",
                "extent_competed",
                "type_of_set_aside",
                "number_of_offers_received",
                "usaspending_permalink",
            ],
            filter=usa_filter,
            batch_size=262_144,
        ).to_reader(),
    )

    sled_cls_expr = _fm_subcategory_case_sql(
        txt_col="match_text",
        naics_col="naics_clean",
        psc_col="psc_clean",
        nigp_col="nigp_clean",
        allow_code_fallback=True,
    )
    fed_cls_expr = _fm_subcategory_case_sql(
        txt_col="match_text",
        naics_col="naics_clean",
        psc_col="psc_clean",
        nigp_col="nigp_clean",
        allow_code_fallback=True,
    )

    fed_buyer_norm = name_norm("awarding_agency_name")
    fed_vendor_norm = name_norm("recipient_name")

    mart_sql = f"""
        WITH pl_materialized AS (
            SELECT * FROM sled_pl_raw
        ),
        pl_rollup AS (
            SELECT
                solicitation_uid,
                CAST(COUNT(*) AS INTEGER) AS pricing_line_count,
                SUM(
                    COALESCE(
                        extended_or_budget_amount,
                        CASE
                            WHEN quantity IS NOT NULL AND benchmark_or_ceiling_unit_price IS NOT NULL
                                THEN quantity * benchmark_or_ceiling_unit_price
                            ELSE NULL
                        END
                    )
                ) AS pricing_total_usd,
                SUBSTR(
                    STRING_AGG(
                        DISTINCT NULLIF(TRIM(COALESCE(sheet_or_section_name, '') || ': ' || COALESCE(line_description, '')), ':'),
                        ' | '
                    ),
                    1,
                    1000
                ) AS pricing_schedule_excerpt
            FROM pl_materialized
            WHERE NULLIF(TRIM(solicitation_uid), '') IS NOT NULL
            GROUP BY 1
        ),
        sled_sol_mat AS (
            SELECT * FROM sled_sol_raw
        ),
        sled_sol_candidates AS (
            SELECT
                'sled_sol::' || s.solicitation_uid AS record_uid,
                'sled_solicitations' AS source_dataset,
                'sled_solicitation' AS record_kind,
                'sled' AS government_tier,
                NULLIF(TRIM(s.solicitation_number), '') AS contract_or_solicitation_number,
                s.solicitation_uid AS native_record_id,
                NULLIF(TRIM(s.title), '') AS title_or_description,
                NULLIF(TRIM(s.buyer_name), '') AS agency_or_buyer_name,
                NULLIF(TRIM(s.normalized_buyer_name), '') AS normalized_buyer_name,
                NULLIF(TRIM(s.buyer_department), '') AS sub_agency_or_department,
                COALESCE(NULLIF(TRIM(s.jurisdiction_level), ''), 'sled') AS jurisdiction_level,
                UPPER(NULLIF(TRIM(s.state), '')) AS state,
                CAST(NULL AS VARCHAR) AS vendor_or_incumbent_name,
                CAST(NULL AS VARCHAR) AS normalized_vendor_name,
                CAST(NULL AS VARCHAR) AS vendor_uei,
                COALESCE(NULLIF(REGEXP_REPLACE(TRIM(s.naics_code), '[^0-9]', '', 'g'), ''), '') AS naics_clean,
                '' AS psc_clean,
                LOWER(COALESCE(s.nigp_codes, '') || ' ' || COALESCE(s.native_category_raw, '')) AS nigp_clean,
                FALSE AS allow_only_text,
                LOWER(
                    COALESCE(s.title, '') || ' '
                    || COALESCE(s.native_category_raw, '') || ' '
                    || COALESCE(s.description_excerpt, '') || ' '
                    || COALESCE(pr.pricing_schedule_excerpt, '')
                ) AS match_text,
                NULLIF(TRIM(s.nigp_codes), '') AS psc_or_commodity_code,
                COALESCE(NULLIF(s.estimate_max, 0), NULLIF(s.estimate_min, 0), NULLIF(pr.pricing_total_usd, 0)) AS award_or_value_amount_usd,
                CAST(NULL AS DOUBLE) AS obligated_or_spend_to_date_usd,
                COALESCE(pr.pricing_line_count, 0) AS pricing_line_count,
                pr.pricing_schedule_excerpt,
                s.posted_date AS start_date,
                COALESCE(TRY_CAST(s.response_deadline AS DATE), s.letting_date) AS expiration_or_due_date,
                NULLIF(TRIM(s.status), '') AS extent_competed_or_status,
                NULLIF(TRIM(s.set_aside_or_goal_label), '') AS set_aside_label,
                CAST(NULL AS INTEGER) AS number_of_offers_received,
                NULLIF(TRIM(s.source_url), '') AS source_url
            FROM sled_sol_mat s
            LEFT JOIN pl_rollup pr USING (solicitation_uid)
        ),
        sled_con_candidates AS (
            SELECT
                'sled_con::' || c.contract_uid AS record_uid,
                'sled_active_and_expiring_contracts' AS source_dataset,
                'sled_active_contract' AS record_kind,
                'sled' AS government_tier,
                NULLIF(TRIM(c.contract_number), '') AS contract_or_solicitation_number,
                c.contract_uid AS native_record_id,
                COALESCE(NULLIF(TRIM(c.title), ''), NULLIF(TRIM(c.commodity_description), '')) AS title_or_description,
                NULLIF(TRIM(c.buyer_name), '') AS agency_or_buyer_name,
                NULLIF(TRIM(c.normalized_buyer_name), '') AS normalized_buyer_name,
                CAST(NULL AS VARCHAR) AS sub_agency_or_department,
                COALESCE(NULLIF(TRIM(c.jurisdiction_level), ''), 'sled') AS jurisdiction_level,
                UPPER(NULLIF(TRIM(c.state), '')) AS state,
                NULLIF(TRIM(c.incumbent_vendor_name), '') AS vendor_or_incumbent_name,
                NULLIF(TRIM(c.normalized_incumbent_name), '') AS normalized_vendor_name,
                CAST(NULL AS VARCHAR) AS vendor_uei,
                '' AS naics_clean,
                '' AS psc_clean,
                LOWER(COALESCE(c.commodity_code, '') || ' ' || COALESCE(c.commodity_description, '')) AS nigp_clean,
                TRUE AS allow_only_text,
                LOWER(COALESCE(c.title, '') || ' ' || COALESCE(c.commodity_description, '') || ' ' || COALESCE(c.commodity_code, '')) AS match_text,
                NULLIF(TRIM(c.commodity_code), '') AS psc_or_commodity_code,
                COALESCE(NULLIF(c.award_or_ceiling_amount, 0), NULLIF(c.spend_to_date_amount, 0)) AS award_or_value_amount_usd,
                c.spend_to_date_amount AS obligated_or_spend_to_date_usd,
                CAST(0 AS INTEGER) AS pricing_line_count,
                CAST(NULL AS VARCHAR) AS pricing_schedule_excerpt,
                c.effective_date AS start_date,
                c.expiration_date AS expiration_or_due_date,
                'active_contract' AS extent_competed_or_status,
                CAST(NULL AS VARCHAR) AS set_aside_label,
                CAST(NULL AS INTEGER) AS number_of_offers_received,
                NULLIF(TRIM(c.source_url), '') AS source_url
            FROM sled_con_raw c
        ),
        sled_orphan_pl_candidates AS (
            SELECT
                'sled_pl::' || COALESCE(NULLIF(TRIM(p.solicitation_uid), ''), p.line_uid) AS record_uid,
                'sled_bid_pricing_lines' AS source_dataset,
                'sled_bid_pricing_schedule' AS record_kind,
                'sled' AS government_tier,
                NULLIF(TRIM(p.item_or_clin_code), '') AS contract_or_solicitation_number,
                COALESCE(NULLIF(TRIM(p.solicitation_uid), ''), p.line_uid) AS native_record_id,
                SUBSTR(STRING_AGG(DISTINCT COALESCE(p.line_description, p.sheet_or_section_name), ' | '), 1, 500) AS title_or_description,
                CAST(NULL AS VARCHAR) AS agency_or_buyer_name,
                CAST(NULL AS VARCHAR) AS normalized_buyer_name,
                CAST(NULL AS VARCHAR) AS sub_agency_or_department,
                'sled' AS jurisdiction_level,
                MAX(UPPER(NULLIF(TRIM(p.state), ''))) AS state,
                CAST(NULL AS VARCHAR) AS vendor_or_incumbent_name,
                CAST(NULL AS VARCHAR) AS normalized_vendor_name,
                CAST(NULL AS VARCHAR) AS vendor_uei,
                '' AS naics_clean,
                '' AS psc_clean,
                '' AS nigp_clean,
                TRUE AS allow_only_text,
                LOWER(STRING_AGG(COALESCE(p.sheet_or_section_name, '') || ' ' || COALESCE(p.line_description, ''), ' ')) AS match_text,
                MAX(NULLIF(TRIM(p.item_or_clin_code), '')) AS psc_or_commodity_code,
                SUM(COALESCE(p.extended_or_budget_amount, p.quantity * p.benchmark_or_ceiling_unit_price)) AS award_or_value_amount_usd,
                CAST(NULL AS DOUBLE) AS obligated_or_spend_to_date_usd,
                CAST(COUNT(*) AS INTEGER) AS pricing_line_count,
                SUBSTR(STRING_AGG(DISTINCT COALESCE(p.line_description, ''), ' | '), 1, 1000) AS pricing_schedule_excerpt,
                CAST(NULL AS DATE) AS start_date,
                CAST(NULL AS DATE) AS expiration_or_due_date,
                'bid_pricing_schedule' AS extent_competed_or_status,
                CAST(NULL AS VARCHAR) AS set_aside_label,
                CAST(NULL AS INTEGER) AS number_of_offers_received,
                MAX(NULLIF(TRIM(p.source_file_name), '')) AS source_url
            FROM pl_materialized p
            LEFT JOIN sled_sol_mat s ON p.solicitation_uid = s.solicitation_uid
            WHERE s.solicitation_uid IS NULL
            GROUP BY 1, 5, 6
        ),
        fed_candidates AS (
            SELECT
                'fed_usa::' || COALESCE(NULLIF(TRIM(u.generated_unique_award_id), ''), TRIM(u.contract_award_unique_key)) AS record_uid,
                'usaspending_award_canonical' AS source_dataset,
                'federal_award' AS record_kind,
                'federal' AS government_tier,
                NULLIF(TRIM(u.award_id_piid), '') AS contract_or_solicitation_number,
                COALESCE(NULLIF(TRIM(u.generated_unique_award_id), ''), TRIM(u.contract_award_unique_key)) AS native_record_id,
                COALESCE(NULLIF(TRIM(u.description), ''), NULLIF(TRIM(u.product_or_service_description), ''), NULLIF(TRIM(u.naics_description), '')) AS title_or_description,
                NULLIF(TRIM(u.awarding_agency_name), '') AS agency_or_buyer_name,
                {fed_buyer_norm} AS normalized_buyer_name,
                NULLIF(TRIM(u.awarding_sub_agency_name), '') AS sub_agency_or_department,
                'federal' AS jurisdiction_level,
                UPPER(COALESCE(NULLIF(TRIM(u.primary_place_of_performance_state_code), ''), NULLIF(TRIM(u.recipient_state_code), ''))) AS state,
                NULLIF(TRIM(u.recipient_name), '') AS vendor_or_incumbent_name,
                {fed_vendor_norm} AS normalized_vendor_name,
                NULLIF(TRIM(u.recipient_uei), '') AS vendor_uei,
                COALESCE(NULLIF(TRIM(u.naics_code), ''), '') AS naics_clean,
                UPPER(COALESCE(NULLIF(TRIM(u.product_or_service_code), ''), '')) AS psc_clean,
                '' AS nigp_clean,
                FALSE AS allow_only_text,
                LOWER(
                    COALESCE(u.description, '') || ' '
                    || COALESCE(u.product_or_service_description, '') || ' '
                    || COALESCE(u.naics_description, '')
                ) AS match_text,
                NULLIF(TRIM(u.product_or_service_code), '') AS psc_or_commodity_code,
                COALESCE(
                    NULLIF(u.current_total_value_of_award, 0),
                    NULLIF(u.total_obligation, 0),
                    NULLIF(u.base_and_all_options_value, 0)
                ) AS award_or_value_amount_usd,
                u.total_obligation AS obligated_or_spend_to_date_usd,
                CAST(0 AS INTEGER) AS pricing_line_count,
                CAST(NULL AS VARCHAR) AS pricing_schedule_excerpt,
                COALESCE(u.period_of_performance_start_date, u.action_date) AS start_date,
                COALESCE(u.period_of_performance_current_end_date, u.ordering_period_end_date) AS expiration_or_due_date,
                NULLIF(TRIM(u.extent_competed), '') AS extent_competed_or_status,
                NULLIF(TRIM(u.type_of_set_aside), '') AS set_aside_label,
                CAST(u.number_of_offers_received AS INTEGER) AS number_of_offers_received,
                NULLIF(TRIM(u.usaspending_permalink), '') AS source_url
            FROM usa_fm_raw u
        ),
        classified AS (
            SELECT
                *,
                {sled_cls_expr} AS trade_subcategory
            FROM (
                SELECT * FROM sled_sol_candidates
                UNION ALL
                SELECT * FROM sled_con_candidates
                UNION ALL
                SELECT * FROM sled_orphan_pl_candidates
            )
            UNION ALL
            SELECT
                *,
                {fed_cls_expr} AS trade_subcategory
            FROM fed_candidates
        )
        SELECT
            record_uid,
            source_dataset,
            record_kind,
            government_tier,
            CASE
                WHEN trade_subcategory = 'multi_trade_ifm' THEN 'integrated_fm'
                WHEN trade_subcategory IN (
                    'hvac_mechanical',
                    'boiler_plumbing',
                    'elevator',
                    'electrical_generator',
                    'fire_life_safety',
                    'roofing_envelope'
                ) THEN 'hard_fm'
                ELSE 'soft_fm'
            END AS fm_segment,
            trade_subcategory,
            contract_or_solicitation_number,
            native_record_id,
            SUBSTR(title_or_description, 1, 2000) AS title_or_description,
            agency_or_buyer_name,
            normalized_buyer_name,
            sub_agency_or_department,
            jurisdiction_level,
            state,
            vendor_or_incumbent_name,
            normalized_vendor_name,
            vendor_uei,
            NULLIF(naics_clean, '') AS naics_code,
            psc_or_commodity_code,
            award_or_value_amount_usd,
            obligated_or_spend_to_date_usd,
            pricing_line_count,
            pricing_schedule_excerpt,
            start_date,
            expiration_or_due_date,
            CASE
                WHEN expiration_or_due_date IS NOT NULL
                    THEN CAST(expiration_or_due_date - CURRENT_DATE AS INTEGER)
                ELSE NULL
            END AS days_until_expiration_or_due,
            COALESCE(
                expiration_or_due_date BETWEEN CURRENT_DATE AND (CURRENT_DATE + INTERVAL '180 days'),
                FALSE
            ) AS expiring_within_180d,
            extent_competed_or_status,
            set_aside_label,
            number_of_offers_received,
            source_url,
            '{ingested_at_utc}' AS ingested_at_utc
        FROM classified
        WHERE trade_subcategory IS NOT NULL
        QUALIFY row_number() OVER (
            PARTITION BY record_uid
            ORDER BY award_or_value_amount_usd DESC NULLS LAST, expiration_or_due_date DESC NULLS LAST
        ) = 1
    """

    con.execute(f"CREATE OR REPLACE TEMP TABLE t_fm_mart AS {mart_sql}")

    seg_dist = dict(
        con.execute("SELECT fm_segment, count(*) FROM t_fm_mart GROUP BY 1 ORDER BY 2 DESC").fetchall()
    )
    tier_dist = dict(
        con.execute("SELECT government_tier, count(*) FROM t_fm_mart GROUP BY 1 ORDER BY 2 DESC").fetchall()
    )
    subcat_dist = dict(
        con.execute("SELECT trade_subcategory, count(*) FROM t_fm_mart GROUP BY 1 ORDER BY 2 DESC").fetchall()
    )
    exp_180 = int(
        con.execute("SELECT count(*) FROM t_fm_mart WHERE expiring_within_180d").fetchone()[0]
    )

    rows, idxs = publish_duckdb_query_to_lance(
        con,
        "SELECT * FROM t_fm_mart ORDER BY government_tier, fm_segment, trade_subcategory, expiration_or_due_date DESC NULLS LAST",
        FM_MART_URI,
        btree_cols=list(FM_MART_BTREE_COLS),
        bitmap_cols=list(FM_MART_BITMAP_COLS),
        stage_root=stage,
    )
    meta = {
        "government_tier_distribution": tier_dist,
        "fm_segment_distribution": seg_dist,
        "trade_subcategory_distribution": subcat_dist,
        "expiring_within_180d_count": exp_180,
    }
    return rows, idxs, meta


# ─────────────────────────────────────────────────────────────────────────────
# Orchestrator (`ingest_all`)
# ─────────────────────────────────────────────────────────────────────────────


def _run_all(trigger_callback_url: str | None = None, only: str = "") -> dict[str, Any]:
    wanted = {tok.strip() for tok in only.split(",") if tok.strip()}

    def _want(ds_name: str) -> bool:
        return not wanted or ds_name in wanted

    stage = tempfile.mkdtemp(prefix="soft_fac_ops_")
    wm = utc_watermark()
    ingested_at_utc = _utc_now_iso()
    con = _new_duckdb(stage)

    results: dict[str, int] = {}
    details: dict[str, Any] = {}
    errors: dict[str, str] = {}

    tasks = [
        (H2B_DATASET, H2B_URI, _ingest_dol_h2b),
        (METRO_DATASET, METRO_URI, _ingest_metro_sanitary_and_pest),
        (FM_MART_DATASET, FM_MART_URI, _build_public_facility_services_contracts_mart),
    ]

    try:
        for ds_name, ds_uri, fn in tasks:
            if not _want(ds_name):
                continue
            rid = ledger_start(LEDGER_TABLE, FEED, ds_name, ds_uri)
            try:
                print(f"\n========== [{FEED}] START {ds_name} -> {ds_uri} ==========", flush=True)
                rows, idxs, meta = fn(con, stage, ingested_at_utc)
                if rows <= 0:
                    raise RuntimeError(f"{ds_name} produced 0 rows")
                ledger_finish(
                    LEDGER_TABLE,
                    rid,
                    feed=FEED,
                    dataset=ds_name,
                    dataset_uri=ds_uri,
                    status="success",
                    rows_written=rows,
                    indices_built=idxs,
                    watermark=wm,
                )
                results[ds_name] = rows
                details[ds_name] = {"rows": rows, "indices": idxs, **meta}
            except Exception as exc:  # noqa: BLE001
                err = f"{type(exc).__name__}: {exc}"
                errors[ds_name] = err
                ledger_finish(
                    LEDGER_TABLE,
                    rid,
                    feed=FEED,
                    dataset=ds_name,
                    dataset_uri=ds_uri,
                    status="error",
                    rows_written=0,
                    indices_built=[],
                    watermark=wm,
                    error=err,
                )
                print(f"ERROR [{ds_name}]: {err}", flush=True)

        status = "error" if errors else "success"
        payload: dict[str, Any] = {
            "status": status,
            "feed": FEED,
            "watermark": wm,
            "rows": sum(results.values()),
            "datasets": results,
            "details": details,
            "errors": errors,
        }
        post_trigger_callback(trigger_callback_url, payload)
        if errors:
            raise RuntimeError(f"{FEED} failed datasets: {errors}")
        return payload
    finally:
        try:
            con.close()
        except Exception:  # noqa: BLE001
            pass
        shutil.rmtree(stage, ignore_errors=True)


@app.function(
    secrets=MODAL_SECRETS,
    cpu=8,
    memory=32768,
    ephemeral_disk=524288,
    timeout=5400,
    retries=0,
)
def ingest_all(trigger_callback_url: str | None = None, only: str = "") -> dict[str, Any]:
    return _run_all(trigger_callback_url=trigger_callback_url, only=only)


if __name__ == "__main__":
    print(json.dumps(_run_all(), indent=2, default=str))
