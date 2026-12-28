"""Modal pipeline — Multi-state Hard & Soft Facility Trade Contractor, Insurance, and Surety Bonding Registries.

Materializes four Gen-3 R2 Lance v2.1 datasets under ``s3://data-sink/active/`` with BTREE + BITMAP scalar indices
and records execution state in ``ops.trade_contractor_registries_runs``:

  1. ``tx_tdlr_facility_trade_licenses``
     Texas Department of Licensing and Regulation (TDLR) facility-relevant Hard & Soft trade licenses
     combining ``data.texas.gov`` (``7358-krk7``) with official TDLR Versa bulk CSV rosters (Mold Assessment &
     Remediation, Sanitarians, Code Enforcement, Solar Retailers, EV Supply Providers).

  2. ``wa_lni_contractors_and_bonding``
     Washington State Department of Labor & Industries (L&I) unified contractor license, surety bond,
     general liability insurance, and principal roster (``data.wa.gov`` ``m8qx-ubtq``, ``bzff-4fmt``,
     ``ciwg-agsx``, ``4xk5-x9j6``).

  3. ``multi_state_hard_trade_contractors``
     Unified multi-state Hard FM specialty trade contractor & insurance/bonding roster combining CA CSLB
     (``cslb_licenses`` + ``cslb_workers_comp`` + ``cslb_personnel``) with TX TDLR, WA L&I, OR CCB & BCD,
     CO DORA, CT DCP, NY DOL & NYC DOB, IL IDFPR & IDPH, FL DBPR, MD County Boards, and DE DNREC across
     HVAC/refrigeration, electrical, plumbing, boiler, elevator, fire protection, roofing, environmental
     remediation, and commercial building trades.

  4. ``multi_state_soft_service_contractors``
     Unified multi-state Soft FM trade & operator roster across commercial pesticide / structural pest
     control businesses & applicators, licensed private security guard & access/locksmith agencies,
     janitorial / building-maintenance / workforce-labor service registrations, and landscaping / tree /
     exterior grounds contractors across NY, CT, IL, CA, WA, CO, FL, TX, and OR.
"""

from __future__ import annotations

import datetime as dt
import json
import os
import shutil
import tempfile
from typing import Any

import modal

from core.name_norm import name_norm
from pipelines._shared.public_ingest_common import (
    ACTIVE_BASE,
    MODAL_SECRETS,
    build_ingest_image,
    download_socrata_soda_csv,
    download_socrata_soda_parallel_csv,
    download_to_file,
    ledger_finish,
    ledger_start,
    post_trigger_callback,
    publish_duckdb_query_to_lance,
    r2_storage_options,
    sql_ident,
    utc_watermark,
)

APP_NAME = "trade-contractor-registries-pipelines"
FEED = "trade_contractor_registries"
LEDGER_TABLE = "trade_contractor_registries_runs"

DS_TX_TDLR = "tx_tdlr_facility_trade_licenses"
DS_WA_LNI = "wa_lni_contractors_and_bonding"
DS_HARD_FM = "multi_state_hard_trade_contractors"
DS_SOFT_FM = "multi_state_soft_service_contractors"

ALL_DATASETS = (DS_TX_TDLR, DS_WA_LNI, DS_HARD_FM, DS_SOFT_FM)

app = modal.App(
    APP_NAME,
    image=build_ingest_image(local_packages=("pipelines.trade_contractor_registries",)),
)

# ---------------------------------------------------------------------------
# Upstream SoQL filters & static registries
# ---------------------------------------------------------------------------

TX_TDLR_SOCRATA_TYPES = (
    # HVAC / Refrigeration
    "A/C Contractor",
    "A/C Technician",
    # Electrical & Appliance
    "Electrical Contractor",
    "Electrical Sign Contractor",
    "Master Electrician",
    "Master Sign Electrician",
    "Journeyman Electrician",
    "Journeyman Industrial Electrician",
    "Journeyman Lineman Electrician",
    "Journeyman Sign Electrician",
    "Maintenance Electrician",
    "Residential Wireman",
    "Apprentice Electrician",
    "Apprentice Sign Electrician",
    "Appliance Installation Contractor",
    "Appliance Installer",
    # Elevator
    "Elevator Contractor",
    "Elevator Responsible Party",
    "Qualified Elevator Inspector",
    # Boiler
    "Boiler Inspectors",
    "Boiler Authorized Inspection Agency",
    # Water Well & Pump
    "Water Well Driller",
    "Water Well Driller & Pump Installer",
    "Pump Installer",
    "Apprentice Water Well Driller",
    "Apprentice Water Well Driller & Pump Installer",
    "Apprentice Pump Installer",
    # Accessibility & Commercial Metering / Service Equipment
    "Registered Accessibility Specialist",
    "Service Company",
    "Service Technician",
    "Service Contract Provider",
    # Contracted Workforce / Labor Services
    "Professional Employer Organization",
    "Professional Employer Organization (Limited license)",
)

TX_TDLR_VERSA_FILES: tuple[tuple[str, str, str, bool], ...] = (
    # (filename, segment, trade_vertical, is_contractor_or_company)
    ("vsMoldRemediationCompany.csv", "soft_fm", "environmental_remediation", True),
    ("vsMoldRemediationContractor.csv", "soft_fm", "environmental_remediation", True),
    ("vsMoldRemediationWorker.csv", "soft_fm", "environmental_remediation", False),
    ("vsMoldAssessmentCompany.csv", "soft_fm", "environmental_remediation", True),
    ("vsMoldAssessmentConsultant.csv", "soft_fm", "environmental_remediation", False),
    ("vsMoldAssessmentTechnician.csv", "soft_fm", "environmental_remediation", False),
    ("vsMoldAnalysisLaboratory.csv", "soft_fm", "environmental_remediation", True),
    ("vsSanitarian.csv", "soft_fm", "environmental_health_sanitation", False),
    ("vsCodingEnforcementOfficer.csv", "hard_fm", "building_inspection_equipment", False),
    ("vsEVSupplyProvider.csv", "hard_fm", "electrical", True),
    ("vsResidentialSolarRetailers.csv", "hard_fm", "electrical", True),
)

CO_DORA_TYPES = ("EC", "ME", "PC", "MP", "WC", "WP", "LA")

CT_DCP_CREDENTIALS = (
    # Hard FM Contractors
    "ELECTRICAL UNLIMITED CONTRACTOR",
    "ELECTRICAL LIMITED CONTRACTOR",
    "ELECTRICAL LIMITED SOLAR CONTRACTOR",
    "HEATING, PIPING & COOLING UNLIMITED CONTRACTOR",
    "HEATING, PIPING & COOLING LIMITED CONTRACTOR",
    "SHEET METAL LIMITED CONTRACTOR",
    "SOLAR THERMAL CONTRACTOR",
    "PLUMBING & PIPING UNLIMITED CONTRACTOR",
    "PLUMBING & PIPING LIMITED CONTRACTOR",
    "WELL CASING EXTENSION CONTRACTOR",
    "ELEVATOR UNLIMITED CONTRACTOR",
    "ELEVATOR LIMITED CONTRACTOR",
    "ELEVATOR LIMITED CONVEYOR CONTRACTOR",
    "ELEVATOR LIMITED HOISTS CRANES & LIFTS CONTRACTOR",
    "FIRE PROTECTION UNLIMITED CONTRACTOR",
    "FIRE PROTECTION LIMITED CONTRACTOR",
    "AUTOMATIC FIRE SPRINKLER SYSTEM LAYOUT TECHNICIAN",
    "Asbestos Contractor",
    "Lead Abatement Contractor",
    "Lead Consultant Contractor",
    "DEMOLITION CONTRACTOR",
    "MAJOR CONTRACTOR",
    # Soft FM Operators & Agencies
    "Pesticide Application Business Registration",
    "Pesticide Commercial Supervisor Certification",
    "Pesticide Commercial Supervisor Aerial Certification",
    "Pesticide Commercial Operator Certification",
    "LOCKSMITH",
    "LANDSCAPE ARCHITECT",
    "LANDSCAPE ARCHITECTURE FIRM",
)

IL_IDFPR_DESCRIPTIONS = (
    # Hard FM
    "LICENSED ROOFING CONTRACTOR",
    "QUALIFYING PARTY ROOFING CONTRACTOR",
    "LICENSED PRIVATE ALARM CONTRACTOR AGENCY",
    "LICENSED ALARM CONTRACTOR AGENCY BRANCH OFFICE",
    "LICENSED PRIVATE ALARM CONTRACTOR",
    # Soft FM
    "LICENSED PRIVATE SECURITY CONTRACTOR AGENCY",
    "LICENSED PRIVATE SECURITY CONTRACTOR AGENCY BRANCH OFFICE",
    "LICENSED PRIVATE SECURITY CONTRACTOR",
    "ARMED PROPRIETARY SECURITY FORCE",
    "LICENSED LOCKSMITH AGENCY",
    "LICENSED LOCKSMITH AGENCY BRANCH OFFICE",
    "LICENSED LOCKSMITH",
    "REGISTERED LANDSCAPE ARCHITECT",
    "LICENSED ENVIRONMENTAL HEALTH PRACTITIONER",
)

FL_DBPR_EXTRACTS = {
    "fl_cilb": "https://www2.myfloridalicense.com/sto/file_download/extracts/CONSTRUCTIONLICENSE_1.csv",
    "fl_eclb": "https://www2.myfloridalicense.com/sto/file_download/extracts/lic08el.csv",
    "fl_mold": "https://www2.myfloridalicense.com/sto/file_download/extracts/lic07mold.csv",
    "fl_asb": "https://www2.myfloridalicense.com/sto/file_download/extracts/lic59asb.csv",
    "fl_la": "https://www2.myfloridalicense.com/sto/file_download/extracts/lic13la.csv",
}


# ---------------------------------------------------------------------------
# DuckDB & I/O Helper Functions
# ---------------------------------------------------------------------------


def _soql_in_list(values: tuple[str, ...] | list[str]) -> str:
    escaped = ["'" + v.replace("'", "''") + "'" for v in values]
    return "(" + ",".join(escaped) + ")"


def _iso_date_sql(expr: str) -> str:
    """Normalize ISO timestamps, MM/DD/YYYY, M/D/YYYY, or DATE strings to YYYY-MM-DD VARCHAR."""
    return (
        f"COALESCE("
        f"strftime(try_strptime(substr(trim(CAST({expr} AS VARCHAR)), 1, 10), '%Y-%m-%d'), '%Y-%m-%d'), "
        f"strftime(try_strptime(split_part(trim(CAST({expr} AS VARCHAR)), ' ', 1), '%m/%d/%Y'), '%Y-%m-%d'), "
        f"NULLIF(trim(CAST({expr} AS VARCHAR)), '')"
        f")"
    )


def _clean_str_sql(expr: str) -> str:
    return f"NULLIF(regexp_replace(trim(CAST({expr} AS VARCHAR)), '\\s+', ' ', 'g'), '')"


def _pick_expr(cols: list[str], *candidates: str) -> str:
    lower_map = {c.lower(): c for c in cols}
    for cand in candidates:
        actual = lower_map.get(cand.lower())
        if actual:
            return _clean_str_sql(sql_ident(actual))
    for cand in candidates:
        cl = cand.lower()
        for c in cols:
            if cl in c.lower():
                return _clean_str_sql(sql_ident(c))
    return "NULL::VARCHAR"


def _smart_socrata_csv(
    domain: str,
    view_id: str,
    dest: str,
    *,
    where: str | None = None,
    page_size: int = 50_000,
    workers: int = 6,
) -> int:
    """Download Socrata dataset via parallel SODA CSV pages, with sequential fallback."""
    try:
        nrows, _nbytes = download_socrata_soda_parallel_csv(
            domain,
            view_id,
            dest,
            page_size=page_size,
            workers=workers,
            where=where,
        )
        return nrows
    except Exception as exc:  # noqa: BLE001
        print(
            f"WARN [soda-parallel] {domain}/{view_id} fallback to sequential SODA CSV: {exc}",
            flush=True,
        )
        return download_socrata_soda_csv(
            domain,
            view_id,
            dest,
            where=where,
            page_size=page_size,
            max_rows=2_500_000,
        )


def _load_csv_temp(con, path: str, tbl: str) -> list[str]:
    safe_path = path.replace("'", "''")
    con.execute(
        f"CREATE OR REPLACE TEMP TABLE {tbl} AS "
        f"SELECT * FROM read_csv('{safe_path}', all_varchar=true, header=true, "
        f"quote='\"', escape='\"', strict_mode=false, null_padding=true, ignore_errors=true)"
    )
    return [r[0] for r in con.execute(f"DESCRIBE {tbl}").fetchall()]


def _download_and_load_fl_dbpr(con, tag: str, url: str, stage: str) -> int:
    """Download headerless 22-column Florida DBPR extract, transcode Latin-1 -> UTF-8, and load into DuckDB."""
    raw_path = os.path.join(stage, f"{tag}_raw.csv")
    utf8_path = os.path.join(stage, f"{tag}_utf8.csv")
    nbytes = download_to_file(url, raw_path, timeout=(20, 360), retries=3)
    print(f"[fl_dbpr] {tag}: downloaded {(nbytes or 0) / 1e6:.2f} MB from {url}", flush=True)
    with (
        open(raw_path, "r", encoding="latin-1", errors="replace") as src_fh,
        open(utf8_path, "w", encoding="utf-8") as dst_fh,
    ):
        shutil.copyfileobj(src_fh, dst_fh, length=4 * 1024 * 1024)
    os.unlink(raw_path)

    col_spec = ", ".join(f"'c{i}': 'VARCHAR'" for i in range(22))
    safe_utf8 = utf8_path.replace("'", "''")
    con.execute(
        f"CREATE OR REPLACE TEMP TABLE t_{tag} AS "
        f"SELECT * FROM read_csv('{safe_utf8}', header=false, all_varchar=true, auto_detect=false, "
        f"sep=',', quote='\"', escape='\"', null_padding=true, strict_mode=false, ignore_errors=true, "
        f"columns={{{col_spec}}})"
    )
    os.unlink(utf8_path)
    nrows = con.execute(f"SELECT count(*) FROM t_{tag}").fetchone()[0]
    print(f"[fl_dbpr] {tag}: loaded {nrows:,} rows into DuckDB", flush=True)
    return nrows


# ---------------------------------------------------------------------------
# Stage 1: Texas TDLR Facility Trade Licenses
# ---------------------------------------------------------------------------


def _build_tx_tdlr_temp_table(con, stage: str, ingested_at_utc: str) -> dict[str, int]:
    """Download TX TDLR Socrata + Versa CSVs and build ``tmp_tx_tdlr_facility`` in DuckDB."""
    counts: dict[str, int] = {}
    tx_soda_csv = os.path.join(stage, "tx_tdlr_socrata.csv")
    tx_where = f"license_type in {_soql_in_list(TX_TDLR_SOCRATA_TYPES)}"
    nrows_soda = _smart_socrata_csv("data.texas.gov", "7358-krk7", tx_soda_csv, where=tx_where, page_size=50_000, workers=6)
    print(f"[tx_tdlr] Socrata 7358-krk7 reported {nrows_soda:,} rows", flush=True)
    cols = _load_csv_temp(con, tx_soda_csv, "t_tx_soda")
    os.unlink(tx_soda_csv)

    lic_no = _pick_expr(cols, "license_number")
    lic_type = _pick_expr(cols, "license_type")
    lic_sub = _pick_expr(cols, "license_subtype")
    biz_name = _pick_expr(cols, "business_name")
    own_name = _pick_expr(cols, "owner_name")
    biz_addr1 = _pick_expr(cols, "business_address_line1")
    biz_addr2 = _pick_expr(cols, "business_address_line2")
    mail_addr1 = _pick_expr(cols, "mailing_address_line1")
    mail_addr2 = _pick_expr(cols, "mailing_address_line2")
    biz_csz = _pick_expr(cols, "business_city_state_zip")
    mail_csz = _pick_expr(cols, "mailing_address_city_state_zip")
    biz_county = _pick_expr(cols, "business_county")
    mail_county = _pick_expr(cols, "mailing_address_county")
    biz_phone = _pick_expr(cols, "business_telephone")
    own_phone = _pick_expr(cols, "owner_telephone")
    exp_raw = _pick_expr(cols, "license_expiration_date_mmddccyy", "expiration_date")
    ce_flag = _pick_expr(cols, "continuing_education_flag")

    con.execute(
        f"""
        CREATE OR REPLACE TEMP TABLE _tx_soda_norm AS
        WITH base AS (
            SELECT
                {lic_no} AS license_number,
                {lic_type} AS license_type,
                {lic_sub} AS license_subtype,
                COALESCE({biz_name}, {own_name}) AS business_name,
                {own_name} AS licensee_or_qualifier_name,
                COALESCE(
                    NULLIF(trim(concat_ws(' ', {biz_addr1}, {biz_addr2})), ''),
                    NULLIF(trim(concat_ws(' ', {mail_addr1}, {mail_addr2})), '')
                ) AS address,
                COALESCE({biz_county}, {mail_county}) AS county,
                COALESCE({biz_csz}, {mail_csz}) AS csz_raw,
                COALESCE({biz_phone}, {own_phone}) AS phone,
                {_iso_date_sql(exp_raw)} AS expiration_date,
                {ce_flag} AS continuing_education_flag
            FROM t_tx_soda
            WHERE {lic_no} IS NOT NULL AND {lic_type} IS NOT NULL
        )
        SELECT
            'tx_tdlr:' || lower(regexp_replace(license_type, '[^A-Za-z0-9]+', '_', 'g')) || ':' || license_number AS license_uid,
            license_number,
            license_type,
            license_subtype,
            CASE
                WHEN license_type IN ('Professional Employer Organization', 'Professional Employer Organization (Limited license)')
                    THEN 'soft_fm'
                ELSE 'hard_fm'
            END AS facility_service_segment,
            CASE
                WHEN license_type IN ('A/C Contractor', 'A/C Technician') THEN 'hvac_refrigeration'
                WHEN license_type IN (
                    'Electrical Contractor', 'Electrical Sign Contractor',
                    'Master Electrician', 'Master Sign Electrician',
                    'Journeyman Electrician', 'Journeyman Industrial Electrician',
                    'Journeyman Lineman Electrician', 'Journeyman Sign Electrician',
                    'Maintenance Electrician', 'Residential Wireman',
                    'Apprentice Electrician', 'Apprentice Sign Electrician',
                    'Appliance Installation Contractor', 'Appliance Installer'
                ) THEN 'electrical'
                WHEN license_type IN ('Elevator Contractor', 'Elevator Responsible Party', 'Qualified Elevator Inspector')
                    THEN 'elevator'
                WHEN license_type IN ('Boiler Inspectors', 'Boiler Authorized Inspection Agency')
                    THEN 'boiler'
                WHEN license_type IN (
                    'Water Well Driller', 'Water Well Driller & Pump Installer', 'Pump Installer',
                    'Apprentice Water Well Driller', 'Apprentice Water Well Driller & Pump Installer',
                    'Apprentice Pump Installer'
                ) THEN 'water_plumbing'
                WHEN license_type IN ('Professional Employer Organization', 'Professional Employer Organization (Limited license)')
                    THEN 'workforce_labor_services'
                ELSE 'building_inspection_equipment'
            END AS trade_vertical,
            CASE
                WHEN regexp_matches(upper(license_type), '(CONTRACTOR|AGENCY|COMPANY|ORGANIZATION|PROVIDER|RESPONSIBLE PARTY)')
                    THEN true
                ELSE false
            END AS is_contractor_or_company,
            business_name,
            {name_norm('business_name')} AS normalized_business_name,
            licensee_or_qualifier_name,
            address,
            county,
            NULLIF(trim(regexp_extract(COALESCE(csz_raw, ''), '^(.*)\\s+([A-Z]{{2}})\\s+([0-9]{{5}}(?:-[0-9]{{4}})?)$', 1)), '') AS city,
            COALESCE(
                NULLIF(trim(regexp_extract(COALESCE(csz_raw, ''), '^(.*)\\s+([A-Z]{{2}})\\s+([0-9]{{5}}(?:-[0-9]{{4}})?)$', 2)), ''),
                'TX'
            ) AS state,
            NULLIF(trim(regexp_extract(COALESCE(csz_raw, ''), '^(.*)\\s+([A-Z]{{2}})\\s+([0-9]{{5}}(?:-[0-9]{{4}})?)$', 3)), '') AS zip,
            phone,
            expiration_date,
            CASE
                WHEN try_cast(expiration_date AS DATE) IS NOT NULL AND try_cast(expiration_date AS DATE) < CURRENT_DATE
                    THEN 'EXPIRED'
                ELSE 'ACTIVE'
            END AS license_status,
            continuing_education_flag,
            'data.texas.gov:7358-krk7' AS source_feed,
            '{ingested_at_utc}' AS ingested_at_utc
        FROM base
        """
    )
    counts["socrata_7358_krk7"] = con.execute("SELECT count(*) FROM _tx_soda_norm").fetchone()[0]
    con.execute("DROP TABLE IF EXISTS t_tx_soda")

    union_parts = ["SELECT * FROM _tx_soda_norm"]

    # Official TDLR Versa public CSVs (Mold Assessment/Remediation, Sanitarians, Code Enforcement, Solar, EV)
    for idx, (fname, seg, vert, is_co) in enumerate(TX_TDLR_VERSA_FILES):
        url = f"https://www.tdlr.texas.gov/dbproduction2/{fname}"
        dest = os.path.join(stage, f"tx_versa_{idx}.csv")
        vtbl = f"_tx_vraw_{idx}"
        ptbl = f"_tx_vnorm_{idx}"
        try:
            download_to_file(url, dest, timeout=(15, 120), retries=3)
            vcols = _load_csv_temp(con, dest, vtbl)
            os.unlink(dest)
            v_lic = _pick_expr(vcols, "License Number", "License #", "Certificate Number")
            v_prof = _pick_expr(vcols, "Profession", "License Type")
            v_stat = _pick_expr(vcols, "License Status", "Status")
            v_name = _pick_expr(vcols, "Licensee", "Business Name", "Name")
            v_exp = _pick_expr(vcols, "License Expiration Date", "Expiration Date")
            v_a1 = _pick_expr(vcols, "Address 1", "Address")
            v_a2 = _pick_expr(vcols, "Address 2")
            v_city = _pick_expr(vcols, "City")
            v_state = _pick_expr(vcols, "State")
            v_county = _pick_expr(vcols, "County")
            v_zip = _pick_expr(vcols, "Zip", "Zip Code")
            v_phone = _pick_expr(vcols, "Phone", "Telephone")
            is_co_sql = "true" if is_co else "false"
            con.execute(
                f"""
                CREATE OR REPLACE TEMP TABLE {ptbl} AS
                SELECT
                    'tx_tdlr:' || lower(regexp_replace(COALESCE({v_prof}, '{fname}'), '[^A-Za-z0-9]+', '_', 'g')) || ':' || {v_lic} AS license_uid,
                    {v_lic} AS license_number,
                    COALESCE({v_prof}, '{fname.replace(".csv", "")}') AS license_type,
                    NULL::VARCHAR AS license_subtype,
                    '{seg}' AS facility_service_segment,
                    '{vert}' AS trade_vertical,
                    {is_co_sql} AS is_contractor_or_company,
                    {v_name} AS business_name,
                    {name_norm(v_name)} AS normalized_business_name,
                    {v_name} AS licensee_or_qualifier_name,
                    NULLIF(trim(concat_ws(' ', {v_a1}, {v_a2})), '') AS address,
                    {v_county} AS county,
                    {v_city} AS city,
                    COALESCE({v_state}, 'TX') AS state,
                    {v_zip} AS zip,
                    {v_phone} AS phone,
                    {_iso_date_sql(v_exp)} AS expiration_date,
                    COALESCE(upper({v_stat}), 'ACTIVE') AS license_status,
                    NULL::VARCHAR AS continuing_education_flag,
                    'tdlr.texas.gov:{fname}' AS source_feed,
                    '{ingested_at_utc}' AS ingested_at_utc
                FROM {vtbl}
                WHERE {v_lic} IS NOT NULL
                """
            )
            n_v = con.execute(f"SELECT count(*) FROM {ptbl}").fetchone()[0]
            counts[fname] = n_v
            con.execute(f"DROP TABLE IF EXISTS {vtbl}")
            if n_v > 0:
                union_parts.append(f"SELECT * FROM {ptbl}")
        except Exception as exc:  # noqa: BLE001
            print(f"WARN [tx_tdlr] Versa file {fname} skipped: {exc}", flush=True)
            if os.path.exists(dest):
                os.unlink(dest)

    con.execute(
        f"""
        CREATE OR REPLACE TEMP TABLE tmp_tx_tdlr_facility AS
        SELECT *
        FROM ({" UNION ALL ".join(union_parts)})
        QUALIFY row_number() OVER (
            PARTITION BY license_uid
            ORDER BY expiration_date DESC NULLS LAST, business_name ASC NULLS LAST
        ) = 1
        """
    )
    return counts


# ---------------------------------------------------------------------------
# Stage 2: Washington L&I Contractors, Bonding, Liability Insurance & Principals
# ---------------------------------------------------------------------------


def _build_wa_lni_temp_table(con, stage: str, ingested_at_utc: str) -> dict[str, int]:
    """Download WA L&I General + Bond + Insurance + Principal feeds and build ``tmp_wa_lni_contractors``."""
    feeds = {
        "wa_gen": ("m8qx-ubtq", 50_000),
        "wa_bnd": ("bzff-4fmt", 50_000),
        "wa_ins": ("ciwg-agsx", 50_000),
        "wa_prn": ("4xk5-x9j6", 50_000),
    }
    counts: dict[str, int] = {}
    for tag, (vid, psize) in feeds.items():
        cp = os.path.join(stage, f"{tag}.csv")
        nr = _smart_socrata_csv("data.wa.gov", vid, cp, page_size=psize, workers=6)
        print(f"[wa_lni] {tag} ({vid}): {nr:,} rows downloaded", flush=True)
        _load_csv_temp(con, cp, f"t_{tag}")
        os.unlink(cp)
        counts[tag] = con.execute(f"SELECT count(*) FROM t_{tag}").fetchone()[0]

    spec_combined = "upper(concat_ws(' ', COALESCE(g.specialtycode1desc, ''), COALESCE(g.specialtycode2desc, '')))"

    con.execute(
        f"""
        CREATE OR REPLACE TEMP TABLE tmp_wa_lni_contractors AS
        WITH latest_bond AS (
            SELECT
                trim(contractorlicensenumber) AS lic_no,
                {_clean_str_sql('bondfirmname')} AS bond_firm_name,
                {_clean_str_sql('bondaccountid')} AS bond_account_id,
                {_clean_str_sql('bondamt')} AS bond_amount,
                {_iso_date_sql('bondeffectivedate')} AS bond_effective_date,
                {_iso_date_sql('bondexpirationdate')} AS bond_expiration_date,
                COALESCE({_clean_str_sql('bondimpaired')}, 'N') AS bond_impaired
            FROM t_wa_bnd
            WHERE trim(COALESCE(contractorlicensenumber, '')) <> ''
            QUALIFY row_number() OVER (
                PARTITION BY trim(contractorlicensenumber)
                ORDER BY
                    (NULLIF(trim(COALESCE(bondcanceldate, '')), '') IS NULL) DESC,
                    (COALESCE(upper(trim(bondimpaired)), 'N') <> 'Y') DESC,
                    {_iso_date_sql('bondeffectivedate')} DESC NULLS LAST
            ) = 1
        ),
        latest_ins AS (
            SELECT
                trim(contractorlicensenumber) AS lic_no,
                {_clean_str_sql('insurancecompany')} AS insurance_company,
                {_clean_str_sql('insuranceagencyname')} AS insurance_agency_name,
                {_clean_str_sql('insurancepolicyno')} AS insurance_policy_number,
                {_clean_str_sql('insuranceamt')} AS insurance_amount,
                {_iso_date_sql('effectivedate')} AS insurance_effective_date,
                {_iso_date_sql('expirationdate')} AS insurance_expiration_date
            FROM t_wa_ins
            WHERE trim(COALESCE(contractorlicensenumber, '')) <> ''
            QUALIFY row_number() OVER (
                PARTITION BY trim(contractorlicensenumber)
                ORDER BY
                    (NULLIF(trim(COALESCE(canceldate, '')), '') IS NULL) DESC,
                    {_iso_date_sql('expirationdate')} DESC NULLS LAST,
                    {_iso_date_sql('effectivedate')} DESC NULLS LAST
            ) = 1
        ),
        agg_principals AS (
            SELECT
                trim(contractorlicensenumber) AS lic_no,
                string_agg(DISTINCT {_clean_str_sql('principalname')}, '; ' ORDER BY {_clean_str_sql('principalname')}) AS all_principals
            FROM t_wa_prn
            WHERE trim(COALESCE(contractorlicensenumber, '')) <> ''
              AND NULLIF(trim(COALESCE(enddate, '')), '') IS NULL
              AND NULLIF(trim(COALESCE(principalname, '')), '') IS NOT NULL
            GROUP BY 1
        ),
        joined AS (
            SELECT
                'wa_lni:' || trim(g.contractorlicensenumber) AS contractor_uid,
                trim(g.contractorlicensenumber) AS contractor_license_number,
                {_clean_str_sql('g.ubi')} AS ubi,
                {_clean_str_sql('g.businessname')} AS business_name,
                {_clean_str_sql('g.businesstypecodedesc')} AS business_type,
                {_clean_str_sql('g.contractorlicensetypecode')} AS license_type_code,
                {_clean_str_sql('g.contractorlicensetypecodedesc')} AS license_type_desc,
                {_clean_str_sql('g.specialtycode1')} AS specialty_code_1,
                {_clean_str_sql('g.specialtycode1desc')} AS specialty_desc_1,
                {_clean_str_sql('g.specialtycode2')} AS specialty_code_2,
                {_clean_str_sql('g.specialtycode2desc')} AS specialty_desc_2,
                CASE
                    WHEN regexp_matches({spec_combined}, '(PEST CONTROL)') THEN 'soft_fm'
                    WHEN regexp_matches({spec_combined}, '(LOCKS, SECURITY AND ALARM)') THEN 'soft_fm'
                    WHEN regexp_matches({spec_combined}, '(PRESSURE WASHING|CONSTRUCTION CLEAN-UP|SANDBLASTING|^MAINTENANCE$|RESIDENTIAL MAINTENANCE)') THEN 'soft_fm'
                    WHEN regexp_matches({spec_combined}, '(LANDSCAPING|TREE REMOVAL|FENCING|PAVING/ STRIPING|IRRIGATION/SPRINKLING)') THEN 'soft_fm'
                    WHEN regexp_matches({spec_combined}, '(HVAC|REFRIG|STOVES)') THEN 'hard_fm'
                    WHEN regexp_matches({spec_combined}, '(LIMITED ENERGY|LIGHTING MAINTENANCE|UTILITIES AND TELECOMMUNICATIONS|ELECTRICAL)') THEN 'hard_fm'
                    WHEN regexp_matches({spec_combined}, '(PLUMBING|PUMP|BACKFLOW|WELL DRILLING|WATER CONDITIONING|DRAIN CLEANING|SANITATION SYSTEM)') THEN 'hard_fm'
                    WHEN regexp_matches({spec_combined}, '(BOILER|STEAM FIT|PROC PIPING)') THEN 'hard_fm'
                    WHEN regexp_matches({spec_combined}, '(ELEVATOR)') THEN 'hard_fm'
                    WHEN regexp_matches({spec_combined}, '(FIRE PROTECT|FIREPROOFING)') THEN 'hard_fm'
                    WHEN regexp_matches({spec_combined}, '(ROOFING)') THEN 'hard_fm'
                    WHEN regexp_matches({spec_combined}, '(ASBESTOS|LEAD|TANKS AND TANK REMOVAL|DEMOLITION)') THEN 'hard_fm'
                    ELSE 'general_construction'
                END AS facility_service_segment,
                CASE
                    WHEN regexp_matches({spec_combined}, '(PEST CONTROL)') THEN 'pest_control'
                    WHEN regexp_matches({spec_combined}, '(LOCKS, SECURITY AND ALARM)') THEN 'security_guard_access'
                    WHEN regexp_matches({spec_combined}, '(PRESSURE WASHING|CONSTRUCTION CLEAN-UP|SANDBLASTING|^MAINTENANCE$|RESIDENTIAL MAINTENANCE)') THEN 'janitorial_property_services'
                    WHEN regexp_matches({spec_combined}, '(LANDSCAPING|TREE REMOVAL|FENCING|PAVING/ STRIPING|IRRIGATION/SPRINKLING)') THEN 'landscaping_exterior'
                    WHEN regexp_matches({spec_combined}, '(HVAC|REFRIG|STOVES)') THEN 'hvac_refrigeration'
                    WHEN regexp_matches({spec_combined}, '(LIMITED ENERGY|LIGHTING MAINTENANCE|UTILITIES AND TELECOMMUNICATIONS|ELECTRICAL)') THEN 'electrical'
                    WHEN regexp_matches({spec_combined}, '(PLUMBING|PUMP|BACKFLOW|WELL DRILLING|WATER CONDITIONING|DRAIN CLEANING|SANITATION SYSTEM)') THEN 'plumbing'
                    WHEN regexp_matches({spec_combined}, '(BOILER|STEAM FIT|PROC PIPING)') THEN 'boiler'
                    WHEN regexp_matches({spec_combined}, '(ELEVATOR)') THEN 'elevator'
                    WHEN regexp_matches({spec_combined}, '(FIRE PROTECT|FIREPROOFING)') THEN 'fire_protection'
                    WHEN regexp_matches({spec_combined}, '(ROOFING)') THEN 'roofing'
                    WHEN regexp_matches({spec_combined}, '(ASBESTOS|LEAD|TANKS AND TANK REMOVAL|DEMOLITION)') THEN 'environmental_remediation'
                    ELSE 'general_contractor'
                END AS trade_vertical,
                COALESCE({_clean_str_sql('g.primaryprincipalname')}, p.all_principals) AS primary_principal_name,
                p.all_principals,
                {_clean_str_sql('g.statuscode')} AS license_status_code,
                {_clean_str_sql('g.contractorlicensestatus')} AS license_status,
                {_iso_date_sql('g.licenseeffectivedate')} AS license_effective_date,
                {_iso_date_sql('g.licenseexpirationdate')} AS license_expiration_date,
                {_iso_date_sql('g.contractorlicensesuspenddate')} AS license_suspend_date,
                b.bond_firm_name,
                b.bond_account_id,
                b.bond_amount,
                b.bond_effective_date,
                b.bond_expiration_date,
                COALESCE(b.bond_impaired, 'N') AS bond_impaired,
                i.insurance_company,
                i.insurance_agency_name,
                i.insurance_policy_number,
                i.insurance_amount,
                i.insurance_effective_date,
                i.insurance_expiration_date,
                NULLIF(trim(concat_ws(' ', {_clean_str_sql('g.address1')}, {_clean_str_sql('g.address2')})), '') AS address,
                {_clean_str_sql('g.city')} AS city,
                COALESCE({_clean_str_sql('g.state')}, 'WA') AS state,
                {_clean_str_sql('g.zip')} AS zip,
                {_clean_str_sql('g.phonenumber')} AS phone,
                '{ingested_at_utc}' AS ingested_at_utc
            FROM t_wa_gen g
            LEFT JOIN latest_bond b ON trim(g.contractorlicensenumber) = b.lic_no
            LEFT JOIN latest_ins i ON trim(g.contractorlicensenumber) = i.lic_no
            LEFT JOIN agg_principals p ON trim(g.contractorlicensenumber) = p.lic_no
            WHERE trim(COALESCE(g.contractorlicensenumber, '')) <> ''
        )
        SELECT
            contractor_uid,
            contractor_license_number,
            ubi,
            business_name,
            {name_norm('business_name')} AS normalized_business_name,
            business_type,
            license_type_code,
            license_type_desc,
            specialty_code_1,
            specialty_desc_1,
            specialty_code_2,
            specialty_desc_2,
            facility_service_segment,
            trade_vertical,
            primary_principal_name,
            all_principals,
            license_status_code,
            license_status,
            license_effective_date,
            license_expiration_date,
            license_suspend_date,
            bond_firm_name,
            bond_account_id,
            bond_amount,
            bond_effective_date,
            bond_expiration_date,
            bond_impaired,
            insurance_company,
            insurance_agency_name,
            insurance_policy_number,
            insurance_amount,
            insurance_effective_date,
            insurance_expiration_date,
            address,
            city,
            state,
            zip,
            phone,
            ingested_at_utc
        FROM joined
        QUALIFY row_number() OVER (
            PARTITION BY contractor_uid
            ORDER BY license_expiration_date DESC NULLS LAST
        ) = 1
        """
    )
    for tag in feeds:
        con.execute(f"DROP TABLE IF EXISTS t_{tag}")
    return counts


# ---------------------------------------------------------------------------
# Stage 3 & 4: Shared Multi-State SourceStaging (CA CSLB, OR, CO, CT, NY, IL, FL, MD, DE)
# ---------------------------------------------------------------------------


def _register_ca_cslb_spine(con) -> int:
    """Register CA CSLB licenses + latest workers' comp + qualifying personnel from R2 Lance."""
    import lance

    so = r2_storage_options()
    ds_lic = lance.dataset("s3://data-sink/active/cslb_licenses/", storage_options=so)
    t_lic = ds_lic.scanner(
        columns=[
            "license_number",
            "business_name",
            "full_business_name",
            "mailing_address",
            "city",
            "state",
            "zip_code",
            "business_phone",
            "issue_date",
            "expiration_date",
            "primary_status",
            "classifications_raw",
            "asbestos_registration",
            "wc_coverage_type",
            "wc_insurance_company",
            "contractor_bond_surety_company",
            "contractor_bond_amount",
        ]
    ).to_table()
    con.register("r_cslb_lic", t_lic)

    ds_wc = lance.dataset("s3://data-sink/active/cslb_workers_comp/", storage_options=so)
    t_wc = ds_wc.scanner(
        columns=[
            "license_number",
            "wc_coverage_type",
            "wc_insurance_company",
            "wc_expiration_date",
            "last_update_date",
        ]
    ).to_table()
    con.register("r_cslb_wc", t_wc)

    ds_per = lance.dataset("s3://data-sink/active/cslb_personnel/", storage_options=so)
    t_per = ds_per.scanner(
        columns=[
            "license_number",
            "personnel_name",
            "employee_title_codes_raw",
        ]
    ).to_table()
    con.register("r_cslb_per", t_per)

    con.execute(
        """
        CREATE OR REPLACE TEMP TABLE tmp_ca_cslb_joined AS
        WITH wc_latest AS (
            SELECT
                trim(CAST(license_number AS VARCHAR)) AS license_number,
                NULLIF(trim(CAST(wc_coverage_type AS VARCHAR)), '') AS wc_coverage_type,
                NULLIF(trim(CAST(wc_insurance_company AS VARCHAR)), '') AS wc_insurance_company
            FROM r_cslb_wc
            WHERE trim(COALESCE(CAST(license_number AS VARCHAR), '')) <> ''
            QUALIFY row_number() OVER (
                PARTITION BY trim(CAST(license_number AS VARCHAR))
                ORDER BY wc_expiration_date DESC NULLS LAST, last_update_date DESC NULLS LAST
            ) = 1
        ),
        qual_per AS (
            SELECT
                trim(CAST(license_number AS VARCHAR)) AS license_number,
                regexp_replace(trim(CAST(personnel_name AS VARCHAR)), '\\s+', ' ', 'g') AS qualifier_name
            FROM r_cslb_per
            WHERE trim(COALESCE(CAST(license_number AS VARCHAR), '')) <> ''
              AND trim(COALESCE(CAST(personnel_name AS VARCHAR), '')) <> ''
            QUALIFY row_number() OVER (
                PARTITION BY trim(CAST(license_number AS VARCHAR))
                ORDER BY
                    regexp_matches(upper(COALESCE(CAST(employee_title_codes_raw AS VARCHAR), '')), '(RESPONSIBLE MANAGING|QUALIFYING)') DESC,
                    personnel_name ASC
            ) = 1
        )
        SELECT
            trim(CAST(l.license_number AS VARCHAR)) AS license_number,
            COALESCE(NULLIF(trim(CAST(l.full_business_name AS VARCHAR)), ''), NULLIF(trim(CAST(l.business_name AS VARCHAR)), '')) AS business_name,
            q.qualifier_name,
            NULLIF(trim(CAST(l.primary_status AS VARCHAR)), '') AS license_status,
            CAST(l.issue_date AS VARCHAR) AS issue_date,
            CAST(l.expiration_date AS VARCHAR) AS expiration_date,
            NULLIF(trim(CAST(l.classifications_raw AS VARCHAR)), '') AS classifications_raw,
            NULLIF(trim(CAST(l.asbestos_registration AS VARCHAR)), '') AS asbestos_registration,
            COALESCE(w.wc_coverage_type, NULLIF(trim(CAST(l.wc_coverage_type AS VARCHAR)), '')) AS wc_status,
            COALESCE(
                w.wc_insurance_company,
                NULLIF(trim(CAST(l.wc_insurance_company AS VARCHAR)), ''),
                NULLIF(trim(CAST(l.contractor_bond_surety_company AS VARCHAR)), '')
            ) AS insurer_or_surety_name,
            NULLIF(trim(CAST(l.contractor_bond_surety_company AS VARCHAR)), '') AS bond_surety_name,
            NULLIF(trim(CAST(l.contractor_bond_amount AS VARCHAR)), '') AS bond_amount,
            NULLIF(trim(CAST(l.mailing_address AS VARCHAR)), '') AS address,
            NULLIF(trim(CAST(l.city AS VARCHAR)), '') AS city,
            COALESCE(NULLIF(trim(CAST(l.state AS VARCHAR)), ''), 'CA') AS state,
            NULLIF(trim(CAST(l.zip_code AS VARCHAR)), '') AS postal_code,
            NULLIF(trim(CAST(l.business_phone AS VARCHAR)), '') AS phone
        FROM r_cslb_lic l
        LEFT JOIN wc_latest w ON trim(CAST(l.license_number AS VARCHAR)) = w.license_number
        LEFT JOIN qual_per q ON trim(CAST(l.license_number AS VARCHAR)) = q.license_number
        WHERE trim(COALESCE(CAST(l.license_number AS VARCHAR), '')) <> ''
        """
    )
    nrows = con.execute("SELECT count(*) FROM tmp_ca_cslb_joined").fetchone()[0]
    print(f"[ca_cslb] joined {nrows:,} CA CSLB master licenses with workers' comp & qualifiers", flush=True)
    return nrows


def _stage_multi_state_sources(con, stage: str) -> dict[str, int]:
    """Download OR, CO, CT, NY, IL, MD, DE, and FL multi-state tables into temp tables for Hard + Soft projections."""
    staged: dict[str, int] = {}

    socrata_specs: list[tuple[str, str, str, str | None]] = [
        ("or_ccb", "data.oregon.gov", "g77e-6bhs", None),
        ("or_bcd", "data.oregon.gov", "vhbr-cuaq", None),
        ("co_dora", "data.colorado.gov", "7s5z-vewr", f"licensetype in {_soql_in_list(CO_DORA_TYPES)}"),
        ("co_denver_sec", "data.colorado.gov", "q7ri-3nsu", None),
        ("ct_dcp", "data.ct.gov", "ngch-56tr", f"credential in {_soql_in_list(CT_DCP_CREDENTIALS)}"),
        ("ny_elev", "data.ny.gov", "jrac-r9vc", None),
        ("ny_mold", "data.ny.gov", "ikqx-ispy", None),
        ("ny_dol_reg", "data.ny.gov", "i4jv-zkey", None),
        ("ny_pest_biz", "data.ny.gov", "h8u2-6ejg", None),
        ("ny_pest_app", "data.ny.gov", "c7db-kwpj", "upper(applicator_type) like '%COMMERCIAL%'"),
        ("ny_wildlife", "data.ny.gov", "868p-5nmh", None),
        ("ny_sec_schools", "data.ny.gov", "93qk-wjz6", None),
        ("ny_labor_biz", "data.ny.gov", "my2b-paf2", None),
        (
            "nyc_dob",
            "data.cityofnewyork.us",
            "t8hj-ruu2",
            "license_type in ('ELECTRICAL FIRM','ELECTRICAL CONTRACTOR','MASTER PLUMBER','OIL BURNER INSTALLER','STATIONARY / PORTABLE ENGINEER','ELEVATOR AGENCY / INSPECTOR','FIRE SUPPRESSION CONTRACTOR')",
        ),
        ("il_idfpr", "illinois-edp.data.socrata.com", "pzzh-kp68", f"description in {_soql_in_list(IL_IDFPR_DESCRIPTIONS)}"),
        ("il_asb", "illinois-edp.data.socrata.com", "kt5u-9dcu", None),
        ("md_moco_biz", "data.montgomerycountymd.gov", "rmjr-4zb9", None),
        ("md_moco_mst", "data.montgomerycountymd.gov", "v8mn-6i2r", None),
        ("de_asb", "data.delaware.gov", "f677-ahd9", None),
    ]

    for tag, dom, vid, wh in socrata_specs:
        cp = os.path.join(stage, f"{tag}.csv")
        try:
            _smart_socrata_csv(dom, vid, cp, where=wh, page_size=50_000, workers=6)
            _load_csv_temp(con, cp, f"t_{tag}")
            nrows = con.execute(f"SELECT count(*) FROM t_{tag}").fetchone()[0]
            staged[tag] = nrows
            print(f"[stage] {tag} ({dom}/{vid}): {nrows:,} rows", flush=True)
        except Exception as exc:  # noqa: BLE001
            print(f"WARN [stage] {tag} ({dom}/{vid}) failed: {exc}", flush=True)
            staged[tag] = 0
        finally:
            if os.path.exists(cp):
                os.unlink(cp)

    for fl_tag, fl_url in FL_DBPR_EXTRACTS.items():
        try:
            staged[fl_tag] = _download_and_load_fl_dbpr(con, fl_tag, fl_url, stage)
        except Exception as exc:  # noqa: BLE001
            print(f"WARN [stage] {fl_tag} failed: {exc}", flush=True)
            staged[fl_tag] = 0

    return staged


def _has_table(con, tbl: str) -> bool:
    row = con.execute(
        "SELECT count(*) FROM information_schema.tables WHERE lower(table_name) = lower(?)",
        [tbl],
    ).fetchone()
    return bool(row and row[0] > 0)


# ---------------------------------------------------------------------------
# Build Dataset 3: multi_state_hard_trade_contractors
# ---------------------------------------------------------------------------


def _build_hard_trade_union_sql(con, ingested_at_utc: str) -> tuple[str, dict[str, int]]:
    """Construct standardized SQL branches for ``multi_state_hard_trade_contractors``."""
    branches: list[str] = []
    branch_counts: dict[str, int] = {}

    def _add_branch(tag: str, sql_body: str) -> None:
        btbl = f"_hard_br_{tag}"
        con.execute(f"CREATE OR REPLACE TEMP TABLE {btbl} AS {sql_body}")
        cnt = con.execute(f"SELECT count(*) FROM {btbl}").fetchone()[0]
        branch_counts[tag] = cnt
        print(f"[hard_fm] branch {tag}: {cnt:,} rows", flush=True)
        if cnt > 0:
            branches.append(f"SELECT * FROM {btbl}")

    # 1. CA CSLB Hard FM Specialty Trade Contractors
    if _has_table(con, "tmp_ca_cslb_joined"):
        cls_u = "upper(COALESCE(classifications_raw, ''))"
        _add_branch(
            "ca_cslb",
            f"""
            SELECT
                'ca_cslb:' || license_number AS contractor_uid,
                'CA' AS source_state,
                license_number,
                classifications_raw AS license_category_raw,
                CASE
                    WHEN regexp_matches({cls_u}, '\\b(C-?20|C-?38|C-?43)\\b') THEN 'hvac_refrigeration'
                    WHEN regexp_matches({cls_u}, '\\b(C-?10|C-?7|C-?46)\\b') THEN 'electrical'
                    WHEN regexp_matches({cls_u}, '\\b(C-?4)\\b') THEN 'boiler'
                    WHEN regexp_matches({cls_u}, '\\b(C-?11)\\b') THEN 'elevator'
                    WHEN regexp_matches({cls_u}, '\\b(C-?16)\\b') THEN 'fire_protection'
                    WHEN regexp_matches({cls_u}, '\\b(C-?36|C-?57|C-?55|C-?34)\\b') THEN 'plumbing'
                    WHEN regexp_matches({cls_u}, '\\b(C-?39)\\b') THEN 'roofing'
                    ELSE 'environmental_remediation'
                END AS trade_vertical,
                business_name,
                qualifier_name AS qualifier_or_owner_name,
                license_status,
                {_iso_date_sql('issue_date')} AS issue_date,
                {_iso_date_sql('expiration_date')} AS expiration_date,
                CASE
                    WHEN wc_status IS NOT NULL AND bond_surety_name IS NOT NULL
                        THEN wc_status || ' | Bonded'
                    WHEN wc_status IS NOT NULL THEN wc_status
                    WHEN bond_surety_name IS NOT NULL THEN 'Bonded'
                    ELSE NULL
                END AS workers_comp_or_bond_status,
                insurer_or_surety_name,
                bond_amount AS bond_or_coverage_amount,
                address,
                city,
                state,
                postal_code,
                phone,
                '{ingested_at_utc}' AS ingested_at_utc,
                {name_norm('business_name')} AS normalized_business_name,
                'ca_cslb' AS source_dataset
            FROM tmp_ca_cslb_joined
            WHERE COALESCE(asbestos_registration, '') <> ''
               OR regexp_matches(
                    {cls_u},
                    '\\b(C-?20|C-?38|C-?43|C-?10|C-?7|C-?46|C-?4|C-?11|C-?16|C-?36|C-?57|C-?55|C-?34|C-?39|C-?22|ASB|HAZ|C-?21)\\b'
               )
            """,
        )

    # 2. TX TDLR Hard FM Contractors & Master/Inspector Credentials
    if _has_table(con, "tmp_tx_tdlr_facility"):
        _add_branch(
            "tx_tdlr",
            f"""
            SELECT
                'tx_tdlr:' || lower(regexp_replace(license_type, '[^A-Za-z0-9]+', '_', 'g')) || ':' || license_number AS contractor_uid,
                'TX' AS source_state,
                license_number,
                license_type AS license_category_raw,
                CASE
                    WHEN trade_vertical = 'water_plumbing' THEN 'plumbing'
                    ELSE trade_vertical
                END AS trade_vertical,
                business_name,
                licensee_or_qualifier_name AS qualifier_or_owner_name,
                license_status,
                NULL::VARCHAR AS issue_date,
                expiration_date,
                NULL::VARCHAR AS workers_comp_or_bond_status,
                NULL::VARCHAR AS insurer_or_surety_name,
                NULL::VARCHAR AS bond_or_coverage_amount,
                address,
                city,
                state,
                zip AS postal_code,
                phone,
                '{ingested_at_utc}' AS ingested_at_utc,
                normalized_business_name,
                'tx_tdlr' AS source_dataset
            FROM tmp_tx_tdlr_facility
            WHERE (
                facility_service_segment = 'hard_fm'
                AND (
                    is_contractor_or_company = true
                    OR license_type IN (
                        'Master Electrician', 'Master Sign Electrician',
                        'Qualified Elevator Inspector', 'Boiler Inspectors',
                        'Water Well Driller', 'Water Well Driller & Pump Installer', 'Pump Installer'
                    )
                )
            )
            OR (
                trade_vertical = 'environmental_remediation'
                AND is_contractor_or_company = true
            )
            """,
        )

    # 3. WA L&I Hard FM Trade Contractors (with Surety Bond & General Liability Insurance)
    if _has_table(con, "tmp_wa_lni_contractors"):
        _add_branch(
            "wa_lni",
            f"""
            SELECT
                contractor_uid,
                'WA' AS source_state,
                contractor_license_number AS license_number,
                COALESCE(specialty_desc_1, license_type_desc) AS license_category_raw,
                trade_vertical,
                business_name,
                primary_principal_name AS qualifier_or_owner_name,
                license_status,
                license_effective_date AS issue_date,
                license_expiration_date AS expiration_date,
                CASE
                    WHEN bond_firm_name IS NOT NULL AND insurance_company IS NOT NULL
                        THEN CASE WHEN bond_impaired = 'Y' THEN 'Bond Impaired | GL Insured' ELSE 'Bonded & GL Insured' END
                    WHEN bond_firm_name IS NOT NULL
                        THEN CASE WHEN bond_impaired = 'Y' THEN 'Bond Impaired' ELSE 'Bonded' END
                    WHEN insurance_company IS NOT NULL THEN 'GL Insured'
                    ELSE NULL
                END AS workers_comp_or_bond_status,
                COALESCE(insurance_company, bond_firm_name) AS insurer_or_surety_name,
                COALESCE(insurance_amount, bond_amount) AS bond_or_coverage_amount,
                address,
                city,
                state,
                zip AS postal_code,
                phone,
                '{ingested_at_utc}' AS ingested_at_utc,
                normalized_business_name,
                'wa_lni' AS source_dataset
            FROM tmp_wa_lni_contractors
            WHERE facility_service_segment = 'hard_fm'
            """,
        )

    # 4. OR Building Codes Division (Electrical, Plumbing, Boiler, Elevator, HVAC/R)
    if _has_table(con, "t_or_bcd"):
        lt_u = "upper(COALESCE(lictype, '') || ' ' || COALESCE(profession, ''))"
        _add_branch(
            "or_bcd",
            f"""
            SELECT
                'or_bcd:' || trim(licnbr) AS contractor_uid,
                'OR' AS source_state,
                {_clean_str_sql('licnbr')} AS license_number,
                {_clean_str_sql('lictype')} AS license_category_raw,
                CASE
                    WHEN regexp_matches({lt_u}, '(HVAC|REFRIG)') THEN 'hvac_refrigeration'
                    WHEN regexp_matches({lt_u}, '(ELEVATOR|CONVEYOR)') THEN 'elevator'
                    WHEN regexp_matches({lt_u}, '(BOILER|PRESSURE PIPING|PRESSURE VESSEL)') THEN 'boiler'
                    WHEN regexp_matches({lt_u}, '(PLUMB|PUMP|WATER HEATER|WATER TREATMENT)') THEN 'plumbing'
                    ELSE 'electrical'
                END AS trade_vertical,
                COALESCE({_clean_str_sql('dba')}, {_clean_str_sql('full_name')}) AS business_name,
                {_clean_str_sql('full_name')} AS qualifier_or_owner_name,
                COALESCE(upper({_clean_str_sql('lic_status')}), 'ACTIVE') AS license_status,
                NULL::VARCHAR AS issue_date,
                {_iso_date_sql('expiration_date')} AS expiration_date,
                NULL::VARCHAR AS workers_comp_or_bond_status,
                NULL::VARCHAR AS insurer_or_surety_name,
                NULL::VARCHAR AS bond_or_coverage_amount,
                NULLIF(trim(concat_ws(' ', {_clean_str_sql('addr1')}, {_clean_str_sql('addr2')})), '') AS address,
                {_clean_str_sql('city')} AS city,
                COALESCE({_clean_str_sql('state')}, 'OR') AS state,
                {_clean_str_sql('zipcode')} AS postal_code,
                NULL::VARCHAR AS phone,
                '{ingested_at_utc}' AS ingested_at_utc,
                {name_norm("COALESCE(NULLIF(trim(dba), ''), NULLIF(trim(full_name), ''))")} AS normalized_business_name,
                'or_bcd' AS source_dataset
            FROM t_or_bcd
            WHERE trim(COALESCE(licnbr, '')) <> ''
              AND regexp_matches(
                    upper(COALESCE(lictype, '')),
                    '(CONTRACTOR|BOILER BUSINESS|SUPERVISING ELECTRICIAN|ELEVATOR|PRESSURE PIPING|BOILERMAKER|REFRIGERATION|PUMP INSTALL|PLUMBING/BOILER)'
              )
            """,
        )

    # 5. OR CCB Commercial Specialty/General & Lead-Based Paint Renovation Contractors (with Bond + Insurance!)
    if _has_table(con, "t_or_ccb"):
        _add_branch(
            "or_ccb",
            f"""
            SELECT
                'or_ccb:' || trim(license_number) AS contractor_uid,
                'OR' AS source_state,
                {_clean_str_sql('license_number')} AS license_number,
                COALESCE({_clean_str_sql('endorsement_text')}, {_clean_str_sql('license_type')}) AS license_category_raw,
                CASE
                    WHEN trim(upper(license_type)) = 'LBPR' THEN 'environmental_remediation'
                    ELSE 'commercial_general_building'
                END AS trade_vertical,
                {_clean_str_sql('full_name')} AS business_name,
                {_clean_str_sql('rmi_name')} AS qualifier_or_owner_name,
                'ACTIVE' AS license_status,
                {_iso_date_sql('orig_regis_date')} AS issue_date,
                {_iso_date_sql('lic_exp_date')} AS expiration_date,
                CASE
                    WHEN NULLIF(trim(COALESCE(bond_company, '')), '') IS NOT NULL
                     AND NULLIF(trim(COALESCE(ins_company, '')), '') IS NOT NULL
                        THEN 'Bonded & GL Insured (' || COALESCE(trim(exempt_text), 'WC on file') || ')'
                    WHEN NULLIF(trim(COALESCE(bond_company, '')), '') IS NOT NULL THEN 'Bonded'
                    WHEN NULLIF(trim(COALESCE(ins_company, '')), '') IS NOT NULL THEN 'GL Insured'
                    ELSE {_clean_str_sql('exempt_text')}
                END AS workers_comp_or_bond_status,
                COALESCE({_clean_str_sql('ins_company')}, {_clean_str_sql('bond_company')}) AS insurer_or_surety_name,
                COALESCE({_clean_str_sql('ins_amount')}, {_clean_str_sql('bond_amount')}) AS bond_or_coverage_amount,
                {_clean_str_sql('address')} AS address,
                {_clean_str_sql('city')} AS city,
                COALESCE({_clean_str_sql('state')}, 'OR') AS state,
                {_clean_str_sql('zip_code')} AS postal_code,
                {_clean_str_sql('phone_number')} AS phone,
                '{ingested_at_utc}' AS ingested_at_utc,
                {name_norm('full_name')} AS normalized_business_name,
                'or_ccb' AS source_dataset
            FROM t_or_ccb
            WHERE trim(COALESCE(license_number, '')) <> ''
              AND trim(upper(COALESCE(license_type, ''))) IN ('CGC1', 'CGC2', 'CSC1', 'CSC2', 'LBPR')
            """,
        )

    # 6. CO DORA Electrical, Plumbing & Water Conditioning Contractors & Masters
    if _has_table(con, "t_co_dora"):
        indiv_expr = "NULLIF(trim(concat_ws(' ', NULLIF(trim(firstname), ''), NULLIF(trim(middlename), ''), NULLIF(trim(lastname), ''))), '')"
        biz_expr = f"COALESCE({_clean_str_sql('entityname')}, {indiv_expr})"
        _add_branch(
            "co_dora",
            f"""
            SELECT
                'co_dora:' || trim(licensetype) || ':' || trim(licensenumber) AS contractor_uid,
                'CO' AS source_state,
                trim(licensetype) || '.' || trim(licensenumber) AS license_number,
                CASE trim(upper(licensetype))
                    WHEN 'EC' THEN 'Electrical Contractor (EC)'
                    WHEN 'ME' THEN 'Master Electrician (ME)'
                    WHEN 'PC' THEN 'Plumbing Contractor (PC)'
                    WHEN 'MP' THEN 'Master Plumber (MP)'
                    WHEN 'WC' THEN 'Water Conditioning Contractor (WC)'
                    WHEN 'WP' THEN 'Water Conditioning Principal (WP)'
                    ELSE trim(licensetype)
                END AS license_category_raw,
                CASE
                    WHEN trim(upper(licensetype)) IN ('EC', 'ME') THEN 'electrical'
                    ELSE 'plumbing'
                END AS trade_vertical,
                {biz_expr} AS business_name,
                {indiv_expr} AS qualifier_or_owner_name,
                upper(COALESCE({_clean_str_sql('licensestatusdescription')}, 'UNKNOWN')) AS license_status,
                {_iso_date_sql('licensefirstissuedate')} AS issue_date,
                {_iso_date_sql('licenseexpirationdate')} AS expiration_date,
                NULL::VARCHAR AS workers_comp_or_bond_status,
                NULL::VARCHAR AS insurer_or_surety_name,
                NULL::VARCHAR AS bond_or_coverage_amount,
                NULL::VARCHAR AS address,
                {_clean_str_sql('city')} AS city,
                COALESCE({_clean_str_sql('state')}, 'CO') AS state,
                {_clean_str_sql('mailzipcode')} AS postal_code,
                NULL::VARCHAR AS phone,
                '{ingested_at_utc}' AS ingested_at_utc,
                {name_norm(biz_expr)} AS normalized_business_name,
                'co_dora' AS source_dataset
            FROM t_co_dora
            WHERE trim(COALESCE(licensenumber, '')) <> ''
              AND trim(upper(COALESCE(licensetype, ''))) IN ('EC', 'ME', 'PC', 'MP', 'WC', 'WP')
            """,
        )

    # 7. CT DCP Hard FM Trade Contractors
    if _has_table(con, "t_ct_dcp"):
        cr_u = "upper(COALESCE(credential, ''))"
        ct_biz = f"COALESCE({_clean_str_sql('businessname')}, {_clean_str_sql('dba')}, {_clean_str_sql('name')})"
        _add_branch(
            "ct_dcp",
            f"""
            SELECT
                'ct_dcp:' || COALESCE({_clean_str_sql('fullcredentialcode')}, {_clean_str_sql('credentialid')}) AS contractor_uid,
                'CT' AS source_state,
                COALESCE({_clean_str_sql('fullcredentialcode')}, {_clean_str_sql('credentialnumber')}) AS license_number,
                concat_ws(' - ', {_clean_str_sql('credential')}, {_clean_str_sql('credentialsubcategory')}) AS license_category_raw,
                CASE
                    WHEN regexp_matches({cr_u}, '(HEATING, PIPING & COOLING|SHEET METAL|SOLAR THERMAL)') THEN 'hvac_refrigeration'
                    WHEN regexp_matches({cr_u}, '(ELECTRICAL)') THEN 'electrical'
                    WHEN regexp_matches({cr_u}, '(PLUMBING|WELL CASING)') THEN 'plumbing'
                    WHEN regexp_matches({cr_u}, '(ELEVATOR)') THEN 'elevator'
                    WHEN regexp_matches({cr_u}, '(FIRE PROTECTION|SPRINKLER)') THEN 'fire_protection'
                    WHEN regexp_matches({cr_u}, '(ASBESTOS|LEAD|DEMOLITION)') THEN 'environmental_remediation'
                    ELSE 'commercial_general_building'
                END AS trade_vertical,
                {ct_biz} AS business_name,
                {_clean_str_sql('name')} AS qualifier_or_owner_name,
                upper(COALESCE({_clean_str_sql('status')}, 'UNKNOWN')) AS license_status,
                COALESCE({_iso_date_sql('issuedate')}, {_iso_date_sql('effectivedate')}) AS issue_date,
                {_iso_date_sql('expirationdate')} AS expiration_date,
                NULL::VARCHAR AS workers_comp_or_bond_status,
                NULL::VARCHAR AS insurer_or_surety_name,
                NULL::VARCHAR AS bond_or_coverage_amount,
                {_clean_str_sql('address')} AS address,
                {_clean_str_sql('city')} AS city,
                COALESCE({_clean_str_sql('state')}, 'CT') AS state,
                {_clean_str_sql('zip')} AS postal_code,
                NULL::VARCHAR AS phone,
                '{ingested_at_utc}' AS ingested_at_utc,
                {name_norm(ct_biz)} AS normalized_business_name,
                'ct_dcp' AS source_dataset
            FROM t_ct_dcp
            WHERE COALESCE({_clean_str_sql('fullcredentialcode')}, {_clean_str_sql('credentialid')}) IS NOT NULL
              AND NOT regexp_matches({cr_u}, '(PESTICIDE|LOCKSMITH|LANDSCAPE)')
            """,
        )

    # 8. NY DOL Elevator Contractors, Mold Contractors, Public Work Contractor Registry + NYC DOB Trade Licenses
    if _has_table(con, "t_ny_elev"):
        _add_branch(
            "ny_dol_elevator",
            f"""
            SELECT
                'ny_dol_elev:' || trim(license_number) AS contractor_uid,
                'NY' AS source_state,
                {_clean_str_sql('license_number')} AS license_number,
                {_clean_str_sql('license_type')} AS license_category_raw,
                'elevator' AS trade_vertical,
                COALESCE({_clean_str_sql('business_name')}, {_clean_str_sql('dba_name')}) AS business_name,
                {_clean_str_sql('dba_name')} AS qualifier_or_owner_name,
                upper(COALESCE({_clean_str_sql('license_status')}, 'ACTIVE')) AS license_status,
                {_iso_date_sql('issued_date')} AS issue_date,
                {_iso_date_sql('expiration_date')} AS expiration_date,
                NULL::VARCHAR AS workers_comp_or_bond_status,
                NULL::VARCHAR AS insurer_or_surety_name,
                NULL::VARCHAR AS bond_or_coverage_amount,
                NULLIF(trim(concat_ws(' ', {_clean_str_sql('address')}, {_clean_str_sql('address_2')})), '') AS address,
                {_clean_str_sql('city')} AS city,
                COALESCE({_clean_str_sql('state')}, 'NY') AS state,
                {_clean_str_sql('zip_code')} AS postal_code,
                {_clean_str_sql('phone')} AS phone,
                '{ingested_at_utc}' AS ingested_at_utc,
                {name_norm("COALESCE(NULLIF(trim(business_name), ''), NULLIF(trim(dba_name), ''))")} AS normalized_business_name,
                'ny_dol_elevator' AS source_dataset
            FROM t_ny_elev
            WHERE trim(COALESCE(license_number, '')) <> ''
            """,
        )

    if _has_table(con, "t_ny_mold"):
        _add_branch(
            "ny_dol_mold",
            f"""
            SELECT
                'ny_dol_mold:' || trim(license_number) AS contractor_uid,
                'NY' AS source_state,
                {_clean_str_sql('license_number')} AS license_number,
                {_clean_str_sql('license_type')} AS license_category_raw,
                'environmental_remediation' AS trade_vertical,
                COALESCE({_clean_str_sql('business_name')}, {_clean_str_sql('dba_name')}) AS business_name,
                {_clean_str_sql('dba_name')} AS qualifier_or_owner_name,
                upper(COALESCE({_clean_str_sql('license_status')}, 'ACTIVE')) AS license_status,
                {_iso_date_sql('issued_date')} AS issue_date,
                {_iso_date_sql('expiration_date')} AS expiration_date,
                NULL::VARCHAR AS workers_comp_or_bond_status,
                NULL::VARCHAR AS insurer_or_surety_name,
                NULL::VARCHAR AS bond_or_coverage_amount,
                NULLIF(trim(concat_ws(' ', {_clean_str_sql('address')}, {_clean_str_sql('address_2')})), '') AS address,
                {_clean_str_sql('city')} AS city,
                COALESCE({_clean_str_sql('state')}, 'NY') AS state,
                {_clean_str_sql('zip_code')} AS postal_code,
                {_clean_str_sql('phone')} AS phone,
                '{ingested_at_utc}' AS ingested_at_utc,
                {name_norm("COALESCE(NULLIF(trim(business_name), ''), NULLIF(trim(dba_name), ''))")} AS normalized_business_name,
                'ny_dol_mold' AS source_dataset
            FROM t_ny_mold
            WHERE trim(COALESCE(license_number, '')) <> ''
            """,
        )

    if _has_table(con, "t_ny_dol_reg"):
        bn_u = "upper(COALESCE(business_name, '') || ' ' || COALESCE(dba_name, ''))"
        _add_branch(
            "ny_dol_public_work",
            f"""
            SELECT
                'ny_dol_reg:' || trim(certificate_number) AS contractor_uid,
                'NY' AS source_state,
                {_clean_str_sql('certificate_number')} AS license_number,
                'NYS DOL Public Work Contractor Certificate' AS license_category_raw,
                CASE
                    WHEN regexp_matches({bn_u}, '(HVAC|HEATING|COOLING|AIR CONDITION|REFRIG|SHEET METAL|MECHANICAL)') THEN 'hvac_refrigeration'
                    WHEN regexp_matches({bn_u}, '(ELECTRIC|LIGHTING|SOLAR|POWER)') THEN 'electrical'
                    WHEN regexp_matches({bn_u}, '(ELEVATOR|ESCALATOR|LIFT)') THEN 'elevator'
                    WHEN regexp_matches({bn_u}, '(BOILER|STEAM)') THEN 'boiler'
                    WHEN regexp_matches({bn_u}, '(FIRE|SPRINKLER|ALARM)') THEN 'fire_protection'
                    WHEN regexp_matches({bn_u}, '(PLUMB|PIPING|WATER|SEWER)') THEN 'plumbing'
                    WHEN regexp_matches({bn_u}, '(ROOF)') THEN 'roofing'
                    WHEN regexp_matches({bn_u}, '(ASBESTOS|ABATEMENT|REMEDIAT|ENVIRON|DEMOLIT)') THEN 'environmental_remediation'
                    ELSE 'commercial_general_building'
                END AS trade_vertical,
                COALESCE({_clean_str_sql('business_name')}, {_clean_str_sql('dba_name')}) AS business_name,
                {_clean_str_sql('business_officers')} AS qualifier_or_owner_name,
                upper(COALESCE({_clean_str_sql('status')}, 'ACTIVE')) AS license_status,
                {_iso_date_sql('issued_date')} AS issue_date,
                {_iso_date_sql('expiration_date')} AS expiration_date,
                CASE
                    WHEN upper(COALESCE(trim(business_has_workers_compensation_insurance), '')) = 'YES'
                        THEN 'Workers Comp Verified'
                    WHEN upper(COALESCE(trim(business_is_exempt_from_workers_compensation_insurance_), '')) = 'YES'
                        THEN 'Workers Comp Exempt'
                    ELSE NULL
                END AS workers_comp_or_bond_status,
                NULL::VARCHAR AS insurer_or_surety_name,
                NULL::VARCHAR AS bond_or_coverage_amount,
                NULLIF(trim(concat_ws(' ', {_clean_str_sql('address')}, {_clean_str_sql('address_2')})), '') AS address,
                {_clean_str_sql('city')} AS city,
                COALESCE({_clean_str_sql('state')}, 'NY') AS state,
                {_clean_str_sql('zip_code')} AS postal_code,
                {_clean_str_sql('phone')} AS phone,
                '{ingested_at_utc}' AS ingested_at_utc,
                {name_norm("COALESCE(NULLIF(trim(business_name), ''), NULLIF(trim(dba_name), ''))")} AS normalized_business_name,
                'ny_dol_public_work' AS source_dataset
            FROM t_ny_dol_reg
            WHERE trim(COALESCE(certificate_number, '')) <> ''
            """,
        )

    if _has_table(con, "t_nyc_dob"):
        indiv_nyc = "NULLIF(trim(concat_ws(' ', NULLIF(trim(first_name), ''), NULLIF(trim(last_name), ''))), '')"
        biz_nyc = f"COALESCE({_clean_str_sql('business_name')}, {indiv_nyc})"
        _add_branch(
            "nyc_dob",
            f"""
            SELECT
                'nyc_dob:' || COALESCE({_clean_str_sql('license_sl_no')}, trim(license_type) || ':' || trim(license_number)) AS contractor_uid,
                'NY' AS source_state,
                {_clean_str_sql('license_number')} AS license_number,
                {_clean_str_sql('license_type')} AS license_category_raw,
                CASE upper(trim(COALESCE(license_type, '')))
                    WHEN 'ELECTRICAL FIRM' THEN 'electrical'
                    WHEN 'ELECTRICAL CONTRACTOR' THEN 'electrical'
                    WHEN 'MASTER PLUMBER' THEN 'plumbing'
                    WHEN 'OIL BURNER INSTALLER' THEN 'boiler'
                    WHEN 'STATIONARY / PORTABLE ENGINEER' THEN 'boiler'
                    WHEN 'ELEVATOR AGENCY / INSPECTOR' THEN 'elevator'
                    WHEN 'FIRE SUPPRESSION CONTRACTOR' THEN 'fire_protection'
                    ELSE 'commercial_general_building'
                END AS trade_vertical,
                {biz_nyc} AS business_name,
                {indiv_nyc} AS qualifier_or_owner_name,
                upper(COALESCE({_clean_str_sql('license_status')}, 'UNKNOWN')) AS license_status,
                NULL::VARCHAR AS issue_date,
                NULL::VARCHAR AS expiration_date,
                NULL::VARCHAR AS workers_comp_or_bond_status,
                NULL::VARCHAR AS insurer_or_surety_name,
                NULL::VARCHAR AS bond_or_coverage_amount,
                NULLIF(trim(concat_ws(' ', {_clean_str_sql('business_house_number')}, {_clean_str_sql('business_street_name')})), '') AS address,
                {_clean_str_sql('license_business_city')} AS city,
                COALESCE({_clean_str_sql('business_state')}, 'NY') AS state,
                {_clean_str_sql('business_zip_code')} AS postal_code,
                {_clean_str_sql('business_phone_number')} AS phone,
                '{ingested_at_utc}' AS ingested_at_utc,
                {name_norm(biz_nyc)} AS normalized_business_name,
                'nyc_dob' AS source_dataset
            FROM t_nyc_dob
            WHERE COALESCE({_clean_str_sql('license_number')}, {_clean_str_sql('license_sl_no')}) IS NOT NULL
            """,
        )

    # 9. IL IDFPR Roofing & Alarm Contractors + IL IDPH Asbestos Contractors
    if _has_table(con, "t_il_idfpr"):
        indiv_il = "NULLIF(trim(concat_ws(' ', NULLIF(trim(first_name), ''), NULLIF(trim(middle), ''), NULLIF(trim(last_name), ''))), '')"
        biz_il = f"COALESCE({_clean_str_sql('business_name')}, {_clean_str_sql('businessdba')}, {indiv_il})"
        _add_branch(
            "il_idfpr_hard",
            f"""
            SELECT
                'il_idfpr:' || lower(regexp_replace(COALESCE(description, 'lic'), '[^A-Za-z0-9]+', '_', 'g')) || ':' || COALESCE({_clean_str_sql('license_number')}, CAST(row_number() OVER () AS VARCHAR)) AS contractor_uid,
                'IL' AS source_state,
                {_clean_str_sql('license_number')} AS license_number,
                {_clean_str_sql('description')} AS license_category_raw,
                CASE
                    WHEN upper(COALESCE(description, '')) LIKE '%ROOFING%' THEN 'roofing'
                    ELSE 'fire_protection'
                END AS trade_vertical,
                {biz_il} AS business_name,
                {indiv_il} AS qualifier_or_owner_name,
                upper(COALESCE({_clean_str_sql('license_status')}, 'UNKNOWN')) AS license_status,
                {_iso_date_sql('original_issue_date')} AS issue_date,
                {_iso_date_sql('expiration_date')} AS expiration_date,
                NULL::VARCHAR AS workers_comp_or_bond_status,
                NULL::VARCHAR AS insurer_or_surety_name,
                NULL::VARCHAR AS bond_or_coverage_amount,
                NULL::VARCHAR AS address,
                {_clean_str_sql('city')} AS city,
                COALESCE({_clean_str_sql('state')}, 'IL') AS state,
                {_clean_str_sql('zip')} AS postal_code,
                NULL::VARCHAR AS phone,
                '{ingested_at_utc}' AS ingested_at_utc,
                {name_norm(biz_il)} AS normalized_business_name,
                'il_idfpr' AS source_dataset
            FROM t_il_idfpr
            WHERE upper(COALESCE(description, '')) IN (
                'LICENSED ROOFING CONTRACTOR',
                'QUALIFYING PARTY ROOFING CONTRACTOR',
                'LICENSED PRIVATE ALARM CONTRACTOR AGENCY',
                'LICENSED ALARM CONTRACTOR AGENCY BRANCH OFFICE',
                'LICENSED PRIVATE ALARM CONTRACTOR'
            )
            """,
        )

    if _has_table(con, "t_il_asb"):
        _add_branch(
            "il_idph_asbestos",
            f"""
            SELECT
                'il_idph_asb:' || COALESCE({_clean_str_sql('contractor_id_numb')}, CAST(row_number() OVER () AS VARCHAR)) AS contractor_uid,
                'IL' AS source_state,
                {_clean_str_sql('contractor_id_numb')} AS license_number,
                'IDPH Licensed Asbestos Contractor' AS license_category_raw,
                'environmental_remediation' AS trade_vertical,
                {_clean_str_sql('contractor_name')} AS business_name,
                {_clean_str_sql('contact_person')} AS qualifier_or_owner_name,
                'ACTIVE' AS license_status,
                NULL::VARCHAR AS issue_date,
                NULL::VARCHAR AS expiration_date,
                NULL::VARCHAR AS workers_comp_or_bond_status,
                NULL::VARCHAR AS insurer_or_surety_name,
                NULL::VARCHAR AS bond_or_coverage_amount,
                {_clean_str_sql('address')} AS address,
                {_clean_str_sql('city')} AS city,
                COALESCE({_clean_str_sql('state')}, 'IL') AS state,
                {_clean_str_sql('zip')} AS postal_code,
                {_clean_str_sql('phone')} AS phone,
                '{ingested_at_utc}' AS ingested_at_utc,
                {name_norm('contractor_name')} AS normalized_business_name,
                'il_idph_asbestos' AS source_dataset
            FROM t_il_asb
            WHERE {_clean_str_sql('contractor_name')} IS NOT NULL
            """,
        )

    # 10. FL DBPR Construction (CILB), Electrical/Alarm (ECLB), Mold, and Asbestos Master Extracts
    for fl_tag, occ_filter_sql, vert_case_sql in [
        (
            "fl_cilb",
            "trim(upper(c1)) IN ('CAC','RA','CMC','RM','CFC','RF','CCC','RC','CVC','PCC','CUC','RU')",
            """
            CASE
                WHEN trim(upper(c1)) IN ('CAC','RA','CMC','RM') THEN 'hvac_refrigeration'
                WHEN trim(upper(c1)) IN ('CFC','RF','CUC','RU') THEN 'plumbing'
                WHEN trim(upper(c1)) IN ('CCC','RC') THEN 'roofing'
                WHEN trim(upper(c1)) = 'CVC' THEN 'electrical'
                ELSE 'environmental_remediation'
            END
            """,
        ),
        (
            "fl_eclb",
            "trim(upper(c1)) IN ('EC','ER','ES','ET','EF','EG','EY','EZ')",
            """
            CASE
                WHEN trim(upper(c1)) IN ('EF','EG','EY','EZ') THEN 'fire_protection'
                ELSE 'electrical'
            END
            """,
        ),
        (
            "fl_mold",
            "trim(upper(c1)) IN ('MRSA','MRSR')",
            "'environmental_remediation'",
        ),
        (
            "fl_asb",
            "trim(upper(c1)) IN ('CJC','AX','ZA')",
            "'environmental_remediation'",
        ),
    ]:
        if _has_table(con, f"t_{fl_tag}"):
            fl_lic = f"COALESCE({_clean_str_sql('c20')}, trim(c1) || trim(c12))"
            fl_biz = f"COALESCE({_clean_str_sql('c3')}, {_clean_str_sql('c2')})"
            _add_branch(
                fl_tag,
                f"""
                SELECT
                    '{fl_tag}:' || {fl_lic} AS contractor_uid,
                    'FL' AS source_state,
                    {fl_lic} AS license_number,
                    'FL DBPR ' || trim(upper(c1)) AS license_category_raw,
                    {vert_case_sql} AS trade_vertical,
                    {fl_biz} AS business_name,
                    {_clean_str_sql('c2')} AS qualifier_or_owner_name,
                    CASE
                        WHEN trim(upper(COALESCE(c13, ''))) = 'C' AND trim(upper(COALESCE(c14, ''))) = 'A' THEN 'CURRENT_ACTIVE'
                        WHEN trim(upper(COALESCE(c13, ''))) = 'C' AND trim(upper(COALESCE(c14, ''))) = 'I' THEN 'CURRENT_INACTIVE'
                        ELSE trim(concat_ws('_', NULLIF(trim(c13), ''), NULLIF(trim(c14), '')))
                    END AS license_status,
                    COALESCE({_iso_date_sql('c15')}, {_iso_date_sql('c16')}) AS issue_date,
                    {_iso_date_sql('c17')} AS expiration_date,
                    NULL::VARCHAR AS workers_comp_or_bond_status,
                    NULL::VARCHAR AS insurer_or_surety_name,
                    NULL::VARCHAR AS bond_or_coverage_amount,
                    NULLIF(trim(concat_ws(' ', {_clean_str_sql('c5')}, {_clean_str_sql('c6')})), '') AS address,
                    {_clean_str_sql('c8')} AS city,
                    COALESCE({_clean_str_sql('c9')}, 'FL') AS state,
                    {_clean_str_sql('c10')} AS postal_code,
                    NULL::VARCHAR AS phone,
                    '{ingested_at_utc}' AS ingested_at_utc,
                    {name_norm(fl_biz)} AS normalized_business_name,
                    '{fl_tag}' AS source_dataset
                FROM t_{fl_tag}
                WHERE {occ_filter_sql}
                  AND {fl_lic} IS NOT NULL
                """,
            )

    # 11. Maryland County Electrical Boards & Delaware Asbestos Vendors
    if _has_table(con, "t_md_moco_biz"):
        _add_branch(
            "md_moco_elec_biz",
            f"""
            SELECT
                'md_moco_biz:' || trim(licenseno) AS contractor_uid,
                'MD' AS source_state,
                {_clean_str_sql('licenseno')} AS license_number,
                {_clean_str_sql('licensetype')} AS license_category_raw,
                'electrical' AS trade_vertical,
                {_clean_str_sql('applicant')} AS business_name,
                NULL::VARCHAR AS qualifier_or_owner_name,
                CASE
                    WHEN try_cast({_iso_date_sql('expiredate')} AS DATE) >= CURRENT_DATE THEN 'ACTIVE'
                    ELSE 'EXPIRED'
                END AS license_status,
                {_iso_date_sql('issueddate')} AS issue_date,
                {_iso_date_sql('expiredate')} AS expiration_date,
                CASE
                    WHEN {_iso_date_sql('insuranceexpire')} IS NOT NULL
                        THEN 'Insured (exp ' || {_iso_date_sql('insuranceexpire')} || ')'
                    ELSE NULL
                END AS workers_comp_or_bond_status,
                NULL::VARCHAR AS insurer_or_surety_name,
                NULL::VARCHAR AS bond_or_coverage_amount,
                {_clean_str_sql('addr1')} AS address,
                {_clean_str_sql('city')} AS city,
                COALESCE({_clean_str_sql('state')}, 'MD') AS state,
                {_clean_str_sql('zip')} AS postal_code,
                NULL::VARCHAR AS phone,
                '{ingested_at_utc}' AS ingested_at_utc,
                {name_norm('applicant')} AS normalized_business_name,
                'md_moco_elec_biz' AS source_dataset
            FROM t_md_moco_biz
            WHERE trim(COALESCE(licenseno, '')) <> ''
            """,
        )

    if _has_table(con, "t_md_moco_mst"):
        _add_branch(
            "md_moco_elec_mst",
            f"""
            SELECT
                'md_moco_mst:' || trim(licenseno) AS contractor_uid,
                'MD' AS source_state,
                {_clean_str_sql('licenseno')} AS license_number,
                {_clean_str_sql('licensetype')} AS license_category_raw,
                'electrical' AS trade_vertical,
                {_clean_str_sql('applicant')} AS business_name,
                {_clean_str_sql('applicant')} AS qualifier_or_owner_name,
                CASE
                    WHEN try_cast({_iso_date_sql('expiredate')} AS DATE) >= CURRENT_DATE THEN 'ACTIVE'
                    ELSE 'EXPIRED'
                END AS license_status,
                {_iso_date_sql('issueddate')} AS issue_date,
                {_iso_date_sql('expiredate')} AS expiration_date,
                NULL::VARCHAR AS workers_comp_or_bond_status,
                NULL::VARCHAR AS insurer_or_surety_name,
                NULL::VARCHAR AS bond_or_coverage_amount,
                {_clean_str_sql('addr1')} AS address,
                {_clean_str_sql('city')} AS city,
                COALESCE({_clean_str_sql('state')}, 'MD') AS state,
                {_clean_str_sql('zip')} AS postal_code,
                NULL::VARCHAR AS phone,
                '{ingested_at_utc}' AS ingested_at_utc,
                {name_norm('applicant')} AS normalized_business_name,
                'md_moco_elec_mst' AS source_dataset
            FROM t_md_moco_mst
            WHERE trim(COALESCE(licenseno, '')) <> ''
            """,
        )

    if _has_table(con, "t_de_asb"):
        de_cols = [r[0] for r in con.execute("DESCRIBE t_de_asb").fetchall()]
        de_no = _pick_expr(de_cols, "certno", "license_number", "id")
        de_nm = _pick_expr(de_cols, "company", "business_name", "vendor", "name")
        de_tp = _pick_expr(de_cols, "certtype", "license_type")
        de_ad = _pick_expr(de_cols, "address1", "address")
        de_ct = _pick_expr(de_cols, "city")
        de_st = _pick_expr(de_cols, "state")
        de_zp = _pick_expr(de_cols, "zipcode", "zip")
        de_ph = _pick_expr(de_cols, "phone1", "phone")
        de_ex = _pick_expr(de_cols, "expdate", "expiration_date")
        _add_branch(
            "de_dnrec_asbestos",
            f"""
            SELECT
                'de_asb:' || COALESCE({de_no}, CAST(row_number() OVER () AS VARCHAR)) AS contractor_uid,
                'DE' AS source_state,
                {de_no} AS license_number,
                COALESCE({de_tp}, 'Certified Asbestos Vendor') AS license_category_raw,
                'environmental_remediation' AS trade_vertical,
                {de_nm} AS business_name,
                NULL::VARCHAR AS qualifier_or_owner_name,
                'ACTIVE' AS license_status,
                NULL::VARCHAR AS issue_date,
                {_iso_date_sql(de_ex)} AS expiration_date,
                NULL::VARCHAR AS workers_comp_or_bond_status,
                NULL::VARCHAR AS insurer_or_surety_name,
                NULL::VARCHAR AS bond_or_coverage_amount,
                {de_ad} AS address,
                {de_ct} AS city,
                COALESCE({de_st}, 'DE') AS state,
                {de_zp} AS postal_code,
                {de_ph} AS phone,
                '{ingested_at_utc}' AS ingested_at_utc,
                {name_norm(de_nm)} AS normalized_business_name,
                'de_dnrec_asbestos' AS source_dataset
            FROM t_de_asb
            WHERE {de_nm} IS NOT NULL
            """,
        )

    if not branches:
        raise RuntimeError("No branches produced rows for multi_state_hard_trade_contractors")

    final_sql = f"""
        SELECT *
        FROM ({" UNION ALL ".join(branches)})
        QUALIFY row_number() OVER (
            PARTITION BY contractor_uid
            ORDER BY expiration_date DESC NULLS LAST, business_name ASC NULLS LAST
        ) = 1
    """
    return final_sql, branch_counts


# ---------------------------------------------------------------------------
# Build Dataset 4: multi_state_soft_service_contractors
# ---------------------------------------------------------------------------


def _build_soft_service_union_sql(con, ingested_at_utc: str) -> tuple[str, dict[str, int]]:
    """Construct standardized SQL branches for ``multi_state_soft_service_contractors``."""
    branches: list[str] = []
    branch_counts: dict[str, int] = {}

    def _add_branch(tag: str, sql_body: str) -> None:
        btbl = f"_soft_br_{tag}"
        con.execute(f"CREATE OR REPLACE TEMP TABLE {btbl} AS {sql_body}")
        cnt = con.execute(f"SELECT count(*) FROM {btbl}").fetchone()[0]
        branch_counts[tag] = cnt
        print(f"[soft_fm] branch {tag}: {cnt:,} rows", flush=True)
        if cnt > 0:
            branches.append(f"SELECT * FROM {btbl}")

    # 1. NY DEC Registered Pesticide Businesses & Agencies
    if _has_table(con, "t_ny_pest_biz"):
        _add_branch(
            "ny_dec_pesticide_businesses",
            f"""
            SELECT
                'ny_pest_biz:' || trim(registration_number) || ':' || COALESCE(trim(pesticide_category_code), '0') AS contractor_uid,
                'NY' AS source_state,
                {_clean_str_sql('registration_number')} AS license_number,
                'NY DEC Pesticide Business - ' || COALESCE({_clean_str_sql('pesticide_category_desc')}, 'General') AS license_category_raw,
                'pest_control' AS trade_vertical,
                {_clean_str_sql('business_agency_name')} AS business_name,
                NULL::VARCHAR AS qualifier_or_owner_name,
                'REGISTERED' AS license_status,
                {_iso_date_sql('registration_effective_date')} AS issue_date,
                {_iso_date_sql('registration_expiration_date')} AS expiration_date,
                NULL::VARCHAR AS workers_comp_or_bond_status,
                NULL::VARCHAR AS insurer_or_surety_name,
                NULL::VARCHAR AS bond_or_coverage_amount,
                NULL::VARCHAR AS address,
                {_clean_str_sql('city')} AS city,
                COALESCE({_clean_str_sql('state')}, 'NY') AS state,
                {_clean_str_sql('zip_code')} AS postal_code,
                NULL::VARCHAR AS phone,
                '{ingested_at_utc}' AS ingested_at_utc,
                {name_norm('business_agency_name')} AS normalized_business_name,
                'ny_dec_pesticide_businesses' AS source_dataset
            FROM t_ny_pest_biz
            WHERE trim(COALESCE(registration_number, '')) <> ''
            """,
        )

    # 2. NY DEC Certified Commercial Pesticide Applicators & Technicians
    if _has_table(con, "t_ny_pest_app"):
        app_nm = "NULLIF(trim(concat_ws(' ', NULLIF(trim(first_name), ''), NULLIF(trim(middle_name), ''), NULLIF(trim(last_name), ''), NULLIF(trim(suffix), ''))), '')"
        _add_branch(
            "ny_dec_pesticide_applicators",
            f"""
            SELECT
                'ny_pest_app:' || trim(cert_number) || ':' || COALESCE(trim(category), '0') AS contractor_uid,
                'NY' AS source_state,
                {_clean_str_sql('cert_number')} AS license_number,
                concat_ws(' - ', {_clean_str_sql('applicator_type')}, {_clean_str_sql('category_description')}) AS license_category_raw,
                'pest_control' AS trade_vertical,
                {app_nm} AS business_name,
                {app_nm} AS qualifier_or_owner_name,
                'CERTIFIED' AS license_status,
                {_iso_date_sql('renewal_date')} AS issue_date,
                {_iso_date_sql('expiration_date')} AS expiration_date,
                NULL::VARCHAR AS workers_comp_or_bond_status,
                NULL::VARCHAR AS insurer_or_surety_name,
                NULL::VARCHAR AS bond_or_coverage_amount,
                NULL::VARCHAR AS address,
                'Region ' || COALESCE(trim(region), '') AS city,
                'NY' AS state,
                NULL::VARCHAR AS postal_code,
                NULL::VARCHAR AS phone,
                '{ingested_at_utc}' AS ingested_at_utc,
                {name_norm(app_nm)} AS normalized_business_name,
                'ny_dec_pesticide_applicators' AS source_dataset
            FROM t_ny_pest_app
            WHERE trim(COALESCE(cert_number, '')) <> ''
            """,
        )

    # 3. NY DEC Commercial Nuisance Wildlife Control Operators
    if _has_table(con, "t_ny_wildlife"):
        wcols = [r[0] for r in con.execute("DESCRIBE t_ny_wildlife").fetchall()]
        w_no = _pick_expr(wcols, "license_number")
        w_tp = _pick_expr(wcols, "license_type")
        w_bn = _pick_expr(wcols, "business_name")
        w_ln = _pick_expr(wcols, "licensee_name")
        w_ad = _pick_expr(wcols, "address", "street_address")
        w_ct = _pick_expr(wcols, "city")
        w_st = _pick_expr(wcols, "state")
        w_zp = _pick_expr(wcols, "zip", "zip_code")
        w_ph = _pick_expr(wcols, "business_phone", "phone")
        w_ef = _pick_expr(wcols, "licenses_effective_date", "effective_date")
        w_ex = _pick_expr(wcols, "license_expiration_date", "expiration_date")
        w_biz = f"COALESCE({w_bn}, {w_ln})"
        _add_branch(
            "ny_dec_wildlife_control",
            f"""
            SELECT
                'ny_wildlife:' || COALESCE({w_no}, CAST(row_number() OVER () AS VARCHAR)) AS contractor_uid,
                'NY' AS source_state,
                {w_no} AS license_number,
                COALESCE({w_tp}, 'Nuisance Wildlife Control Operator') AS license_category_raw,
                'pest_control' AS trade_vertical,
                {w_biz} AS business_name,
                {w_ln} AS qualifier_or_owner_name,
                'ACTIVE' AS license_status,
                {_iso_date_sql(w_ef)} AS issue_date,
                {_iso_date_sql(w_ex)} AS expiration_date,
                NULL::VARCHAR AS workers_comp_or_bond_status,
                NULL::VARCHAR AS insurer_or_surety_name,
                NULL::VARCHAR AS bond_or_coverage_amount,
                {w_ad} AS address,
                {w_ct} AS city,
                COALESCE({w_st}, 'NY') AS state,
                {w_zp} AS postal_code,
                {w_ph} AS phone,
                '{ingested_at_utc}' AS ingested_at_utc,
                {name_norm(w_biz)} AS normalized_business_name,
                'ny_dec_wildlife_control' AS source_dataset
            FROM t_ny_wildlife
            WHERE {w_biz} IS NOT NULL
            """,
        )

    # 4. NY DCJS Approved Security Guard Training Agencies & NYS DOL Labor Service Contractors
    if _has_table(con, "t_ny_sec_schools"):
        scols = [r[0] for r in con.execute("DESCRIBE t_ny_sec_schools").fetchall()]
        s_id = _pick_expr(scols, "schoolid", "id")
        s_nm = _pick_expr(scols, "agency", "name", "business_name")
        s_a1 = _pick_expr(scols, "streetaddress1", "address")
        s_a2 = _pick_expr(scols, "streetaddress2")
        s_ct = _pick_expr(scols, "city")
        s_st = _pick_expr(scols, "state")
        s_zp = _pick_expr(scols, "zip", "zip_code")
        _add_branch(
            "ny_dcjs_security_agencies",
            f"""
            SELECT
                'ny_dcjs_sec:' || COALESCE({s_id}, CAST(row_number() OVER () AS VARCHAR)) AS contractor_uid,
                'NY' AS source_state,
                {s_id} AS license_number,
                'NY DCJS Approved Security Guard Training Agency' AS license_category_raw,
                'security_guard_access' AS trade_vertical,
                {s_nm} AS business_name,
                NULL::VARCHAR AS qualifier_or_owner_name,
                'APPROVED' AS license_status,
                NULL::VARCHAR AS issue_date,
                NULL::VARCHAR AS expiration_date,
                NULL::VARCHAR AS workers_comp_or_bond_status,
                NULL::VARCHAR AS insurer_or_surety_name,
                NULL::VARCHAR AS bond_or_coverage_amount,
                NULLIF(trim(concat_ws(' ', {s_a1}, {s_a2})), '') AS address,
                {s_ct} AS city,
                COALESCE({s_st}, 'NY') AS state,
                {s_zp} AS postal_code,
                NULL::VARCHAR AS phone,
                '{ingested_at_utc}' AS ingested_at_utc,
                {name_norm(s_nm)} AS normalized_business_name,
                'ny_dcjs_security_agencies' AS source_dataset
            FROM t_ny_sec_schools
            WHERE {s_nm} IS NOT NULL
            """,
        )

    if _has_table(con, "t_ny_labor_biz"):
        lcols = [r[0] for r in con.execute("DESCRIBE t_ny_labor_biz").fetchall()]
        l_no = _pick_expr(lcols, "certificate_number")
        l_nm = _pick_expr(lcols, "registered_entity", "farm_name", "dba")
        l_db = _pick_expr(lcols, "dba")
        l_st_c = _pick_expr(lcols, "status")
        l_is = _pick_expr(lcols, "issue_date")
        l_ex = _pick_expr(lcols, "expiration_date")
        l_ad = _pick_expr(lcols, "address")
        l_ph = _pick_expr(lcols, "phone")
        _add_branch(
            "ny_dol_labor_contractors",
            f"""
            SELECT
                'ny_labor_biz:' || COALESCE({l_no}, CAST(row_number() OVER () AS VARCHAR)) AS contractor_uid,
                'NY' AS source_state,
                {l_no} AS license_number,
                'NYS DOL Labor Service Business Contractor Registration' AS license_category_raw,
                'janitorial_property_services' AS trade_vertical,
                {l_nm} AS business_name,
                {l_db} AS qualifier_or_owner_name,
                upper(COALESCE({l_st_c}, 'ACTIVE')) AS license_status,
                {_iso_date_sql(l_is)} AS issue_date,
                {_iso_date_sql(l_ex)} AS expiration_date,
                NULL::VARCHAR AS workers_comp_or_bond_status,
                NULL::VARCHAR AS insurer_or_surety_name,
                NULL::VARCHAR AS bond_or_coverage_amount,
                {l_ad} AS address,
                NULL::VARCHAR AS city,
                'NY' AS state,
                NULL::VARCHAR AS postal_code,
                {l_ph} AS phone,
                '{ingested_at_utc}' AS ingested_at_utc,
                {name_norm(l_nm)} AS normalized_business_name,
                'ny_dol_labor_contractors' AS source_dataset
            FROM t_ny_labor_biz
            WHERE {l_nm} IS NOT NULL
            """,
        )

    # 5. CT DCP Commercial Pesticide Businesses/Supervisors/Operators, Locksmiths, and Landscape Firms
    if _has_table(con, "t_ct_dcp"):
        cr_u = "upper(COALESCE(credential, ''))"
        ct_biz = f"COALESCE({_clean_str_sql('businessname')}, {_clean_str_sql('dba')}, {_clean_str_sql('name')})"
        _add_branch(
            "ct_dcp_soft",
            f"""
            SELECT
                'ct_dcp_soft:' || COALESCE({_clean_str_sql('fullcredentialcode')}, {_clean_str_sql('credentialid')}) AS contractor_uid,
                'CT' AS source_state,
                COALESCE({_clean_str_sql('fullcredentialcode')}, {_clean_str_sql('credentialnumber')}) AS license_number,
                {_clean_str_sql('credential')} AS license_category_raw,
                CASE
                    WHEN regexp_matches({cr_u}, '(PESTICIDE)') THEN 'pest_control'
                    WHEN regexp_matches({cr_u}, '(LOCKSMITH)') THEN 'security_guard_access'
                    ELSE 'landscaping_exterior'
                END AS trade_vertical,
                {ct_biz} AS business_name,
                {_clean_str_sql('name')} AS qualifier_or_owner_name,
                upper(COALESCE({_clean_str_sql('status')}, 'UNKNOWN')) AS license_status,
                COALESCE({_iso_date_sql('issuedate')}, {_iso_date_sql('effectivedate')}) AS issue_date,
                {_iso_date_sql('expirationdate')} AS expiration_date,
                NULL::VARCHAR AS workers_comp_or_bond_status,
                NULL::VARCHAR AS insurer_or_surety_name,
                NULL::VARCHAR AS bond_or_coverage_amount,
                {_clean_str_sql('address')} AS address,
                {_clean_str_sql('city')} AS city,
                COALESCE({_clean_str_sql('state')}, 'CT') AS state,
                {_clean_str_sql('zip')} AS postal_code,
                NULL::VARCHAR AS phone,
                '{ingested_at_utc}' AS ingested_at_utc,
                {name_norm(ct_biz)} AS normalized_business_name,
                'ct_dcp_soft' AS source_dataset
            FROM t_ct_dcp
            WHERE COALESCE({_clean_str_sql('fullcredentialcode')}, {_clean_str_sql('credentialid')}) IS NOT NULL
              AND regexp_matches({cr_u}, '(PESTICIDE|LOCKSMITH|LANDSCAPE)')
            """,
        )

    # 6. IL IDFPR Private Security Guard Agencies/Contractors, Locksmith Agencies, Landscape & Env Health
    if _has_table(con, "t_il_idfpr"):
        indiv_il = "NULLIF(trim(concat_ws(' ', NULLIF(trim(first_name), ''), NULLIF(trim(middle), ''), NULLIF(trim(last_name), ''))), '')"
        biz_il = f"COALESCE({_clean_str_sql('business_name')}, {_clean_str_sql('businessdba')}, {indiv_il})"
        _add_branch(
            "il_idfpr_soft",
            f"""
            SELECT
                'il_idfpr_soft:' || lower(regexp_replace(COALESCE(description, 'lic'), '[^A-Za-z0-9]+', '_', 'g')) || ':' || COALESCE({_clean_str_sql('license_number')}, CAST(row_number() OVER () AS VARCHAR)) AS contractor_uid,
                'IL' AS source_state,
                {_clean_str_sql('license_number')} AS license_number,
                {_clean_str_sql('description')} AS license_category_raw,
                CASE
                    WHEN regexp_matches(upper(COALESCE(description, '')), '(SECURITY|LOCKSMITH)') THEN 'security_guard_access'
                    WHEN regexp_matches(upper(COALESCE(description, '')), '(LANDSCAPE)') THEN 'landscaping_exterior'
                    ELSE 'janitorial_property_services'
                END AS trade_vertical,
                {biz_il} AS business_name,
                {indiv_il} AS qualifier_or_owner_name,
                upper(COALESCE({_clean_str_sql('license_status')}, 'UNKNOWN')) AS license_status,
                {_iso_date_sql('original_issue_date')} AS issue_date,
                {_iso_date_sql('expiration_date')} AS expiration_date,
                NULL::VARCHAR AS workers_comp_or_bond_status,
                NULL::VARCHAR AS insurer_or_surety_name,
                NULL::VARCHAR AS bond_or_coverage_amount,
                NULL::VARCHAR AS address,
                {_clean_str_sql('city')} AS city,
                COALESCE({_clean_str_sql('state')}, 'IL') AS state,
                {_clean_str_sql('zip')} AS postal_code,
                NULL::VARCHAR AS phone,
                '{ingested_at_utc}' AS ingested_at_utc,
                {name_norm(biz_il)} AS normalized_business_name,
                'il_idfpr_soft' AS source_dataset
            FROM t_il_idfpr
            WHERE upper(COALESCE(description, '')) IN (
                'LICENSED PRIVATE SECURITY CONTRACTOR AGENCY',
                'LICENSED PRIVATE SECURITY CONTRACTOR AGENCY BRANCH OFFICE',
                'LICENSED PRIVATE SECURITY CONTRACTOR',
                'ARMED PROPRIETARY SECURITY FORCE',
                'LICENSED LOCKSMITH AGENCY',
                'LICENSED LOCKSMITH AGENCY BRANCH OFFICE',
                'LICENSED LOCKSMITH',
                'REGISTERED LANDSCAPE ARCHITECT',
                'LICENSED ENVIRONMENTAL HEALTH PRACTITIONER'
            )
            """,
        )

    # 7. CO Denver Security Guard Business Licenses + CO DORA Landscape Architects
    if _has_table(con, "t_co_denver_sec"):
        _add_branch(
            "co_denver_security_guards",
            f"""
            SELECT
                'co_denver_sec:' || COALESCE({_clean_str_sql('security_guard_bfn')}, '') || ':' || COALESCE({_clean_str_sql('pse_bfn')}, CAST(row_number() OVER () AS VARCHAR)) AS contractor_uid,
                'CO' AS source_state,
                COALESCE({_clean_str_sql('pse_bfn')}, {_clean_str_sql('security_guard_bfn')}) AS license_number,
                'City of Denver Private Security Employer / Guard (' || COALESCE({_clean_str_sql('b1_per_sub_type')}, 'Security Guard') || ')' AS license_category_raw,
                'security_guard_access' AS trade_vertical,
                {_clean_str_sql('pse_name')} AS business_name,
                {_clean_str_sql('security_guard_bfn')} AS qualifier_or_owner_name,
                'ACTIVE' AS license_status,
                NULL::VARCHAR AS issue_date,
                NULL::VARCHAR AS expiration_date,
                NULL::VARCHAR AS workers_comp_or_bond_status,
                NULL::VARCHAR AS insurer_or_surety_name,
                NULL::VARCHAR AS bond_or_coverage_amount,
                NULL::VARCHAR AS address,
                'Denver' AS city,
                'CO' AS state,
                NULL::VARCHAR AS postal_code,
                NULL::VARCHAR AS phone,
                '{ingested_at_utc}' AS ingested_at_utc,
                {name_norm('pse_name')} AS normalized_business_name,
                'co_denver_security_guards' AS source_dataset
            FROM t_co_denver_sec
            WHERE {_clean_str_sql('pse_name')} IS NOT NULL
            """,
        )

    if _has_table(con, "t_co_dora"):
        indiv_co = "NULLIF(trim(concat_ws(' ', NULLIF(trim(firstname), ''), NULLIF(trim(middlename), ''), NULLIF(trim(lastname), ''))), '')"
        biz_co = f"COALESCE({_clean_str_sql('entityname')}, {indiv_co})"
        _add_branch(
            "co_dora_landscape",
            f"""
            SELECT
                'co_dora_la:' || trim(licensenumber) AS contractor_uid,
                'CO' AS source_state,
                'LA.' || trim(licensenumber) AS license_number,
                'Landscape Architect (LA)' AS license_category_raw,
                'landscaping_exterior' AS trade_vertical,
                {biz_co} AS business_name,
                {indiv_co} AS qualifier_or_owner_name,
                upper(COALESCE({_clean_str_sql('licensestatusdescription')}, 'UNKNOWN')) AS license_status,
                {_iso_date_sql('licensefirstissuedate')} AS issue_date,
                {_iso_date_sql('licenseexpirationdate')} AS expiration_date,
                NULL::VARCHAR AS workers_comp_or_bond_status,
                NULL::VARCHAR AS insurer_or_surety_name,
                NULL::VARCHAR AS bond_or_coverage_amount,
                NULL::VARCHAR AS address,
                {_clean_str_sql('city')} AS city,
                COALESCE({_clean_str_sql('state')}, 'CO') AS state,
                {_clean_str_sql('mailzipcode')} AS postal_code,
                NULL::VARCHAR AS phone,
                '{ingested_at_utc}' AS ingested_at_utc,
                {name_norm(biz_co)} AS normalized_business_name,
                'co_dora_landscape' AS source_dataset
            FROM t_co_dora
            WHERE trim(upper(COALESCE(licensetype, ''))) = 'LA'
              AND trim(COALESCE(licensenumber, '')) <> ''
            """,
        )

    # 8. WA L&I Soft FM Contractors (Structural Pest Control, Lock/Security, Pressure Washing/Clean-up/Maintenance, Landscaping/Tree)
    if _has_table(con, "tmp_wa_lni_contractors"):
        _add_branch(
            "wa_lni_soft",
            f"""
            SELECT
                contractor_uid,
                'WA' AS source_state,
                contractor_license_number AS license_number,
                COALESCE(specialty_desc_1, license_type_desc) AS license_category_raw,
                trade_vertical,
                business_name,
                primary_principal_name AS qualifier_or_owner_name,
                license_status,
                license_effective_date AS issue_date,
                license_expiration_date AS expiration_date,
                CASE
                    WHEN bond_firm_name IS NOT NULL AND insurance_company IS NOT NULL
                        THEN CASE WHEN bond_impaired = 'Y' THEN 'Bond Impaired | GL Insured' ELSE 'Bonded & GL Insured' END
                    WHEN bond_firm_name IS NOT NULL
                        THEN CASE WHEN bond_impaired = 'Y' THEN 'Bond Impaired' ELSE 'Bonded' END
                    WHEN insurance_company IS NOT NULL THEN 'GL Insured'
                    ELSE NULL
                END AS workers_comp_or_bond_status,
                COALESCE(insurance_company, bond_firm_name) AS insurer_or_surety_name,
                COALESCE(insurance_amount, bond_amount) AS bond_or_coverage_amount,
                address,
                city,
                state,
                zip AS postal_code,
                phone,
                '{ingested_at_utc}' AS ingested_at_utc,
                normalized_business_name,
                'wa_lni_soft' AS source_dataset
            FROM tmp_wa_lni_contractors
            WHERE facility_service_segment = 'soft_fm'
            """,
        )

    # 9. CA CSLB Soft FM Specialty Contractors (C-27 Landscaping, D-49 Tree Service, C-13/C-32 Exterior Grounds, C-28 Lock & Security, D-63/D-64/D-38 Clean-up & Maintenance)
    if _has_table(con, "tmp_ca_cslb_joined"):
        cls_u = "upper(COALESCE(classifications_raw, ''))"
        _add_branch(
            "ca_cslb_soft",
            f"""
            SELECT
                'ca_cslb_soft:' || license_number AS contractor_uid,
                'CA' AS source_state,
                license_number,
                classifications_raw AS license_category_raw,
                CASE
                    WHEN regexp_matches({cls_u}, '\\b(C-?28)\\b') THEN 'security_guard_access'
                    WHEN regexp_matches({cls_u}, '\\b(D-?63|D-?64|D-?38)\\b') THEN 'janitorial_property_services'
                    ELSE 'landscaping_exterior'
                END AS trade_vertical,
                business_name,
                qualifier_name AS qualifier_or_owner_name,
                license_status,
                {_iso_date_sql('issue_date')} AS issue_date,
                {_iso_date_sql('expiration_date')} AS expiration_date,
                CASE
                    WHEN wc_status IS NOT NULL AND bond_surety_name IS NOT NULL
                        THEN wc_status || ' | Bonded'
                    WHEN wc_status IS NOT NULL THEN wc_status
                    WHEN bond_surety_name IS NOT NULL THEN 'Bonded'
                    ELSE NULL
                END AS workers_comp_or_bond_status,
                insurer_or_surety_name,
                bond_amount AS bond_or_coverage_amount,
                address,
                city,
                state,
                postal_code,
                phone,
                '{ingested_at_utc}' AS ingested_at_utc,
                {name_norm('business_name')} AS normalized_business_name,
                'ca_cslb_soft' AS source_dataset
            FROM tmp_ca_cslb_joined
            WHERE regexp_matches({cls_u}, '\\b(C-?27|D-?49|C-?13|C-?32|C-?28|D-?63|D-?64|D-?38)\\b')
            """,
        )

    # 10. OR CCB Locksmith & Home/Property Services Contractors
    if _has_table(con, "t_or_ccb"):
        _add_branch(
            "or_ccb_soft",
            f"""
            SELECT
                'or_ccb_soft:' || trim(license_number) AS contractor_uid,
                'OR' AS source_state,
                {_clean_str_sql('license_number')} AS license_number,
                COALESCE({_clean_str_sql('endorsement_text')}, {_clean_str_sql('license_type')}) AS license_category_raw,
                CASE
                    WHEN trim(upper(license_type)) IN ('OCLS', 'RLSC') THEN 'security_guard_access'
                    ELSE 'janitorial_property_services'
                END AS trade_vertical,
                {_clean_str_sql('full_name')} AS business_name,
                {_clean_str_sql('rmi_name')} AS qualifier_or_owner_name,
                'ACTIVE' AS license_status,
                {_iso_date_sql('orig_regis_date')} AS issue_date,
                {_iso_date_sql('lic_exp_date')} AS expiration_date,
                CASE
                    WHEN NULLIF(trim(COALESCE(bond_company, '')), '') IS NOT NULL
                     AND NULLIF(trim(COALESCE(ins_company, '')), '') IS NOT NULL
                        THEN 'Bonded & GL Insured'
                    WHEN NULLIF(trim(COALESCE(bond_company, '')), '') IS NOT NULL THEN 'Bonded'
                    WHEN NULLIF(trim(COALESCE(ins_company, '')), '') IS NOT NULL THEN 'GL Insured'
                    ELSE {_clean_str_sql('exempt_text')}
                END AS workers_comp_or_bond_status,
                COALESCE({_clean_str_sql('ins_company')}, {_clean_str_sql('bond_company')}) AS insurer_or_surety_name,
                COALESCE({_clean_str_sql('ins_amount')}, {_clean_str_sql('bond_amount')}) AS bond_or_coverage_amount,
                {_clean_str_sql('address')} AS address,
                {_clean_str_sql('city')} AS city,
                COALESCE({_clean_str_sql('state')}, 'OR') AS state,
                {_clean_str_sql('zip_code')} AS postal_code,
                {_clean_str_sql('phone_number')} AS phone,
                '{ingested_at_utc}' AS ingested_at_utc,
                {name_norm('full_name')} AS normalized_business_name,
                'or_ccb_soft' AS source_dataset
            FROM t_or_ccb
            WHERE trim(COALESCE(license_number, '')) <> ''
              AND trim(upper(COALESCE(license_type, ''))) IN ('OCLS', 'RLSC', 'RHSC')
            """,
        )

    # 11. TX TDLR Workforce / Labor-Service PEOs & Registered Sanitarians
    if _has_table(con, "tmp_tx_tdlr_facility"):
        _add_branch(
            "tx_tdlr_soft",
            f"""
            SELECT
                'tx_tdlr_soft:' || lower(regexp_replace(license_type, '[^A-Za-z0-9]+', '_', 'g')) || ':' || license_number AS contractor_uid,
                'TX' AS source_state,
                license_number,
                license_type AS license_category_raw,
                'janitorial_property_services' AS trade_vertical,
                business_name,
                licensee_or_qualifier_name AS qualifier_or_owner_name,
                license_status,
                NULL::VARCHAR AS issue_date,
                expiration_date,
                NULL::VARCHAR AS workers_comp_or_bond_status,
                NULL::VARCHAR AS insurer_or_surety_name,
                NULL::VARCHAR AS bond_or_coverage_amount,
                address,
                city,
                state,
                zip AS postal_code,
                phone,
                '{ingested_at_utc}' AS ingested_at_utc,
                normalized_business_name,
                'tx_tdlr_soft' AS source_dataset
            FROM tmp_tx_tdlr_facility
            WHERE trade_vertical IN ('workforce_labor_services', 'environmental_health_sanitation')
            """,
        )

    # 12. FL DBPR Landscape Architecture Businesses & Practitioners
    if _has_table(con, "t_fl_la"):
        fl_lic = f"COALESCE({_clean_str_sql('c20')}, trim(c1) || trim(c12))"
        fl_biz = f"COALESCE({_clean_str_sql('c3')}, {_clean_str_sql('c2')})"
        _add_branch(
            "fl_dbpr_landscape",
            f"""
            SELECT
                'fl_la:' || {fl_lic} AS contractor_uid,
                'FL' AS source_state,
                {fl_lic} AS license_number,
                'FL DBPR ' || trim(upper(c1)) AS license_category_raw,
                'landscaping_exterior' AS trade_vertical,
                {fl_biz} AS business_name,
                {_clean_str_sql('c2')} AS qualifier_or_owner_name,
                CASE
                    WHEN trim(upper(COALESCE(c13, ''))) = 'C' AND trim(upper(COALESCE(c14, ''))) = 'A' THEN 'CURRENT_ACTIVE'
                    WHEN trim(upper(COALESCE(c13, ''))) = 'C' AND trim(upper(COALESCE(c14, ''))) = 'I' THEN 'CURRENT_INACTIVE'
                    ELSE trim(concat_ws('_', NULLIF(trim(c13), ''), NULLIF(trim(c14), '')))
                END AS license_status,
                COALESCE({_iso_date_sql('c15')}, {_iso_date_sql('c16')}) AS issue_date,
                {_iso_date_sql('c17')} AS expiration_date,
                NULL::VARCHAR AS workers_comp_or_bond_status,
                NULL::VARCHAR AS insurer_or_surety_name,
                NULL::VARCHAR AS bond_or_coverage_amount,
                NULLIF(trim(concat_ws(' ', {_clean_str_sql('c5')}, {_clean_str_sql('c6')})), '') AS address,
                {_clean_str_sql('c8')} AS city,
                COALESCE({_clean_str_sql('c9')}, 'FL') AS state,
                {_clean_str_sql('c10')} AS postal_code,
                NULL::VARCHAR AS phone,
                '{ingested_at_utc}' AS ingested_at_utc,
                {name_norm(fl_biz)} AS normalized_business_name,
                'fl_dbpr_landscape' AS source_dataset
            FROM t_fl_la
            WHERE {fl_lic} IS NOT NULL
            """,
        )

    if not branches:
        raise RuntimeError("No branches produced rows for multi_state_soft_service_contractors")

    final_sql = f"""
        SELECT *
        FROM ({" UNION ALL ".join(branches)})
        QUALIFY row_number() OVER (
            PARTITION BY contractor_uid
            ORDER BY expiration_date DESC NULLS LAST, business_name ASC NULLS LAST
        ) = 1
    """
    return final_sql, branch_counts


# ---------------------------------------------------------------------------
# Main Orchestrator Function
# ---------------------------------------------------------------------------


def run_ingest_all(*, trigger_callback_url: str | None = None, only: str = "") -> dict[str, Any]:
    """Execute end-to-end ingestion across all requested trade contractor registry datasets."""
    import duckdb

    selected = (
        {tok.strip() for tok in only.split(",") if tok.strip()}
        if only and only.strip()
        else set(ALL_DATASETS)
    )
    unknown = selected - set(ALL_DATASETS)
    if unknown:
        raise ValueError(f"Unknown dataset(s) in only={only!r}: {sorted(unknown)}; valid={ALL_DATASETS}")

    ingested_at_utc = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    wm = utc_watermark()
    stage = tempfile.mkdtemp(prefix="trade_contractors_")
    spill_dir = os.path.join(stage, "duck_spill")
    os.makedirs(spill_dir, exist_ok=True)

    results: dict[str, Any] = {}
    errors: dict[str, str] = {}

    con = duckdb.connect(":memory:")
    con.execute("PRAGMA threads=8;")
    con.execute("PRAGMA memory_limit='22GB';")
    con.execute(f"PRAGMA temp_directory='{spill_dir}';")

    try:
        need_multi = bool(selected & {DS_HARD_FM, DS_SOFT_FM})

        # -------------------------------------------------------------------
        # 1. tx_tdlr_facility_trade_licenses
        # -------------------------------------------------------------------
        if DS_TX_TDLR in selected or need_multi:
            uri_tx = f"{ACTIVE_BASE}{DS_TX_TDLR}/"
            rid_tx = ledger_start(LEDGER_TABLE, FEED, DS_TX_TDLR, uri_tx) if DS_TX_TDLR in selected else None
            try:
                tx_counts = _build_tx_tdlr_temp_table(con, stage, ingested_at_utc)
                if DS_TX_TDLR in selected:
                    rows_tx, idx_tx = publish_duckdb_query_to_lance(
                        con,
                        "SELECT * FROM tmp_tx_tdlr_facility",
                        uri_tx,
                        btree_cols=[
                            "license_uid",
                            "license_number",
                            "normalized_business_name",
                            "zip",
                            "expiration_date",
                        ],
                        bitmap_cols=[
                            "facility_service_segment",
                            "trade_vertical",
                            "license_type",
                            "license_status",
                            "state",
                            "county",
                        ],
                        stage_root=stage,
                    )
                    seg_bd = dict(
                        con.execute(
                            "SELECT facility_service_segment, count(*) FROM tmp_tx_tdlr_facility GROUP BY 1 ORDER BY 2 DESC"
                        ).fetchall()
                    )
                    vert_bd = dict(
                        con.execute(
                            "SELECT trade_vertical, count(*) FROM tmp_tx_tdlr_facility GROUP BY 1 ORDER BY 2 DESC"
                        ).fetchall()
                    )
                    ledger_finish(
                        LEDGER_TABLE,
                        rid_tx,
                        feed=FEED,
                        dataset=DS_TX_TDLR,
                        dataset_uri=uri_tx,
                        status="success",
                        rows_written=rows_tx,
                        indices_built=idx_tx,
                        watermark=f"{wm} rows={rows_tx}",
                    )
                    results[DS_TX_TDLR] = {
                        "uri": uri_tx,
                        "rows": rows_tx,
                        "indices": idx_tx,
                        "segment_breakdown": seg_bd,
                        "trade_vertical_breakdown": vert_bd,
                        "upstream_counts": tx_counts,
                    }
            except Exception as exc:  # noqa: BLE001
                err = f"{type(exc).__name__}: {exc}"
                if DS_TX_TDLR in selected:
                    errors[DS_TX_TDLR] = err
                    ledger_finish(
                        LEDGER_TABLE,
                        rid_tx,
                        feed=FEED,
                        dataset=DS_TX_TDLR,
                        dataset_uri=uri_tx,
                        status="error",
                        rows_written=0,
                        indices_built=[],
                        watermark=wm,
                        error=err,
                    )
                print(f"ERROR [{DS_TX_TDLR}]: {err}", flush=True)

        # -------------------------------------------------------------------
        # 2. wa_lni_contractors_and_bonding
        # -------------------------------------------------------------------
        if DS_WA_LNI in selected or need_multi:
            uri_wa = f"{ACTIVE_BASE}{DS_WA_LNI}/"
            rid_wa = ledger_start(LEDGER_TABLE, FEED, DS_WA_LNI, uri_wa) if DS_WA_LNI in selected else None
            try:
                wa_counts = _build_wa_lni_temp_table(con, stage, ingested_at_utc)
                if DS_WA_LNI in selected:
                    rows_wa, idx_wa = publish_duckdb_query_to_lance(
                        con,
                        "SELECT * FROM tmp_wa_lni_contractors",
                        uri_wa,
                        btree_cols=[
                            "contractor_uid",
                            "contractor_license_number",
                            "ubi",
                            "normalized_business_name",
                            "zip",
                            "license_expiration_date",
                        ],
                        bitmap_cols=[
                            "facility_service_segment",
                            "trade_vertical",
                            "license_status",
                            "state",
                            "bond_impaired",
                        ],
                        stage_root=stage,
                    )
                    wa_vert_bd = dict(
                        con.execute(
                            "SELECT trade_vertical, count(*) FROM tmp_wa_lni_contractors GROUP BY 1 ORDER BY 2 DESC"
                        ).fetchall()
                    )
                    ledger_finish(
                        LEDGER_TABLE,
                        rid_wa,
                        feed=FEED,
                        dataset=DS_WA_LNI,
                        dataset_uri=uri_wa,
                        status="success",
                        rows_written=rows_wa,
                        indices_built=idx_wa,
                        watermark=f"{wm} rows={rows_wa}",
                    )
                    results[DS_WA_LNI] = {
                        "uri": uri_wa,
                        "rows": rows_wa,
                        "indices": idx_wa,
                        "trade_vertical_breakdown": wa_vert_bd,
                        "upstream_counts": wa_counts,
                    }
            except Exception as exc:  # noqa: BLE001
                err = f"{type(exc).__name__}: {exc}"
                if DS_WA_LNI in selected:
                    errors[DS_WA_LNI] = err
                    ledger_finish(
                        LEDGER_TABLE,
                        rid_wa,
                        feed=FEED,
                        dataset=DS_WA_LNI,
                        dataset_uri=uri_wa,
                        status="error",
                        rows_written=0,
                        indices_built=[],
                        watermark=wm,
                        error=err,
                    )
                print(f"ERROR [{DS_WA_LNI}]: {err}", flush=True)

        # -------------------------------------------------------------------
        # Stage shared multi-state tables (CA CSLB + OR, CO, CT, NY, IL, FL, MD, DE)
        # -------------------------------------------------------------------
        if need_multi:
            try:
                _register_ca_cslb_spine(con)
            except Exception as exc:  # noqa: BLE001
                print(f"WARN [ca_cslb] spine registration failed: {exc}", flush=True)
            _stage_multi_state_sources(con, stage)

        # -------------------------------------------------------------------
        # 3. multi_state_hard_trade_contractors
        # -------------------------------------------------------------------
        if DS_HARD_FM in selected:
            uri_hard = f"{ACTIVE_BASE}{DS_HARD_FM}/"
            rid_hard = ledger_start(LEDGER_TABLE, FEED, DS_HARD_FM, uri_hard)
            try:
                hard_sql, hard_branches = _build_hard_trade_union_sql(con, ingested_at_utc)
                con.execute(f"CREATE OR REPLACE TEMP TABLE tmp_hard_final AS {hard_sql}")
                rows_hard, idx_hard = publish_duckdb_query_to_lance(
                    con,
                    "SELECT * FROM tmp_hard_final",
                    uri_hard,
                    btree_cols=[
                        "contractor_uid",
                        "license_number",
                        "normalized_business_name",
                        "postal_code",
                        "expiration_date",
                    ],
                    bitmap_cols=[
                        "source_state",
                        "trade_vertical",
                        "license_status",
                        "state",
                        "source_dataset",
                    ],
                    stage_root=stage,
                )
                hard_by_state = dict(
                    con.execute("SELECT source_state, count(*) FROM tmp_hard_final GROUP BY 1 ORDER BY 2 DESC").fetchall()
                )
                hard_by_vert = dict(
                    con.execute("SELECT trade_vertical, count(*) FROM tmp_hard_final GROUP BY 1 ORDER BY 2 DESC").fetchall()
                )
                ledger_finish(
                    LEDGER_TABLE,
                    rid_hard,
                    feed=FEED,
                    dataset=DS_HARD_FM,
                    dataset_uri=uri_hard,
                    status="success",
                    rows_written=rows_hard,
                    indices_built=idx_hard,
                    watermark=f"{wm} states={len(hard_by_state)} rows={rows_hard}",
                )
                results[DS_HARD_FM] = {
                    "uri": uri_hard,
                    "rows": rows_hard,
                    "indices": idx_hard,
                    "by_state": hard_by_state,
                    "by_trade_vertical": hard_by_vert,
                    "branch_counts": hard_branches,
                }
            except Exception as exc:  # noqa: BLE001
                err = f"{type(exc).__name__}: {exc}"
                errors[DS_HARD_FM] = err
                ledger_finish(
                    LEDGER_TABLE,
                    rid_hard,
                    feed=FEED,
                    dataset=DS_HARD_FM,
                    dataset_uri=uri_hard,
                    status="error",
                    rows_written=0,
                    indices_built=[],
                    watermark=wm,
                    error=err,
                )
                print(f"ERROR [{DS_HARD_FM}]: {err}", flush=True)

        # -------------------------------------------------------------------
        # 4. multi_state_soft_service_contractors
        # -------------------------------------------------------------------
        if DS_SOFT_FM in selected:
            uri_soft = f"{ACTIVE_BASE}{DS_SOFT_FM}/"
            rid_soft = ledger_start(LEDGER_TABLE, FEED, DS_SOFT_FM, uri_soft)
            try:
                soft_sql, soft_branches = _build_soft_service_union_sql(con, ingested_at_utc)
                con.execute(f"CREATE OR REPLACE TEMP TABLE tmp_soft_final AS {soft_sql}")
                rows_soft, idx_soft = publish_duckdb_query_to_lance(
                    con,
                    "SELECT * FROM tmp_soft_final",
                    uri_soft,
                    btree_cols=[
                        "contractor_uid",
                        "license_number",
                        "normalized_business_name",
                        "postal_code",
                        "expiration_date",
                    ],
                    bitmap_cols=[
                        "source_state",
                        "trade_vertical",
                        "license_status",
                        "state",
                        "source_dataset",
                    ],
                    stage_root=stage,
                )
                soft_by_state = dict(
                    con.execute("SELECT source_state, count(*) FROM tmp_soft_final GROUP BY 1 ORDER BY 2 DESC").fetchall()
                )
                soft_by_vert = dict(
                    con.execute("SELECT trade_vertical, count(*) FROM tmp_soft_final GROUP BY 1 ORDER BY 2 DESC").fetchall()
                )
                ledger_finish(
                    LEDGER_TABLE,
                    rid_soft,
                    feed=FEED,
                    dataset=DS_SOFT_FM,
                    dataset_uri=uri_soft,
                    status="success",
                    rows_written=rows_soft,
                    indices_built=idx_soft,
                    watermark=f"{wm} states={len(soft_by_state)} rows={rows_soft}",
                )
                results[DS_SOFT_FM] = {
                    "uri": uri_soft,
                    "rows": rows_soft,
                    "indices": idx_soft,
                    "by_state": soft_by_state,
                    "by_trade_vertical": soft_by_vert,
                    "branch_counts": soft_branches,
                }
            except Exception as exc:  # noqa: BLE001
                err = f"{type(exc).__name__}: {exc}"
                errors[DS_SOFT_FM] = err
                ledger_finish(
                    LEDGER_TABLE,
                    rid_soft,
                    feed=FEED,
                    dataset=DS_SOFT_FM,
                    dataset_uri=uri_soft,
                    status="error",
                    rows_written=0,
                    indices_built=[],
                    watermark=wm,
                    error=err,
                )
                print(f"ERROR [{DS_SOFT_FM}]: {err}", flush=True)

        total_rows = sum(int(v.get("rows", 0)) for v in results.values())
        payload = {
            "status": "success" if not errors else "error",
            "feed": FEED,
            "rows": total_rows,
            "datasets": results,
            "errors": errors,
        }
        if errors:
            raise RuntimeError(f"trade_contractor_registries failed datasets: {errors}")
        return payload
    finally:
        try:
            con.close()
        except Exception:  # noqa: BLE001
            pass
        shutil.rmtree(stage, ignore_errors=True)
        total_rows_cb = sum(int(v.get("rows", 0)) for v in results.values())
        post_trigger_callback(
            trigger_callback_url,
            {
                "status": "success" if not errors and results else "error",
                "feed": FEED,
                "rows": total_rows_cb,
                "datasets": {k: v.get("rows", 0) for k, v in results.items()},
                "errors": errors or None,
            },
        )


@app.function(
    secrets=MODAL_SECRETS,
    cpu=8,
    memory=32768,
    ephemeral_disk=524288,
    timeout=3600,
    retries=0,
)
def ingest_all(trigger_callback_url: str | None = None, only: str = "") -> dict[str, Any]:
    return run_ingest_all(trigger_callback_url=trigger_callback_url, only=only)


if __name__ == "__main__":
    print(json.dumps(run_ingest_all(), indent=2))
