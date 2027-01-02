"""Modal pipeline — Individual Professional Licensing & Multi-License Overlap Registries.

Materializes five brand-neutral Gen-3 R2 Lance v2.1 datasets under ``s3://data-sink/active/``
with BTREE + BITMAP scalar indices and records execution state in
``ops.individual_professional_licensing_runs``:

  1. ``sec_iapd_individual_representatives``
     Nationwide SEC / State Investment Adviser Public Disclosure (IAPD) individual representative
     compilation (``IA_INDVL_Feed_<MM_DD_YYYY>.xml.zip``), capturing CRD#, legal & alias names,
     true branch office locations (separated from firm HQ), state registrations, state law exams
     (Series 63 / 65 / 66), professional designations (CFA / CFP / ChFC), and Form U4 Outside
     Business Activities (``<OthrBus>``) with structured real-estate / insurance / P&C / CPA / law flags.

  2. ``ny_real_estate_licensees``
     New York State Department of State (NY DOS) Active Real Estate Salespersons, Associate Brokers,
     Individual Brokers, and Brokerage Offices (``data.ny.gov`` ``yg7h-zjbf``), with parsed person
     name components, compound surname/given-name blocking keys, individual-vs-entity flags, and
     5-borough NYC classification.

  3. ``multi_state_insurance_producers``
     Unified Individual Insurance Producer & Line-of-Authority roster rolled up by National Producer
     Number (``NPN``) / state credential across public state Department of Insurance bulk feeds
     (Florida DFS daily ``AllValidLicensesIndividual`` A-K & L-Z extracts, Texas TDI ``data.texas.gov``
     ``kxv3-diwf``, and Illinois DOI ``illinois-edp.data.socrata.com`` ``serf-cewv``), capturing
     resident & non-resident producers (including ~95k+ NY-addressed producers) with Property &
     Casualty producer vs. adjuster, Life & Health, Variable Contracts, and Surplus Lines flags.

  4. ``finra_ny_individuals_and_exams``
     Complete active FINRA BrokerCheck + SEC IAPD registered individual directory across New York
     State and the NYC Tri-State Metro area (capturing both dual-registered BD/IA and BD-only
     representatives), enriched monotonically with full FINRA exam profiles (``SIE``, ``Series 7`` /
     ``7TO``, ``Series 79`` / ``79TO``, ``Series 66``, ``Series 63``, ``Series 65``, ``Series 24``,
     ``Series 6``, ``Series 57``, ``Series 52``, ``Series 62``, ``Series 82``, ``Series 99``) and
     state registration scopes.

  5. ``individual_professional_license_overlaps``
     Cross-domain person-level multi-licensure overlap mart linking Securities (FINRA / SEC IAPD),
     NY Real Estate (NY DOS), Insurance Producers (Multi-State NPN + Form U4 OBA disclosures), and
     NY Bar Attorneys (``ny_attorney_registrations``), enforcing middle-initial non-conflict and
     scoring entity-resolution confidence tiers for arbitrary N-way licensure overlap queries.
"""

from __future__ import annotations

import asyncio
import concurrent.futures
import csv
import datetime as dt
import json
import os
import re
import shutil
import tempfile
import time
import traceback
import xml.etree.ElementTree as ET
import zipfile
from typing import Any

import modal

from pipelines._shared.public_ingest_common import (
    ACTIVE_BASE,
    BROWSER_UA,
    MODAL_SECRETS,
    curl_download_to_file,
    download_socrata_soda_csv,
    download_socrata_soda_parallel_csv,
    download_to_file,
    ledger_finish,
    ledger_start,
    post_trigger_callback,
    publish_duckdb_query_to_lance,
    r2_storage_options,
    utc_watermark,
)
from pipelines.individual_professional_licensing.state_adapters import (
    NAIC_SBS_API_JURISDICTIONS,
    build_state_licensing_coverage_audit_table,
    ingest_extended_bulk_insurance_states,
    ingest_extended_real_estate_states,
    lookup_naic_sbs_candidates_shard_async,
)

APP_NAME = "individual-professional-licensing-pipelines"
FEED = "individual_professional_licensing"
LEDGER_TABLE = "individual_professional_licensing_runs"

DS_SEC_IAPD = "sec_iapd_individual_representatives"
DS_NY_RE = "ny_real_estate_licensees"
DS_MULTI_RE = "multi_state_real_estate_licensees"
DS_INS_PROD = "multi_state_insurance_producers"
DS_FINRA_NY = "finra_ny_individuals_and_exams"
DS_OVERLAPS = "individual_professional_license_overlaps"
DS_COV_AUDIT = "state_licensing_coverage_audit"

ALL_DATASETS = (
    DS_SEC_IAPD,
    DS_NY_RE,
    DS_MULTI_RE,
    DS_INS_PROD,
    DS_FINRA_NY,
    DS_OVERLAPS,
    DS_COV_AUDIT,
)

CA_DRE_CURRLIST_ZIP_URL = "https://secure.dre.ca.gov/datafile/CurrList.zip"
FL_DBPR_RE_INDIV_URL = "https://www2.myfloridalicense.com/sto/file_download/extracts/REALESTATE2501LICENSE_1.csv"
FL_DBPR_RE_CORP_URL = "https://www2.myfloridalicense.com/sto/file_download/extracts/RealEstateCorpLicense.csv"
VA_DPOR_BASE_URL = "https://www.dpor.virginia.gov"
VA_DPOR_LISTS_URL = "https://www.dpor.virginia.gov/RegulantLists"

IAPD_MANIFEST_URL = (
    "https://reports.adviserinfo.sec.gov/reports/CompilationReports/CompilationReports.manifest.json"
)
IAPD_BASE_URL = "https://reports.adviserinfo.sec.gov/reports/CompilationReports/"
FL_DFS_BULK_PAGE_URL = "https://licenseesearch.fldfs.com/BulkDownload"
FL_DFS_HOST = "https://www.myfloridacfo.com"
BROKERCHECK_SEARCH_URL = "https://api.brokercheck.finra.org/search/individual"

# Four 100-mile circles covering 100% of New York State + NYC Tri-State commuter belt
NY_STATE_SEARCH_CIRCLES: tuple[tuple[str, str, str, str], ...] = (
    ("downstate_nyc_li", "40.78", "-73.65", "100"),
    ("capital_eastern_ny", "42.90", "-73.85", "100"),
    ("central_ny", "42.95", "-76.00", "100"),
    ("western_ny", "42.95", "-78.40", "100"),
)

# Canonical NYC 5-borough counties & city tokens
NYC_COUNTIES_SQL = "('NEW YORK', 'KINGS', 'QUEENS', 'BRONX', 'RICHMOND')"
NYC_CITIES_SQL = (
    "('NEW YORK', 'NEW YORK CITY', 'MANHATTAN', 'BROOKLYN', 'BRONX', 'STATEN ISLAND', 'QUEENS', "
    "'LONG ISLAND CITY', 'ASTORIA', 'FLUSHING', 'JAMAICA', 'FOREST HILLS', 'BAYSIDE', "
    "'ELMHURST', 'WOODSIDE', 'SUNNYSIDE', 'JACKSON HEIGHTS', 'RIDGEWOOD', 'FAR ROCKAWAY', "
    "'REGO PARK', 'FRESH MEADOWS', 'KEW GARDENS', 'CORONA', 'WHITESTONE', 'COLLEGE POINT', "
    "'OZONE PARK', 'HOWARD BEACH', 'SOUTH OZONE PARK', 'RICHMOND HILL', 'WOODHAVEN', "
    "'MIDDLE VILLAGE', 'MASPETH', 'GLENDALE', 'BELLEROSE', 'FLORAL PARK', 'LITTLE NECK', "
    "'DOUGLASTON', 'OAKLAND GARDENS', 'SAINT ALBANS', 'CAMBRIA HEIGHTS', 'LAURELTON', "
    "'ROSEDALE', 'SPRINGFIELD GARDENS', 'SOUTH RICHMOND HILL', 'ARVERNE', 'BELLE HARBOR', "
    "'ROCKAWAY PARK', 'BREEZY POINT', 'RIVERDALE')"
)


def _build_licensing_image() -> modal.Image:
    return (
        modal.Image.debian_slim(python_version="3.12")
        .pip_install(
            "duckdb>=1.5,<2",
            "pylance>=7",
            "pyarrow>=17",
            "boto3>=1.34",
            "requests>=2.32",
            "httpx>=0.27",
            "psycopg[binary]>=3.2",
            "curl_cffi>=0.7",
        )
        .env(
            {
                "TMPDIR": "/tmp",
                "LANCE_MEM_POOL_SIZE": str(24 * 1024**3),
                "LANCE_MAX_TEMP_DIRECTORY_SIZE": str(200 * 1024**3),
                "AWS_RESPONSE_CHECKSUM_VALIDATION": "when_required",
                "AWS_REQUEST_CHECKSUM_CALCULATION": "when_required",
            }
        )
        .add_local_python_source(
            "core",
            "pipelines._shared",
            "pipelines.individual_professional_licensing",
            copy=True,
        )
    )


app = modal.App(APP_NAME, image=_build_licensing_image())


# ---------------------------------------------------------------------------
# Shared SQL Normalization Helpers
# ---------------------------------------------------------------------------


def _nyc_zip5_sql(zip5_expr: str) -> str:
    """True when a 5-digit postal code falls within NYC's five boroughs."""
    z = f"TRY_CAST({zip5_expr} AS INTEGER)"
    return (
        f"(({z} BETWEEN 10001 AND 10292) "
        f"OR ({z} BETWEEN 10301 AND 10314) "
        f"OR ({z} BETWEEN 10451 AND 10475) "
        f"OR ({z} IN (11004, 11005)) "
        f"OR ({z} BETWEEN 11101 AND 11109) "
        f"OR ({z} BETWEEN 11201 AND 11256) "
        f"OR ({z} BETWEEN 11351 AND 11451) "
        f"OR ({z} BETWEEN 11691 AND 11697))"
    )


def _alpha_token_sql(expr: str) -> str:
    """Uppercase alpha-only collapsed token (strips hyphens/apostrophes/spaces for exact given/surname compare)."""
    return f"NULLIF(regexp_replace(upper(COALESCE(CAST({expr} AS VARCHAR), '')), '[^A-Z]+', '', 'g'), '')"


def _clean_str_sql(expr: str) -> str:
    return f"NULLIF(regexp_replace(trim(CAST({expr} AS VARCHAR)), '\\s+', ' ', 'g'), '')"


def _smart_socrata_csv(
    domain: str,
    view_id: str,
    dest: str,
    *,
    where: str | None = None,
    page_size: int = 50_000,
    workers: int = 6,
) -> int:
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
        print(f"WARN [soda-parallel] {domain}/{view_id} fallback to sequential: {exc}", flush=True)
        return download_socrata_soda_csv(
            domain,
            view_id,
            dest,
            where=where,
            page_size=page_size,
            max_rows=2_500_000,
        )


def _norm_alpha(val: str | None) -> str:
    if not val:
        return ""
    return re.sub(r"[^A-Z]+", "", val.upper())


# ---------------------------------------------------------------------------
# Stage 1: SEC IAPD Individual Representatives Bulk XML -> DuckDB
# ---------------------------------------------------------------------------


def _resolve_iapd_indvl_url() -> tuple[str, str]:
    import httpx

    with httpx.Client(timeout=30.0, headers={"User-Agent": BROWSER_UA}, follow_redirects=True) as client:
        resp = client.get(IAPD_MANIFEST_URL)
        resp.raise_for_status()
        manifest = resp.json()
    for entry in manifest.get("files", []):
        name = str(entry.get("name") or "")
        if name.upper().startswith("IA_INDVL_FEED"):
            return IAPD_BASE_URL + name, str(entry.get("date") or "")
    raise RuntimeError(f"IA_INDVL_Feed not found in {IAPD_MANIFEST_URL}: {manifest}")


def _parse_single_iapd_xml_member(raw_xml, out_fh) -> tuple[int, str]:
    """Stream-parse a single IA_Indvl_Feeds*.xml stream with O(1) memory."""
    report_date = ""
    count = 0
    indvls_container = None
    for event, elem in ET.iterparse(raw_xml, events=("start", "end")):
                if event == "start":
                    if elem.tag == "IAPDIndividualReport":
                        report_date = elem.attrib.get("GenOn", "")
                    elif elem.tag == "Indvls":
                        indvls_container = elem
                    continue

                if elem.tag != "Indvl":
                    continue

                info = elem.find("Info")
                if info is None:
                    elem.clear()
                    if indvls_container is not None:
                        indvls_container.clear()
                    continue

                crd = (info.attrib.get("indvlPK") or "").strip()
                if not crd:
                    elem.clear()
                    if indvls_container is not None:
                        indvls_container.clear()
                    continue

                first_nm = (info.attrib.get("firstNm") or "").strip()
                mid_nm = (info.attrib.get("midNm") or "").strip()
                last_nm = (info.attrib.get("lastNm") or "").strip()
                suf_nm = (info.attrib.get("sufNm") or "").strip()
                actv_ag = (info.attrib.get("actvAGReg") or "").strip().upper() == "Y"
                link = (info.attrib.get("link") or "").strip()

                fn_norm = _norm_alpha(first_nm)
                ln_norm = _norm_alpha(last_nm)

                alias_names: list[str] = []
                alias_keys: set[str] = set()
                othr_nms = elem.find("OthrNms")
                if othr_nms is not None:
                    for onm in othr_nms.findall("OthrNm"):
                        ofn = (onm.attrib.get("firstNm") or "").strip()
                        omn = (onm.attrib.get("midNm") or "").strip()
                        oln = (onm.attrib.get("lastNm") or "").strip()
                        full_a = " ".join(p for p in (ofn, omn, oln) if p)
                        if full_a and full_a not in alias_names:
                            alias_names.append(full_a)
                        afn = _norm_alpha(ofn)
                        aln = _norm_alpha(oln)
                        if afn and aln:
                            if afn == fn_norm and aln == ln_norm and not mid_nm and omn:
                                mid_nm = omn
                            if f"{afn} {aln}" != f"{fn_norm} {ln_norm}":
                                alias_keys.add(f"{afn} {aln}")

                firms: list[dict[str, str]] = []
                branch_locs: list[dict[str, str]] = []
                reg_states: set[str] = set()
                ny_ia_approved = False

                crnt_emps = elem.find("CrntEmps")
                if crnt_emps is not None:
                    for emp in crnt_emps.findall("CrntEmp"):
                        org_pk = (emp.attrib.get("orgPK") or "").strip()
                        org_nm = (emp.attrib.get("orgNm") or "").strip()
                        hq_str1 = (emp.attrib.get("str1") or "").strip()
                        hq_city = (emp.attrib.get("city") or "").strip()
                        hq_state = (emp.attrib.get("state") or "").strip().upper()
                        hq_zip = (emp.attrib.get("postlCd") or "").strip()
                        firms.append(
                            {
                                "firm_crd": org_pk,
                                "firm_name": org_nm,
                                "hq_city": hq_city,
                                "hq_state": hq_state,
                                "hq_zip": hq_zip,
                            }
                        )

                        rgstns = emp.find("CrntRgstns")
                        if rgstns is not None:
                            for rg in rgstns.findall("CrntRgstn"):
                                r_auth = (rg.attrib.get("regAuth") or "").strip().upper()
                                r_st = (rg.attrib.get("st") or "").strip().upper()
                                if r_st == "APPROVED" and r_auth:
                                    reg_states.add(r_auth)
                                    if r_auth == "NY":
                                        ny_ia_approved = True

                        brs = emp.find("BrnchOfLocs")
                        emp_branches = 0
                        if brs is not None:
                            for br in brs.findall("BrnchOfLoc"):
                                b_city = (br.attrib.get("city") or "").strip()
                                b_state = (br.attrib.get("state") or "").strip().upper()
                                b_zip = (br.attrib.get("postlCd") or "").strip()
                                b_str1 = (br.attrib.get("str1") or "").strip()
                                if b_city or b_state or b_zip:
                                    emp_branches += 1
                                    branch_locs.append(
                                        {
                                            "street": b_str1,
                                            "city": b_city,
                                            "state": b_state,
                                            "zip": b_zip,
                                        }
                                    )
                        # Only fall back to firm HQ when no branch office locations exist on this employment
                        if emp_branches == 0 and (hq_city or hq_state or hq_zip):
                            branch_locs.append(
                                {
                                    "street": hq_str1,
                                    "city": hq_city,
                                    "state": hq_state,
                                    "zip": hq_zip,
                                }
                            )

                exams: list[str] = []
                exms_el = elem.find("Exms")
                if exms_el is not None:
                    for ex in exms_el.findall("Exm"):
                        ecd = (ex.attrib.get("exmCd") or "").strip().upper()
                        if ecd and ecd not in exams:
                            exams.append(ecd)

                designations: list[str] = []
                dsg_el = elem.find("Dsgntns")
                if dsg_el is not None:
                    for dg in dsg_el.findall("Dsgntn"):
                        dnm = (dg.attrib.get("dsgntnNm") or "").strip()
                        if dnm and dnm not in designations:
                            designations.append(dnm)

                prev_cnt = 0
                prev_el = elem.find("PrevRgstns")
                if prev_el is not None:
                    prev_cnt = len(prev_el.findall("PrevRgstn"))

                obas: list[str] = []
                oba_el = elem.find("OthrBuss")
                if oba_el is not None:
                    for ob in oba_el.findall("OthrBus"):
                        dsc = (ob.attrib.get("desc") or "").strip()
                        if dsc:
                            obas.append(dsc)

                # Prefer an NY branch as primary display branch when the rep has multiple branches incl. NY
                primary_br = branch_locs[0] if branch_locs else {}
                for br in branch_locs:
                    if br.get("state") == "NY":
                        primary_br = br
                        break

                primary_firm = firms[0] if firms else {}
                b_states = sorted({b["state"] for b in branch_locs if b.get("state")})
                b_cities = sorted({b["city"].upper() for b in branch_locs if b.get("city")})
                b_zips = sorted({b["zip"][:5] for b in branch_locs if b.get("zip") and len(b["zip"]) >= 5})

                rec = {
                    "crd_number": crd,
                    "first_name": first_nm or None,
                    "middle_name": mid_nm or None,
                    "last_name": last_nm or None,
                    "suffix": suf_nm or None,
                    "alias_names_csv": "; ".join(alias_names) if alias_names else None,
                    "alias_first_last_pipe": "|".join(sorted(alias_keys)) if alias_keys else None,
                    "active_bd_agent_flag": actv_ag,
                    "iapd_profile_url": link or f"https://adviserinfo.sec.gov/individual/summary/{crd}",
                    "primary_firm_crd": primary_firm.get("firm_crd") or None,
                    "primary_firm_name": primary_firm.get("firm_name") or None,
                    "firm_hq_city": primary_firm.get("hq_city") or None,
                    "firm_hq_state": primary_firm.get("hq_state") or None,
                    "primary_branch_street": primary_br.get("street") or None,
                    "primary_branch_city": primary_br.get("city") or None,
                    "primary_branch_state": primary_br.get("state") or None,
                    "primary_branch_postal_code": primary_br.get("zip") or None,
                    "all_branch_states_csv": ",".join(b_states) if b_states else None,
                    "all_branch_cities_csv": ";".join(b_cities[:25]) if b_cities else None,
                    "all_branch_zips_csv": ",".join(b_zips[:25]) if b_zips else None,
                    "approved_ia_states_csv": ",".join(sorted(reg_states)) if reg_states else None,
                    "ny_ia_approved": ny_ia_approved,
                    "current_firms_count": len(firms),
                    "previous_firms_count": prev_cnt,
                    "state_exams_csv": ",".join(sorted(exams)) if exams else None,
                    "designations_csv": "; ".join(designations) if designations else None,
                    "oba_count": len(obas),
                    "oba_descriptions_text": " || ".join(obas)[:12000] if obas else None,
                }
                out_fh.write(json.dumps(rec) + "\n")
                count += 1

                elem.clear()
                if indvls_container is not None:
                    indvls_container.clear()

    return count, report_date


def _stream_parse_iapd_zip_to_jsonl(zip_path: str, out_jsonl: str) -> tuple[int, str]:
    """Stream-parse all IA_Indvl_Feeds*.xml shards inside zip_path into newline-delimited JSON."""
    report_date = ""
    total_count = 0
    with zipfile.ZipFile(zip_path, "r") as zf:
        xml_members = sorted(m for m in zf.namelist() if m.lower().endswith(".xml"))
        if not xml_members:
            raise RuntimeError(f"No .xml member inside {zip_path}: {zf.namelist()}")
        print(f"[sec_iapd] stream-parsing {len(xml_members)} XML shard(s) from {zip_path}", flush=True)
        with open(out_jsonl, "w", encoding="utf-8") as out_fh:
            for idx, member in enumerate(xml_members, start=1):
                with zf.open(member, "r") as raw_xml:
                    shard_cnt, shard_dt = _parse_single_iapd_xml_member(raw_xml, out_fh)
                    total_count += shard_cnt
                    if shard_dt and not report_date:
                        report_date = shard_dt
                print(
                    f"  [sec_iapd] shard {idx}/{len(xml_members)} ({member}): +{shard_cnt:,} -> total {total_count:,}",
                    flush=True,
                )
    print(f"[sec_iapd] finished parsing {total_count:,} individuals (report_date={report_date})", flush=True)
    return total_count, report_date


def _build_sec_iapd_temp_table(con, stage: str, ingested_at_utc: str) -> dict[str, Any]:
    feed_url, manifest_date = _resolve_iapd_indvl_url()
    zip_path = os.path.join(stage, "ia_indvl_feed.xml.zip")
    jsonl_path = os.path.join(stage, "ia_indvl_feed.jsonl")
    nbytes = download_to_file(feed_url, zip_path, timeout=(20, 600), retries=3)
    print(f"[sec_iapd] downloaded {(nbytes or 0) / 1e6:.2f} MB from {feed_url}", flush=True)
    parsed_rows, report_date = _stream_parse_iapd_zip_to_jsonl(zip_path, jsonl_path)
    os.unlink(zip_path)

    safe_jsonl = jsonl_path.replace("'", "''")
    rep_dt = report_date or manifest_date or utc_watermark()
    nyc_zip_pred = _nyc_zip5_sql("substr(regexp_replace(COALESCE(primary_branch_postal_code, ''), '[^0-9]', '', 'g'), 1, 5)")

    con.execute(
        f"""
        CREATE OR REPLACE TEMP TABLE tmp_sec_iapd AS
        WITH raw AS (
            SELECT * FROM read_json(
                '{safe_jsonl}',
                format='newline_delimited',
                columns={{
                    'crd_number': 'VARCHAR',
                    'first_name': 'VARCHAR',
                    'middle_name': 'VARCHAR',
                    'last_name': 'VARCHAR',
                    'suffix': 'VARCHAR',
                    'alias_names_csv': 'VARCHAR',
                    'alias_first_last_pipe': 'VARCHAR',
                    'active_bd_agent_flag': 'BOOLEAN',
                    'iapd_profile_url': 'VARCHAR',
                    'primary_firm_crd': 'VARCHAR',
                    'primary_firm_name': 'VARCHAR',
                    'firm_hq_city': 'VARCHAR',
                    'firm_hq_state': 'VARCHAR',
                    'primary_branch_street': 'VARCHAR',
                    'primary_branch_city': 'VARCHAR',
                    'primary_branch_state': 'VARCHAR',
                    'primary_branch_postal_code': 'VARCHAR',
                    'all_branch_states_csv': 'VARCHAR',
                    'all_branch_cities_csv': 'VARCHAR',
                    'all_branch_zips_csv': 'VARCHAR',
                    'approved_ia_states_csv': 'VARCHAR',
                    'ny_ia_approved': 'BOOLEAN',
                    'current_firms_count': 'INTEGER',
                    'previous_firms_count': 'INTEGER',
                    'state_exams_csv': 'VARCHAR',
                    'designations_csv': 'VARCHAR',
                    'oba_count': 'INTEGER',
                    'oba_descriptions_text': 'VARCHAR'
                }}
            )
        ),
        normed AS (
            SELECT
                trim(crd_number) AS crd_number,
                {_clean_str_sql('first_name')} AS first_name,
                {_clean_str_sql('middle_name')} AS middle_name,
                {_clean_str_sql('last_name')} AS last_name,
                {_clean_str_sql('suffix')} AS suffix,
                NULLIF(trim(concat_ws(' ', {_clean_str_sql('first_name')}, {_clean_str_sql('middle_name')}, {_clean_str_sql('last_name')}, {_clean_str_sql('suffix')})), '') AS full_name,
                {_alpha_token_sql("split_part(trim(COALESCE(first_name, '')), ' ', 1)")} AS first_token_norm,
                {_alpha_token_sql('first_name')} AS first_full_norm,
                {_alpha_token_sql('last_name')} AS last_norm,
                NULLIF(substr( COALESCE({_alpha_token_sql('middle_name')}, ''), 1, 1), '') AS middle_initial,
                alias_names_csv,
                alias_first_last_pipe,
                COALESCE(active_bd_agent_flag, false) AS active_bd_agent_flag,
                iapd_profile_url,
                primary_firm_crd,
                primary_firm_name,
                firm_hq_city,
                firm_hq_state,
                primary_branch_street,
                upper({_clean_str_sql('primary_branch_city')}) AS primary_branch_city,
                upper({_clean_str_sql('primary_branch_state')}) AS primary_branch_state,
                NULLIF(substr(regexp_replace(COALESCE(primary_branch_postal_code, ''), '[^0-9]', '', 'g'), 1, 5), '') AS primary_branch_zip5,
                all_branch_states_csv,
                all_branch_cities_csv,
                all_branch_zips_csv,
                approved_ia_states_csv,
                COALESCE(ny_ia_approved, false) AS ny_ia_approved,
                (
                    upper(COALESCE(primary_branch_state, '')) = 'NY'
                    OR list_contains(string_split(COALESCE(all_branch_states_csv, ''), ','), 'NY')
                ) AS has_ny_branch_office,
                (
                    (
                        upper(COALESCE(primary_branch_state, '')) = 'NY'
                        AND (
                            {nyc_zip_pred}
                            OR upper(COALESCE(primary_branch_city, '')) IN {NYC_CITIES_SQL}
                        )
                    )
                    OR regexp_matches(COALESCE(all_branch_zips_csv, ''), '(^|,)(100[0-9]{{2}}|101[0-9]{{2}}|102[0-9]{{2}}|1030[1-9]|1031[0-4]|104[5-7][0-9]|1100[45]|1110[1-9]|112[0-5][0-9]|113[5-9][0-9]|114[0-5][0-9]|1169[1-7])(,|$)')
                ) AS has_nyc_branch_office,
                current_firms_count,
                previous_firms_count,
                state_exams_csv,
                list_contains(string_split(COALESCE(state_exams_csv, ''), ','), 'S63') AS has_s63,
                list_contains(string_split(COALESCE(state_exams_csv, ''), ','), 'S65') AS has_s65,
                list_contains(string_split(COALESCE(state_exams_csv, ''), ','), 'S66') AS has_s66,
                designations_csv,
                regexp_matches(upper(COALESCE(designations_csv, '')), 'CHARTERED FINANCIAL ANALYST') AS has_cfa,
                regexp_matches(upper(COALESCE(designations_csv, '')), 'CERTIFIED FINANCIAL PLANNER') AS has_cfp,
                regexp_matches(upper(COALESCE(designations_csv, '')), 'PERSONAL FINANCIAL SPECIALIST|CERTIFIED PUBLIC ACCOUNTANT') AS has_cpa_pfs,
                oba_count,
                oba_descriptions_text,
                regexp_matches(upper(COALESCE(oba_descriptions_text, '')), '(REAL ESTATE|REALTOR|REALTY|ASSOCIATE BROKER|LICENSED SALESPERSON)') AS oba_mentions_real_estate,
                regexp_matches(upper(COALESCE(oba_descriptions_text, '')), '(REAL ESTATE (SALESPERSON|AGENT|BROKER|BROKERAGE|LICENSE|SALES|COMMISSION)|REALTOR|ASSOCIATE BROKER|LICENSED REAL ESTATE)') AS oba_mentions_re_agent_or_broker,
                regexp_matches(upper(COALESCE(oba_descriptions_text, '')), '(\\bINSURANCE\\b|\\bANNUIT(Y|IES)\\b|PROPERTY (&|AND|/) CASUALTY|\\bP\\s*&\\s*C\\b|LIFE (&|AND) HEALTH)') AS oba_mentions_insurance,
                regexp_matches(upper(COALESCE(oba_descriptions_text, '')), '(PROPERTY (&|AND|/) CASUALTY|\\bP\\s*&\\s*C\\b|\\bP/C\\b|CASUALTY (INSURANCE|AGENT|BROKER|PRODUCER|LICENSE)|PERSONAL LINES|COMMERCIAL (INSURANCE|LINES)|GENERAL LINES)') AS oba_mentions_pc_insurance,
                regexp_matches(upper(COALESCE(oba_descriptions_text, '')), '(\\bCPA\\b|CERTIFIED PUBLIC ACCOUNTANT|TAX PREPARATION|ACCOUNTING FIRM|ENROLLED AGENT)') AS oba_mentions_cpa_tax,
                regexp_matches(upper(COALESCE(oba_descriptions_text, '')), '(\\bATTORNEY\\b|LAW FIRM|PRACTICE OF LAW|LEGAL SERVICES|\\bESQ\\b)') AS oba_mentions_law,
                '{rep_dt}' AS report_generated_date,
                '{ingested_at_utc}' AS ingested_at_utc
            FROM raw
            WHERE trim(COALESCE(crd_number, '')) <> ''
        )
        SELECT
            crd_number,
            first_name,
            middle_name,
            middle_initial,
            last_name,
            suffix,
            full_name,
            CASE
                WHEN first_token_norm IS NOT NULL AND last_norm IS NOT NULL THEN first_token_norm || ' ' || last_norm
                ELSE NULL
            END AS first_last_norm,
            CASE
                WHEN first_full_norm IS NOT NULL AND first_full_norm <> first_token_norm AND last_norm IS NOT NULL
                    THEN first_full_norm || ' ' || last_norm
                ELSE NULL
            END AS alt_first_last_norm,
            alias_names_csv,
            alias_first_last_pipe,
            active_bd_agent_flag,
            iapd_profile_url,
            primary_firm_crd,
            primary_firm_name,
            firm_hq_city,
            firm_hq_state,
            primary_branch_street,
            primary_branch_city,
            primary_branch_state,
            primary_branch_zip5,
            all_branch_states_csv,
            all_branch_cities_csv,
            all_branch_zips_csv,
            approved_ia_states_csv,
            ny_ia_approved,
            has_ny_branch_office,
            has_nyc_branch_office,
            current_firms_count,
            previous_firms_count,
            state_exams_csv,
            has_s63,
            has_s65,
            has_s66,
            designations_csv,
            has_cfa,
            has_cfp,
            has_cpa_pfs,
            oba_count,
            oba_descriptions_text,
            oba_mentions_real_estate,
            oba_mentions_re_agent_or_broker,
            oba_mentions_insurance,
            oba_mentions_pc_insurance,
            oba_mentions_cpa_tax,
            oba_mentions_law,
            report_generated_date,
            ingested_at_utc
        FROM normed
        QUALIFY row_number() OVER (PARTITION BY crd_number ORDER BY current_firms_count DESC) = 1
        """
    )
    os.unlink(jsonl_path)
    total_rows = con.execute("SELECT count(*) FROM tmp_sec_iapd").fetchone()[0]
    ny_rows = con.execute("SELECT count(*) FROM tmp_sec_iapd WHERE has_ny_branch_office OR ny_ia_approved").fetchone()[0]
    return {"feed_url": feed_url, "report_date": rep_dt, "parsed_rows": parsed_rows, "rows": total_rows, "ny_rows": ny_rows}


# ---------------------------------------------------------------------------
# Stage 2: NY DOS Active Real Estate Salespersons and Brokers (data.ny.gov yg7h-zjbf)
# ---------------------------------------------------------------------------


def _build_ny_real_estate_temp_table(con, stage: str, ingested_at_utc: str) -> dict[str, Any]:
    csv_path = os.path.join(stage, "ny_dos_real_estate.csv")
    nrows_dl = _smart_socrata_csv("data.ny.gov", "yg7h-zjbf", csv_path, page_size=50_000, workers=6)
    print(f"[ny_real_estate] downloaded {nrows_dl:,} rows from data.ny.gov/yg7h-zjbf", flush=True)
    safe_csv = csv_path.replace("'", "''")
    nyc_zip_pred = _nyc_zip5_sql("zip5")

    con.execute(
        f"""
        CREATE OR REPLACE TEMP TABLE tmp_ny_real_estate AS
        WITH raw AS (
            SELECT * FROM read_csv(
                '{safe_csv}',
                all_varchar=true,
                header=true,
                quote='\"',
                escape='\"',
                strict_mode=false,
                null_padding=true,
                ignore_errors=true
            )
        ),
        cleaned AS (
            SELECT
                trim(license_number) AS license_number,
                upper(trim(license_type)) AS license_type,
                upper(trim(license_type)) IN (
                    'REAL ESTATE SALESPERSON',
                    'ASSOCIATE BROKER',
                    'INDIVIDUAL BROKER'
                ) AS is_individual_license,
                {_clean_str_sql('license_holder_name')} AS license_holder_name,
                {_clean_str_sql('business_name')} AS business_name,
                NULLIF(trim(concat_ws(' ', {_clean_str_sql('business_address_1')}, {_clean_str_sql('business_address_2')})), '') AS business_address,
                upper({_clean_str_sql('business_city')}) AS business_city,
                COALESCE(upper({_clean_str_sql('business_state')}), 'NY') AS business_state,
                NULLIF(substr(regexp_replace(COALESCE(business_zip, ''), '[^0-9]', '', 'g'), 1, 5), '') AS zip5,
                NULLIF(upper({_clean_str_sql('county')}), 'NONE') AS county,
                substr(trim(COALESCE(license_expiration_date, '')), 1, 10) AS license_expiration_date,
                -- Strip punctuation from holder name, extract optional generational suffix at end, then split tokens
                regexp_extract(
                    trim(regexp_replace(upper(COALESCE(license_holder_name, '')), '[^A-Z0-9 ]+', ' ', 'g')),
                    '\\s+(JR|SR|II|III|IV)$',
                    1
                ) AS extracted_suffix,
                string_split(
                    trim(regexp_replace(
                        regexp_replace(upper(COALESCE(license_holder_name, '')), '[^A-Z ]+', ' ', 'g'),
                        '\\s+(JR|SR|II|III|IV)$',
                        ''
                    )),
                    ' '
                ) AS raw_toks
            FROM raw
            WHERE trim(COALESCE(license_number, '')) <> ''
        ),
        tok_filtered AS (
            SELECT
                *,
                list_filter(raw_toks, x -> length(trim(x)) > 0) AS toks
            FROM cleaned
        ),
        parsed AS (
            SELECT
                'ny_dos_re:' || license_number AS license_uid,
                license_number,
                license_type,
                is_individual_license,
                license_holder_name,
                CASE WHEN is_individual_license AND len(toks) >= 2 THEN toks[2] ELSE NULL END AS first_name,
                CASE
                    WHEN is_individual_license AND len(toks) >= 3 THEN array_to_string(list_slice(toks, 3, len(toks)), ' ')
                    ELSE NULL
                END AS middle_name,
                CASE
                    WHEN is_individual_license AND len(toks) >= 3 THEN substr(toks[3], 1, 1)
                    ELSE NULL
                END AS middle_initial,
                CASE WHEN is_individual_license AND len(toks) >= 1 THEN toks[1] ELSE NULL END AS last_name,
                NULLIF(extracted_suffix, '') AS suffix,
                -- Primary blocking key: FIRST_TOKEN LAST_TOKEN (NY DOS format is LAST FIRST [MIDDLE])
                CASE
                    WHEN is_individual_license AND len(toks) >= 2
                        THEN regexp_replace(toks[2], '[^A-Z]+', '', 'g') || ' ' || regexp_replace(toks[1], '[^A-Z]+', '', 'g')
                    ELSE NULL
                END AS first_last_norm,
                -- Alt key 1: compound surname (e.g. DE LA CRUZ MARIA -> MARIA DELACRUZ; BUSTAMANTE NORIEGA KENIA -> KENIA BUSTAMANTENORIEGA)
                CASE
                    WHEN is_individual_license AND len(toks) >= 3 AND length(toks[len(toks)]) >= 2
                        THEN toks[len(toks)] || ' ' || array_to_string(list_slice(toks, 1, len(toks) - 1), '')
                    ELSE NULL
                END AS alt_compound_surname_first_last_norm,
                -- Alt key 2: compound 2-part given name (e.g. CHO SUNG GOO -> SUNGGOO CHO)
                CASE
                    WHEN is_individual_license AND len(toks) = 3 AND length(toks[3]) >= 2
                        THEN (toks[2] || toks[3]) || ' ' || toks[1]
                    ELSE NULL
                END AS alt_compound_given_first_last_norm,
                business_name,
                business_address,
                business_city,
                business_state,
                zip5 AS postal_code,
                county,
                (
                    COALESCE(county, '') IN {NYC_COUNTIES_SQL}
                    OR (
                        COALESCE(business_state, 'NY') = 'NY'
                        AND (
                            {nyc_zip_pred}
                            OR COALESCE(business_city, '') IN {NYC_CITIES_SQL}
                        )
                    )
                ) AS is_nyc,
                CASE
                    WHEN COALESCE(county, '') = 'NEW YORK' THEN 'MANHATTAN'
                    WHEN COALESCE(county, '') = 'KINGS' THEN 'BROOKLYN'
                    WHEN COALESCE(county, '') = 'QUEENS' THEN 'QUEENS'
                    WHEN COALESCE(county, '') = 'BRONX' THEN 'BRONX'
                    WHEN COALESCE(county, '') = 'RICHMOND' THEN 'STATEN ISLAND'
                    WHEN TRY_CAST(zip5 AS INTEGER) BETWEEN 10001 AND 10292 THEN 'MANHATTAN'
                    WHEN TRY_CAST(zip5 AS INTEGER) BETWEEN 10451 AND 10475 THEN 'BRONX'
                    WHEN TRY_CAST(zip5 AS INTEGER) BETWEEN 10301 AND 10314 THEN 'STATEN ISLAND'
                    WHEN TRY_CAST(zip5 AS INTEGER) BETWEEN 11201 AND 11256 THEN 'BROOKLYN'
                    WHEN (
                        TRY_CAST(zip5 AS INTEGER) IN (11004, 11005)
                        OR TRY_CAST(zip5 AS INTEGER) BETWEEN 11101 AND 11109
                        OR TRY_CAST(zip5 AS INTEGER) BETWEEN 11351 AND 11451
                        OR TRY_CAST(zip5 AS INTEGER) BETWEEN 11691 AND 11697
                    ) THEN 'QUEENS'
                    ELSE NULL
                END AS nyc_borough,
                license_expiration_date,
                'ACTIVE' AS license_status,
                'data.ny.gov:yg7h-zjbf' AS source_feed,
                '{ingested_at_utc}' AS ingested_at_utc
            FROM tok_filtered
        )
        SELECT *
        FROM parsed
        QUALIFY row_number() OVER (
            PARTITION BY license_uid
            ORDER BY license_expiration_date DESC NULLS LAST
        ) = 1
        """
    )
    os.unlink(csv_path)
    tot = con.execute("SELECT count(*) FROM tmp_ny_real_estate").fetchone()[0]
    ind = con.execute("SELECT count(*) FROM tmp_ny_real_estate WHERE is_individual_license").fetchone()[0]
    nyc_ind = con.execute("SELECT count(*) FROM tmp_ny_real_estate WHERE is_individual_license AND is_nyc").fetchone()[0]
    return {"rows": tot, "individual_rows": ind, "nyc_individual_rows": nyc_ind}


# ---------------------------------------------------------------------------
# Stage 2B: Multi-State Real Estate Licensees (29 Jurisdictions across US + DC)
# ---------------------------------------------------------------------------


def _ingest_base_9_real_estate_branches(con, stage: str, ingested_at_utc: str, _register_branch) -> None:
    """Ingest and standardize the original 9 official bulk Real Estate Licensee rosters:
    CA (DRE CurrList.zip), FL (DBPR 2501 + 2502), TX (TREC s7ft-44qi), NY (DOS yg7h-zjbf),
    IL (IDFPR pzzh-kp68), VA (DPOR 0225/0226 active TSVs), CO (DORA 4zse-6bnw),
    CT (DCP ngch-56tr + 6tja-6vdt), and DE (pjnv-eaih)."""
    import httpx

    # 1. New York (reuse already-built/hydrated tmp_ny_real_estate)
    _register_branch(
        "NY",
        f"""
        SELECT
            'ny_re:' || license_number AS license_uid,
            'NY' AS licensing_state,
            license_number,
            license_type,
            CASE
                WHEN license_type = 'INDIVIDUAL BROKER' THEN 'BROKER'
                WHEN license_type = 'ASSOCIATE BROKER' THEN 'ASSOCIATE_BROKER'
                WHEN license_type = 'REAL ESTATE SALESPERSON' THEN 'SALESPERSON'
                ELSE 'BROKERAGE_ENTITY'
            END AS license_role,
            is_individual_license,
            true AS is_active,
            'ACTIVE' AS license_status,
            license_holder_name AS full_name,
            first_name,
            middle_name,
            middle_initial,
            last_name,
            suffix,
            first_last_norm,
            COALESCE(alt_compound_surname_first_last_norm, alt_compound_given_first_last_norm) AS alt_first_last_norm,
            business_name AS brokerage_or_business_name,
            NULL::VARCHAR AS email_address,
            business_address AS address,
            business_city AS city,
            business_state AS state,
            postal_code,
            county,
            is_nyc,
            nyc_borough,
            NULL::VARCHAR AS issue_date,
            license_expiration_date AS expiration_date,
            source_feed,
            '{ingested_at_utc}' AS ingested_at_utc
        FROM tmp_ny_real_estate
        """,
    )

    # 2. California DRE (CurrList.zip -> CurrList.csv)
    ca_zip = os.path.join(stage, "ca_dre_currlist.zip")
    ca_utf8 = os.path.join(stage, "ca_dre_currlist_utf8.csv")
    try:
        nb_ca = download_to_file(CA_DRE_CURRLIST_ZIP_URL, ca_zip, timeout=(20, 600), retries=3)
        print(f"[multi_state_re:CA] downloaded {(nb_ca or 0) / 1e6:.2f} MB from {CA_DRE_CURRLIST_ZIP_URL}", flush=True)
        with zipfile.ZipFile(ca_zip, "r") as zf:
            csv_members = [m for m in zf.namelist() if m.lower().endswith(".csv")]
            if not csv_members:
                raise RuntimeError(f"No CSV member inside CA DRE zip: {zf.namelist()}")
            with zf.open(csv_members[0], "r") as raw_b, open(ca_utf8, "wb") as out_b:
                while True:
                    blk = raw_b.read(4 * 1024 * 1024)
                    if not blk:
                        break
                    out_b.write(blk.decode("latin-1", errors="replace").encode("utf-8"))
        os.unlink(ca_zip)
        safe_ca = ca_utf8.replace("'", "''")
        _register_branch(
            "CA",
            f"""
            WITH raw AS (
                SELECT * FROM read_csv(
                    '{safe_ca}',
                    all_varchar=true,
                    header=true,
                    quote='\"',
                    escape='\"',
                    strict_mode=false,
                    null_padding=true,
                    ignore_errors=true
                )
            ),
            prep AS (
                SELECT
                    trim(lic_number) AS license_number,
                    {_clean_str_sql('lic_type')} AS license_type,
                    upper(trim(COALESCE(lic_type, ''))) IN ('BROKER', 'SALESPERSON') AS is_ind,
                    upper({_clean_str_sql('lic_status')}) AS status_u,
                    {_clean_str_sql('lastname_primary')} AS ln_raw,
                    {_clean_str_sql('firstname_secondary')} AS fn_sec_raw,
                    list_filter(
                        string_split(trim(regexp_replace(upper(COALESCE(firstname_secondary, '')), '[^A-Z ]+', ' ', 'g')), ' '),
                        x -> length(trim(x)) > 0
                    ) AS fn_toks,
                    {_clean_str_sql('name_suffix')} AS suffix,
                    {_clean_str_sql('related_lastname_primary')} AS rel_ln,
                    {_clean_str_sql('related_firstname_secondary')} AS rel_fn,
                    NULLIF(trim(concat_ws(' ', {_clean_str_sql('address_1')}, {_clean_str_sql('address_2')})), '') AS address,
                    upper({_clean_str_sql('city')}) AS city,
                    COALESCE(upper({_clean_str_sql('state')}), 'CA') AS state,
                    NULLIF(substr(regexp_replace(COALESCE(zip_code, ''), '[^0-9]', '', 'g'), 1, 5), '') AS zip5,
                    upper({_clean_str_sql('county_name')}) AS county,
                    CASE
                        WHEN length(regexp_replace(COALESCE(original_date_of_license, ''), '[^0-9]', '', 'g')) = 8
                            THEN substr(original_date_of_license, 1, 4) || '-' || substr(original_date_of_license, 5, 2) || '-' || substr(original_date_of_license, 7, 2)
                        ELSE NULL
                    END AS issue_date,
                    CASE
                        WHEN length(regexp_replace(COALESCE(lic_expiration_date, ''), '[^0-9]', '', 'g')) = 8
                            THEN substr(lic_expiration_date, 1, 4) || '-' || substr(lic_expiration_date, 5, 2) || '-' || substr(lic_expiration_date, 7, 2)
                        ELSE NULL
                    END AS expiration_date
                FROM raw
                WHERE trim(COALESCE(lic_number, '')) <> ''
            )
            SELECT
                'ca_re:' || license_number AS license_uid,
                'CA' AS licensing_state,
                license_number,
                license_type,
                CASE
                    WHEN upper(COALESCE(license_type, '')) = 'BROKER' THEN 'BROKER'
                    WHEN upper(COALESCE(license_type, '')) = 'SALESPERSON' THEN 'SALESPERSON'
                    ELSE 'BROKERAGE_ENTITY'
                END AS license_role,
                is_ind AS is_individual_license,
                regexp_matches(COALESCE(status_u, ''), '^LICENSED') AS is_active,
                COALESCE(status_u, 'UNKNOWN') AS license_status,
                CASE
                    WHEN is_ind THEN NULLIF(trim(concat_ws(' ', fn_sec_raw, ln_raw, suffix)), '')
                    ELSE ln_raw
                END AS full_name,
                CASE WHEN is_ind AND len(fn_toks) >= 1 THEN fn_toks[1] ELSE NULL END AS first_name,
                CASE WHEN is_ind AND len(fn_toks) >= 2 THEN array_to_string(list_slice(fn_toks, 2, len(fn_toks)), ' ') ELSE NULL END AS middle_name,
                CASE WHEN is_ind AND len(fn_toks) >= 2 THEN substr(fn_toks[2], 1, 1) ELSE NULL END AS middle_initial,
                CASE WHEN is_ind THEN upper(ln_raw) ELSE NULL END AS last_name,
                upper(suffix) AS suffix,
                CASE
                    WHEN is_ind AND len(fn_toks) >= 1 AND {_alpha_token_sql('ln_raw')} IS NOT NULL
                        THEN fn_toks[1] || ' ' || {_alpha_token_sql('ln_raw')}
                    ELSE NULL
                END AS first_last_norm,
                CASE
                    WHEN is_ind AND len(fn_toks) >= 2 AND {_alpha_token_sql('ln_raw')} IS NOT NULL
                        THEN array_to_string(fn_toks, '') || ' ' || {_alpha_token_sql('ln_raw')}
                    ELSE NULL
                END AS alt_first_last_norm,
                CASE
                    WHEN is_ind THEN NULLIF(trim(concat_ws(' ', rel_fn, rel_ln)), '')
                    ELSE ln_raw
                END AS brokerage_or_business_name,
                NULL::VARCHAR AS email_address,
                address,
                city,
                state,
                zip5 AS postal_code,
                county,
                false AS is_nyc,
                NULL::VARCHAR AS nyc_borough,
                issue_date,
                expiration_date,
                'dre.ca.gov:CurrList.zip' AS source_feed,
                '{ingested_at_utc}' AS ingested_at_utc
            FROM prep
            QUALIFY row_number() OVER (PARTITION BY license_number ORDER BY expiration_date DESC NULLS LAST) = 1
            """,
        )
    except Exception as exc:  # noqa: BLE001
        print(f"WARN [multi_state_re:CA] failed: {exc}", flush=True)
    finally:
        for p in (ca_zip, ca_utf8):
            if os.path.exists(p):
                os.unlink(p)

    # 3. Florida DBPR (REALESTATE2501LICENSE_1.csv + RealEstateCorpLicense.csv, 21 headerless cols)
    fl_utf8_files: list[str] = []
    try:
        for idx, fl_url in enumerate((FL_DBPR_RE_INDIV_URL, FL_DBPR_RE_CORP_URL)):
            raw_p = os.path.join(stage, f"fl_re_{idx}_raw.csv")
            utf8_p = os.path.join(stage, f"fl_re_{idx}_utf8.csv")
            nb_fl = download_to_file(fl_url, raw_p, timeout=(20, 600), retries=3)
            print(f"[multi_state_re:FL] downloaded {(nb_fl or 0) / 1e6:.2f} MB from {fl_url}", flush=True)
            with (
                open(raw_p, "r", encoding="latin-1", errors="replace") as sfh,
                open(utf8_p, "w", encoding="utf-8") as dfh,
            ):
                shutil.copyfileobj(sfh, dfh, length=4 * 1024 * 1024)
            os.unlink(raw_p)
            fl_utf8_files.append(utf8_p)

        fl_paths_sql = "[" + ", ".join("'" + p.replace("'", "''") + "'" for p in fl_utf8_files) + "]"
        fl_cols_sql = ", ".join(f"'c{i}': 'VARCHAR'" for i in range(21))
        _register_branch(
            "FL",
            f"""
            WITH raw AS (
                SELECT * FROM read_csv(
                    {fl_paths_sql},
                    header=false,
                    all_varchar=true,
                    auto_detect=false,
                    sep=',',
                    quote='\"',
                    escape='\"',
                    null_padding=true,
                    strict_mode=false,
                    ignore_errors=true,
                    columns={{{fl_cols_sql}}}
                )
            ),
            prep AS (
                SELECT
                    COALESCE(NULLIF(trim(c17), ''), NULLIF(trim(c11), '')) AS license_number,
                    {_clean_str_sql('c3')} AS license_type,
                    regexp_matches(upper(trim(COALESCE(c3, ''))), '^(BK|BL|SL)\\b') AS is_ind,
                    upper(trim(COALESCE(c12, ''))) AS st1,
                    upper(trim(COALESCE(c13, ''))) AS st2,
                    {_clean_str_sql('c1')} AS raw_name,
                    {_clean_str_sql("split_part(COALESCE(c1, ''), ',', 1)")} AS ln_part,
                    list_filter(
                        string_split(
                            trim(regexp_replace(
                                regexp_replace(upper(split_part(COALESCE(c1, ''), ',', 2)), '[^A-Z ]+', ' ', 'g'),
                                '\\s+(JR|SR|II|III|IV)$',
                                ''
                            )),
                            ' '
                        ),
                        x -> length(trim(x)) > 0
                    ) AS fn_toks,
                    regexp_extract(upper(split_part(COALESCE(c1, ''), ',', 2)), '\\s+(JR|SR|II|III|IV)$', 1) AS ext_suf,
                    COALESCE({_clean_str_sql('c19')}, {_clean_str_sql('c2')}) AS brokerage_name,
                    NULLIF(trim(concat_ws(' ', {_clean_str_sql('c4')}, {_clean_str_sql('c5')}, {_clean_str_sql('c6')})), '') AS address,
                    upper({_clean_str_sql('c7')}) AS city,
                    COALESCE(upper({_clean_str_sql('c8')}), 'FL') AS state,
                    NULLIF(substr(regexp_replace(COALESCE(c9, ''), '[^0-9]', '', 'g'), 1, 5), '') AS zip5,
                    upper({_clean_str_sql('c10')}) AS county,
                    COALESCE(strftime(try_strptime(trim(COALESCE(c14, '')), '%d-%b-%y'), '%Y-%m-%d'), NULLIF(trim(c14), '')) AS issue_date,
                    COALESCE(strftime(try_strptime(trim(COALESCE(c16, '')), '%d-%b-%y'), '%Y-%m-%d'), NULLIF(trim(c16), '')) AS expiration_date
                FROM raw
                WHERE COALESCE(NULLIF(trim(c17), ''), NULLIF(trim(c11), '')) IS NOT NULL
            )
            SELECT
                'fl_re:' || license_number AS license_uid,
                'FL' AS licensing_state,
                license_number,
                license_type,
                CASE
                    WHEN regexp_matches(upper(COALESCE(license_type, '')), '^BK\\b') THEN 'BROKER'
                    WHEN regexp_matches(upper(COALESCE(license_type, '')), '^BL\\b') THEN 'ASSOCIATE_BROKER'
                    WHEN regexp_matches(upper(COALESCE(license_type, '')), '^SL\\b') THEN 'SALESPERSON'
                    ELSE 'BROKERAGE_ENTITY'
                END AS license_role,
                is_ind AS is_individual_license,
                (st1 = 'CURRENT' AND st2 = 'ACTIVE') AS is_active,
                NULLIF(concat_ws('_', NULLIF(st1, ''), NULLIF(st2, '')), '') AS license_status,
                CASE
                    WHEN is_ind AND len(fn_toks) >= 1
                        THEN NULLIF(trim(concat_ws(' ', array_to_string(fn_toks, ' '), upper(ln_part), NULLIF(ext_suf, ''))), '')
                    ELSE raw_name
                END AS full_name,
                CASE WHEN is_ind AND len(fn_toks) >= 1 THEN fn_toks[1] ELSE NULL END AS first_name,
                CASE WHEN is_ind AND len(fn_toks) >= 2 THEN array_to_string(list_slice(fn_toks, 2, len(fn_toks)), ' ') ELSE NULL END AS middle_name,
                CASE WHEN is_ind AND len(fn_toks) >= 2 THEN substr(fn_toks[2], 1, 1) ELSE NULL END AS middle_initial,
                CASE WHEN is_ind THEN upper(ln_part) ELSE NULL END AS last_name,
                NULLIF(ext_suf, '') AS suffix,
                CASE
                    WHEN is_ind AND len(fn_toks) >= 1 AND {_alpha_token_sql('ln_part')} IS NOT NULL
                        THEN fn_toks[1] || ' ' || {_alpha_token_sql('ln_part')}
                    ELSE NULL
                END AS first_last_norm,
                CASE
                    WHEN is_ind AND strpos(COALESCE(ln_part, ''), ' ') > 0 AND len(fn_toks) >= 1
                        THEN fn_toks[1] || ' ' || {_alpha_token_sql("split_part(ln_part, ' ', 1)")}
                    ELSE NULL
                END AS alt_first_last_norm,
                CASE WHEN is_ind THEN brokerage_name ELSE raw_name END AS brokerage_or_business_name,
                NULL::VARCHAR AS email_address,
                address,
                city,
                state,
                zip5 AS postal_code,
                county,
                false AS is_nyc,
                NULL::VARCHAR AS nyc_borough,
                issue_date,
                expiration_date,
                'myfloridalicense.com:REALESTATE2501' AS source_feed,
                '{ingested_at_utc}' AS ingested_at_utc
            FROM prep
            QUALIFY row_number() OVER (PARTITION BY license_number ORDER BY is_active DESC, expiration_date DESC NULLS LAST) = 1
            """,
        )
    except Exception as exc:  # noqa: BLE001
        print(f"WARN [multi_state_re:FL] failed: {exc}", flush=True)
    finally:
        for p in fl_utf8_files:
            if os.path.exists(p):
                os.unlink(p)

    # 4. Texas TREC (data.texas.gov s7ft-44qi)
    tx_re_csv = os.path.join(stage, "tx_trec_re.csv")
    try:
        nrows_tx = _smart_socrata_csv("data.texas.gov", "s7ft-44qi", tx_re_csv, page_size=50_000, workers=6)
        print(f"[multi_state_re:TX] downloaded {nrows_tx:,} rows from data.texas.gov/s7ft-44qi", flush=True)
        safe_tx = tx_re_csv.replace("'", "''")
        _register_branch(
            "TX",
            f"""
            WITH raw AS (
                SELECT * FROM read_csv(
                    '{safe_tx}',
                    all_varchar=true,
                    header=true,
                    quote='\"',
                    escape='\"',
                    strict_mode=false,
                    null_padding=true,
                    ignore_errors=true
                )
            ),
            prep AS (
                SELECT
                    trim(license_number) AS license_number,
                    {_clean_str_sql('license_type')} AS license_type,
                    NOT regexp_matches(upper(COALESCE(license_type, '')), 'COMPANY|LLC|CORPORATION') AS is_ind,
                    upper({_clean_str_sql('status')}) AS status_u,
                    {_clean_str_sql('full_name')} AS full_nm,
                    upper({_clean_str_sql('first_name')}) AS fn,
                    upper({_clean_str_sql('middle_name')}) AS mn,
                    upper({_clean_str_sql('last_name')}) AS ln,
                    upper({_clean_str_sql('suffix')}) AS suf,
                    {_clean_str_sql('related_license_full_name')} AS rel_broker,
                    upper({_clean_str_sql('county')}) AS county,
                    COALESCE(strftime(try_strptime(trim(COALESCE(original_license_date, '')), '%m/%d/%Y'), '%Y-%m-%d'), NULLIF(trim(original_license_date), '')) AS issue_date,
                    COALESCE(strftime(try_strptime(trim(COALESCE(license_expiration_date, '')), '%m/%d/%Y'), '%Y-%m-%d'), NULLIF(trim(license_expiration_date), '')) AS expiration_date
                FROM raw
                WHERE trim(COALESCE(license_number, '')) <> ''
            )
            SELECT
                'tx_re:' || license_number AS license_uid,
                'TX' AS licensing_state,
                license_number,
                license_type,
                CASE
                    WHEN regexp_matches(upper(COALESCE(license_type, '')), 'COMPANY') THEN 'BROKERAGE_ENTITY'
                    WHEN regexp_matches(upper(COALESCE(license_type, '')), 'BROKER') THEN 'BROKER'
                    ELSE 'SALESPERSON'
                END AS license_role,
                (is_ind AND fn IS NOT NULL AND ln IS NOT NULL) AS is_individual_license,
                (COALESCE(status_u, '') = 'ACTIVE') AS is_active,
                COALESCE(status_u, 'UNKNOWN') AS license_status,
                COALESCE(NULLIF(trim(concat_ws(' ', fn, mn, ln, suf)), ''), full_nm) AS full_name,
                CASE WHEN is_ind THEN fn ELSE NULL END AS first_name,
                CASE WHEN is_ind THEN mn ELSE NULL END AS middle_name,
                CASE WHEN is_ind AND mn IS NOT NULL THEN NULLIF(substr({_alpha_token_sql('mn')}, 1, 1), '') ELSE NULL END AS middle_initial,
                CASE WHEN is_ind THEN ln ELSE NULL END AS last_name,
                suf AS suffix,
                CASE
                    WHEN is_ind AND {_alpha_token_sql("split_part(COALESCE(fn, ''), ' ', 1)")} IS NOT NULL AND {_alpha_token_sql('ln')} IS NOT NULL
                        THEN {_alpha_token_sql("split_part(COALESCE(fn, ''), ' ', 1)")} || ' ' || {_alpha_token_sql('ln')}
                    ELSE NULL
                END AS first_last_norm,
                CASE
                    WHEN is_ind AND strpos(COALESCE(ln, ''), ' ') > 0 AND {_alpha_token_sql("split_part(COALESCE(fn, ''), ' ', 1)")} IS NOT NULL
                        THEN {_alpha_token_sql("split_part(COALESCE(fn, ''), ' ', 1)")} || ' ' || {_alpha_token_sql("split_part(ln, ' ', 1)")}
                    ELSE NULL
                END AS alt_first_last_norm,
                CASE WHEN is_ind THEN rel_broker ELSE full_nm END AS brokerage_or_business_name,
                NULL::VARCHAR AS email_address,
                NULL::VARCHAR AS address,
                NULL::VARCHAR AS city,
                'TX' AS state,
                NULL::VARCHAR AS postal_code,
                county,
                false AS is_nyc,
                NULL::VARCHAR AS nyc_borough,
                issue_date,
                expiration_date,
                'data.texas.gov:s7ft-44qi' AS source_feed,
                '{ingested_at_utc}' AS ingested_at_utc
            FROM prep
            QUALIFY row_number() OVER (PARTITION BY license_number ORDER BY is_active DESC, expiration_date DESC NULLS LAST) = 1
            """,
        )
    except Exception as exc:  # noqa: BLE001
        print(f"WARN [multi_state_re:TX] failed: {exc}", flush=True)
    finally:
        if os.path.exists(tx_re_csv):
            os.unlink(tx_re_csv)

    # 5. Illinois IDFPR Active Real Estate & Leasing Licenses (illinois-edp pzzh-kp68)
    il_re_raw_csv = os.path.join(stage, "il_idfpr_re_raw.csv")
    il_re_csv = os.path.join(stage, "il_idfpr_re.csv")
    try:
        import csv as _pycsv

        il_where = "upper(license_status)='ACTIVE' AND (upper(description) like '%REAL ESTATE%' OR upper(description) like '%LEASING AGENT%')"
        nrows_il = _smart_socrata_csv("illinois-edp.data.socrata.com", "pzzh-kp68", il_re_raw_csv, where=il_where, page_size=50_000, workers=6)
        print(f"[multi_state_re:IL] downloaded {nrows_il:,} active rows from illinois-edp/pzzh-kp68", flush=True)
        # Re-serialize via stdlib csv to normalize embedded newlines / ragged quotes before DuckDB scan
        with (
            open(il_re_raw_csv, "r", encoding="utf-8", errors="replace", newline="") as rfh,
            open(il_re_csv, "w", encoding="utf-8", newline="") as wfh,
        ):
            rdr = _pycsv.reader(rfh)
            wtr = _pycsv.writer(wfh, quoting=_pycsv.QUOTE_MINIMAL)
            header = next(rdr, None)
            if header:
                ncols = len(header)
                wtr.writerow(header)
                for row in rdr:
                    if len(row) == ncols:
                        wtr.writerow([c.replace("\r", " ").replace("\n", " ") for c in row])
                    elif len(row) > ncols:
                        wtr.writerow([c.replace("\r", " ").replace("\n", " ") for c in row[:ncols]])
                    elif row:
                        wtr.writerow([c.replace("\r", " ").replace("\n", " ") for c in row] + [""] * (ncols - len(row)))
        os.unlink(il_re_raw_csv)
        safe_il = il_re_csv.replace("'", "''")
        _register_branch(
            "IL",
            f"""
            WITH raw AS (
                SELECT * FROM read_csv(
                    '{safe_il}',
                    all_varchar=true,
                    header=true,
                    quote='\"',
                    escape='\"',
                    strict_mode=false,
                    null_padding=true,
                    ignore_errors=true
                )
            ),
            prep AS (
                SELECT
                    trim(license_number) AS license_number,
                    upper({_clean_str_sql('description')}) AS license_type,
                    (upper(trim(COALESCE(business, 'N'))) <> 'Y' AND trim(COALESCE(first_name, '')) <> '' AND trim(COALESCE(last_name, '')) <> '') AS is_ind,
                    upper({_clean_str_sql('license_status')}) AS status_u,
                    upper({_clean_str_sql('first_name')}) AS fn,
                    upper({_clean_str_sql('middle')}) AS mn,
                    upper({_clean_str_sql('last_name')}) AS ln,
                    upper({_clean_str_sql('suffix')}) AS suf,
                    COALESCE({_clean_str_sql('businessdba')}, {_clean_str_sql('business_name')}) AS biz_nm,
                    upper({_clean_str_sql('city')}) AS city,
                    COALESCE(upper({_clean_str_sql('state')}), 'IL') AS state,
                    NULLIF(substr(regexp_replace(COALESCE(zip, ''), '[^0-9]', '', 'g'), 1, 5), '') AS zip5,
                    upper({_clean_str_sql('county')}) AS county,
                    COALESCE(strftime(try_strptime(trim(COALESCE(original_issue_date, '')), '%m/%d/%Y'), '%Y-%m-%d'), NULLIF(trim(original_issue_date), '')) AS issue_date,
                    COALESCE(strftime(try_strptime(trim(COALESCE(expiration_date, '')), '%m/%d/%Y'), '%Y-%m-%d'), NULLIF(trim(expiration_date), '')) AS expiration_date
                FROM raw
                WHERE trim(COALESCE(license_number, '')) <> ''
                  AND NOT regexp_matches(upper(COALESCE(description, '')), 'APPRAIS|SCHOOL|INSTRUCTOR|BRANCH')
            )
            SELECT
                'il_re:' || license_number AS license_uid,
                'IL' AS licensing_state,
                license_number,
                license_type,
                CASE
                    WHEN NOT is_ind THEN 'BROKERAGE_ENTITY'
                    WHEN regexp_matches(COALESCE(license_type, ''), 'MANAGING BROKER') THEN 'BROKER'
                    WHEN regexp_matches(COALESCE(license_type, ''), 'LEASING AGENT') THEN 'LEASING_AGENT'
                    WHEN regexp_matches(COALESCE(license_type, ''), 'BROKER') THEN 'ASSOCIATE_BROKER'
                    ELSE 'SALESPERSON'
                END AS license_role,
                is_ind AS is_individual_license,
                (COALESCE(status_u, '') = 'ACTIVE') AS is_active,
                COALESCE(status_u, 'ACTIVE') AS license_status,
                CASE WHEN is_ind THEN NULLIF(trim(concat_ws(' ', fn, mn, ln, suf)), '') ELSE biz_nm END AS full_name,
                CASE WHEN is_ind THEN fn ELSE NULL END AS first_name,
                CASE WHEN is_ind THEN mn ELSE NULL END AS middle_name,
                CASE WHEN is_ind AND mn IS NOT NULL THEN NULLIF(substr({_alpha_token_sql('mn')}, 1, 1), '') ELSE NULL END AS middle_initial,
                CASE WHEN is_ind THEN ln ELSE NULL END AS last_name,
                suf AS suffix,
                CASE
                    WHEN is_ind AND {_alpha_token_sql("split_part(COALESCE(fn, ''), ' ', 1)")} IS NOT NULL AND {_alpha_token_sql('ln')} IS NOT NULL
                        THEN {_alpha_token_sql("split_part(COALESCE(fn, ''), ' ', 1)")} || ' ' || {_alpha_token_sql('ln')}
                    ELSE NULL
                END AS first_last_norm,
                NULL::VARCHAR AS alt_first_last_norm,
                biz_nm AS brokerage_or_business_name,
                NULL::VARCHAR AS email_address,
                NULL::VARCHAR AS address,
                city,
                state,
                zip5 AS postal_code,
                county,
                false AS is_nyc,
                NULL::VARCHAR AS nyc_borough,
                issue_date,
                expiration_date,
                'illinois-edp:pzzh-kp68' AS source_feed,
                '{ingested_at_utc}' AS ingested_at_utc
            FROM prep
            QUALIFY row_number() OVER (PARTITION BY license_number ORDER BY expiration_date DESC NULLS LAST) = 1
            """,
        )
    except Exception as exc:  # noqa: BLE001
        print(f"WARN [multi_state_re:IL] failed: {exc}", flush=True)
    finally:
        for p_il in (il_re_raw_csv, il_re_csv):
            if os.path.exists(p_il):
                os.unlink(p_il)

    # 6. Virginia DPOR Active Real Estate Brokers, Salespersons & Firms (0225*_act.txt + 0226*__crnt.txt)
    va_utf8_files: list[str] = []
    try:
        with httpx.Client(timeout=30.0, headers={"User-Agent": BROWSER_UA}, follow_redirects=True) as client:
            r_va = client.get(VA_DPOR_LISTS_URL)
            r_va.raise_for_status()
            va_hrefs = sorted(
                set(
                    re.findall(
                        r'href=["\']([^"\']*(?:0225[a-z]*_act|0226[a-z]*__crnt)\.txt)["\']',
                        r_va.text,
                        flags=re.I,
                    )
                )
            )
        if not va_hrefs:
            raise RuntimeError("No 0225*_act.txt / 0226*__crnt.txt links found on VA DPOR RegulantLists")
        for idx, h in enumerate(va_hrefs):
            u_va = h if h.startswith("http") else (VA_DPOR_BASE_URL + "/" + h.lstrip("/"))
            raw_p = os.path.join(stage, f"va_re_{idx}_raw.txt")
            utf8_p = os.path.join(stage, f"va_re_{idx}_utf8.txt")
            download_to_file(u_va, raw_p, timeout=(20, 180), retries=3)
            with (
                open(raw_p, "r", encoding="latin-1", errors="replace") as sfh,
                open(utf8_p, "w", encoding="utf-8") as dfh,
            ):
                shutil.copyfileobj(sfh, dfh, length=2 * 1024 * 1024)
            os.unlink(raw_p)
            va_utf8_files.append(utf8_p)

        va_paths_sql = "[" + ", ".join("'" + p.replace("'", "''") + "'" for p in va_utf8_files) + "]"
        _register_branch(
            "VA",
            f"""
            WITH raw AS (
                SELECT * FROM read_csv(
                    {va_paths_sql},
                    all_varchar=true,
                    header=true,
                    delim='\\t',
                    quote='',
                    escape='',
                    strict_mode=false,
                    null_padding=true,
                    ignore_errors=true
                )
            ),
            prep AS (
                SELECT
                    concat_ws('', trim(COALESCE("BOARD", '')), trim(COALESCE("OCCUPATION", '')), trim(COALESCE("CERTIFICATE #", ''))) AS license_number,
                    upper({_clean_str_sql('"LICENSE RANK"')}) AS rank_code,
                    trim(COALESCE("INDIVIDUAL NAME", '')) <> '' AS is_ind,
                    {_clean_str_sql('"INDIVIDUAL NAME"')} AS ind_nm,
                    {_clean_str_sql('"BUSINESS NAME"')} AS biz_nm,
                    regexp_extract(
                        trim(regexp_replace(upper(COALESCE("INDIVIDUAL NAME", '')), '[^A-Z0-9 ]+', ' ', 'g')),
                        '\\s+(JR|SR|II|III|IV)$',
                        1
                    ) AS ext_suf,
                    list_filter(
                        string_split(
                            trim(regexp_replace(
                                regexp_replace(upper(COALESCE("INDIVIDUAL NAME", '')), '[^A-Z ]+', ' ', 'g'),
                                '\\s+(JR|SR|II|III|IV)$',
                                ''
                            )),
                            ' '
                        ),
                        x -> length(trim(x)) > 0
                    ) AS toks,
                    lower({_clean_str_sql('"EMAILADDRESS"')}) AS email_address,
                    NULLIF(trim(concat_ws(' ', {_clean_str_sql('"FIRST LINE ADDRESS"')}, {_clean_str_sql('"SECOND LINE ADDRESS"')})), '') AS address,
                    upper({_clean_str_sql('"CITY"')}) AS city,
                    COALESCE(upper({_clean_str_sql('"STATE"')}), 'VA') AS state,
                    NULLIF(substr(regexp_replace(COALESCE("FIVE DIGIT ZIP CODE", ''), '[^0-9]', '', 'g'), 1, 5), '') AS zip5,
                    COALESCE(strftime(try_strptime(trim(COALESCE("CERTIFICATION DATE", '')), '%m/%d/%Y'), '%Y-%m-%d'), NULLIF(trim("CERTIFICATION DATE"), '')) AS issue_date,
                    COALESCE(strftime(try_strptime(trim(COALESCE("EXPIRATION DATE", '')), '%m/%d/%Y'), '%Y-%m-%d'), NULLIF(trim("EXPIRATION DATE"), '')) AS expiration_date
                FROM raw
                WHERE trim(COALESCE("CERTIFICATE #", '')) <> ''
            )
            SELECT
                'va_re:' || license_number AS license_uid,
                'VA' AS licensing_state,
                license_number,
                CASE rank_code
                    WHEN 'BRKR' THEN 'Real Estate Broker'
                    WHEN 'SALP' THEN 'Real Estate Salesperson'
                    WHEN 'FIRM' THEN 'Real Estate Firm'
                    WHEN 'BRNH' THEN 'Real Estate Branch Office'
                    WHEN 'SOLE' THEN 'Real Estate Sole Proprietor'
                    ELSE COALESCE(rank_code, 'Real Estate Regulant')
                END AS license_type,
                CASE
                    WHEN NOT is_ind OR rank_code IN ('FIRM', 'BRNH', 'ENTY') THEN 'BROKERAGE_ENTITY'
                    WHEN rank_code = 'BRKR' THEN 'BROKER'
                    ELSE 'SALESPERSON'
                END AS license_role,
                (is_ind AND len(toks) >= 2) AS is_individual_license,
                true AS is_active,
                'ACTIVE' AS license_status,
                COALESCE(ind_nm, biz_nm) AS full_name,
                CASE WHEN is_ind AND len(toks) >= 2 THEN toks[1] ELSE NULL END AS first_name,
                CASE WHEN is_ind AND len(toks) >= 3 THEN array_to_string(list_slice(toks, 2, len(toks) - 1), ' ') ELSE NULL END AS middle_name,
                CASE WHEN is_ind AND len(toks) >= 3 THEN substr(toks[2], 1, 1) ELSE NULL END AS middle_initial,
                CASE WHEN is_ind AND len(toks) >= 2 THEN toks[len(toks)] ELSE NULL END AS last_name,
                NULLIF(ext_suf, '') AS suffix,
                CASE WHEN is_ind AND len(toks) >= 2 THEN toks[1] || ' ' || toks[len(toks)] ELSE NULL END AS first_last_norm,
                NULL::VARCHAR AS alt_first_last_norm,
                biz_nm AS brokerage_or_business_name,
                email_address,
                address,
                city,
                state,
                zip5 AS postal_code,
                NULL::VARCHAR AS county,
                false AS is_nyc,
                NULL::VARCHAR AS nyc_borough,
                issue_date,
                expiration_date,
                'dpor.virginia.gov:0225_act' AS source_feed,
                '{ingested_at_utc}' AS ingested_at_utc
            FROM prep
            QUALIFY row_number() OVER (PARTITION BY license_number ORDER BY expiration_date DESC NULLS LAST) = 1
            """,
        )
    except Exception as exc:  # noqa: BLE001
        print(f"WARN [multi_state_re:VA] failed: {exc}", flush=True)
    finally:
        for p in va_utf8_files:
            if os.path.exists(p):
                os.unlink(p)

    # 7. Colorado DORA Real Estate Brokers & Companies (data.colorado.gov 4zse-6bnw)
    co_re_csv = os.path.join(stage, "co_dora_re.csv")
    try:
        nrows_co = _smart_socrata_csv("data.colorado.gov", "4zse-6bnw", co_re_csv, page_size=50_000, workers=6)
        print(f"[multi_state_re:CO] downloaded {nrows_co:,} rows from data.colorado.gov/4zse-6bnw", flush=True)
        safe_co = co_re_csv.replace("'", "''")
        _register_branch(
            "CO",
            f"""
            WITH raw AS (
                SELECT * FROM read_csv(
                    '{safe_co}',
                    all_varchar=true,
                    header=true,
                    quote='\"',
                    escape='\"',
                    strict_mode=false,
                    null_padding=true,
                    ignore_errors=true
                )
            ),
            prep AS (
                SELECT
                    concat_ws('.', NULLIF(trim(licenseprefix), ''), trim(licensenumber)) AS license_number,
                    {_clean_str_sql('licensetype')} AS license_type,
                    (trim(COALESCE(firstname, '')) <> '' AND trim(COALESCE(lastname, '')) <> '') AS is_ind,
                    upper({_clean_str_sql('licensestatus')}) AS status_u,
                    upper({_clean_str_sql('firstname')}) AS fn,
                    upper({_clean_str_sql('middlename')}) AS mn,
                    upper({_clean_str_sql('lastname')}) AS ln,
                    upper({_clean_str_sql('suffix')}) AS suf,
                    {_clean_str_sql('entityname')} AS ent_nm,
                    upper({_clean_str_sql('city')}) AS city,
                    COALESCE(upper({_clean_str_sql('state')}), 'CO') AS state,
                    NULLIF(substr(regexp_replace(COALESCE(zipcode, ''), '[^0-9]', '', 'g'), 1, 5), '') AS zip5,
                    COALESCE(strftime(try_strptime(trim(COALESCE(licensefirstissuedate, '')), '%m/%d/%Y'), '%Y-%m-%d'), NULLIF(trim(licensefirstissuedate), '')) AS issue_date,
                    COALESCE(strftime(try_strptime(trim(COALESCE(licenseexpirationdate, '')), '%m/%d/%Y'), '%Y-%m-%d'), NULLIF(trim(licenseexpirationdate), '')) AS expiration_date
                FROM raw
                WHERE trim(COALESCE(licensenumber, '')) <> ''
                  AND regexp_matches(upper(COALESCE(licensetype, '')), 'REAL ESTATE BROKER|REAL ESTATE COMPANY')
            )
            SELECT
                'co_re:' || license_number AS license_uid,
                'CO' AS licensing_state,
                license_number,
                license_type,
                CASE
                    WHEN NOT is_ind OR regexp_matches(upper(COALESCE(license_type, '')), 'COMPANY') THEN 'BROKERAGE_ENTITY'
                    WHEN regexp_matches(upper(COALESCE(license_type, '')), 'EMPLOYING|RESPONSIBLE|INDEPENDENT') THEN 'BROKER'
                    ELSE 'ASSOCIATE_BROKER'
                END AS license_role,
                is_ind AS is_individual_license,
                (COALESCE(status_u, '') = 'ACTIVE') AS is_active,
                COALESCE(status_u, 'UNKNOWN') AS license_status,
                CASE WHEN is_ind THEN NULLIF(trim(concat_ws(' ', fn, mn, ln, suf)), '') ELSE ent_nm END AS full_name,
                CASE WHEN is_ind THEN fn ELSE NULL END AS first_name,
                CASE WHEN is_ind THEN mn ELSE NULL END AS middle_name,
                CASE WHEN is_ind AND mn IS NOT NULL THEN NULLIF(substr({_alpha_token_sql('mn')}, 1, 1), '') ELSE NULL END AS middle_initial,
                CASE WHEN is_ind THEN ln ELSE NULL END AS last_name,
                suf AS suffix,
                CASE
                    WHEN is_ind AND {_alpha_token_sql("split_part(COALESCE(fn, ''), ' ', 1)")} IS NOT NULL AND {_alpha_token_sql('ln')} IS NOT NULL
                        THEN {_alpha_token_sql("split_part(COALESCE(fn, ''), ' ', 1)")} || ' ' || {_alpha_token_sql('ln')}
                    ELSE NULL
                END AS first_last_norm,
                NULL::VARCHAR AS alt_first_last_norm,
                ent_nm AS brokerage_or_business_name,
                NULL::VARCHAR AS email_address,
                NULL::VARCHAR AS address,
                city,
                state,
                zip5 AS postal_code,
                NULL::VARCHAR AS county,
                false AS is_nyc,
                NULL::VARCHAR AS nyc_borough,
                issue_date,
                expiration_date,
                'data.colorado.gov:4zse-6bnw' AS source_feed,
                '{ingested_at_utc}' AS ingested_at_utc
            FROM prep
            QUALIFY row_number() OVER (PARTITION BY license_number ORDER BY is_active DESC, expiration_date DESC NULLS LAST) = 1
            """,
        )
    except Exception as exc:  # noqa: BLE001
        print(f"WARN [multi_state_re:CO] failed: {exc}", flush=True)
    finally:
        if os.path.exists(co_re_csv):
            os.unlink(co_re_csv)

    # 8. Connecticut DCP Real Estate Agents & Brokers (data.ct.gov ngch-56tr + 6tja-6vdt sponsoring broker)
    ct_re_csv = os.path.join(stage, "ct_dcp_re.csv")
    ct_assoc_csv = os.path.join(stage, "ct_dcp_re_assoc.csv")
    try:
        ct_where = "credential in ('REAL ESTATE AGENT', 'REAL ESTATE BROKER')"
        nrows_ct = _smart_socrata_csv("data.ct.gov", "ngch-56tr", ct_re_csv, where=ct_where, page_size=50_000, workers=6)
        _smart_socrata_csv("data.ct.gov", "6tja-6vdt", ct_assoc_csv, page_size=50_000, workers=4)
        print(f"[multi_state_re:CT] downloaded {nrows_ct:,} rows from data.ct.gov/ngch-56tr", flush=True)
        safe_ct = ct_re_csv.replace("'", "''")
        safe_cta = ct_assoc_csv.replace("'", "''")
        _register_branch(
            "CT",
            f"""
            WITH raw AS (
                SELECT * FROM read_csv(
                    '{safe_ct}',
                    all_varchar=true,
                    header=true,
                    quote='\"',
                    escape='\"',
                    strict_mode=false,
                    null_padding=true,
                    ignore_errors=true
                )
            ),
            assoc AS (
                SELECT
                    trim(salespersoncredential) AS sp_cred,
                    max({_clean_str_sql('real_estate_broker')}) AS sponsoring_broker
                FROM read_csv(
                    '{safe_cta}',
                    all_varchar=true,
                    header=true,
                    quote='\"',
                    escape='\"',
                    strict_mode=false,
                    null_padding=true,
                    ignore_errors=true
                )
                WHERE trim(COALESCE(salespersoncredential, '')) <> ''
                GROUP BY 1
            ),
            prep AS (
                SELECT
                    COALESCE(NULLIF(trim(r.fullcredentialcode), ''), NULLIF(trim(r.credentialid), '')) AS license_number,
                    upper({_clean_str_sql('r.credential')}) AS license_type,
                    (upper(trim(COALESCE(r.type, 'INDIVIDUAL'))) = 'INDIVIDUAL' AND trim(COALESCE(r.name, '')) <> '') AS is_ind,
                    upper({_clean_str_sql('r.status')}) AS status_u,
                    {_clean_str_sql('r.name')} AS raw_nm,
                    COALESCE(a.sponsoring_broker, {_clean_str_sql('r.businessname')}, {_clean_str_sql('r.dba')}) AS broker_nm,
                    regexp_extract(
                        trim(regexp_replace(upper(COALESCE(r.name, '')), '[^A-Z0-9 ]+', ' ', 'g')),
                        '\\s+(JR|SR|II|III|IV)$',
                        1
                    ) AS ext_suf,
                    list_filter(
                        string_split(
                            trim(regexp_replace(
                                regexp_replace(upper(COALESCE(r.name, '')), '[^A-Z ]+', ' ', 'g'),
                                '\\s+(JR|SR|II|III|IV)$',
                                ''
                            )),
                            ' '
                        ),
                        x -> length(trim(x)) > 0
                    ) AS toks,
                    {_clean_str_sql('r.address')} AS address,
                    upper({_clean_str_sql('r.city')}) AS city,
                    COALESCE(upper({_clean_str_sql('r.state')}), 'CT') AS state,
                    NULLIF(substr(regexp_replace(COALESCE(r.zip, ''), '[^0-9]', '', 'g'), 1, 5), '') AS zip5,
                    substr(trim(COALESCE(r.issuedate, '')), 1, 10) AS issue_date,
                    substr(trim(COALESCE(r.expirationdate, '')), 1, 10) AS expiration_date
                FROM raw r
                LEFT JOIN assoc a ON trim(r.fullcredentialcode) = a.sp_cred
                WHERE COALESCE(NULLIF(trim(r.fullcredentialcode), ''), NULLIF(trim(r.credentialid), '')) IS NOT NULL
            )
            SELECT
                'ct_re:' || license_number AS license_uid,
                'CT' AS licensing_state,
                license_number,
                license_type,
                CASE
                    WHEN NOT is_ind THEN 'BROKERAGE_ENTITY'
                    WHEN regexp_matches(COALESCE(license_type, ''), 'BROKER') THEN 'BROKER'
                    ELSE 'SALESPERSON'
                END AS license_role,
                (is_ind AND len(toks) >= 2) AS is_individual_license,
                (COALESCE(status_u, '') = 'ACTIVE') AS is_active,
                COALESCE(status_u, 'UNKNOWN') AS license_status,
                COALESCE(raw_nm, broker_nm) AS full_name,
                CASE WHEN is_ind AND len(toks) >= 2 THEN toks[1] ELSE NULL END AS first_name,
                CASE WHEN is_ind AND len(toks) >= 3 THEN array_to_string(list_slice(toks, 2, len(toks) - 1), ' ') ELSE NULL END AS middle_name,
                CASE WHEN is_ind AND len(toks) >= 3 THEN substr(toks[2], 1, 1) ELSE NULL END AS middle_initial,
                CASE WHEN is_ind AND len(toks) >= 2 THEN toks[len(toks)] ELSE NULL END AS last_name,
                NULLIF(ext_suf, '') AS suffix,
                CASE WHEN is_ind AND len(toks) >= 2 THEN toks[1] || ' ' || toks[len(toks)] ELSE NULL END AS first_last_norm,
                NULL::VARCHAR AS alt_first_last_norm,
                broker_nm AS brokerage_or_business_name,
                NULL::VARCHAR AS email_address,
                address,
                city,
                state,
                zip5 AS postal_code,
                NULL::VARCHAR AS county,
                false AS is_nyc,
                NULL::VARCHAR AS nyc_borough,
                issue_date,
                expiration_date,
                'data.ct.gov:ngch-56tr' AS source_feed,
                '{ingested_at_utc}' AS ingested_at_utc
            FROM prep
            QUALIFY row_number() OVER (PARTITION BY license_number ORDER BY is_active DESC, expiration_date DESC NULLS LAST) = 1
            """,
        )
    except Exception as exc:  # noqa: BLE001
        print(f"WARN [multi_state_re:CT] failed: {exc}", flush=True)
    finally:
        for p in (ct_re_csv, ct_assoc_csv):
            if os.path.exists(p):
                os.unlink(p)

    # 9. Delaware Division of Professional Regulation Real Estate (data.delaware.gov pjnv-eaih)
    de_re_csv = os.path.join(stage, "de_dpr_re.csv")
    try:
        nrows_de = _smart_socrata_csv("data.delaware.gov", "pjnv-eaih", de_re_csv, where="profession_id='Real Estate'", page_size=50_000, workers=4)
        print(f"[multi_state_re:DE] downloaded {nrows_de:,} rows from data.delaware.gov/pjnv-eaih", flush=True)
        safe_de = de_re_csv.replace("'", "''")
        _register_branch(
            "DE",
            f"""
            WITH raw AS (
                SELECT * FROM read_csv(
                    '{safe_de}',
                    all_varchar=true,
                    header=true,
                    quote='\"',
                    escape='\"',
                    strict_mode=false,
                    null_padding=true,
                    ignore_errors=true
                )
            ),
            prep AS (
                SELECT
                    trim(license_no) AS license_number,
                    {_clean_str_sql('license_type')} AS license_type,
                    (trim(COALESCE(first_name, '')) <> '' AND trim(COALESCE(last_name, '')) <> '') AS is_ind,
                    upper({_clean_str_sql('license_status')}) AS status_u,
                    list_filter(
                        string_split(trim(regexp_replace(upper(COALESCE(first_name, '')), '[^A-Z ]+', ' ', 'g')), ' '),
                        x -> length(trim(x)) > 0
                    ) AS fn_toks,
                    upper({_clean_str_sql('last_name')}) AS ln,
                    {_clean_str_sql('combined_name')} AS comb_nm,
                    upper({_clean_str_sql('city')}) AS city,
                    COALESCE(upper({_clean_str_sql('state')}), 'DE') AS state,
                    NULLIF(substr(regexp_replace(COALESCE(zip_code, ''), '[^0-9]', '', 'g'), 1, 5), '') AS zip5,
                    substr(trim(COALESCE(issue_date, '')), 1, 10) AS issue_date,
                    substr(trim(COALESCE(expiration_date, '')), 1, 10) AS expiration_date
                FROM raw
                WHERE trim(COALESCE(license_no, '')) <> ''
            )
            SELECT
                'de_re:' || license_number AS license_uid,
                'DE' AS licensing_state,
                license_number,
                license_type,
                CASE
                    WHEN NOT is_ind OR regexp_matches(upper(COALESCE(license_type, '')), 'OFFICE|COMPANY|FIRM') THEN 'BROKERAGE_ENTITY'
                    WHEN regexp_matches(upper(COALESCE(license_type, '')), 'ASSOCIATE BROKER') THEN 'ASSOCIATE_BROKER'
                    WHEN regexp_matches(upper(COALESCE(license_type, '')), 'BROKER') THEN 'BROKER'
                    ELSE 'SALESPERSON'
                END AS license_role,
                (is_ind AND len(fn_toks) >= 1) AS is_individual_license,
                (COALESCE(status_u, '') = 'ACTIVE') AS is_active,
                COALESCE(status_u, 'UNKNOWN') AS license_status,
                CASE
                    WHEN is_ind AND len(fn_toks) >= 1 THEN NULLIF(trim(concat_ws(' ', array_to_string(fn_toks, ' '), ln)), '')
                    ELSE comb_nm
                END AS full_name,
                CASE WHEN is_ind AND len(fn_toks) >= 1 THEN fn_toks[1] ELSE NULL END AS first_name,
                CASE WHEN is_ind AND len(fn_toks) >= 2 THEN array_to_string(list_slice(fn_toks, 2, len(fn_toks)), ' ') ELSE NULL END AS middle_name,
                CASE WHEN is_ind AND len(fn_toks) >= 2 THEN substr(fn_toks[2], 1, 1) ELSE NULL END AS middle_initial,
                CASE WHEN is_ind THEN ln ELSE NULL END AS last_name,
                NULL::VARCHAR AS suffix,
                CASE
                    WHEN is_ind AND len(fn_toks) >= 1 AND {_alpha_token_sql('ln')} IS NOT NULL
                        THEN fn_toks[1] || ' ' || {_alpha_token_sql('ln')}
                    ELSE NULL
                END AS first_last_norm,
                NULL::VARCHAR AS alt_first_last_norm,
                NULL::VARCHAR AS brokerage_or_business_name,
                NULL::VARCHAR AS email_address,
                NULL::VARCHAR AS address,
                city,
                state,
                zip5 AS postal_code,
                NULL::VARCHAR AS county,
                false AS is_nyc,
                NULL::VARCHAR AS nyc_borough,
                issue_date,
                expiration_date,
                'data.delaware.gov:pjnv-eaih' AS source_feed,
                '{ingested_at_utc}' AS ingested_at_utc
            FROM prep
            QUALIFY row_number() OVER (PARTITION BY license_number ORDER BY is_active DESC, expiration_date DESC NULLS LAST) = 1
            """,
        )
    except Exception as exc:  # noqa: BLE001
        print(f"WARN [multi_state_re:DE] failed: {exc}", flush=True)
    finally:
        if os.path.exists(de_re_csv):
            os.unlink(de_re_csv)


def _build_multi_state_real_estate_temp_table(
    con,
    stage: str,
    ingested_at_utc: str,
    *,
    reuse_cached_base_states: bool = True,
) -> dict[str, Any]:
    """Build 29-jurisdiction standardized Real Estate Licensee table (9 base bulk states + 20 extended
    bulk/API jurisdictions) with monotonic per-state R2 preservation."""
    state_counts: dict[str, int] = {}
    branches: list[str] = []

    has_prev_mre = _hydrate_temp_table_from_r2(con, "_prev_r2_mre_raw", DS_MULTI_RE)
    cached_re_states: set[str] = set()
    if has_prev_mre:
        prev_cols = {r[0] for r in con.execute("DESCRIBE _prev_r2_mre_raw").fetchall()}
        if "phone_number" not in prev_cols:
            con.execute("ALTER TABLE _prev_r2_mre_raw ADD COLUMN phone_number VARCHAR")
        cached_re_states = {
            str(r[0])
            for r in con.execute(
                "SELECT DISTINCT licensing_state FROM _prev_r2_mre_raw WHERE licensing_state IS NOT NULL"
            ).fetchall()
        }

    def _register_branch(st_code: str, sql_query: str) -> None:
        btbl = f"_mre_{st_code.lower()}"
        con.execute(f"CREATE OR REPLACE TEMP TABLE {btbl} AS {sql_query}")
        bcols = {r[0] for r in con.execute(f"DESCRIBE {btbl}").fetchall()}
        if "phone_number" not in bcols:
            con.execute(f"ALTER TABLE {btbl} ADD COLUMN phone_number VARCHAR")
        cnt = con.execute(f"SELECT count(*) FROM {btbl}").fetchone()[0]
        state_counts[st_code] = cnt
        print(f"[multi_state_re] {st_code}: {cnt:,} rows standardized", flush=True)
        if cnt > 0:
            branches.append(f"SELECT * FROM {btbl}")

    base_9_codes = ("NY", "CA", "FL", "TX", "IL", "VA", "CO", "CT", "DE")
    re_skip_extended: set[str] = set()
    if reuse_cached_base_states and has_prev_mre and set(base_9_codes).issubset(cached_re_states):
        print(
            f"[multi_state_re] hydrating {len(cached_re_states)} cached states from existing R2 snapshot",
            flush=True,
        )
        for st_cached in sorted(cached_re_states):
            _register_branch(
                st_cached,
                f"SELECT * FROM _prev_r2_mre_raw WHERE licensing_state = '{st_cached}'",
            )
            if st_cached not in base_9_codes:
                re_skip_extended.add(st_cached)
    else:
        _ingest_base_9_real_estate_branches(con, stage, ingested_at_utc, _register_branch)

    # Ingest any remaining extended Real Estate jurisdictions not already hydrated from cache
    ext_re_errors = ingest_extended_real_estate_states(
        con,
        stage,
        ingested_at_utc,
        _register_branch,
        skip_states=re_skip_extended,
    )

    # Monotonic per-state preservation if any previously ingested state suffered a transient portal error
    if has_prev_mre:
        for prev_st in sorted(cached_re_states):
            if state_counts.get(prev_st, 0) == 0:
                print(f"WARN [multi_state_re:{prev_st}] preserving prior R2 state snapshot monotonically", flush=True)
                _register_branch(
                    prev_st,
                    f"SELECT * FROM _prev_r2_mre_raw WHERE licensing_state = '{prev_st}'",
                )

    if not branches:
        raise RuntimeError("No state real estate branches succeeded")

    con.execute(
        f"""
        CREATE OR REPLACE TEMP TABLE tmp_multi_state_real_estate AS
        SELECT *
        FROM ({" UNION ALL BY NAME ".join(branches)})
        """
    )
    for st_k in list(state_counts.keys()):
        con.execute(f"DROP TABLE IF EXISTS _mre_{st_k.lower()}")
    con.execute("DROP TABLE IF EXISTS _prev_r2_mre_raw")

    tot, act_ind, em_cnt, ph_cnt = con.execute(
        """
        SELECT
            count(*),
            count(*) FILTER (WHERE is_individual_license AND is_active),
            count(email_address),
            count(phone_number)
        FROM tmp_multi_state_real_estate
        """
    ).fetchone()
    return {
        "rows": tot,
        "active_individual_rows": act_ind,
        "with_email": em_cnt,
        "with_phone": ph_cnt,
        "states_count": len(state_counts),
        "by_state": state_counts,
        "extended_errors": ext_re_errors,
    }


# ---------------------------------------------------------------------------
# Stage 3: Multi-State Individual Insurance Producers (FL DFS + TX TDI + IL DOI)
# ---------------------------------------------------------------------------


def _resolve_fl_dfs_individual_csv_urls() -> list[str]:
    import httpx

    html = ""
    try:
        with httpx.Client(timeout=30.0, headers={"User-Agent": BROWSER_UA}, follow_redirects=True) as client:
            resp = client.get(FL_DFS_BULK_PAGE_URL)
            resp.raise_for_status()
            html = resp.text
    except Exception as exc:  # noqa: BLE001
        print(f"WARN [insurance:fl_dfs] httpx BulkDownload fetch failed ({exc}); retrying with curl_cffi", flush=True)
        from curl_cffi import requests as creq

        r2 = creq.get(FL_DFS_BULK_PAGE_URL, impersonate="chrome", allow_redirects=True, timeout=30)
        if r2.status_code >= 400:
            raise RuntimeError(f"HTTP {r2.status_code} fetching {FL_DFS_BULK_PAGE_URL}") from exc
        html = r2.text

    hrefs = re.findall(r'href=["\']([^"\']*AllValidLicensesIndividual[^"\']*\.csv)["\']', html, flags=re.I)
    urls: list[str] = []
    for h in hrefs:
        u = h if h.startswith("http") else (FL_DFS_HOST + "/" + h.lstrip("/"))
        if u not in urls:
            urls.append(u)
    if not urls:
        raise RuntimeError(f"Could not find AllValidLicensesIndividual CSV links on {FL_DFS_BULK_PAGE_URL}")
    return urls


def _download_fl_dfs_csv_with_fallback(url: str, dest: str) -> int:
    try:
        nb = download_to_file(url, dest, timeout=(25, 600), retries=3)
        if nb and nb > 1_000_000:
            return nb
    except Exception as exc:  # noqa: BLE001
        print(f"WARN [insurance:fl_dfs] requests download failed for {url} ({exc}); falling back to curl_cffi", flush=True)
    nb2 = curl_download_to_file(url, dest, timeout=600, retries=3)
    return int(nb2 or 0)


def _clean_fl_dfs_csv_to_utf8(raw_path: str, utf8_path: str) -> int:
    """Normalize Florida DFS Excel-style ,=\"...\" quoting into clean RFC-4180 UTF-8 CSV."""

    def _norm_lines(fh):
        for raw_ln in fh:
            ln = raw_ln.replace("\x00", "")
            if ln.startswith('="'):
                ln = '"' + ln[2:]
            ln = ln.replace(',="', ',"')
            if ', ="' in ln:
                ln = re.sub(r',\s*=\"', ',"', ln)
            yield ln

    rows_out = 0
    with (
        open(raw_path, "r", encoding="latin-1", errors="replace", newline="") as rfh,
        open(utf8_path, "w", encoding="utf-8", newline="") as wfh,
    ):
        rdr = csv.reader(_norm_lines(rfh))
        wtr = csv.writer(wfh, quoting=csv.QUOTE_MINIMAL)
        header = next(rdr, None)
        if not header:
            return 0
        clean_header = [h.strip().lstrip("\ufeff") for h in header]
        ncols = len(clean_header)
        wtr.writerow(clean_header)
        for row in rdr:
            if not row:
                continue
            cleaned_cells: list[str] = []
            for cell in row:
                val = cell.replace("\r", " ").replace("\n", " ").strip()
                if val.startswith('="') and val.endswith('"'):
                    val = val[2:-1].strip()
                cleaned_cells.append(val)
            if len(cleaned_cells) == ncols:
                wtr.writerow(cleaned_cells)
            elif len(cleaned_cells) > ncols:
                wtr.writerow(cleaned_cells[:ncols])
            else:
                wtr.writerow(cleaned_cells + [""] * (ncols - len(cleaned_cells)))
            rows_out += 1
    return rows_out


@app.function(cpu=1, memory=1024, timeout=900, retries=1, max_containers=16)
def fetch_naic_sbs_producers_shard(queries: list[dict[str, str]]) -> list[str]:
    return asyncio.run(lookup_naic_sbs_candidates_shard_async(queries))


def _ingest_base_3_bulk_insurance_branches(
    con,
    stage: str,
    counts: dict[str, int],
    branch_selects: list[str],
) -> set[str]:
    fresh_base: set[str] = set()

    # 3A. Florida DFS Daily Bulk Individual Extracts (A-K + L-Z) — carries NPN, Middle Name, Email, Phone, NY addresses
    fl_utf8_paths: list[str] = []
    try:
        fl_urls = _resolve_fl_dfs_individual_csv_urls()

        def _fetch_and_clean_fl(idx_url: tuple[int, str]) -> tuple[int, str, int, int]:
            idx, url = idx_url
            raw_p = os.path.join(stage, f"fl_dfs_ind_{idx}_raw.csv")
            utf8_p = os.path.join(stage, f"fl_dfs_ind_{idx}_utf8.csv")
            nb = _download_fl_dfs_csv_with_fallback(url, raw_p)
            print(f"[insurance:fl_dfs] downloaded {nb / 1e6:.2f} MB from {url}", flush=True)
            cleaned_rows = _clean_fl_dfs_csv_to_utf8(raw_p, utf8_p)
            if os.path.exists(raw_p):
                os.unlink(raw_p)
            print(f"[insurance:fl_dfs] cleaned shard {idx} -> {cleaned_rows:,} RFC-4180 UTF-8 rows", flush=True)
            return idx, utf8_p, nb, cleaned_rows

        with concurrent.futures.ThreadPoolExecutor(max_workers=max(1, len(fl_urls))) as pool:
            fl_results = sorted(pool.map(_fetch_and_clean_fl, list(enumerate(fl_urls))), key=lambda x: x[0])
        fl_utf8_paths = [r[1] for r in fl_results]

        paths_sql = "[" + ", ".join("'" + p.replace("'", "''") + "'" for p in fl_utf8_paths) + "]"
        con.execute(
            f"""
            CREATE OR REPLACE TEMP TABLE _ins_fl_norm AS
            WITH raw AS (
                SELECT * FROM read_csv(
                    {paths_sql},
                    all_varchar=true,
                    header=true,
                    quote='\"',
                    escape='\"',
                    strict_mode=false,
                    null_padding=true,
                    ignore_errors=true
                )
            ),
            cleaned AS (
                SELECT
                    NULLIF(regexp_replace(trim(COALESCE("NPN Number", '')), '[^0-9]', '', 'g'), '') AS npn,
                    NULLIF(trim(COALESCE("License Number", '')), '') AS license_number,
                    {_clean_str_sql('"First Name"')} AS first_name,
                    {_clean_str_sql('"Middle Name"')} AS middle_name,
                    {_clean_str_sql('"Last Name"')} AS last_name,
                    NULL::VARCHAR AS suffix,
                    upper({_clean_str_sql('"License TYCL Desc"')}) AS loa_desc,
                    NULLIF(regexp_replace(trim(COALESCE("License TYCL", '')), '^=\"|\"$', '', 'g'), '') AS tycl_code,
                    CASE
                        WHEN regexp_matches(lower(trim(COALESCE("Email Address", ''))), '^[^@\\s]+@[^@\\s]+\\.[^@\\s]+$')
                             AND NOT regexp_matches(lower(trim(COALESCE("Email Address", ''))), '^(none|na|n/a|noemail|null|test)@')
                            THEN lower(trim("Email Address"))
                        ELSE NULL
                    END AS email_address,
                    CASE
                        WHEN length(regexp_replace(trim(COALESCE("Business Phone", '')), '[^0-9]', '', 'g')) >= 7
                             AND NOT regexp_matches(regexp_replace(trim(COALESCE("Business Phone", '')), '[^0-9]', '', 'g'), '^(0+|9999999999|1111111111)$')
                            THEN regexp_replace(trim(COALESCE("Business Phone", '')), '[^0-9]', '', 'g')
                        ELSE NULL
                    END AS business_phone,
                    -- Prefer NY address if either Business or Mailing state is NY
                    CASE
                        WHEN upper(trim(COALESCE("Business State", ''))) = 'NY'
                            THEN NULLIF(trim(concat_ws(' ', {_clean_str_sql('"Business Address1"')}, {_clean_str_sql('"Business Address2"')})), '')
                        WHEN upper(trim(COALESCE("Mailing State", ''))) = 'NY'
                            THEN NULLIF(trim(concat_ws(' ', {_clean_str_sql('"Mailing Address"')}, {_clean_str_sql('"Mailing Address2"')})), '')
                        ELSE COALESCE(
                            NULLIF(trim(concat_ws(' ', {_clean_str_sql('"Business Address1"')}, {_clean_str_sql('"Business Address2"')})), ''),
                            NULLIF(trim(concat_ws(' ', {_clean_str_sql('"Mailing Address"')}, {_clean_str_sql('"Mailing Address2"')})), '')
                        )
                    END AS address,
                    CASE
                        WHEN upper(trim(COALESCE("Business State", ''))) = 'NY' THEN upper({_clean_str_sql('"Business City"')})
                        WHEN upper(trim(COALESCE("Mailing State", ''))) = 'NY' THEN upper({_clean_str_sql('"Mailing City"')})
                        ELSE COALESCE(upper({_clean_str_sql('"Business City"')}), upper({_clean_str_sql('"Mailing City"')}) )
                    END AS city,
                    CASE
                        WHEN upper(trim(COALESCE("Business State", ''))) = 'NY' THEN 'NY'
                        WHEN upper(trim(COALESCE("Mailing State", ''))) = 'NY' THEN 'NY'
                        ELSE COALESCE(upper({_clean_str_sql('"Business State"')}), upper({_clean_str_sql('"Mailing State"')}) )
                    END AS state,
                    CASE
                        WHEN upper(trim(COALESCE("Business State", ''))) = 'NY'
                            THEN NULLIF(substr(regexp_replace(COALESCE("Business Zip", ''), '[^0-9]', '', 'g'), 1, 5), '')
                        WHEN upper(trim(COALESCE("Mailing State", ''))) = 'NY'
                            THEN NULLIF(substr(regexp_replace(COALESCE("Mailing Zip", ''), '[^0-9]', '', 'g'), 1, 5), '')
                        ELSE COALESCE(
                            NULLIF(substr(regexp_replace(COALESCE("Business Zip", ''), '[^0-9]', '', 'g'), 1, 5), ''),
                            NULLIF(substr(regexp_replace(COALESCE("Mailing Zip", ''), '[^0-9]', '', 'g'), 1, 5), '')
                        )
                    END AS zip5,
                    COALESCE(
                        strftime(try_strptime(split_part(trim(COALESCE("License Issue Date", '')), ' ', 1), '%m/%d/%Y'), '%Y-%m-%d'),
                        NULLIF(split_part(trim(COALESCE("License Issue Date", '')), ' ', 1), '')
                    ) AS issue_date,
                    NULL::VARCHAR AS expiration_date
                FROM raw
                WHERE trim(COALESCE("License Number", '')) <> ''
                  AND trim(COALESCE("Last Name", '')) <> ''
            )
            SELECT
                'FL' AS licensing_state,
                npn,
                license_number,
                first_name,
                middle_name,
                last_name,
                suffix,
                loa_desc AS qualification_desc,
                (
                    regexp_matches(COALESCE(loa_desc, ''), '(PROP & CAS|PROPERTY & CASUALTY|PERSONAL LINES|SURPLUS LINES|CUSTOMER REPRESENTATIVE|COMMERCIAL PROPERTY|INDUSTRIAL FIRE|GENERAL LINES)')
                    AND NOT regexp_matches(COALESCE(loa_desc, ''), 'ADJUSTER')
                ) AS is_pc_producer,
                (
                    regexp_matches(COALESCE(loa_desc, ''), 'ADJUSTER')
                    AND regexp_matches(COALESCE(loa_desc, ''), '(ALL LINES|PROP|CASUALTY|WORKERS COMP|PUBLIC)')
                ) AS is_pc_adjuster,
                regexp_matches(COALESCE(loa_desc, ''), '(\\bLIFE\\b|\\bHEALTH\\b|VAR ANN|VARIABLE ANNUITY)') AS is_life_health,
                regexp_matches(COALESCE(loa_desc, ''), '(VAR ANN|VARIABLE)') AS is_variable,
                regexp_matches(COALESCE(loa_desc, ''), 'SURPLUS LINES') AS is_surplus_lines,
                email_address,
                business_phone,
                address,
                city,
                state,
                zip5,
                issue_date,
                expiration_date
            FROM cleaned
            """
        )
        n_fl, n_fl_em, n_fl_ph = con.execute(
            "SELECT count(*), count(email_address), count(business_phone) FROM _ins_fl_norm"
        ).fetchone()
        print(
            f"[insurance:fl_dfs] normalized {n_fl:,} rows (emails={n_fl_em:,}, phones={n_fl_ph:,})",
            flush=True,
        )
        if n_fl < 100_000 or n_fl_em < 50_000:
            raise RuntimeError(f"FL DFS row/email sanity check failed: rows={n_fl}, emails={n_fl_em}")
        counts["fl_dfs_rows"] = n_fl
        counts["fl_dfs_email_rows"] = n_fl_em
        counts["fl_dfs_phone_rows"] = n_fl_ph
        branch_selects.append("SELECT * FROM _ins_fl_norm")
        fresh_base.add("FL")
    except Exception as exc:  # noqa: BLE001
        print(f"ERROR [insurance:fl_dfs] failed: {exc}\n{traceback.format_exc()}", flush=True)
        raise
    finally:
        for p in fl_utf8_paths:
            if os.path.exists(p):
                os.unlink(p)

    # 3B. Texas TDI Individual Agents & Adjusters (data.texas.gov kxv3-diwf) — carries NPN + 21k+ NY rows
    tx_csv = os.path.join(stage, "tx_tdi_agents.csv")
    try:
        nrows_tx = _smart_socrata_csv("data.texas.gov", "kxv3-diwf", tx_csv, page_size=50_000, workers=6)
        print(f"[insurance:tx_tdi] downloaded {nrows_tx:,} rows from data.texas.gov/kxv3-diwf", flush=True)
        safe_tx = tx_csv.replace("'", "''")
        con.execute(
            f"""
            CREATE OR REPLACE TEMP TABLE _ins_tx_norm AS
            WITH raw AS (
                SELECT * FROM read_csv(
                    '{safe_tx}',
                    all_varchar=true,
                    header=true,
                    quote='\"',
                    escape='\"',
                    strict_mode=false,
                    null_padding=true,
                    ignore_errors=true
                )
            ),
            tok_prep AS (
                SELECT
                    NULLIF(regexp_replace(trim(COALESCE(npn, '')), '[^0-9]', '', 'g'), '') AS npn,
                    NULLIF(trim(COALESCE(license_number, '')), '') AS license_number,
                    {_clean_str_sql('name')} AS raw_name,
                    regexp_extract(
                        trim(regexp_replace(upper(COALESCE(name, '')), '[^A-Z0-9 ]+', ' ', 'g')),
                        '\\s+(JR|SR|II|III|IV)$',
                        1
                    ) AS extracted_suffix,
                    list_filter(
                        string_split(
                            trim(regexp_replace(
                                regexp_replace(upper(COALESCE(name, '')), '[^A-Z ]+', ' ', 'g'),
                                '\\s+(JR|SR|II|III|IV)$',
                                ''
                            )),
                            ' '
                        ),
                        x -> length(trim(x)) > 0
                    ) AS toks,
                    upper(concat_ws(' - ', {_clean_str_sql('license_type')}, NULLIF(upper({_clean_str_sql('qualification')}), 'NONE'))) AS qual_full,
                    upper(COALESCE(license_type, '')) AS ltype_u,
                    upper(COALESCE(qualification, '')) AS qual_u,
                    upper({_clean_str_sql('city')}) AS city,
                    upper({_clean_str_sql('state')}) AS state,
                    NULLIF(substr(regexp_replace(COALESCE(pstl_cd, ''), '[^0-9]', '', 'g'), 1, 5), '') AS zip5,
                    substr(trim(COALESCE(license_issue_date, '')), 1, 10) AS issue_date,
                    substr(trim(COALESCE(expiration_date, '')), 1, 10) AS expiration_date
                FROM raw
                WHERE trim(COALESCE(license_number, '')) <> ''
                  AND trim(COALESCE(name, '')) <> ''
            )
            SELECT
                'TX' AS licensing_state,
                npn,
                license_number,
                CASE WHEN len(toks) >= 2 THEN toks[1] ELSE NULL END AS first_name,
                CASE
                    WHEN len(toks) >= 3 THEN array_to_string(list_slice(toks, 2, len(toks) - 1), ' ')
                    ELSE NULL
                END AS middle_name,
                CASE WHEN len(toks) >= 2 THEN toks[len(toks)] ELSE toks[1] END AS last_name,
                NULLIF(extracted_suffix, '') AS suffix,
                qual_full AS qualification_desc,
                (
                    (
                        regexp_matches(qual_u, '(PROPERTY AND CASUALTY|PROP AND CAS|PROPERTY & CASUALTY|MGA - P&C|COUNTY MUTUAL)')
                        OR regexp_matches(ltype_u, '(PROP AND CAS|P&C AGENT|SURPLUS LINES AGENT|COUNTY MUTUAL AGENT|PERSONAL LINES|RISK MANAGER|REINSURANCE)')
                    )
                    AND NOT regexp_matches(ltype_u || ' ' || qual_u, 'ADJUSTER')
                ) AS is_pc_producer,
                regexp_matches(ltype_u || ' ' || qual_u, 'ADJUSTER') AS is_pc_adjuster,
                regexp_matches(ltype_u || ' ' || qual_u, '(\\bLIFE\\b|\\bHEALTH\\b|\\bHMO\\b)') AS is_life_health,
                regexp_matches(ltype_u || ' ' || qual_u, 'VARIABLE') AS is_variable,
                regexp_matches(ltype_u || ' ' || qual_u, 'SURPLUS LINES') AS is_surplus_lines,
                NULL::VARCHAR AS email_address,
                NULL::VARCHAR AS business_phone,
                NULL::VARCHAR AS address,
                city,
                state,
                zip5,
                issue_date,
                expiration_date
            FROM tok_prep
            WHERE len(toks) >= 2
            """
        )
        os.unlink(tx_csv)
        counts["tx_tdi_rows"] = con.execute("SELECT count(*) FROM _ins_tx_norm").fetchone()[0]
        branch_selects.append("SELECT * FROM _ins_tx_norm")
        fresh_base.add("TX")
    except Exception as exc:  # noqa: BLE001
        print(f"WARN [insurance:tx_tdi] failed: {exc}", flush=True)
        if os.path.exists(tx_csv):
            os.unlink(tx_csv)

    # 3C. Illinois DOI Insurance Producers (illinois-edp.data.socrata.com serf-cewv) — 16k+ NY rows
    il_csv = os.path.join(stage, "il_doi_producers.csv")
    try:
        nrows_il = _smart_socrata_csv("illinois-edp.data.socrata.com", "serf-cewv", il_csv, page_size=50_000, workers=6)
        print(f"[insurance:il_doi] downloaded {nrows_il:,} rows from illinois-edp/serf-cewv", flush=True)
        safe_il = il_csv.replace("'", "''")
        con.execute(
            f"""
            CREATE OR REPLACE TEMP TABLE _ins_il_norm AS
            WITH raw AS (
                SELECT * FROM read_csv(
                    '{safe_il}',
                    all_varchar=true,
                    header=true,
                    quote='\"',
                    escape='\"',
                    strict_mode=false,
                    null_padding=true,
                    ignore_errors=true
                )
            ),
            cleaned AS (
                SELECT
                    trim(COALESCE(_id_, '')) AS rec_id,
                    list_filter(
                        string_split(trim(regexp_replace(upper(COALESCE(first_name, '')), '[^A-Z ]+', ' ', 'g')), ' '),
                        x -> length(trim(x)) > 0
                    ) AS fn_toks,
                    {_clean_str_sql('last_name_or_business_name')} AS last_name,
                    upper({_clean_str_sql('loa_name')}) AS loa_u,
                    NULLIF(trim(concat_ws(' ', {_clean_str_sql('mlg_address1')}, {_clean_str_sql('mlg_address2')})), '') AS address,
                    upper({_clean_str_sql('mailing_city')}) AS city,
                    upper({_clean_str_sql('mailing_state')}) AS state,
                    NULLIF(substr(regexp_replace(COALESCE(zip, ''), '[^0-9]', '', 'g'), 1, 5), '') AS zip5
                FROM raw
                WHERE trim(COALESCE(first_name, '')) <> ''
                  AND trim(COALESCE(last_name_or_business_name, '')) <> ''
            )
            SELECT
                'IL' AS licensing_state,
                NULL::VARCHAR AS npn,
                'IL-' || rec_id AS license_number,
                CASE WHEN len(fn_toks) >= 1 THEN fn_toks[1] ELSE NULL END AS first_name,
                CASE WHEN len(fn_toks) >= 2 THEN array_to_string(list_slice(fn_toks, 2, len(fn_toks)), ' ') ELSE NULL END AS middle_name,
                upper(last_name) AS last_name,
                NULL::VARCHAR AS suffix,
                loa_u AS qualification_desc,
                COALESCE(loa_u, '') IN ('CASUALTY', 'FIRE', 'PERSONAL LINES, P&C', 'MOTOR VEHICLE') AS is_pc_producer,
                false AS is_pc_adjuster,
                COALESCE(loa_u, '') IN ('LIFE', 'HEALTH', 'VARIABLE CONTRACTS', 'FRATERNAL') AS is_life_health,
                COALESCE(loa_u, '') = 'VARIABLE CONTRACTS' AS is_variable,
                false AS is_surplus_lines,
                NULL::VARCHAR AS email_address,
                NULL::VARCHAR AS business_phone,
                address,
                city,
                state,
                zip5,
                NULL::VARCHAR AS issue_date,
                NULL::VARCHAR AS expiration_date
            FROM cleaned
            WHERE len(fn_toks) >= 1
            """
        )
        os.unlink(il_csv)
        counts["il_doi_rows"] = con.execute("SELECT count(*) FROM _ins_il_norm").fetchone()[0]
        branch_selects.append("SELECT * FROM _ins_il_norm")
        fresh_base.add("IL")
    except Exception as exc:  # noqa: BLE001
        print(f"WARN [insurance:il_doi] failed: {exc}", flush=True)
        if os.path.exists(il_csv):
            os.unlink(il_csv)

    return fresh_base


def _build_multi_state_insurance_temp_table(
    con,
    stage: str,
    ingested_at_utc: str,
    *,
    reuse_cached_base_states: bool = True,
    max_sbs_candidates: int = 8_000,
) -> dict[str, Any]:
    counts: dict[str, int] = {}
    branch_selects: list[str] = []
    fresh_ins_states: set[str] = set()

    has_prev_ins = _hydrate_temp_table_from_r2(con, "_prev_r2_ins_raw", DS_INS_PROD)
    cached_ins_states: set[str] = set()
    if has_prev_ins:
        cached_ins_states = {
            str(r[0])
            for r in con.execute(
                """
                SELECT DISTINCT trim(st_tok)
                FROM (
                    SELECT unnest(string_split(COALESCE(licensed_states_csv, ''), ',')) AS st_tok
                    FROM _prev_r2_ins_raw
                )
                WHERE trim(st_tok) <> ''
                """
            ).fetchall()
        }

    # 3A-3C: Base 3 Bulk DOIs (FL, TX, IL)
    if reuse_cached_base_states and has_prev_ins and {"FL", "TX", "IL"}.issubset(cached_ins_states):
        print("[insurance] reusing cached FL/TX/IL base producer roster from R2 snapshot", flush=True)
    else:
        fresh_ins_states |= _ingest_base_3_bulk_insurance_branches(con, stage, counts, branch_selects)

    # 3D-3I: Extended 6 Full-State Bulk DOIs (IA, NV, ME, VT, OH, MS)
    ext_skip_ins = (cached_ins_states & {"IA", "NV", "ME", "VT", "OH", "MS"}) if (reuse_cached_base_states and has_prev_ins) else set()
    if ext_skip_ins:
        print(f"[insurance] reusing cached extended bulk DOIs from R2 snapshot: {sorted(ext_skip_ins)}", flush=True)
    ext_ins_errors = ingest_extended_bulk_insurance_states(
        con,
        stage,
        counts,
        branch_selects,
        skip_states=ext_skip_ins,
    )
    for st_ext in ("IA", "NV", "ME", "VT", "OH", "MS"):
        if st_ext not in ext_ins_errors and st_ext not in ext_skip_ins:
            fresh_ins_states.add(st_ext)

    # 3J: 28-Jurisdiction NAIC SBS REST Producer Lookup & Email/Phone Enrichment
    has_iapd_tbl = (
        con.execute("SELECT count(*) FROM duckdb_tables() WHERE table_name = 'tmp_sec_iapd'").fetchone()[0] > 0
    )
    has_mre_tbl = (
        con.execute("SELECT count(*) FROM duckdb_tables() WHERE table_name = 'tmp_multi_state_real_estate'").fetchone()[0]
        > 0
    )
    if has_iapd_tbl and max_sbs_candidates > 0:
        sbs_jurs_sql = "(" + ", ".join(f"'{j}'" for j in NAIC_SBS_API_JURISDICTIONS) + ")"
        re_join_cte = (
            """
            re_active AS (
                SELECT DISTINCT licensing_state, first_last_norm
                FROM tmp_multi_state_real_estate
                WHERE is_individual_license AND is_active AND first_last_norm IS NOT NULL
            ),
            """
            if has_mre_tbl
            else "re_active AS (SELECT NULL::VARCHAR AS licensing_state, NULL::VARCHAR AS first_last_norm WHERE false),"
        )
        prev_sbs_cte = (
            """
            prev_sbs_done AS (
                SELECT DISTINCT
                    trim(st_tok) AS jur,
                    first_last_norm
                FROM (
                    SELECT
                        first_last_norm,
                        unnest(string_split(COALESCE(licensed_states_csv, ''), ',')) AS st_tok
                    FROM _prev_r2_ins_raw
                    WHERE first_last_norm IS NOT NULL
                )
                WHERE trim(st_tok) <> ''
            ),
            """
            if (reuse_cached_base_states and has_prev_ins)
            else "prev_sbs_done AS (SELECT NULL::VARCHAR AS jur, NULL::VARCHAR AS first_last_norm WHERE false),"
        )
        sbs_rows = con.execute(
            f"""
            WITH {re_join_cte}
            {prev_sbs_cte}
            raw_cands AS (
                SELECT
                    s.primary_branch_state AS jur,
                    upper(split_part(trim(s.first_name), ' ', 1)) AS fn,
                    upper(trim(s.last_name)) AS ln,
                    s.first_last_norm,
                    CASE
                        WHEN ra.first_last_norm IS NOT NULL AND (s.oba_mentions_pc_insurance OR s.oba_mentions_insurance) THEN 1
                        WHEN ra.first_last_norm IS NOT NULL THEN 2
                        WHEN s.oba_mentions_pc_insurance THEN 3
                        WHEN s.oba_mentions_insurance AND s.oba_mentions_real_estate THEN 4
                        WHEN s.oba_mentions_insurance THEN 5
                        ELSE 6
                    END AS prio
                FROM tmp_sec_iapd s
                LEFT JOIN re_active ra
                  ON s.primary_branch_state = ra.licensing_state
                 AND s.first_last_norm = ra.first_last_norm
                LEFT JOIN prev_sbs_done pd
                  ON s.primary_branch_state = pd.jur
                 AND s.first_last_norm = pd.first_last_norm
                WHERE s.primary_branch_state IN {sbs_jurs_sql}
                  AND s.first_name IS NOT NULL
                  AND s.last_name IS NOT NULL
                  AND s.first_last_norm IS NOT NULL
                  AND pd.first_last_norm IS NULL
                  AND (
                      ra.first_last_norm IS NOT NULL
                      OR s.oba_mentions_pc_insurance
                      OR s.oba_mentions_insurance
                      OR s.active_bd_agent_flag
                  )
            ),
            dedup AS (
                SELECT jur, fn, ln, min(prio) AS best_prio
                FROM raw_cands
                WHERE length(fn) >= 2 AND length(ln) >= 2
                GROUP BY 1, 2, 3
            ),
            ranked AS (
                SELECT
                    jur,
                    fn,
                    ln,
                    best_prio,
                    row_number() OVER (PARTITION BY jur ORDER BY best_prio ASC, ln ASC, fn ASC) AS rn_in_jur
                FROM dedup
            )
            SELECT jur, fn, ln
            FROM ranked
            WHERE best_prio <= 4 OR rn_in_jur <= 160
            ORDER BY
                (rn_in_jur <= 80) DESC,
                best_prio ASC,
                rn_in_jur ASC,
                jur ASC
            LIMIT {int(max_sbs_candidates)}
            """
        ).fetchall()
        sbs_queries = [{"jurisdiction": r[0], "first_name": r[1], "last_name": r[2]} for r in sbs_rows]
        if sbs_queries:
            sbs_shards = [sbs_queries[i : i + 450] for i in range(0, len(sbs_queries), 450)]
            print(
                f"[insurance:naic_sbs] querying {len(sbs_queries):,} candidates across 28 SBS jurisdictions ({len(sbs_shards)} Modal shards)",
                flush=True,
            )
            sbs_jsonl = os.path.join(stage, "naic_sbs_producers.jsonl")
            sbs_matched = 0
            try:
                try:
                    sbs_fn = modal.Function.from_name(APP_NAME, "fetch_naic_sbs_producers_shard")
                    sbs_batches = list(sbs_fn.map(sbs_shards))
                except Exception as exc:  # noqa: BLE001
                    print(f"WARN [insurance:naic_sbs] remote .map fallback to local async ({exc})", flush=True)
                    sbs_batches = [asyncio.run(lookup_naic_sbs_candidates_shard_async(sbs_queries))]
                with open(sbs_jsonl, "w", encoding="utf-8") as sfh:
                    for b_lines in sbs_batches:
                        if b_lines:
                            sfh.write("\n".join(b_lines) + "\n")
                            sbs_matched += len(b_lines)
                if sbs_matched > 0:
                    safe_sbs = sbs_jsonl.replace("'", "''")
                    con.execute(
                        f"""
                        CREATE OR REPLACE TEMP TABLE _ins_sbs_norm AS
                        SELECT * FROM read_json(
                            '{safe_sbs}',
                            format='newline_delimited',
                            columns={{
                                'licensing_state': 'VARCHAR',
                                'npn': 'VARCHAR',
                                'license_number': 'VARCHAR',
                                'first_name': 'VARCHAR',
                                'middle_name': 'VARCHAR',
                                'last_name': 'VARCHAR',
                                'suffix': 'VARCHAR',
                                'qualification_desc': 'VARCHAR',
                                'is_pc_producer': 'BOOLEAN',
                                'is_pc_adjuster': 'BOOLEAN',
                                'is_life_health': 'BOOLEAN',
                                'is_variable': 'BOOLEAN',
                                'is_surplus_lines': 'BOOLEAN',
                                'email_address': 'VARCHAR',
                                'business_phone': 'VARCHAR',
                                'address': 'VARCHAR',
                                'city': 'VARCHAR',
                                'state': 'VARCHAR',
                                'zip5': 'VARCHAR',
                                'issue_date': 'VARCHAR',
                                'expiration_date': 'VARCHAR'
                            }}
                        )
                        """
                    )
                    counts["naic_sbs_queries"] = len(sbs_queries)
                    counts["naic_sbs_matched_rows"] = con.execute("SELECT count(*) FROM _ins_sbs_norm").fetchone()[0]
                    branch_selects.append("SELECT * FROM _ins_sbs_norm")
                    print(f"[insurance:naic_sbs] matched {counts['naic_sbs_matched_rows']:,} direct SBS licenses", flush=True)
            finally:
                if os.path.exists(sbs_jsonl):
                    os.unlink(sbs_jsonl)

    # Project previously cached R2 producers for all non-refreshed states (monotonic preservation + FL/TX/IL cache reuse)
    if has_prev_ins:
        excl_sql = (
            "(" + ", ".join(f"'{s}'" for s in sorted(fresh_ins_states)) + ")"
            if fresh_ins_states
            else "('__NONE__')"
        )
        con.execute(
            f"""
            CREATE OR REPLACE TEMP TABLE _ins_cached_prev_norm AS
            WITH expanded AS (
                SELECT
                    p.*,
                    unnest(
                        CASE
                            WHEN COALESCE(trim(p.license_numbers_csv), '') <> ''
                                THEN string_split(p.license_numbers_csv, '; ')
                            ELSE [COALESCE(NULLIF(split_part(COALESCE(p.licensed_states_csv, ''), ',', 1), ''), COALESCE(p.state, 'US')) || ':' || COALESCE(p.npn, p.producer_uid)]
                        END
                    ) AS lic_pair
                FROM _prev_r2_ins_raw p
            ),
            parsed_pairs AS (
                SELECT
                    *,
                    trim(split_part(lic_pair, ':', 1)) AS pair_state,
                    NULLIF(trim(substr(lic_pair, length(split_part(lic_pair, ':', 1)) + 2)), '') AS pair_lic_no
                FROM expanded
            )
            SELECT
                pair_state AS licensing_state,
                npn,
                COALESCE(pair_lic_no, npn, producer_uid) AS license_number,
                first_name,
                middle_name,
                last_name,
                suffix,
                COALESCE(lines_of_authority_csv, 'INSURANCE PRODUCER') AS qualification_desc,
                COALESCE(has_pc_producer, false) AS is_pc_producer,
                COALESCE(has_pc_adjuster, false) AS is_pc_adjuster,
                COALESCE(has_life_health, false) AS is_life_health,
                COALESCE(has_variable_contracts, false) AS is_variable,
                COALESCE(has_surplus_lines, false) AS is_surplus_lines,
                email_address,
                business_phone,
                address,
                city,
                state,
                postal_code AS zip5,
                earliest_issue_date AS issue_date,
                latest_expiration_date AS expiration_date
            FROM parsed_pairs
            WHERE pair_state <> ''
              AND pair_state NOT IN {excl_sql}
            """
        )
        n_cached_pairs = con.execute("SELECT count(*) FROM _ins_cached_prev_norm").fetchone()[0]
        if n_cached_pairs > 0:
            counts["cached_prev_license_rows"] = n_cached_pairs
            branch_selects.append("SELECT * FROM _ins_cached_prev_norm")
            print(f"[insurance] projected {n_cached_pairs:,} cached R2 state-license pairs", flush=True)

    if not branch_selects:
        raise RuntimeError("All multi-state insurance producer feeds failed")

    nyc_zip_pred = _nyc_zip5_sql("postal_code")

    con.execute(
        f"""
        CREATE OR REPLACE TEMP TABLE tmp_insurance_producers AS
        WITH unioned AS (
            {" UNION ALL ".join(branch_selects)}
        ),
        keyed AS (
            SELECT
                *,
                {_alpha_token_sql("split_part(trim(COALESCE(first_name, '')), ' ', 1)")} AS first_token_norm,
                {_alpha_token_sql('last_name')} AS last_norm,
                NULLIF(substr(COALESCE({_alpha_token_sql('middle_name')}, ''), 1, 1), '') AS middle_initial
            FROM unioned
            WHERE {_alpha_token_sql('first_name')} IS NOT NULL
              AND {_alpha_token_sql('last_name')} IS NOT NULL
        ),
        -- Bridge IL rows (which omit NPN) to FL/TX NPN when exact first_token_norm + last_norm + zip5 uniquely match an NPN
        npn_bridge AS (
            SELECT
                first_token_norm,
                last_norm,
                zip5,
                min(npn) AS bridged_npn
            FROM keyed
            WHERE npn IS NOT NULL AND zip5 IS NOT NULL
            GROUP BY 1, 2, 3
            HAVING min(npn) = max(npn)
        ),
        resolved AS (
            SELECT
                k.*,
                COALESCE(k.npn, b.bridged_npn) AS canonical_npn,
                COALESCE(
                    'npn:' || COALESCE(k.npn, b.bridged_npn),
                    'person:' || k.first_token_norm || '_' || k.last_norm || ':' || COALESCE(k.zip5, k.licensing_state || '_' || k.license_number)
                ) AS producer_uid,
                (CASE WHEN k.state = 'NY' THEN 100 ELSE 0 END)
                + (CASE WHEN k.state = k.licensing_state THEN 20 ELSE 0 END)
                + (CASE WHEN k.email_address IS NOT NULL THEN 10 ELSE 0 END)
                + (CASE WHEN k.address IS NOT NULL THEN 5 ELSE 0 END)
                + (CASE WHEN k.zip5 IS NOT NULL THEN 2 ELSE 0 END) AS addr_prio
            FROM keyed k
            LEFT JOIN npn_bridge b
              ON k.first_token_norm = b.first_token_norm
             AND k.last_norm = b.last_norm
             AND k.zip5 = b.zip5
        ),
        rolled AS (
            SELECT
                producer_uid,
                max(canonical_npn) AS npn,
                arg_max(first_name, length(COALESCE(first_name, ''))) AS first_name,
                arg_max(middle_name, length(COALESCE(middle_name, ''))) AS middle_name,
                max(middle_initial) AS middle_initial,
                arg_max(last_name, length(COALESCE(last_name, ''))) AS last_name,
                max(suffix) AS suffix,
                min(first_token_norm) || ' ' || min(last_norm) AS first_last_norm,
                arg_max(address, addr_prio) FILTER (WHERE address IS NOT NULL) AS primary_address,
                arg_max(city, addr_prio) FILTER (WHERE city IS NOT NULL) AS primary_city,
                CASE
                    WHEN bool_or(state = 'NY') AND NOT bool_or(state = licensing_state AND state <> 'NY') THEN 'NY'
                    ELSE arg_max(state, addr_prio) FILTER (WHERE state IS NOT NULL)
                END AS state,
                arg_max(zip5, addr_prio) FILTER (WHERE zip5 IS NOT NULL) AS primary_zip5,
                bool_or(state = 'NY') AS is_ny_address,
                arg_max(email_address, addr_prio) FILTER (WHERE email_address IS NOT NULL) AS email_address,
                arg_max(business_phone, addr_prio) FILTER (WHERE business_phone IS NOT NULL) AS business_phone,
                array_to_string(list_sort(list_distinct(list(licensing_state))), ',') AS licensed_states_csv,
                len(list_distinct(list(licensing_state))) AS licensed_states_count,
                array_to_string(list_sort(list_distinct(list(licensing_state || ':' || license_number))), '; ') AS license_numbers_csv,
                array_to_string(list_sort(list_distinct(list(qualification_desc))), '; ') AS lines_of_authority_csv,
                bool_or(is_pc_producer) AS has_pc_producer,
                bool_or(is_pc_adjuster) AS has_pc_adjuster,
                bool_or(is_pc_producer OR is_pc_adjuster) AS has_property_casualty_any,
                bool_or(is_life_health) AS has_life_health,
                bool_or(is_variable) AS has_variable_contracts,
                bool_or(is_surplus_lines) AS has_surplus_lines,
                min(issue_date) AS earliest_issue_date,
                max(expiration_date) AS latest_expiration_date
            FROM resolved
            GROUP BY producer_uid
        )
        SELECT
            producer_uid,
            npn,
            first_name,
            middle_name,
            middle_initial,
            last_name,
            suffix,
            NULLIF(trim(concat_ws(' ', first_name, middle_name, last_name, suffix)), '') AS full_name,
            first_last_norm,
            primary_address AS address,
            primary_city AS city,
            state,
            primary_zip5 AS postal_code,
            is_ny_address,
            (
                is_ny_address
                AND (
                    {nyc_zip_pred.replace("postal_code", "primary_zip5")}
                    OR COALESCE(primary_city, '') IN {NYC_CITIES_SQL}
                )
            ) AS is_nyc_address,
            email_address,
            business_phone,
            licensed_states_csv,
            licensed_states_count,
            license_numbers_csv,
            lines_of_authority_csv,
            has_pc_producer,
            has_pc_adjuster,
            has_property_casualty_any,
            has_life_health,
            has_variable_contracts,
            has_surplus_lines,
            earliest_issue_date,
            latest_expiration_date,
            '{ingested_at_utc}' AS ingested_at_utc
        FROM rolled
        """
    )
    for tmp_ins_tbl in (
        "_ins_fl_norm",
        "_ins_tx_norm",
        "_ins_il_norm",
        "_ins_ia_norm",
        "_ins_nv_norm",
        "_ins_me_norm",
        "_ins_vt_norm",
        "_ins_oh_norm",
        "_ins_ms_norm",
        "_ins_sbs_norm",
        "_ins_cached_prev_norm",
        "_prev_r2_ins_raw",
    ):
        con.execute(f"DROP TABLE IF EXISTS {tmp_ins_tbl}")

    counts["producers_total"] = con.execute("SELECT count(*) FROM tmp_insurance_producers").fetchone()[0]
    counts["producers_with_email"] = con.execute(
        "SELECT count(*) FROM tmp_insurance_producers WHERE email_address IS NOT NULL"
    ).fetchone()[0]
    counts["producers_with_phone"] = con.execute(
        "SELECT count(*) FROM tmp_insurance_producers WHERE business_phone IS NOT NULL"
    ).fetchone()[0]
    counts["producers_ny"] = con.execute("SELECT count(*) FROM tmp_insurance_producers WHERE is_ny_address").fetchone()[0]
    counts["producers_ny_pc"] = con.execute(
        "SELECT count(*) FROM tmp_insurance_producers WHERE is_ny_address AND has_pc_producer"
    ).fetchone()[0]
    print(
        f"[insurance] rolled up {counts['producers_total']:,} producers "
        f"(with_email={counts['producers_with_email']:,}, with_phone={counts['producers_with_phone']:,}, ny={counts['producers_ny']:,})",
        flush=True,
    )
    return counts


# ---------------------------------------------------------------------------
# Stage 4: FINRA BrokerCheck NY/Tri-State Active Directory + Exam Profile Enrichment
# ---------------------------------------------------------------------------


async def _lookup_brokercheck_exact_names_async(names: list[str]) -> list[str]:
    """Exact full-name BrokerCheck lookup for multi-licensed NY individuals outside SEC IAPD (BD-only catch)."""
    import httpx

    if not names:
        return []

    seen_crds: set[str] = set()
    out_lines: list[str] = []
    sem = asyncio.Semaphore(3)
    lock = asyncio.Lock()
    backoffs = (1.5, 3.0, 6.0, 12.0, 20.0)

    limits = httpx.Limits(max_connections=6, max_keepalive_connections=4)
    async with httpx.AsyncClient(
        timeout=25.0,
        headers={"User-Agent": BROWSER_UA},
        limits=limits,
        follow_redirects=True,
    ) as client:

        async def _one_name(full_fl: str) -> None:
            parts = full_fl.strip().split()
            if len(parts) < 2:
                return
            want_fn, want_ln = _norm_alpha(parts[0]), _norm_alpha(parts[-1])
            params = {
                "query": full_fl,
                "filter": "active=true",
                "nrows": 25,
                "start": 0,
                "hl": "false",
                "wt": "json",
            }
            data: dict[str, Any] | None = None
            for attempt in range(len(backoffs) + 1):
                try:
                    async with sem:
                        await asyncio.sleep(0.06)
                        resp = await client.get(BROKERCHECK_SEARCH_URL, params=params)
                    if resp.status_code == 429 or resp.status_code >= 500:
                        if attempt < len(backoffs):
                            await asyncio.sleep(backoffs[attempt])
                            continue
                        return
                    resp.raise_for_status()
                    d = resp.json()
                    if d.get("errorCode") and d.get("hits") is None:
                        if attempt < len(backoffs):
                            await asyncio.sleep(backoffs[attempt])
                            continue
                        return
                    data = d
                    break
                except Exception:  # noqa: BLE001
                    if attempt < len(backoffs):
                        await asyncio.sleep(backoffs[attempt])
                        continue
                    return

            if not data:
                return
            hits = (data.get("hits") or {}).get("hits") or []
            if not hits:
                return

            async with lock:
                for h in hits:
                    src = h.get("_source") or {}
                    crd = str(src.get("ind_source_id") or "").strip()
                    if not crd or crd in seen_crds:
                        continue
                    h_fn = _norm_alpha(str(src.get("ind_firstname") or "").split()[0] if src.get("ind_firstname") else "")
                    h_ln = _norm_alpha(src.get("ind_lastname"))
                    if h_fn != want_fn or h_ln != want_ln:
                        continue
                    emps = src.get("ind_current_employments") or src.get("ind_ia_current_employments") or []
                    b_states = sorted(
                        {str(e.get("branch_state") or "").upper() for e in emps if e.get("branch_state")}
                    )
                    seen_crds.add(crd)
                    primary_emp = emps[0] if emps else {}
                    for e in emps:
                        if str(e.get("branch_state") or "").upper() == "NY":
                            primary_emp = e
                            break
                    b_cities = sorted(
                        {str(e.get("branch_city") or "").upper() for e in emps if e.get("branch_city")}
                    )
                    b_zips = sorted(
                        {
                            re.sub(r"[^0-9]", "", str(e.get("branch_zip") or ""))[:5]
                            for e in emps
                            if len(re.sub(r"[^0-9]", "", str(e.get("branch_zip") or ""))) >= 5
                        }
                    )
                    oth = [str(x).strip() for x in (src.get("ind_other_names") or []) if str(x).strip()]
                    rec = {
                        "crd_number": crd,
                        "first_name": (src.get("ind_firstname") or "").strip() or None,
                        "middle_name": (src.get("ind_middlename") or "").strip() or None,
                        "last_name": (src.get("ind_lastname") or "").strip() or None,
                        "name_suffix": (src.get("ind_namesuffix") or "").strip() or None,
                        "other_names_csv": "; ".join(oth) if oth else None,
                        "bc_scope": (src.get("ind_bc_scope") or "").strip() or None,
                        "ia_scope": (src.get("ind_ia_scope") or "").strip() or None,
                        "bc_disclosure_flag": (src.get("ind_bc_disclosure_fl") or "") == "Y",
                        "approved_finra_reg_count": int(src.get("ind_approved_finra_registration_count") or 0),
                        "industry_start_date": (src.get("ind_industry_cal_date") or "").strip() or None,
                        "primary_firm_crd": str(primary_emp.get("firm_id") or "").strip() or None,
                        "primary_firm_name": (primary_emp.get("firm_name") or "").strip() or None,
                        "primary_branch_city": (primary_emp.get("branch_city") or "").strip().upper() or None,
                        "primary_branch_state": (primary_emp.get("branch_state") or "").strip().upper() or None,
                        "primary_branch_zip5": re.sub(
                            r"[^0-9]", "", str(primary_emp.get("branch_zip") or "")
                        )[:5]
                        or None,
                        "all_branch_states_csv": ",".join(b_states) if b_states else None,
                        "all_branch_cities_csv": ";".join(b_cities[:25]) if b_cities else None,
                        "all_branch_zips_csv": ",".join(b_zips[:25]) if b_zips else None,
                    }
                    out_lines.append(json.dumps(rec))

        await asyncio.gather(*(_one_name(nm) for nm in names))
    return out_lines


@app.function(cpu=1, memory=1024, timeout=900, retries=1, max_containers=20)
def fetch_brokercheck_names_shard(names: list[str]) -> list[str]:
    return asyncio.run(_lookup_brokercheck_exact_names_async(names))


def _classify_exam_codes(exams_raw: list[dict[str, Any]]) -> dict[str, Any]:
    codes: set[str] = set()
    has_sie = False
    has_s7 = False
    has_s79 = False
    has_s66 = False
    has_s63 = False
    has_s65 = False
    has_s24 = False
    has_s6 = False
    has_s57 = False
    has_s52 = False
    has_s62 = False
    has_s82 = False
    has_s99 = False

    for ex in exams_raw:
        cat = str(ex.get("examCategory") or "").strip()
        if not cat:
            continue
        cu = cat.upper().strip()
        codes.add(cat)
        if cu == "SIE":
            has_sie = True
        elif re.match(r"^SERIES\s*7(TO)?$", cu):
            has_s7 = True
        elif re.match(r"^SERIES\s*79(TO)?$", cu):
            has_s79 = True
        elif re.match(r"^SERIES\s*66$", cu):
            has_s66 = True
        elif re.match(r"^SERIES\s*63$", cu):
            has_s63 = True
        elif re.match(r"^SERIES\s*65$", cu):
            has_s65 = True
        elif re.match(r"^SERIES\s*24$", cu):
            has_s24 = True
        elif re.match(r"^SERIES\s*6(TO)?$", cu):
            has_s6 = True
        elif re.match(r"^SERIES\s*57(TO)?$", cu):
            has_s57 = True
        elif re.match(r"^SERIES\s*52(TO)?$", cu):
            has_s52 = True
        elif re.match(r"^SERIES\s*62(TO)?$", cu):
            has_s62 = True
        elif re.match(r"^SERIES\s*82(TO)?$", cu):
            has_s82 = True
        elif re.match(r"^SERIES\s*99(TO)?$", cu):
            has_s99 = True

    return {
        "all_exams_csv": ",".join(sorted(codes)) if codes else None,
        "exams_count": len(codes),
        "has_sie": has_sie,
        "has_s7": has_s7,
        "has_s79": has_s79,
        "has_s66": has_s66,
        "has_s63": has_s63,
        "has_s65": has_s65,
        "has_s24": has_s24,
        "has_s6": has_s6,
        "has_s57": has_s57,
        "has_s52": has_s52,
        "has_s62": has_s62,
        "has_s82": has_s82,
        "has_s99": has_s99,
    }


async def _enrich_brokercheck_crd_shard_async(crds: list[str]) -> list[str]:
    """Fetch BrokerCheck individual exam & state-registration profiles for one container shard."""
    import httpx

    if not crds:
        return []

    sem = asyncio.Semaphore(4)
    detail_backoffs = (1.5, 3.0, 6.0, 12.0, 20.0)

    limits = httpx.Limits(max_connections=8, max_keepalive_connections=6)
    async with httpx.AsyncClient(
        timeout=25.0,
        headers={"User-Agent": BROWSER_UA},
        limits=limits,
        follow_redirects=True,
    ) as client:

        async def _fetch_one(crd: str) -> str | None:
            url = f"{BROKERCHECK_SEARCH_URL}/{crd}"
            for attempt in range(len(detail_backoffs) + 1):
                try:
                    async with sem:
                        await asyncio.sleep(0.04)
                        resp = await client.get(url)
                    if resp.status_code == 404:
                        return None
                    if resp.status_code == 429 or resp.status_code >= 500:
                        if attempt < len(detail_backoffs):
                            await asyncio.sleep(detail_backoffs[attempt])
                            continue
                        return None
                    resp.raise_for_status()
                    hits = (resp.json().get("hits") or {}).get("hits") or []
                    if not hits:
                        return None
                    raw_content = (hits[0].get("_source") or {}).get("content")
                    if not raw_content:
                        return None
                    c = json.loads(raw_content)
                    all_exams = (
                        (c.get("productExamCategory") or [])
                        + (c.get("principalExamCategory") or [])
                        + (c.get("stateExamCategory") or [])
                    )
                    ex_flags = _classify_exam_codes(all_exams)

                    reg_states_bc: set[str] = set()
                    reg_states_ia: set[str] = set()
                    ny_bc = False
                    ny_ia = False
                    for rs in c.get("registeredStates") or []:
                        if str(rs.get("status") or "").upper() != "APPROVED":
                            continue
                        st_name = str(rs.get("state") or "").strip()
                        scope = str(rs.get("regScope") or "").upper()
                        if scope == "BC":
                            reg_states_bc.add(st_name)
                            if st_name.upper() == "NEW YORK":
                                ny_bc = True
                        elif scope == "IA":
                            reg_states_ia.add(st_name)
                            if st_name.upper() == "NEW YORK":
                                ny_ia = True

                    rec = {
                        "crd_number": crd,
                        "exams_enriched": True,
                        "exams_json": json.dumps(all_exams) if all_exams else None,
                        "ny_bc_approved": ny_bc,
                        "ny_ia_approved_bc": ny_ia,
                        "bc_approved_states_count": len(reg_states_bc),
                        "ia_approved_states_count": len(reg_states_ia),
                        **ex_flags,
                    }
                    return json.dumps(rec)
                except Exception:  # noqa: BLE001
                    if attempt < len(detail_backoffs):
                        await asyncio.sleep(detail_backoffs[attempt])
                        continue
            return None

        out: list[str] = []
        for start in range(0, len(crds), 200):
            batch = crds[start : start + 200]
            lines = await asyncio.gather(*(_fetch_one(c) for c in batch))
            out.extend(ln for ln in lines if ln is not None)
        return out


@app.function(cpu=1, memory=1024, timeout=900, retries=1, max_containers=16)
def fetch_brokercheck_crd_exams_shard(crds: list[str]) -> list[str]:
    return asyncio.run(_enrich_brokercheck_crd_shard_async(crds))


def _fanout_brokercheck_crd_details(crds: list[str], out_jsonl: str, shard_size: int = 600) -> int:
    """Distribute BrokerCheck CRD exam profile fetches across parallel Modal containers (distinct IPs)."""
    if not crds:
        with open(out_jsonl, "w", encoding="utf-8"):
            pass
        return 0

    shards = [crds[i : i + shard_size] for i in range(0, len(crds), shard_size)]
    t0 = time.monotonic()
    enriched = 0
    try:
        fn = modal.Function.from_name(APP_NAME, "fetch_brokercheck_crd_exams_shard")
        print(f"[brokercheck_exams] fanning out {len(crds):,} CRDs across {len(shards)} Modal shard(s)", flush=True)
        with open(out_jsonl, "w", encoding="utf-8") as fh:
            for idx, lines in enumerate(fn.map(shards), start=1):
                if lines:
                    fh.write("\n".join(lines) + "\n")
                    enriched += len(lines)
                if idx % 5 == 0 or idx == len(shards):
                    print(
                        f"  [brokercheck_exams] {idx}/{len(shards)} shards done -> enriched={enriched:,} ({time.monotonic() - t0:.1f}s)",
                        flush=True,
                    )
        return enriched
    except Exception as exc:  # noqa: BLE001
        print(f"WARN [brokercheck_exams] remote .map fallback to local async ({exc})", flush=True)
        lines = asyncio.run(_enrich_brokercheck_crd_shard_async(crds))
        with open(out_jsonl, "w", encoding="utf-8") as fh:
            if lines:
                fh.write("\n".join(lines) + "\n")
        return len(lines)


def _register_optional_r2_dataset(con, view_name: str, dataset_name: str, cols: list[str]) -> bool:
    import lance

    uri = f"{ACTIVE_BASE}{dataset_name}/"
    try:
        ds = lance.dataset(uri, storage_options=r2_storage_options())
        avail = [c for c in cols if c in ds.schema.names]
        if not avail:
            return False
        tbl = ds.scanner(columns=avail).to_table()
        con.register(view_name, tbl)
        print(f"[r2_ref] registered {dataset_name} ({tbl.num_rows:,} rows)", flush=True)
        return True
    except Exception as exc:  # noqa: BLE001
        print(f"INFO [r2_ref] {dataset_name} not available yet ({exc})", flush=True)
        return False


def _build_finra_ny_temp_table(
    con,
    stage: str,
    ingested_at_utc: str,
    *,
    max_priority2_exam_crds: int = 12_000,
) -> dict[str, Any]:
    # Pre-register existing R2 FINRA dataset (if present) so previously discovered BD-only CRDs are monotonically preserved
    has_prev_spine = _register_optional_r2_dataset(
        con,
        "r_prev_finra_spine",
        DS_FINRA_NY,
        [
            "crd_number",
            "first_name",
            "middle_name",
            "last_name",
            "suffix",
            "first_last_norm",
            "alias_names_csv",
            "bc_active",
            "ia_active",
            "bc_disclosure_flag",
            "approved_finra_reg_count",
            "industry_start_date",
            "primary_firm_crd",
            "primary_firm_name",
            "primary_branch_city",
            "primary_branch_state",
            "primary_branch_zip5",
            "all_branch_states_csv",
            "all_branch_cities_csv",
            "all_branch_zips_csv",
        ],
    )
    if has_prev_spine:
        con.execute(
            """
            CREATE OR REPLACE TEMP TABLE _prev_finra_bd_cache AS
            SELECT * FROM r_prev_finra_spine
            """
        )
    else:
        con.execute(
            """
            CREATE OR REPLACE TEMP TABLE _prev_finra_bd_cache (
                crd_number VARCHAR,
                first_name VARCHAR,
                middle_name VARCHAR,
                last_name VARCHAR,
                suffix VARCHAR,
                first_last_norm VARCHAR,
                alias_names_csv VARCHAR,
                bc_active BOOLEAN,
                ia_active BOOLEAN,
                bc_disclosure_flag BOOLEAN,
                approved_finra_reg_count INTEGER,
                industry_start_date VARCHAR,
                primary_firm_crd VARCHAR,
                primary_firm_name VARCHAR,
                primary_branch_city VARCHAR,
                primary_branch_state VARCHAR,
                primary_branch_zip5 VARCHAR,
                all_branch_states_csv VARCHAR,
                all_branch_cities_csv VARCHAR,
                all_branch_zips_csv VARCHAR
            )
            """
        )

    # Discover any NEW BD-only (non-IAPD) active FINRA reps among 9-state Real Estate x P&C Insurance individuals via sharded exact-name lookup
    bd_only_candidate_names = [
        r[0]
        for r in con.execute(
            """
            WITH active_re AS (
                SELECT
                    first_last_norm,
                    middle_initial,
                    licensing_state,
                    count(*) OVER (PARTITION BY licensing_state, first_last_norm) AS st_freq
                FROM tmp_multi_state_real_estate
                WHERE is_individual_license AND is_active AND first_last_norm IS NOT NULL
            ),
            cands AS (
                SELECT
                    r.first_last_norm,
                    bool_or(r.licensing_state = 'NY') AS is_ny_re,
                    min(r.st_freq) AS min_st_freq
                FROM active_re r
                JOIN tmp_insurance_producers p
                  ON r.first_last_norm = p.first_last_norm
                 AND (p.state = r.licensing_state OR (r.licensing_state = 'NY' AND p.is_ny_address))
                 AND p.has_pc_producer
                 AND (r.middle_initial IS NULL OR p.middle_initial IS NULL OR r.middle_initial = p.middle_initial)
                LEFT JOIN tmp_sec_iapd s
                  ON r.first_last_norm = s.first_last_norm
                LEFT JOIN _prev_finra_bd_cache prev
                  ON r.first_last_norm = prev.first_last_norm
                WHERE prev.crd_number IS NULL
                  AND s.crd_number IS NULL
                  AND (r.licensing_state = 'NY' OR r.st_freq <= 2)
                GROUP BY 1
            )
            SELECT first_last_norm
            FROM cands
            ORDER BY is_ny_re DESC, min_st_freq ASC, first_last_norm ASC
            LIMIT 3500
            """
        ).fetchall()
    ]
    dir_jsonl = os.path.join(stage, "bc_ny_dir.jsonl")
    harvested = 0
    if bd_only_candidate_names:
        name_shards = [bd_only_candidate_names[i : i + 100] for i in range(0, len(bd_only_candidate_names), 100)]
        print(
            f"[finra_ny] probing {len(bd_only_candidate_names):,} NY/9-state RE x Insurance exact names across {len(name_shards)} Modal shard(s) for BD-only CRDs",
            flush=True,
        )
        seen_bd_crds: set[str] = set()
        try:
            name_fn = modal.Function.from_name(APP_NAME, "fetch_brokercheck_names_shard")
            shard_iter = name_fn.map(name_shards)
            all_batches = list(shard_iter)
        except Exception as exc:  # noqa: BLE001
            print(f"WARN [finra_ny] name_fn.map fallback to local ({exc})", flush=True)
            all_batches = [asyncio.run(_lookup_brokercheck_exact_names_async(bd_only_candidate_names))]
        with open(dir_jsonl, "w", encoding="utf-8") as fh:
            for batch_lines in all_batches:
                for ln in batch_lines:
                    crd_k = json.loads(ln).get("crd_number")
                    if crd_k and crd_k not in seen_bd_crds:
                        seen_bd_crds.add(crd_k)
                        fh.write(ln + "\n")
                        harvested += 1
    else:
        with open(dir_jsonl, "w", encoding="utf-8"):
            pass
    print(f"[finra_ny] discovered {harvested:,} active BrokerCheck records from exact multi-license name probe", flush=True)

    safe_dir = dir_jsonl.replace("'", "''")
    nyc_zip_pred = _nyc_zip5_sql("primary_branch_zip5")

    con.execute(
        f"""
        CREATE OR REPLACE TEMP TABLE _bc_dir_raw AS
        WITH fresh_bc AS (
            SELECT *, 1 AS src_prio FROM read_json(
                '{safe_dir}',
                format='newline_delimited',
                columns={{
                    'crd_number': 'VARCHAR',
                    'first_name': 'VARCHAR',
                    'middle_name': 'VARCHAR',
                    'last_name': 'VARCHAR',
                    'name_suffix': 'VARCHAR',
                    'other_names_csv': 'VARCHAR',
                    'bc_scope': 'VARCHAR',
                    'ia_scope': 'VARCHAR',
                    'bc_disclosure_flag': 'BOOLEAN',
                    'approved_finra_reg_count': 'INTEGER',
                    'industry_start_date': 'VARCHAR',
                    'primary_firm_crd': 'VARCHAR',
                    'primary_firm_name': 'VARCHAR',
                    'primary_branch_city': 'VARCHAR',
                    'primary_branch_state': 'VARCHAR',
                    'primary_branch_zip5': 'VARCHAR',
                    'all_branch_states_csv': 'VARCHAR',
                    'all_branch_cities_csv': 'VARCHAR',
                    'all_branch_zips_csv': 'VARCHAR'
                }}
            )
        ),
        prev_bd_only AS (
            SELECT
                p.crd_number,
                p.first_name,
                p.middle_name,
                p.last_name,
                p.suffix AS name_suffix,
                p.alias_names_csv AS other_names_csv,
                CASE WHEN COALESCE(p.bc_active, false) THEN 'ACTIVE' ELSE NULL END AS bc_scope,
                CASE WHEN COALESCE(p.ia_active, false) THEN 'ACTIVE' ELSE NULL END AS ia_scope,
                COALESCE(p.bc_disclosure_flag, false) AS bc_disclosure_flag,
                COALESCE(p.approved_finra_reg_count, 0) AS approved_finra_reg_count,
                p.industry_start_date,
                p.primary_firm_crd,
                p.primary_firm_name,
                p.primary_branch_city,
                p.primary_branch_state,
                p.primary_branch_zip5,
                p.all_branch_states_csv,
                p.all_branch_cities_csv,
                p.all_branch_zips_csv,
                2 AS src_prio
            FROM _prev_finra_bd_cache p
            LEFT JOIN tmp_sec_iapd s ON p.crd_number = s.crd_number
            WHERE s.crd_number IS NULL AND trim(COALESCE(p.crd_number, '')) <> ''
        ),
        unioned_bc AS (
            SELECT * FROM fresh_bc
            UNION ALL
            SELECT * FROM prev_bd_only
        )
        SELECT * EXCLUDE (src_prio)
        FROM unioned_bc
        QUALIFY row_number() OVER (PARTITION BY crd_number ORDER BY src_prio ASC) = 1
        """
    )
    os.unlink(dir_jsonl)

    # Combine NY / Tri-State commuter belt + nationwide 50-state+DC IAPD reps matching active Real Estate or P&C Insurance rosters
    con.execute(
        f"""
        CREATE OR REPLACE TEMP TABLE _finra_ny_spine AS
        WITH active_re_by_state AS (
            SELECT DISTINCT first_last_norm, middle_initial, licensing_state
            FROM tmp_multi_state_real_estate
            WHERE is_individual_license AND is_active AND first_last_norm IS NOT NULL
        ),
        multi_state_re_iapd_crds AS (
            SELECT DISTINCT i.crd_number
            FROM tmp_sec_iapd i
            JOIN active_re_by_state mr
              ON i.first_last_norm = mr.first_last_norm
             AND (
                 i.primary_branch_state = mr.licensing_state
                 OR (mr.licensing_state IN ('DC', 'VA') AND i.primary_branch_state IN ('DC', 'MD', 'VA'))
                 OR (mr.licensing_state = 'KS' AND i.primary_branch_state IN ('KS', 'MO'))
             )
             AND (i.middle_initial IS NULL OR mr.middle_initial IS NULL OR i.middle_initial = mr.middle_initial)
        ),
        active_pc_ins_by_state AS (
            SELECT DISTINCT first_last_norm, middle_initial, state AS ins_state
            FROM tmp_insurance_producers
            WHERE has_pc_producer AND first_last_norm IS NOT NULL AND state IS NOT NULL
        ),
        multi_state_pc_ins_iapd_crds AS (
            SELECT DISTINCT i.crd_number
            FROM tmp_sec_iapd i
            JOIN active_pc_ins_by_state pi
              ON i.first_last_norm = pi.first_last_norm
             AND i.primary_branch_state = pi.ins_state
             AND (i.middle_initial IS NULL OR pi.middle_initial IS NULL OR i.middle_initial = pi.middle_initial)
        ),
        iapd_scope AS (
            SELECT *
            FROM tmp_sec_iapd
            WHERE has_ny_branch_office
               OR ny_ia_approved
               OR primary_branch_state IN ('NY', 'NJ', 'CT')
               OR regexp_matches(COALESCE(all_branch_states_csv, ''), '(^|,)(NY|NJ|CT)(,|$)')
               OR oba_mentions_real_estate
               OR oba_mentions_pc_insurance
               OR crd_number IN (SELECT crd_number FROM multi_state_re_iapd_crds)
               OR crd_number IN (SELECT crd_number FROM multi_state_pc_ins_iapd_crds)
        ),
        merged AS (
            SELECT
                COALESCE(b.crd_number, i.crd_number) AS crd_number,
                COALESCE({_clean_str_sql('b.first_name')}, i.first_name) AS first_name,
                COALESCE({_clean_str_sql('i.middle_name')}, {_clean_str_sql('b.middle_name')}) AS middle_name,
                COALESCE({_clean_str_sql('b.last_name')}, i.last_name) AS last_name,
                COALESCE({_clean_str_sql('b.name_suffix')}, i.suffix) AS suffix,
                COALESCE(i.alias_names_csv, b.other_names_csv) AS alias_names_csv,
                i.alias_first_last_pipe,
                COALESCE(upper(b.bc_scope) = 'ACTIVE', i.active_bd_agent_flag, false) AS bc_active,
                COALESCE(upper(b.ia_scope) = 'ACTIVE', i.crd_number IS NOT NULL, false) AS ia_active,
                COALESCE(b.bc_disclosure_flag, false) AS bc_disclosure_flag,
                COALESCE(b.approved_finra_reg_count, 0) AS approved_finra_reg_count,
                b.industry_start_date,
                COALESCE(b.primary_firm_crd, i.primary_firm_crd) AS primary_firm_crd,
                COALESCE(b.primary_firm_name, i.primary_firm_name) AS primary_firm_name,
                COALESCE(
                    CASE WHEN b.primary_branch_state = 'NY' THEN b.primary_branch_city END,
                    CASE WHEN i.primary_branch_state = 'NY' THEN i.primary_branch_city END,
                    b.primary_branch_city,
                    i.primary_branch_city
                ) AS primary_branch_city,
                COALESCE(
                    CASE WHEN b.primary_branch_state = 'NY' THEN 'NY' END,
                    CASE WHEN i.primary_branch_state = 'NY' THEN 'NY' END,
                    b.primary_branch_state,
                    i.primary_branch_state
                ) AS primary_branch_state,
                COALESCE(
                    CASE WHEN b.primary_branch_state = 'NY' THEN b.primary_branch_zip5 END,
                    CASE WHEN i.primary_branch_state = 'NY' THEN i.primary_branch_zip5 END,
                    b.primary_branch_zip5,
                    i.primary_branch_zip5
                ) AS primary_branch_zip5,
                COALESCE(b.all_branch_states_csv, i.all_branch_states_csv) AS all_branch_states_csv,
                COALESCE(b.all_branch_cities_csv, i.all_branch_cities_csv) AS all_branch_cities_csv,
                COALESCE(b.all_branch_zips_csv, i.all_branch_zips_csv) AS all_branch_zips_csv,
                COALESCE(i.ny_ia_approved, false) AS ny_ia_approved_iapd,
                COALESCE(i.has_s63, false) AS iapd_has_s63,
                COALESCE(i.has_s65, false) AS iapd_has_s65,
                COALESCE(i.has_s66, false) AS iapd_has_s66,
                i.designations_csv,
                COALESCE(i.has_cfa, false) AS has_cfa,
                COALESCE(i.has_cfp, false) AS has_cfp,
                COALESCE(i.has_cpa_pfs, false) AS has_cpa_pfs,
                COALESCE(i.oba_count, 0) AS oba_count,
                i.oba_descriptions_text,
                COALESCE(i.oba_mentions_real_estate, false) AS oba_mentions_real_estate,
                COALESCE(i.oba_mentions_re_agent_or_broker, false) AS oba_mentions_re_agent_or_broker,
                COALESCE(i.oba_mentions_insurance, false) AS oba_mentions_insurance,
                COALESCE(i.oba_mentions_pc_insurance, false) AS oba_mentions_pc_insurance,
                COALESCE(i.oba_mentions_cpa_tax, false) AS oba_mentions_cpa_tax,
                COALESCE(i.oba_mentions_law, false) AS oba_mentions_law
            FROM _bc_dir_raw b
            FULL OUTER JOIN iapd_scope i ON b.crd_number = i.crd_number
        ),
        normed AS (
            SELECT
                *,
                {_alpha_token_sql("split_part(trim(COALESCE(first_name, '')), ' ', 1)")} AS first_token_norm,
                {_alpha_token_sql('first_name')} AS first_full_norm,
                {_alpha_token_sql('last_name')} AS last_norm,
                NULLIF(substr(COALESCE({_alpha_token_sql('middle_name')}, ''), 1, 1), '') AS middle_initial
            FROM merged
            WHERE trim(COALESCE(crd_number, '')) <> ''
        )
        SELECT
            crd_number,
            first_name,
            middle_name,
            middle_initial,
            last_name,
            suffix,
            NULLIF(trim(concat_ws(' ', first_name, middle_name, last_name, suffix)), '') AS full_name,
            CASE
                WHEN first_token_norm IS NOT NULL AND last_norm IS NOT NULL THEN first_token_norm || ' ' || last_norm
                ELSE NULL
            END AS first_last_norm,
            CASE
                WHEN first_full_norm IS NOT NULL AND first_full_norm <> first_token_norm AND last_norm IS NOT NULL
                    THEN first_full_norm || ' ' || last_norm
                ELSE NULL
            END AS alt_first_last_norm,
            alias_names_csv,
            alias_first_last_pipe,
            bc_active,
            ia_active,
            bc_disclosure_flag,
            approved_finra_reg_count,
            industry_start_date,
            primary_firm_crd,
            primary_firm_name,
            primary_branch_city,
            primary_branch_state,
            primary_branch_zip5,
            all_branch_states_csv,
            all_branch_cities_csv,
            all_branch_zips_csv,
            (
                primary_branch_state = 'NY'
                OR list_contains(string_split(COALESCE(all_branch_states_csv, ''), ','), 'NY')
            ) AS has_ny_branch_office,
            (
                (
                    primary_branch_state = 'NY'
                    AND (
                        {nyc_zip_pred}
                        OR COALESCE(primary_branch_city, '') IN {NYC_CITIES_SQL}
                    )
                )
                OR regexp_matches(COALESCE(all_branch_zips_csv, ''), '(^|,)(100[0-9]{{2}}|101[0-9]{{2}}|102[0-9]{{2}}|1030[1-9]|1031[0-4]|104[5-7][0-9]|1100[45]|1110[1-9]|112[0-5][0-9]|113[5-9][0-9]|114[0-5][0-9]|1169[1-7])(,|$)')
            ) AS has_nyc_branch_office,
            ny_ia_approved_iapd,
            iapd_has_s63,
            iapd_has_s65,
            iapd_has_s66,
            designations_csv,
            has_cfa,
            has_cfp,
            has_cpa_pfs,
            oba_count,
            oba_descriptions_text,
            oba_mentions_real_estate,
            oba_mentions_re_agent_or_broker,
            oba_mentions_insurance,
            oba_mentions_pc_insurance,
            oba_mentions_cpa_tax,
            oba_mentions_law
        FROM normed
        """
    )

    # Check if R2 already has cached exam profiles from a prior run for monotonic preservation
    has_prev_exams = _register_optional_r2_dataset(
        con,
        "r_prev_finra_ny",
        DS_FINRA_NY,
        [
            "crd_number",
            "exams_enriched",
            "exams_json",
            "ny_bc_approved",
            "ny_ia_approved",
            "bc_approved_states_count",
            "ia_approved_states_count",
            "all_exams_csv",
            "exams_count",
            "has_sie",
            "has_s7",
            "has_s79",
            "has_s66",
            "has_s63",
            "has_s65",
            "has_s24",
            "has_s6",
            "has_s57",
            "has_s52",
            "has_s62",
            "has_s82",
            "has_s99",
        ],
    )
    if has_prev_exams:
        con.execute(
            """
            CREATE OR REPLACE TEMP TABLE _prev_exams_cache AS
            SELECT * FROM r_prev_finra_ny WHERE COALESCE(exams_enriched, false) = true
            """
        )
    else:
        con.execute(
            """
            CREATE OR REPLACE TEMP TABLE _prev_exams_cache (
                crd_number VARCHAR,
                exams_enriched BOOLEAN,
                exams_json VARCHAR,
                ny_bc_approved BOOLEAN,
                ny_ia_approved BOOLEAN,
                bc_approved_states_count INTEGER,
                ia_approved_states_count INTEGER,
                all_exams_csv VARCHAR,
                exams_count INTEGER,
                has_sie BOOLEAN,
                has_s7 BOOLEAN,
                has_s79 BOOLEAN,
                has_s66 BOOLEAN,
                has_s63 BOOLEAN,
                has_s65 BOOLEAN,
                has_s24 BOOLEAN,
                has_s6 BOOLEAN,
                has_s57 BOOLEAN,
                has_s52 BOOLEAN,
                has_s62 BOOLEAN,
                has_s82 BOOLEAN,
                has_s99 BOOLEAN
            )
            """
        )

    # Also register ny_attorney_registrations if present so Bar overlap candidates get 100% exam enrichment
    has_ny_bar = _register_optional_r2_dataset(
        con,
        "r_ny_bar",
        "ny_attorney_registrations",
        ["registration_number", "first_name", "middle_name", "last_name", "suffix", "company_name", "city", "state", "zip", "county", "law_school", "year_admitted", "status"],
    )
    if has_ny_bar:
        con.execute(
            f"""
            CREATE OR REPLACE TEMP TABLE _ny_bar_keys AS
            SELECT DISTINCT
                {_alpha_token_sql("split_part(trim(COALESCE(first_name, '')), ' ', 1)")} || ' ' || {_alpha_token_sql('last_name')} AS first_last_norm,
                NULLIF(substr(COALESCE({_alpha_token_sql('middle_name')}, ''), 1, 1), '') AS middle_initial
            FROM r_ny_bar
            WHERE {_alpha_token_sql('first_name')} IS NOT NULL
              AND {_alpha_token_sql('last_name')} IS NOT NULL
              AND upper(COALESCE(state, 'NY')) IN ('NY', 'NJ', 'CT')
            """
        )
    else:
        con.execute("CREATE OR REPLACE TEMP TABLE _ny_bar_keys (first_last_norm VARCHAR, middle_initial VARCHAR)")

    # Build distinct blocking keys across all 9 Real Estate states & Insurance Producers (state-aware & middle-initial compatible!)
    con.execute(
        """
        CREATE OR REPLACE TEMP TABLE _re_match_keys AS
        SELECT DISTINCT key_val AS first_last_norm, middle_initial, licensing_state, postal_code
        FROM (
            SELECT first_last_norm AS key_val, middle_initial, licensing_state, postal_code
            FROM tmp_multi_state_real_estate
            WHERE is_individual_license AND is_active AND first_last_norm IS NOT NULL
            UNION ALL
            SELECT alt_first_last_norm AS key_val, NULL AS middle_initial, licensing_state, postal_code
            FROM tmp_multi_state_real_estate
            WHERE is_individual_license AND is_active AND alt_first_last_norm IS NOT NULL
        )
        """
    )

    con.execute(
        """
        CREATE OR REPLACE TEMP TABLE _ins_match_keys AS
        WITH freq AS (
            SELECT
                first_last_norm,
                count(*) AS n_prod,
                sum(CASE WHEN is_ny_address THEN 1 ELSE 0 END) AS n_ny
            FROM tmp_insurance_producers
            GROUP BY 1
        )
        SELECT DISTINCT
            p.first_last_norm,
            p.middle_initial,
            p.state AS ins_state,
            p.postal_code,
            p.has_pc_producer,
            f.n_prod,
            f.n_ny
        FROM tmp_insurance_producers p
        JOIN freq f USING (first_last_norm)
        WHERE p.state IS NOT NULL OR p.is_ny_address OR f.n_prod <= 2
        """
    )

    # Priority 1: 3-way (Securities x 29-State RE x Insurance) candidates first, followed by OBA RE/P&C reps
    # and high/medium-specificity 2-way RE or P&C Insurance matches across all 50 states + DC.
    p1_rows = con.execute(
        """
        WITH sec_keys AS (
            SELECT crd_number, first_last_norm AS k, middle_initial, primary_branch_state, primary_branch_zip5 FROM _finra_ny_spine WHERE first_last_norm IS NOT NULL
            UNION ALL
            SELECT crd_number, alt_first_last_norm AS k, middle_initial, primary_branch_state, primary_branch_zip5 FROM _finra_ny_spine WHERE alt_first_last_norm IS NOT NULL
            UNION ALL
            SELECT crd_number, unnest(string_split(alias_first_last_pipe, '|')) AS k, NULL AS middle_initial, primary_branch_state, primary_branch_zip5
            FROM _finra_ny_spine WHERE alias_first_last_pipe IS NOT NULL
        ),
        re_freq AS (
            SELECT licensing_state, first_last_norm, count(*) AS n_re FROM _re_match_keys GROUP BY 1, 2
        ),
        re_hits AS (
            SELECT
                s.crd_number,
                bool_or(
                    (s.middle_initial IS NOT NULL AND r.middle_initial IS NOT NULL AND s.middle_initial = r.middle_initial)
                    OR (s.primary_branch_zip5 IS NOT NULL AND s.primary_branch_zip5 = r.postal_code)
                    OR rf.n_re <= 3
                ) AS strong_re
            FROM sec_keys s
            JOIN _re_match_keys r
              ON s.k = r.first_last_norm
             AND (r.licensing_state = 'NY' OR s.primary_branch_state = r.licensing_state)
             AND (s.middle_initial IS NULL OR r.middle_initial IS NULL OR s.middle_initial = r.middle_initial)
            JOIN re_freq rf ON r.licensing_state = rf.licensing_state AND r.first_last_norm = rf.first_last_norm
            GROUP BY 1
        ),
        ins_hits AS (
            SELECT
                s.crd_number,
                bool_or(ins.has_pc_producer) AS any_pc,
                bool_or(
                    (s.middle_initial IS NOT NULL AND ins.middle_initial IS NOT NULL AND s.middle_initial = ins.middle_initial)
                    OR (s.primary_branch_zip5 IS NOT NULL AND s.primary_branch_zip5 = ins.postal_code)
                    OR ins.n_prod <= 4
                ) AS strong_ins
            FROM sec_keys s
            JOIN _ins_match_keys ins
              ON s.k = ins.first_last_norm
             AND (ins.ins_state = s.primary_branch_state OR ins.ins_state = 'NY' OR ins.n_prod <= 2)
             AND (s.middle_initial IS NULL OR ins.middle_initial IS NULL OR s.middle_initial = ins.middle_initial)
            GROUP BY 1
        ),
        priority1 AS (
            SELECT
                f.crd_number,
                (rh.crd_number IS NOT NULL AND (ih.crd_number IS NOT NULL OR f.oba_mentions_insurance)) AS is_3way,
                COALESCE(rh.strong_re, false) AS strong_re,
                COALESCE(ih.any_pc, false) AS any_pc
            FROM _finra_ny_spine f
            LEFT JOIN re_hits rh USING (crd_number)
            LEFT JOIN ins_hits ih USING (crd_number)
            WHERE (rh.crd_number IS NOT NULL AND (ih.crd_number IS NOT NULL OR f.oba_mentions_insurance))
               OR f.oba_mentions_real_estate
               OR f.oba_mentions_pc_insurance
               OR (f.oba_mentions_insurance AND f.has_ny_branch_office)
               OR COALESCE(rh.strong_re, false)
               OR (COALESCE(ih.any_pc, false) AND COALESCE(ih.strong_ins, false))
        )
        SELECT f.crd_number
        FROM _finra_ny_spine f
        JOIN priority1 p USING (crd_number)
        LEFT JOIN _prev_exams_cache c USING (crd_number)
        WHERE c.crd_number IS NULL
          AND f.bc_active
        ORDER BY
            p.is_3way DESC,
            (f.oba_mentions_pc_insurance AND f.oba_mentions_real_estate) DESC,
            (p.strong_re AND p.any_pc) DESC,
            f.oba_mentions_pc_insurance DESC,
            f.oba_mentions_real_estate DESC,
            f.has_nyc_branch_office DESC,
            f.iapd_has_s66 DESC,
            f.crd_number ASC
        LIMIT 14000
        """
    ).fetchall()
    p1_crds = [r[0] for r in p1_rows]

    # Priority 2 (bounded per run): Remaining 2-way RE / Insurance / Bar matches + NY dual-registered S66 reps
    p2_rows = con.execute(
        f"""
        WITH sec_keys AS (
            SELECT crd_number, first_last_norm AS k, middle_initial, primary_branch_state FROM _finra_ny_spine WHERE first_last_norm IS NOT NULL
        ),
        any_2way AS (
            SELECT DISTINCT s.crd_number, 1 AS tier
            FROM sec_keys s
            JOIN _re_match_keys r ON s.k = r.first_last_norm
             AND (s.primary_branch_state = r.licensing_state OR r.licensing_state = 'NY')
             AND (s.middle_initial IS NULL OR r.middle_initial IS NULL OR s.middle_initial = r.middle_initial)
            UNION ALL
            SELECT DISTINCT s.crd_number, 2 AS tier
            FROM sec_keys s
            JOIN _ins_match_keys ins ON s.k = ins.first_last_norm
             AND (ins.ins_state = s.primary_branch_state OR ins.ins_state = 'NY')
             AND (s.middle_initial IS NULL OR ins.middle_initial IS NULL OR s.middle_initial = ins.middle_initial)
            UNION ALL
            SELECT DISTINCT s.crd_number, 3 AS tier
            FROM sec_keys s
            JOIN _ny_bar_keys b ON s.k = b.first_last_norm
             AND (s.middle_initial IS NOT NULL AND b.middle_initial IS NOT NULL AND s.middle_initial = b.middle_initial)
        ),
        best_2way AS (
            SELECT crd_number, min(tier) AS best_tier FROM any_2way GROUP BY 1
        )
        SELECT f.crd_number
        FROM _finra_ny_spine f
        LEFT JOIN best_2way b2 USING (crd_number)
        LEFT JOIN _prev_exams_cache c USING (crd_number)
        WHERE c.crd_number IS NULL
          AND f.bc_active
          AND (b2.crd_number IS NOT NULL OR f.iapd_has_s66)
        ORDER BY
            (b2.crd_number IS NOT NULL) DESC,
            COALESCE(b2.best_tier, 99) ASC,
            f.iapd_has_s66 DESC,
            f.has_nyc_branch_office DESC,
            f.crd_number ASC
        LIMIT {int(max_priority2_exam_crds)}
        """
    ).fetchall()
    p1_set = set(p1_crds)
    p2_crds = [r[0] for r in p2_rows if r[0] not in p1_set]

    target_crds = p1_crds + p2_crds
    print(
        f"[finra_ny] exam enrichment queue: priority1_cross_license={len(p1_crds):,} + priority2_ny_bd={len(p2_crds):,} -> total={len(target_crds):,}",
        flush=True,
    )

    exams_jsonl = os.path.join(stage, "bc_crd_exams.jsonl")
    newly_enriched = _fanout_brokercheck_crd_details(target_crds, exams_jsonl)
    safe_exams = exams_jsonl.replace("'", "''")

    con.execute(
        f"""
        CREATE OR REPLACE TEMP TABLE _new_exams AS
        SELECT * FROM read_json(
            '{safe_exams}',
            format='newline_delimited',
            columns={{
                'crd_number': 'VARCHAR',
                'exams_enriched': 'BOOLEAN',
                'exams_json': 'VARCHAR',
                'ny_bc_approved': 'BOOLEAN',
                'ny_ia_approved_bc': 'BOOLEAN',
                'bc_approved_states_count': 'INTEGER',
                'ia_approved_states_count': 'INTEGER',
                'all_exams_csv': 'VARCHAR',
                'exams_count': 'INTEGER',
                'has_sie': 'BOOLEAN',
                'has_s7': 'BOOLEAN',
                'has_s79': 'BOOLEAN',
                'has_s66': 'BOOLEAN',
                'has_s63': 'BOOLEAN',
                'has_s65': 'BOOLEAN',
                'has_s24': 'BOOLEAN',
                'has_s6': 'BOOLEAN',
                'has_s57': 'BOOLEAN',
                'has_s52': 'BOOLEAN',
                'has_s62': 'BOOLEAN',
                'has_s82': 'BOOLEAN',
                'has_s99': 'BOOLEAN'
            }}
        )
        """
    )
    os.unlink(exams_jsonl)

    con.execute(
        f"""
        CREATE OR REPLACE TEMP TABLE tmp_finra_ny_exams AS
        WITH exam_merged AS (
            SELECT
                crd_number,
                exams_enriched,
                exams_json,
                ny_bc_approved,
                ny_ia_approved_bc AS ny_ia_approved,
                bc_approved_states_count,
                ia_approved_states_count,
                all_exams_csv,
                exams_count,
                has_sie,
                has_s7,
                has_s79,
                has_s66,
                has_s63,
                has_s65,
                has_s24,
                has_s6,
                has_s57,
                has_s52,
                has_s62,
                has_s82,
                has_s99,
                1 AS src_prio
            FROM _new_exams
            UNION ALL
            SELECT
                crd_number,
                exams_enriched,
                exams_json,
                ny_bc_approved,
                ny_ia_approved,
                bc_approved_states_count,
                ia_approved_states_count,
                all_exams_csv,
                exams_count,
                has_sie,
                has_s7,
                has_s79,
                has_s66,
                has_s63,
                has_s65,
                has_s24,
                has_s6,
                has_s57,
                has_s52,
                has_s62,
                has_s82,
                has_s99,
                2 AS src_prio
            FROM _prev_exams_cache
        ),
        best_exam AS (
            SELECT *
            FROM exam_merged
            QUALIFY row_number() OVER (PARTITION BY crd_number ORDER BY src_prio ASC) = 1
        )
        SELECT
            s.crd_number,
            s.first_name,
            s.middle_name,
            s.middle_initial,
            s.last_name,
            s.suffix,
            s.full_name,
            s.first_last_norm,
            s.alt_first_last_norm,
            s.alias_names_csv,
            s.alias_first_last_pipe,
            s.bc_active,
            s.ia_active,
            s.bc_disclosure_flag,
            s.approved_finra_reg_count,
            s.industry_start_date,
            s.primary_firm_crd,
            s.primary_firm_name,
            s.primary_branch_city,
            s.primary_branch_state,
            s.primary_branch_zip5,
            s.all_branch_states_csv,
            s.all_branch_cities_csv,
            s.all_branch_zips_csv,
            s.has_ny_branch_office,
            s.has_nyc_branch_office,
            COALESCE(e.ny_bc_approved, false) AS ny_bc_approved,
            COALESCE(e.ny_ia_approved, s.ny_ia_approved_iapd, false) AS ny_ia_approved,
            e.bc_approved_states_count,
            e.ia_approved_states_count,
            COALESCE(e.exams_enriched, false) AS exams_enriched,
            COALESCE(e.all_exams_csv, CASE WHEN s.iapd_has_s66 THEN 'Series 66' END) AS all_exams_csv,
            COALESCE(e.exams_count, 0) AS exams_count,
            COALESCE(e.has_sie, false) AS has_sie,
            COALESCE(e.has_s7, false) AS has_s7,
            COALESCE(e.has_s79, false) AS has_s79,
            COALESCE(e.has_s66, s.iapd_has_s66, false) AS has_s66,
            COALESCE(e.has_s63, s.iapd_has_s63, false) AS has_s63,
            COALESCE(e.has_s65, s.iapd_has_s65, false) AS has_s65,
            COALESCE(e.has_s24, false) AS has_s24,
            COALESCE(e.has_s6, false) AS has_s6,
            COALESCE(e.has_s57, false) AS has_s57,
            COALESCE(e.has_s52, false) AS has_s52,
            COALESCE(e.has_s62, false) AS has_s62,
            COALESCE(e.has_s82, false) AS has_s82,
            COALESCE(e.has_s99, false) AS has_s99,
            e.exams_json,
            s.designations_csv,
            s.has_cfa,
            s.has_cfp,
            s.has_cpa_pfs,
            s.oba_count,
            s.oba_descriptions_text,
            s.oba_mentions_real_estate,
            s.oba_mentions_re_agent_or_broker,
            s.oba_mentions_insurance,
            s.oba_mentions_pc_insurance,
            s.oba_mentions_cpa_tax,
            s.oba_mentions_law,
            '{ingested_at_utc}' AS ingested_at_utc
        FROM _finra_ny_spine s
        LEFT JOIN best_exam e USING (crd_number)
        """
    )
    tot = con.execute("SELECT count(*) FROM tmp_finra_ny_exams").fetchone()[0]
    enr = con.execute("SELECT count(*) FROM tmp_finra_ny_exams WHERE exams_enriched").fetchone()[0]
    s79_s66 = con.execute(
        "SELECT count(*) FROM tmp_finra_ny_exams WHERE has_sie AND has_s7 AND has_s79 AND has_s66"
    ).fetchone()[0]
    return {
        "rows": tot,
        "harvested_bc_dir": harvested,
        "priority1_crds": len(p1_crds),
        "priority2_crds": len(p2_crds),
        "newly_enriched": newly_enriched,
        "total_exams_enriched": enr,
        "sie_s7_s79_s66_count": s79_s66,
    }


# ---------------------------------------------------------------------------
# Stage 5: Cross-Domain Individual Professional License Overlaps Mart
# ---------------------------------------------------------------------------


def _build_license_overlaps_temp_table(con, ingested_at_utc: str) -> dict[str, Any]:
    """Build cross-domain person-level licensure overlap mart across Securities, NY Real Estate,
    Insurance Producers (+ Form U4 OBA disclosures), and NY Bar Attorneys."""
    has_bar_tbl = (
        con.execute(
            "SELECT count(*) FROM duckdb_views() WHERE view_name = 'r_ny_bar'"
        ).fetchone()[0]
        > 0
    )
    if not has_bar_tbl:
        has_bar_tbl = _register_optional_r2_dataset(
            con,
            "r_ny_bar",
            "ny_attorney_registrations",
            [
                "registration_number",
                "first_name",
                "middle_name",
                "last_name",
                "suffix",
                "company_name",
                "city",
                "state",
                "zip",
                "county",
                "law_school",
                "year_admitted",
                "status",
            ],
        )

    if has_bar_tbl:
        con.execute(
            f"""
            CREATE OR REPLACE TEMP TABLE _norm_ny_bar AS
            SELECT
                trim(CAST(registration_number AS VARCHAR)) AS registration_number,
                {_clean_str_sql('first_name')} AS first_name,
                {_clean_str_sql('middle_name')} AS middle_name,
                NULLIF(substr(COALESCE({_alpha_token_sql('middle_name')}, ''), 1, 1), '') AS middle_initial,
                {_clean_str_sql('last_name')} AS last_name,
                {_alpha_token_sql("split_part(trim(COALESCE(first_name, '')), ' ', 1)")} || ' ' || {_alpha_token_sql('last_name')} AS first_last_norm,
                {_clean_str_sql('company_name')} AS law_firm_or_company,
                upper({_clean_str_sql('city')}) AS city,
                upper({_clean_str_sql('state')}) AS state,
                NULLIF(substr(regexp_replace(COALESCE(CAST(zip AS VARCHAR), ''), '[^0-9]', '', 'g'), 1, 5), '') AS zip5,
                {_clean_str_sql('law_school')} AS law_school,
                TRY_CAST(year_admitted AS INTEGER) AS year_admitted,
                upper({_clean_str_sql('status')}) AS bar_status
            FROM r_ny_bar
            WHERE {_alpha_token_sql('first_name')} IS NOT NULL
              AND {_alpha_token_sql('last_name')} IS NOT NULL
              AND NOT regexp_matches(upper(COALESCE(status, '')), '(DECEASED|DISBARRED|RESIGNED|RETIRED)')
            """
        )
    else:
        con.execute(
            """
            CREATE OR REPLACE TEMP TABLE _norm_ny_bar (
                registration_number VARCHAR,
                first_name VARCHAR,
                middle_name VARCHAR,
                middle_initial VARCHAR,
                last_name VARCHAR,
                first_last_norm VARCHAR,
                law_firm_or_company VARCHAR,
                city VARCHAR,
                state VARCHAR,
                zip5 VARCHAR,
                law_school VARCHAR,
                year_admitted INTEGER,
                bar_status VARCHAR
            )
            """
        )

    con.execute(
        f"""
        CREATE OR REPLACE TEMP TABLE tmp_license_overlaps AS
        WITH
        -- Name frequency tables to quantify exact homonym collision risk in NY
        sec_freq AS (
            SELECT first_last_norm, count(*) AS sec_name_freq
            FROM tmp_finra_ny_exams
            WHERE first_last_norm IS NOT NULL
            GROUP BY 1
        ),
        re_ind AS (
            SELECT
                *,
                count(*) OVER (PARTITION BY first_last_norm) AS re_name_freq
            FROM tmp_ny_real_estate
            WHERE is_individual_license AND first_last_norm IS NOT NULL
        ),
        mre_ind AS (
            SELECT
                *,
                count(*) OVER (PARTITION BY licensing_state, first_last_norm) AS mre_state_freq
            FROM tmp_multi_state_real_estate
            WHERE is_individual_license AND is_active AND first_last_norm IS NOT NULL
        ),
        ins_ny_or_rare AS (
            SELECT
                p.*,
                f.ins_total_freq,
                sum(CASE WHEN p.is_ny_address THEN 1 ELSE 0 END) OVER (PARTITION BY p.first_last_norm) AS ins_ny_freq
            FROM tmp_insurance_producers p
            JOIN (
                SELECT first_last_norm, count(*) AS ins_total_freq
                FROM tmp_insurance_producers
                GROUP BY 1
            ) f USING (first_last_norm)
            WHERE p.state IS NOT NULL OR p.is_ny_address OR f.ins_total_freq <= 2
        ),
        bar_ny AS (
            SELECT
                *,
                count(*) OVER (PARTITION BY first_last_norm) AS bar_name_freq
            FROM _norm_ny_bar
            WHERE state IN ('NY', 'NJ', 'CT') OR state IS NULL
        ),

        -- Expand Securities person blocking keys (primary + compound + Form U4 aliases)
        sec_keys AS (
            SELECT crd_number, first_last_norm AS match_key, middle_initial, primary_branch_state, primary_branch_zip5, has_ny_branch_office, oba_mentions_real_estate, oba_mentions_law, 'primary' AS key_kind
            FROM tmp_finra_ny_exams WHERE first_last_norm IS NOT NULL
            UNION ALL
            SELECT crd_number, alt_first_last_norm AS match_key, middle_initial, primary_branch_state, primary_branch_zip5, has_ny_branch_office, oba_mentions_real_estate, oba_mentions_law, 'alt_given' AS key_kind
            FROM tmp_finra_ny_exams WHERE alt_first_last_norm IS NOT NULL
            UNION ALL
            SELECT crd_number, unnest(string_split(alias_first_last_pipe, '|')) AS match_key, NULL AS middle_initial, primary_branch_state, primary_branch_zip5, has_ny_branch_office, oba_mentions_real_estate, oba_mentions_law, 'alias' AS key_kind
            FROM tmp_finra_ny_exams WHERE alias_first_last_pipe IS NOT NULL
        ),
        -- State-coherent 9-state Real Estate rollup per Securities CRD
        sec_multi_re_agg AS (
            SELECT
                sk.crd_number,
                array_to_string(list_sort(list_distinct(list(mr.licensing_state))), ',') AS re_licensed_states_csv,
                len(list_distinct(list(mr.licensing_state || ':' || mr.license_number))) AS re_licenses_count,
                arg_max(
                    mr.licensing_state,
                    (CASE WHEN sk.middle_initial IS NOT NULL AND mr.middle_initial IS NOT NULL AND sk.middle_initial = mr.middle_initial THEN 100 ELSE 0 END)
                    + (CASE WHEN sk.primary_branch_zip5 IS NOT NULL AND sk.primary_branch_zip5 = mr.postal_code THEN 50 ELSE 0 END)
                    + (CASE WHEN mr.is_nyc THEN 20 ELSE 0 END)
                ) AS re_primary_state,
                arg_max(
                    mr.license_number,
                    (CASE WHEN sk.middle_initial IS NOT NULL AND mr.middle_initial IS NOT NULL AND sk.middle_initial = mr.middle_initial THEN 100 ELSE 0 END)
                    + (CASE WHEN sk.primary_branch_zip5 IS NOT NULL AND sk.primary_branch_zip5 = mr.postal_code THEN 50 ELSE 0 END)
                    + (CASE WHEN mr.is_nyc THEN 20 ELSE 0 END)
                ) AS re_primary_license_number,
                arg_max(
                    mr.license_type,
                    (CASE WHEN sk.middle_initial IS NOT NULL AND mr.middle_initial IS NOT NULL AND sk.middle_initial = mr.middle_initial THEN 100 ELSE 0 END)
                    + (CASE WHEN sk.primary_branch_zip5 IS NOT NULL AND sk.primary_branch_zip5 = mr.postal_code THEN 50 ELSE 0 END)
                    + (CASE WHEN mr.is_nyc THEN 20 ELSE 0 END)
                ) AS re_primary_license_type,
                arg_max(
                    mr.brokerage_or_business_name,
                    (CASE WHEN sk.middle_initial IS NOT NULL AND mr.middle_initial IS NOT NULL AND sk.middle_initial = mr.middle_initial THEN 100 ELSE 0 END)
                    + (CASE WHEN sk.primary_branch_zip5 IS NOT NULL AND sk.primary_branch_zip5 = mr.postal_code THEN 50 ELSE 0 END)
                    + (CASE WHEN mr.is_nyc THEN 20 ELSE 0 END)
                ) AS re_primary_brokerage_name,
                arg_max(
                    mr.city,
                    (CASE WHEN sk.middle_initial IS NOT NULL AND mr.middle_initial IS NOT NULL AND sk.middle_initial = mr.middle_initial THEN 100 ELSE 0 END)
                    + (CASE WHEN sk.primary_branch_zip5 IS NOT NULL AND sk.primary_branch_zip5 = mr.postal_code THEN 50 ELSE 0 END)
                    + (CASE WHEN mr.is_nyc THEN 20 ELSE 0 END)
                ) AS re_primary_city,
                arg_max(
                    mr.email_address,
                    (CASE WHEN sk.middle_initial IS NOT NULL AND mr.middle_initial IS NOT NULL AND sk.middle_initial = mr.middle_initial THEN 100 ELSE 0 END)
                    + (CASE WHEN sk.primary_branch_zip5 IS NOT NULL AND sk.primary_branch_zip5 = mr.postal_code THEN 50 ELSE 0 END)
                    + (CASE WHEN mr.is_nyc THEN 20 ELSE 0 END)
                ) FILTER (WHERE mr.email_address IS NOT NULL AND strpos(mr.email_address, '@') > 0) AS re_email,
                arg_max(
                    mr.phone_number,
                    (CASE WHEN sk.middle_initial IS NOT NULL AND mr.middle_initial IS NOT NULL AND sk.middle_initial = mr.middle_initial THEN 100 ELSE 0 END)
                    + (CASE WHEN sk.primary_branch_zip5 IS NOT NULL AND sk.primary_branch_zip5 = mr.postal_code THEN 50 ELSE 0 END)
                    + (CASE WHEN mr.is_nyc THEN 20 ELSE 0 END)
                ) FILTER (WHERE mr.phone_number IS NOT NULL) AS re_phone,
                bool_or(sk.middle_initial IS NOT NULL AND mr.middle_initial IS NOT NULL AND sk.middle_initial = mr.middle_initial) AS mre_middle_exact,
                bool_or(sk.primary_branch_zip5 IS NOT NULL AND sk.primary_branch_zip5 = mr.postal_code) AS mre_zip_exact,
                min(mr.mre_state_freq) AS mre_name_freq
            FROM sec_keys sk
            JOIN mre_ind mr
              ON sk.match_key = mr.first_last_norm
             AND (
                 sk.primary_branch_state = mr.licensing_state
                 OR (mr.licensing_state IN ('NY', 'CT') AND sk.primary_branch_state IN ('NY', 'NJ', 'CT'))
                 OR (mr.licensing_state IN ('DC', 'VA') AND sk.primary_branch_state IN ('DC', 'MD', 'VA'))
                 OR (mr.licensing_state = 'KS' AND sk.primary_branch_state IN ('KS', 'MO'))
             )
             AND (sk.middle_initial IS NULL OR mr.middle_initial IS NULL OR sk.middle_initial = mr.middle_initial)
            GROUP BY sk.crd_number
        ),
        re_keys AS (
            SELECT license_number, first_last_norm AS match_key, middle_initial, postal_code, is_nyc, nyc_borough, license_type, business_name, business_city, license_holder_name, re_name_freq
            FROM re_ind
            UNION ALL
            SELECT license_number, alt_compound_surname_first_last_norm AS match_key, NULL AS middle_initial, postal_code, is_nyc, nyc_borough, license_type, business_name, business_city, license_holder_name, re_name_freq
            FROM re_ind WHERE alt_compound_surname_first_last_norm IS NOT NULL
            UNION ALL
            SELECT license_number, alt_compound_given_first_last_norm AS match_key, NULL AS middle_initial, postal_code, is_nyc, nyc_borough, license_type, business_name, business_city, license_holder_name, re_name_freq
            FROM re_ind WHERE alt_compound_given_first_last_norm IS NOT NULL
        ),

        -- Best NY Real Estate match per Securities CRD (hard middle-initial non-conflict!)
        sec_re_best AS (
            SELECT
                sk.crd_number,
                rk.license_number AS ny_re_license_number,
                rk.license_type AS ny_re_license_type,
                rk.license_holder_name AS ny_re_holder_name,
                rk.business_name AS ny_re_brokerage_name,
                rk.business_city AS ny_re_city,
                rk.postal_code AS ny_re_zip5,
                rk.is_nyc AS has_nyc_real_estate_license,
                rk.nyc_borough AS ny_re_borough,
                rk.re_name_freq,
                (sk.middle_initial IS NOT NULL AND rk.middle_initial IS NOT NULL AND sk.middle_initial = rk.middle_initial) AS re_middle_exact,
                (sk.primary_branch_zip5 IS NOT NULL AND sk.primary_branch_zip5 = rk.postal_code) AS re_zip_exact
            FROM sec_keys sk
            JOIN re_keys rk
              ON sk.match_key = rk.match_key
             AND (
                 sk.primary_branch_state IN ('NY', 'NJ', 'CT')
                 OR sk.has_ny_branch_office
                 OR (sk.primary_branch_zip5 IS NOT NULL AND sk.primary_branch_zip5 = rk.postal_code)
                 OR (sk.oba_mentions_real_estate AND rk.re_name_freq = 1)
             )
             AND (sk.middle_initial IS NULL OR rk.middle_initial IS NULL OR sk.middle_initial = rk.middle_initial)
            QUALIFY row_number() OVER (
                PARTITION BY sk.crd_number
                ORDER BY
                    (sk.middle_initial IS NOT NULL AND rk.middle_initial IS NOT NULL AND sk.middle_initial = rk.middle_initial) DESC,
                    (sk.primary_branch_zip5 IS NOT NULL AND sk.primary_branch_zip5 = rk.postal_code) DESC,
                    rk.is_nyc DESC,
                    rk.license_number ASC
            ) = 1
        ),

        -- Aggregate non-conflicting Insurance Producer match(es) per Securities CRD
        sec_ins_best AS (
            SELECT
                sk.crd_number,
                arg_max(
                    ins.npn,
                    (CASE WHEN sk.middle_initial IS NOT NULL AND ins.middle_initial IS NOT NULL AND sk.middle_initial = ins.middle_initial THEN 100 ELSE 0 END)
                    + (CASE WHEN sk.primary_branch_zip5 IS NOT NULL AND sk.primary_branch_zip5 = ins.postal_code THEN 50 ELSE 0 END)
                    + (CASE WHEN ins.is_ny_address THEN 20 ELSE 0 END)
                    + (CASE WHEN ins.has_pc_producer THEN 10 ELSE 0 END)
                ) AS insurance_npn,
                array_to_string(
                    list_sort(
                        list_filter(
                            list_distinct(flatten(list(string_split(COALESCE(ins.licensed_states_csv, ''), ',')))),
                            x -> trim(x) <> ''
                        )
                    ),
                    ','
                ) AS insurance_states_raw,
                array_to_string(list_sort(list_distinct(list(ins.lines_of_authority_csv))), '; ') AS insurance_loas_raw,
                bool_or(ins.has_pc_producer) AS ins_npn_has_pc_producer,
                bool_or(ins.has_pc_adjuster) AS ins_npn_has_pc_adjuster,
                bool_or(ins.has_life_health) AS ins_npn_has_life_health,
                bool_or(ins.has_variable_contracts) AS ins_npn_has_variable,
                bool_or(ins.has_surplus_lines) AS ins_npn_has_surplus_lines,
                bool_or(ins.is_ny_address) AS ins_has_ny_address,
                bool_or(ins.is_nyc_address) AS ins_has_nyc_address,
                bool_or(sk.middle_initial IS NOT NULL AND ins.middle_initial IS NOT NULL AND sk.middle_initial = ins.middle_initial) AS ins_middle_exact,
                bool_or(sk.primary_branch_zip5 IS NOT NULL AND sk.primary_branch_zip5 = ins.postal_code) AS ins_zip_exact,
                min(ins.ins_total_freq) AS ins_name_freq,
                arg_max(
                    ins.email_address,
                    (CASE WHEN sk.middle_initial IS NOT NULL AND ins.middle_initial IS NOT NULL AND sk.middle_initial = ins.middle_initial THEN 100 ELSE 0 END)
                    + (CASE WHEN sk.primary_branch_zip5 IS NOT NULL AND sk.primary_branch_zip5 = ins.postal_code THEN 50 ELSE 0 END)
                    + (CASE WHEN ins.is_ny_address THEN 20 ELSE 0 END)
                    + (CASE WHEN ins.has_pc_producer THEN 10 ELSE 0 END)
                ) FILTER (WHERE ins.email_address IS NOT NULL) AS insurance_email,
                arg_max(
                    ins.business_phone,
                    (CASE WHEN sk.middle_initial IS NOT NULL AND ins.middle_initial IS NOT NULL AND sk.middle_initial = ins.middle_initial THEN 100 ELSE 0 END)
                    + (CASE WHEN sk.primary_branch_zip5 IS NOT NULL AND sk.primary_branch_zip5 = ins.postal_code THEN 50 ELSE 0 END)
                    + (CASE WHEN ins.is_ny_address THEN 20 ELSE 0 END)
                    + (CASE WHEN ins.has_pc_producer THEN 10 ELSE 0 END)
                ) FILTER (WHERE ins.business_phone IS NOT NULL) AS insurance_phone
            FROM sec_keys sk
            JOIN ins_ny_or_rare ins
              ON sk.match_key = ins.first_last_norm
             AND (
                 ins.state = sk.primary_branch_state
                 OR ((ins.is_ny_address OR ins.state IN ('NY', 'NJ', 'CT')) AND sk.primary_branch_state IN ('NY', 'NJ', 'CT'))
                 OR (ins.postal_code IS NOT NULL AND ins.postal_code = sk.primary_branch_zip5)
                 OR ins.ins_total_freq <= 2
             )
             AND (sk.middle_initial IS NULL OR ins.middle_initial IS NULL OR sk.middle_initial = ins.middle_initial)
            GROUP BY sk.crd_number
        ),

        -- Best NY Bar Attorney match per Securities CRD
        sec_bar_best AS (
            SELECT
                sk.crd_number,
                b.registration_number AS ny_bar_registration_number,
                b.law_firm_or_company,
                b.law_school,
                b.year_admitted AS ny_bar_year_admitted,
                b.bar_name_freq,
                (sk.middle_initial IS NOT NULL AND b.middle_initial IS NOT NULL AND sk.middle_initial = b.middle_initial) AS bar_middle_exact
            FROM sec_keys sk
            JOIN bar_ny b
              ON sk.match_key = b.first_last_norm
             AND (
                 sk.primary_branch_state IN ('NY', 'NJ', 'CT')
                 OR sk.has_ny_branch_office
                 OR (sk.primary_branch_zip5 IS NOT NULL AND sk.primary_branch_zip5 = b.zip5)
                 OR (sk.oba_mentions_law AND b.bar_name_freq = 1)
             )
             AND (sk.middle_initial IS NULL OR b.middle_initial IS NULL OR sk.middle_initial = b.middle_initial)
            QUALIFY row_number() OVER (
                PARTITION BY sk.crd_number
                ORDER BY
                    (sk.middle_initial IS NOT NULL AND b.middle_initial IS NOT NULL AND sk.middle_initial = b.middle_initial) DESC,
                    (sk.primary_branch_zip5 IS NOT NULL AND sk.primary_branch_zip5 = b.zip5) DESC,
                    b.registration_number ASC
            ) = 1
        ),

        -- Branch A: Securities-anchored individuals with >=1 additional license/OBA overlap OR >=3 target securities exams
        sec_centered AS (
            SELECT
                'crd:' || s.crd_number AS person_overlap_uid,
                s.full_name,
                s.first_name,
                s.middle_name,
                s.middle_initial,
                s.last_name,
                s.suffix,
                s.first_last_norm,
                COALESCE(s.primary_branch_city, re.ny_re_city) AS primary_city,
                COALESCE(s.primary_branch_state, 'NY') AS primary_state,
                COALESCE(s.primary_branch_zip5, re.ny_re_zip5) AS primary_postal_code,
                (s.has_nyc_branch_office OR COALESCE(re.has_nyc_real_estate_license, false)) AS is_nyc,

                -- Securities domain
                true AS has_securities_registration,
                s.crd_number,
                s.bc_active,
                s.ia_active,
                s.primary_firm_crd,
                s.primary_firm_name,
                s.has_ny_branch_office,
                s.has_nyc_branch_office,
                s.ny_bc_approved,
                s.ny_ia_approved,
                s.exams_enriched,
                s.all_exams_csv,
                s.has_sie,
                s.has_s7,
                s.has_s79,
                s.has_s66,
                s.has_s63,
                s.has_s65,
                s.has_s24,
                s.has_s6,
                s.has_s57,
                s.has_s52,
                s.has_s62,
                s.has_s82,
                s.has_s99,
                (s.has_sie AND s.has_s7 AND s.has_s79 AND s.has_s66) AS has_all_4_target_securities_exams,
                s.designations_csv,
                s.has_cfa,
                s.has_cfp,
                s.has_cpa_pfs,

                -- NY & Multi-State Real Estate domain
                (re.ny_re_license_number IS NOT NULL) AS has_ny_real_estate_license,
                COALESCE(re.has_nyc_real_estate_license, false) AS has_nyc_real_estate_license,
                re.ny_re_license_number,
                re.ny_re_license_type,
                re.ny_re_brokerage_name,
                re.ny_re_city,
                re.ny_re_zip5,
                re.ny_re_borough,
                (re.ny_re_license_number IS NOT NULL OR mre.re_primary_license_number IS NOT NULL) AS has_any_real_estate_license,
                COALESCE(mre.re_licensed_states_csv, CASE WHEN re.ny_re_license_number IS NOT NULL THEN 'NY' END) AS re_licensed_states_csv,
                COALESCE(mre.re_licenses_count, CASE WHEN re.ny_re_license_number IS NOT NULL THEN 1 ELSE 0 END) AS re_licenses_count,
                COALESCE(mre.re_primary_state, CASE WHEN re.ny_re_license_number IS NOT NULL THEN 'NY' END) AS re_primary_state,
                COALESCE(mre.re_primary_license_number, re.ny_re_license_number) AS re_primary_license_number,
                COALESCE(mre.re_primary_license_type, re.ny_re_license_type) AS re_primary_license_type,
                COALESCE(mre.re_primary_brokerage_name, re.ny_re_brokerage_name) AS re_primary_brokerage_name,
                COALESCE(mre.re_primary_city, re.ny_re_city) AS re_primary_city,

                -- Insurance domain (NPN DOI roster + Form U4 OBA P&C / Insurance disclosures)
                (COALESCE(ins.ins_npn_has_pc_producer, false) OR s.oba_mentions_pc_insurance) AS has_pc_insurance_license,
                COALESCE(ins.ins_npn_has_pc_producer, false) AS has_pc_insurance_npn_verified,
                s.oba_mentions_pc_insurance AS has_pc_insurance_oba_disclosed,
                (COALESCE(ins.ins_npn_has_life_health, false) OR s.oba_mentions_insurance) AS has_any_insurance_license,
                COALESCE(ins.ins_npn_has_life_health, false) AS has_life_health_insurance_npn,
                ins.insurance_npn,
                ins.insurance_states_raw AS insurance_licensed_states_csv,
                substr(ins.insurance_loas_raw, 1, 500) AS insurance_lines_of_authority_csv,
                ins.insurance_email,
                ins.insurance_phone,
                mre.re_email,
                mre.re_phone,
                COALESCE(ins.insurance_email, mre.re_email) AS contact_email,
                (COALESCE(ins.insurance_email, mre.re_email) IS NOT NULL) AS has_contact_email,
                COALESCE(ins.insurance_phone, mre.re_phone) AS contact_phone,
                (COALESCE(ins.insurance_phone, mre.re_phone) IS NOT NULL) AS has_contact_phone,

                -- NY Bar / Legal domain
                (bar.ny_bar_registration_number IS NOT NULL) AS has_ny_bar_license,
                bar.ny_bar_registration_number,
                bar.law_school,
                bar.ny_bar_year_admitted,

                -- Form U4 OBA corroboration
                s.oba_mentions_real_estate,
                s.oba_mentions_re_agent_or_broker,
                s.oba_mentions_insurance,
                s.oba_mentions_pc_insurance,
                substr(s.oba_descriptions_text, 1, 3000) AS oba_descriptions_excerpt,

                -- Entity-Resolution Quality & Confidence Scoring
                COALESCE(sf.sec_name_freq, 1) AS sec_name_frequency,
                COALESCE(re.re_name_freq, mre.mre_name_freq) AS re_name_freq,
                ins.ins_name_freq,
                (COALESCE(re.re_middle_exact, false) OR COALESCE(mre.mre_middle_exact, false)) AS re_middle_initial_exact,
                COALESCE(ins.ins_middle_exact, false) AS ins_middle_initial_exact,
                (COALESCE(re.re_zip_exact, false) OR COALESCE(mre.mre_zip_exact, false) OR COALESCE(ins.ins_zip_exact, false)) AS exact_zip5_match,
                (
                    ((re.ny_re_license_number IS NOT NULL OR mre.re_primary_license_number IS NOT NULL) AND s.oba_mentions_real_estate)
                    OR (ins.insurance_npn IS NOT NULL AND s.oba_mentions_insurance)
                ) AS oba_corroborated_match,
                CASE
                    WHEN (
                        (
                            (re.ny_re_license_number IS NULL AND mre.re_primary_license_number IS NULL)
                            OR COALESCE(re.re_middle_exact, false)
                            OR COALESCE(mre.mre_middle_exact, false)
                            OR COALESCE(re.re_zip_exact, false)
                            OR COALESCE(mre.mre_zip_exact, false)
                            OR s.oba_mentions_real_estate
                            OR (COALESCE(sf.sec_name_freq, 1) = 1 AND COALESCE(re.re_name_freq, mre.mre_name_freq, 1) = 1)
                        )
                        AND (
                            ins.insurance_npn IS NULL
                            OR ins.ins_middle_exact
                            OR ins.ins_zip_exact
                            OR s.oba_mentions_insurance
                            OR (COALESCE(sf.sec_name_freq, 1) = 1 AND COALESCE(ins.ins_name_freq, 1) = 1)
                        )
                    ) THEN 'VERIFIED_HIGH'
                    WHEN (
                        COALESCE(sf.sec_name_freq, 1) <= 3
                        AND COALESCE(re.re_name_freq, mre.mre_name_freq, 1) <= 3
                        AND COALESCE(ins.ins_name_freq, 1) <= 3
                    ) THEN 'PROBABLE_MEDIUM'
                    ELSE 'NAME_GEO_LOW'
                END AS match_confidence_tier
            FROM tmp_finra_ny_exams s
            LEFT JOIN sec_freq sf USING (first_last_norm)
            LEFT JOIN sec_re_best re USING (crd_number)
            LEFT JOIN sec_multi_re_agg mre USING (crd_number)
            LEFT JOIN sec_ins_best ins USING (crd_number)
            LEFT JOIN sec_bar_best bar USING (crd_number)
            WHERE re.ny_re_license_number IS NOT NULL
               OR mre.re_primary_license_number IS NOT NULL
               OR ins.insurance_npn IS NOT NULL
               OR bar.ny_bar_registration_number IS NOT NULL
               OR s.oba_mentions_real_estate
               OR s.oba_mentions_insurance
               OR (s.has_sie AND s.has_s7 AND s.has_s79)
        ),

        -- Branch B: NY Real Estate × Multi-State Insurance Producer overlaps for individuals NOT in FINRA/IAPD
        re_ins_only AS (
            SELECT
                'ny_re:' || r.license_number AS person_overlap_uid,
                r.license_holder_name AS full_name,
                r.first_name,
                r.middle_name,
                r.middle_initial,
                r.last_name,
                r.suffix,
                r.first_last_norm,
                r.business_city AS primary_city,
                r.business_state AS primary_state,
                r.postal_code AS primary_postal_code,
                r.is_nyc,

                false AS has_securities_registration,
                NULL::VARCHAR AS crd_number,
                false AS bc_active,
                false AS ia_active,
                NULL::VARCHAR AS primary_firm_crd,
                NULL::VARCHAR AS primary_firm_name,
                false AS has_ny_branch_office,
                false AS has_nyc_branch_office,
                false AS ny_bc_approved,
                false AS ny_ia_approved,
                false AS exams_enriched,
                NULL::VARCHAR AS all_exams_csv,
                false AS has_sie,
                false AS has_s7,
                false AS has_s79,
                false AS has_s66,
                false AS has_s63,
                false AS has_s65,
                false AS has_s24,
                false AS has_s6,
                false AS has_s57,
                false AS has_s52,
                false AS has_s62,
                false AS has_s82,
                false AS has_s99,
                false AS has_all_4_target_securities_exams,
                NULL::VARCHAR AS designations_csv,
                false AS has_cfa,
                false AS has_cfp,
                false AS has_cpa_pfs,

                true AS has_ny_real_estate_license,
                r.is_nyc AS has_nyc_real_estate_license,
                r.license_number AS ny_re_license_number,
                r.license_type AS ny_re_license_type,
                r.business_name AS ny_re_brokerage_name,
                r.business_city AS ny_re_city,
                r.postal_code AS ny_re_zip5,
                r.nyc_borough AS ny_re_borough,
                true AS has_any_real_estate_license,
                'NY' AS re_licensed_states_csv,
                1 AS re_licenses_count,
                'NY' AS re_primary_state,
                r.license_number AS re_primary_license_number,
                r.license_type AS re_primary_license_type,
                r.business_name AS re_primary_brokerage_name,
                r.business_city AS re_primary_city,

                ins.has_pc_producer AS has_pc_insurance_license,
                ins.has_pc_producer AS has_pc_insurance_npn_verified,
                false AS has_pc_insurance_oba_disclosed,
                true AS has_any_insurance_license,
                ins.has_life_health AS has_life_health_insurance_npn,
                ins.npn AS insurance_npn,
                ins.licensed_states_csv AS insurance_licensed_states_csv,
                substr(ins.lines_of_authority_csv, 1, 500) AS insurance_lines_of_authority_csv,
                ins.email_address AS insurance_email,
                ins.business_phone AS insurance_phone,
                NULL::VARCHAR AS re_email,
                NULL::VARCHAR AS re_phone,
                ins.email_address AS contact_email,
                (ins.email_address IS NOT NULL) AS has_contact_email,
                ins.business_phone AS contact_phone,
                (ins.business_phone IS NOT NULL) AS has_contact_phone,

                false AS has_ny_bar_license,
                NULL::VARCHAR AS ny_bar_registration_number,
                NULL::VARCHAR AS law_school,
                NULL::INTEGER AS ny_bar_year_admitted,

                false AS oba_mentions_real_estate,
                false AS oba_mentions_re_agent_or_broker,
                false AS oba_mentions_insurance,
                false AS oba_mentions_pc_insurance,
                NULL::VARCHAR AS oba_descriptions_excerpt,

                0 AS sec_name_frequency,
                r.re_name_freq,
                ins.ins_total_freq AS ins_name_freq,
                (r.middle_initial IS NOT NULL AND ins.middle_initial IS NOT NULL AND r.middle_initial = ins.middle_initial) AS re_middle_initial_exact,
                (r.middle_initial IS NOT NULL AND ins.middle_initial IS NOT NULL AND r.middle_initial = ins.middle_initial) AS ins_middle_initial_exact,
                (r.postal_code IS NOT NULL AND r.postal_code = ins.postal_code) AS exact_zip5_match,
                false AS oba_corroborated_match,
                CASE
                    WHEN (r.postal_code IS NOT NULL AND r.postal_code = ins.postal_code)
                      OR (
                          r.middle_initial IS NOT NULL
                          AND ins.middle_initial IS NOT NULL
                          AND r.middle_initial = ins.middle_initial
                          AND r.re_name_freq <= 2
                      )
                      OR (r.re_name_freq = 1 AND ins.ins_ny_freq = 1)
                    THEN 'VERIFIED_HIGH'
                    WHEN r.re_name_freq <= 3 AND ins.ins_ny_freq <= 3 THEN 'PROBABLE_MEDIUM'
                    ELSE 'NAME_GEO_LOW'
                END AS match_confidence_tier
            FROM re_ind r
            JOIN ins_ny_or_rare ins
              ON r.first_last_norm = ins.first_last_norm
             AND ins.is_ny_address
             AND (r.middle_initial IS NULL OR ins.middle_initial IS NULL OR r.middle_initial = ins.middle_initial)
            LEFT JOIN sec_re_best srb
              ON r.license_number = srb.ny_re_license_number
            WHERE srb.ny_re_license_number IS NULL
            QUALIFY row_number() OVER (
                PARTITION BY r.license_number
                ORDER BY
                    (r.postal_code IS NOT NULL AND r.postal_code = ins.postal_code) DESC,
                    (r.middle_initial IS NOT NULL AND ins.middle_initial IS NOT NULL AND r.middle_initial = ins.middle_initial) DESC,
                    ins.has_pc_producer DESC,
                    ins.npn ASC NULLS LAST
            ) = 1
        ),

        combined AS (
            SELECT * FROM sec_centered
            UNION ALL
            SELECT * FROM re_ins_only
        )
        SELECT
            *,
            (
                CAST(has_securities_registration AS INTEGER)
                + CAST(has_any_real_estate_license AS INTEGER)
                + CAST(has_any_insurance_license AS INTEGER)
                + CAST(has_ny_bar_license AS INTEGER)
            ) AS overlap_domain_count,
            (
                CAST(has_sie AS INTEGER)
                + CAST(has_s7 AS INTEGER)
                + CAST(has_s79 AS INTEGER)
                + CAST(has_s66 AS INTEGER)
                + CAST(has_nyc_real_estate_license AS INTEGER)
                + CAST(has_pc_insurance_license AS INTEGER)
            ) AS target_6_nyc_credential_count,
            (
                CAST(has_sie AS INTEGER)
                + CAST(has_s7 AS INTEGER)
                + CAST(has_s79 AS INTEGER)
                + CAST(has_s66 AS INTEGER)
                + CAST(has_ny_real_estate_license AS INTEGER)
                + CAST(has_pc_insurance_license AS INTEGER)
            ) AS target_6_ny_state_credential_count,
            (
                CAST(has_sie AS INTEGER)
                + CAST(has_s7 AS INTEGER)
                + CAST(has_s79 AS INTEGER)
                + CAST(has_s66 AS INTEGER)
                + CAST(has_any_real_estate_license AS INTEGER)
                + CAST(has_pc_insurance_license AS INTEGER)
            ) AS target_6_any_state_re_credential_count,
            '{ingested_at_utc}' AS ingested_at_utc
        FROM combined
        """
    )

    tot = con.execute("SELECT count(*) FROM tmp_license_overlaps").fetchone()[0]
    with_contact_em = con.execute("SELECT count(*) FROM tmp_license_overlaps WHERE contact_email IS NOT NULL").fetchone()[0]
    with_contact_ph = con.execute("SELECT count(*) FROM tmp_license_overlaps WHERE contact_phone IS NOT NULL").fetchone()[0]
    with_ins_ph = con.execute("SELECT count(*) FROM tmp_license_overlaps WHERE insurance_phone IS NOT NULL").fetchone()[0]
    all6_nyc = con.execute("SELECT count(*) FROM tmp_license_overlaps WHERE target_6_nyc_credential_count = 6").fetchone()[0]
    all6_ny = con.execute("SELECT count(*) FROM tmp_license_overlaps WHERE target_6_ny_state_credential_count = 6").fetchone()[0]
    all6_any_re = con.execute("SELECT count(*) FROM tmp_license_overlaps WHERE target_6_any_state_re_credential_count = 6").fetchone()[0]
    five_plus = con.execute("SELECT count(*) FROM tmp_license_overlaps WHERE target_6_any_state_re_credential_count >= 5").fetchone()[0]
    three_domains = con.execute("SELECT count(*) FROM tmp_license_overlaps WHERE overlap_domain_count >= 3").fetchone()[0]
    return {
        "rows": tot,
        "with_contact_email": with_contact_em,
        "with_contact_phone": with_contact_ph,
        "with_insurance_phone": with_ins_ph,
        "all_6_nyc_count": all6_nyc,
        "all_6_ny_state_count": all6_ny,
        "all_6_any_state_re_count": all6_any_re,
        "five_or_more_target_creds": five_plus,
        "three_or_more_domains": three_domains,
    }


# ---------------------------------------------------------------------------
# Top-Level Orchestration & Ledger Publication
# ---------------------------------------------------------------------------


def _hydrate_temp_table_from_r2(con, temp_table: str, dataset_name: str) -> bool:
    """Hydrate an upstream temp table directly from R2 Lance when that stage is not in ``selected``."""
    import lance

    uri = f"{ACTIVE_BASE}{dataset_name}/"
    try:
        ds = lance.dataset(uri, storage_options=r2_storage_options())
        tbl = ds.to_table()
        view_nm = f"_r2_hyd_{dataset_name}"
        con.register(view_nm, tbl)
        con.execute(f"CREATE OR REPLACE TEMP TABLE {temp_table} AS SELECT * FROM {view_nm}")
        print(f"[r2_hydrate] loaded {temp_table} from {uri} ({tbl.num_rows:,} rows)", flush=True)
        return True
    except Exception as exc:  # noqa: BLE001
        print(f"INFO [r2_hydrate] {uri} unavailable ({exc}); building from source", flush=True)
        return False


def run_ingest_all(
    trigger_callback_url: str | None = None,
    only: str = "",
    max_priority2_exam_crds: int = 6_000,
    reuse_cached_base_states: bool = True,
) -> dict[str, Any]:
    import duckdb

    selected = {s.strip() for s in only.split(",") if s.strip()} if only else set(ALL_DATASETS)
    unknown = selected - set(ALL_DATASETS)
    if unknown:
        raise ValueError(f"Unknown dataset filter: {sorted(unknown)}; valid={ALL_DATASETS}")

    wm = utc_watermark()
    ingested_at_utc = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    stage = tempfile.mkdtemp(prefix="ind_prof_lic_")
    con = duckdb.connect()
    con.execute("SET threads TO 8")
    con.execute("SET memory_limit = '24GB'")

    results: dict[str, Any] = {}
    errors: dict[str, str] = {}

    need_sec = bool(selected & {DS_SEC_IAPD, DS_INS_PROD, DS_FINRA_NY, DS_OVERLAPS})
    need_re = bool(selected & {DS_NY_RE, DS_MULTI_RE, DS_FINRA_NY, DS_OVERLAPS})
    need_multi_re = bool(selected & {DS_MULTI_RE, DS_INS_PROD, DS_FINRA_NY, DS_OVERLAPS, DS_COV_AUDIT})
    need_ins = bool(selected & {DS_INS_PROD, DS_FINRA_NY, DS_OVERLAPS, DS_COV_AUDIT})
    need_finra = bool(selected & {DS_FINRA_NY, DS_OVERLAPS})

    try:
        # 1. SEC IAPD Individual Representatives
        if need_sec:
            uri_sec = f"{ACTIVE_BASE}{DS_SEC_IAPD}/"
            if DS_SEC_IAPD not in selected and _hydrate_temp_table_from_r2(con, "tmp_sec_iapd", DS_SEC_IAPD):
                pass
            else:
                rid_sec = ledger_start(LEDGER_TABLE, FEED, DS_SEC_IAPD, uri_sec) if DS_SEC_IAPD in selected else None
                try:
                    sec_meta = _build_sec_iapd_temp_table(con, stage, ingested_at_utc)
                    if DS_SEC_IAPD in selected:
                        rows_sec, idx_sec = publish_duckdb_query_to_lance(
                            con,
                            "SELECT * FROM tmp_sec_iapd",
                            uri_sec,
                            btree_cols=[
                                "crd_number",
                                "first_last_norm",
                                "last_name",
                                "primary_firm_crd",
                                "primary_branch_zip5",
                            ],
                            bitmap_cols=[
                                "primary_branch_state",
                                "active_bd_agent_flag",
                                "has_s66",
                                "has_ny_branch_office",
                                "has_nyc_branch_office",
                                "oba_mentions_real_estate",
                                "oba_mentions_insurance",
                                "oba_mentions_pc_insurance",
                            ],
                            stage_root=stage,
                        )
                        ledger_finish(
                            LEDGER_TABLE,
                            rid_sec,
                            feed=FEED,
                            dataset=DS_SEC_IAPD,
                            dataset_uri=uri_sec,
                            status="success",
                            rows_written=rows_sec,
                            indices_built=idx_sec,
                            watermark=f"report_date={sec_meta['report_date']}",
                        )
                        results[DS_SEC_IAPD] = {"uri": uri_sec, "rows": rows_sec, "indices": idx_sec, **sec_meta}
                except Exception as exc:  # noqa: BLE001
                    err = f"{type(exc).__name__}: {exc}"
                    errors[DS_SEC_IAPD] = err
                    if DS_SEC_IAPD in selected:
                        ledger_finish(
                            LEDGER_TABLE,
                            rid_sec,
                            feed=FEED,
                            dataset=DS_SEC_IAPD,
                            dataset_uri=uri_sec,
                            status="error",
                            rows_written=0,
                            indices_built=[],
                            watermark=wm,
                            error=err,
                        )
                    raise

        # 2. NY DOS Active Real Estate Licensees
        if need_re:
            uri_re = f"{ACTIVE_BASE}{DS_NY_RE}/"
            if DS_NY_RE not in selected and _hydrate_temp_table_from_r2(con, "tmp_ny_real_estate", DS_NY_RE):
                pass
            else:
                rid_re = ledger_start(LEDGER_TABLE, FEED, DS_NY_RE, uri_re) if DS_NY_RE in selected else None
                try:
                    re_meta = _build_ny_real_estate_temp_table(con, stage, ingested_at_utc)
                    if DS_NY_RE in selected:
                        rows_re, idx_re = publish_duckdb_query_to_lance(
                            con,
                            "SELECT * FROM tmp_ny_real_estate",
                            uri_re,
                            btree_cols=[
                                "license_uid",
                                "license_number",
                                "first_last_norm",
                                "postal_code",
                            ],
                            bitmap_cols=[
                                "license_type",
                                "is_individual_license",
                                "is_nyc",
                                "nyc_borough",
                                "business_state",
                            ],
                            stage_root=stage,
                        )
                        ledger_finish(
                            LEDGER_TABLE,
                            rid_re,
                            feed=FEED,
                            dataset=DS_NY_RE,
                            dataset_uri=uri_re,
                            status="success",
                            rows_written=rows_re,
                            indices_built=idx_re,
                            watermark=f"as_of={wm}",
                        )
                        results[DS_NY_RE] = {"uri": uri_re, "rows": rows_re, "indices": idx_re, **re_meta}
                except Exception as exc:  # noqa: BLE001
                    err = f"{type(exc).__name__}: {exc}"
                    errors[DS_NY_RE] = err
                    if DS_NY_RE in selected:
                        ledger_finish(
                            LEDGER_TABLE,
                            rid_re,
                            feed=FEED,
                            dataset=DS_NY_RE,
                            dataset_uri=uri_re,
                            status="error",
                            rows_written=0,
                            indices_built=[],
                            watermark=wm,
                            error=err,
                        )
                    raise

        # 2B. Multi-State Real Estate Licensees (29 Jurisdictions)
        if need_multi_re:
            uri_mre = f"{ACTIVE_BASE}{DS_MULTI_RE}/"
            if DS_MULTI_RE not in selected and _hydrate_temp_table_from_r2(con, "tmp_multi_state_real_estate", DS_MULTI_RE):
                mre_cols = {r[0] for r in con.execute("DESCRIBE tmp_multi_state_real_estate").fetchall()}
                if "phone_number" not in mre_cols:
                    con.execute("ALTER TABLE tmp_multi_state_real_estate ADD COLUMN phone_number VARCHAR")
            else:
                rid_mre = ledger_start(LEDGER_TABLE, FEED, DS_MULTI_RE, uri_mre) if DS_MULTI_RE in selected else None
                try:
                    mre_meta = _build_multi_state_real_estate_temp_table(
                        con,
                        stage,
                        ingested_at_utc,
                        reuse_cached_base_states=reuse_cached_base_states,
                    )
                    if DS_MULTI_RE in selected:
                        rows_mre, idx_mre = publish_duckdb_query_to_lance(
                            con,
                            "SELECT * FROM tmp_multi_state_real_estate",
                            uri_mre,
                            btree_cols=[
                                "license_uid",
                                "license_number",
                                "first_last_norm",
                                "postal_code",
                                "expiration_date",
                                "email_address",
                            ],
                            bitmap_cols=[
                                "licensing_state",
                                "license_role",
                                "is_individual_license",
                                "is_active",
                                "state",
                                "is_nyc",
                            ],
                            stage_root=stage,
                        )
                        ledger_finish(
                            LEDGER_TABLE,
                            rid_mre,
                            feed=FEED,
                            dataset=DS_MULTI_RE,
                            dataset_uri=uri_mre,
                            status="success",
                            rows_written=rows_mre,
                            indices_built=idx_mre,
                            watermark=f"as_of={wm} states={len(mre_meta['by_state'])}",
                        )
                        results[DS_MULTI_RE] = {"uri": uri_mre, "rows": rows_mre, "indices": idx_mre, **mre_meta}
                except Exception as exc:  # noqa: BLE001
                    err = f"{type(exc).__name__}: {exc}"
                    errors[DS_MULTI_RE] = err
                    if DS_MULTI_RE in selected:
                        ledger_finish(
                            LEDGER_TABLE,
                            rid_mre,
                            feed=FEED,
                            dataset=DS_MULTI_RE,
                            dataset_uri=uri_mre,
                            status="error",
                            rows_written=0,
                            indices_built=[],
                            watermark=wm,
                            error=err,
                        )
                    raise

        # 3. Multi-State Insurance Producers
        if need_ins:
            uri_ins = f"{ACTIVE_BASE}{DS_INS_PROD}/"
            if DS_INS_PROD not in selected and _hydrate_temp_table_from_r2(con, "tmp_insurance_producers", DS_INS_PROD):
                pass
            else:
                rid_ins = ledger_start(LEDGER_TABLE, FEED, DS_INS_PROD, uri_ins) if DS_INS_PROD in selected else None
                try:
                    ins_meta = _build_multi_state_insurance_temp_table(
                        con,
                        stage,
                        ingested_at_utc,
                        reuse_cached_base_states=reuse_cached_base_states,
                    )
                    if DS_INS_PROD in selected:
                        rows_ins, idx_ins = publish_duckdb_query_to_lance(
                            con,
                            "SELECT * FROM tmp_insurance_producers",
                            uri_ins,
                            btree_cols=[
                                "producer_uid",
                                "npn",
                                "first_last_norm",
                                "postal_code",
                                "email_address",
                            ],
                            bitmap_cols=[
                                "state",
                                "is_ny_address",
                                "is_nyc_address",
                                "has_pc_producer",
                                "has_pc_adjuster",
                                "has_life_health",
                            ],
                            stage_root=stage,
                        )
                        ledger_finish(
                            LEDGER_TABLE,
                            rid_ins,
                            feed=FEED,
                            dataset=DS_INS_PROD,
                            dataset_uri=uri_ins,
                            status="success",
                            rows_written=rows_ins,
                            indices_built=idx_ins,
                            watermark=f"as_of={wm}",
                        )
                        results[DS_INS_PROD] = {"uri": uri_ins, "rows": rows_ins, "indices": idx_ins, **ins_meta}
                except Exception as exc:  # noqa: BLE001
                    err = f"{type(exc).__name__}: {exc}"
                    errors[DS_INS_PROD] = err
                    if DS_INS_PROD in selected:
                        ledger_finish(
                            LEDGER_TABLE,
                            rid_ins,
                            feed=FEED,
                            dataset=DS_INS_PROD,
                            dataset_uri=uri_ins,
                            status="error",
                            rows_written=0,
                            indices_built=[],
                            watermark=wm,
                            error=err,
                        )
                    raise

        # 4. FINRA NY/Tri-State Individuals & Exam Profiles
        if need_finra:
            uri_fin = f"{ACTIVE_BASE}{DS_FINRA_NY}/"
            if DS_FINRA_NY not in selected and _hydrate_temp_table_from_r2(con, "tmp_finra_ny_exams", DS_FINRA_NY):
                pass
            else:
                rid_fin = ledger_start(LEDGER_TABLE, FEED, DS_FINRA_NY, uri_fin) if DS_FINRA_NY in selected else None
                try:
                    fin_meta = _build_finra_ny_temp_table(
                        con,
                        stage,
                        ingested_at_utc,
                        max_priority2_exam_crds=max_priority2_exam_crds,
                    )
                    if DS_FINRA_NY in selected:
                        rows_fin, idx_fin = publish_duckdb_query_to_lance(
                            con,
                            "SELECT * FROM tmp_finra_ny_exams",
                            uri_fin,
                            btree_cols=[
                                "crd_number",
                                "first_last_norm",
                                "primary_firm_crd",
                                "primary_branch_zip5",
                            ],
                            bitmap_cols=[
                                "bc_active",
                                "ia_active",
                                "exams_enriched",
                                "has_ny_branch_office",
                                "has_nyc_branch_office",
                                "has_sie",
                                "has_s7",
                                "has_s79",
                                "has_s66",
                            ],
                            stage_root=stage,
                        )
                        ledger_finish(
                            LEDGER_TABLE,
                            rid_fin,
                            feed=FEED,
                            dataset=DS_FINRA_NY,
                            dataset_uri=uri_fin,
                            status="success",
                            rows_written=rows_fin,
                            indices_built=idx_fin,
                            watermark=f"as_of={wm} enriched={fin_meta['total_exams_enriched']}",
                        )
                        results[DS_FINRA_NY] = {"uri": uri_fin, "rows": rows_fin, "indices": idx_fin, **fin_meta}
                except Exception as exc:  # noqa: BLE001
                    err = f"{type(exc).__name__}: {exc}"
                    errors[DS_FINRA_NY] = err
                    if DS_FINRA_NY in selected:
                        ledger_finish(
                            LEDGER_TABLE,
                            rid_fin,
                            feed=FEED,
                            dataset=DS_FINRA_NY,
                            dataset_uri=uri_fin,
                            status="error",
                            rows_written=0,
                            indices_built=[],
                            watermark=wm,
                            error=err,
                        )
                    raise

        # 5. Cross-Domain Individual Professional License Overlaps Mart
        if DS_OVERLAPS in selected:
            uri_ov = f"{ACTIVE_BASE}{DS_OVERLAPS}/"
            rid_ov = ledger_start(LEDGER_TABLE, FEED, DS_OVERLAPS, uri_ov)
            try:
                ov_meta = _build_license_overlaps_temp_table(con, ingested_at_utc)
                rows_ov, idx_ov = publish_duckdb_query_to_lance(
                    con,
                    "SELECT * FROM tmp_license_overlaps",
                    uri_ov,
                    btree_cols=[
                        "person_overlap_uid",
                        "crd_number",
                        "ny_re_license_number",
                        "re_primary_license_number",
                        "insurance_npn",
                        "first_last_norm",
                        "primary_postal_code",
                        "contact_email",
                    ],
                    bitmap_cols=[
                        "match_confidence_tier",
                        "overlap_domain_count",
                        "target_6_nyc_credential_count",
                        "target_6_ny_state_credential_count",
                        "target_6_any_state_re_credential_count",
                        "is_nyc",
                        "re_primary_state",
                        "has_any_real_estate_license",
                        "has_all_4_target_securities_exams",
                        "has_nyc_real_estate_license",
                        "has_pc_insurance_license",
                        "has_ny_bar_license",
                        "has_contact_email",
                        "has_contact_phone",
                    ],
                    stage_root=stage,
                )
                ledger_finish(
                    LEDGER_TABLE,
                    rid_ov,
                    feed=FEED,
                    dataset=DS_OVERLAPS,
                    dataset_uri=uri_ov,
                    status="success",
                    rows_written=rows_ov,
                    indices_built=idx_ov,
                    watermark=f"as_of={wm} all6_nyc={ov_meta['all_6_nyc_count']} all6_any={ov_meta['all_6_any_state_re_count']}",
                )
                results[DS_OVERLAPS] = {"uri": uri_ov, "rows": rows_ov, "indices": idx_ov, **ov_meta}
            except Exception as exc:  # noqa: BLE001
                err = f"{type(exc).__name__}: {exc}"
                errors[DS_OVERLAPS] = err
                ledger_finish(
                    LEDGER_TABLE,
                    rid_ov,
                    feed=FEED,
                    dataset=DS_OVERLAPS,
                    dataset_uri=uri_ov,
                    status="error",
                    rows_written=0,
                    indices_built=[],
                    watermark=wm,
                    error=err,
                )
                raise

        # 6. 50-State + DC Licensing Coverage Audit Matrix (102 Jurisdiction x Domain Rows)
        if DS_COV_AUDIT in selected:
            uri_cov = f"{ACTIVE_BASE}{DS_COV_AUDIT}/"
            rid_cov = ledger_start(LEDGER_TABLE, FEED, DS_COV_AUDIT, uri_cov)
            try:
                cov_meta = build_state_licensing_coverage_audit_table(con, ingested_at_utc)
                rows_cov, idx_cov = publish_duckdb_query_to_lance(
                    con,
                    "SELECT * FROM tmp_state_licensing_coverage_audit",
                    uri_cov,
                    btree_cols=["audit_uid", "jurisdiction"],
                    bitmap_cols=[
                        "domain",
                        "coverage_status",
                        "is_ingested",
                        "has_direct_email",
                        "has_direct_phone",
                    ],
                    stage_root=stage,
                )
                ledger_finish(
                    LEDGER_TABLE,
                    rid_cov,
                    feed=FEED,
                    dataset=DS_COV_AUDIT,
                    dataset_uri=uri_cov,
                    status="success",
                    rows_written=rows_cov,
                    indices_built=idx_cov,
                    watermark=f"as_of={wm} re={cov_meta['real_estate_ingested_jurisdictions']} ins={cov_meta['insurance_ingested_jurisdictions']}",
                )
                results[DS_COV_AUDIT] = {"uri": uri_cov, "rows": rows_cov, "indices": idx_cov, **cov_meta}
            except Exception as exc:  # noqa: BLE001
                err = f"{type(exc).__name__}: {exc}"
                errors[DS_COV_AUDIT] = err
                ledger_finish(
                    LEDGER_TABLE,
                    rid_cov,
                    feed=FEED,
                    dataset=DS_COV_AUDIT,
                    dataset_uri=uri_cov,
                    status="error",
                    rows_written=0,
                    indices_built=[],
                    watermark=wm,
                    error=err,
                )
                raise

        total_rows = sum(int(v.get("rows", 0)) for v in results.values())
        return {
            "status": "success",
            "feed": FEED,
            "rows": total_rows,
            "datasets": results,
            "errors": errors,
        }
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
    timeout=7200,
    retries=0,
)
def ingest_all(
    trigger_callback_url: str | None = None,
    only: str = "",
    max_priority2_exam_crds: int = 6_000,
    reuse_cached_base_states: bool = True,
) -> dict[str, Any]:
    return run_ingest_all(
        trigger_callback_url=trigger_callback_url,
        only=only,
        max_priority2_exam_crds=max_priority2_exam_crds,
        reuse_cached_base_states=reuse_cached_base_states,
    )


if __name__ == "__main__":
    print(json.dumps(run_ingest_all(), indent=2))
