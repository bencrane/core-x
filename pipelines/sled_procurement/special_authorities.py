"""Phase 3 Standalone Megaproject Special Authorities (`adapter_family='special_authority'`).

Covers 55 high-capex US Port, Commercial Hub Airport, Regional Transit/Turnpike, and Regional
Water/Wastewater/Flood Control authorities across three resilient ingestion patterns:
  1. Direct JSON & Structured HTML Megaproject Portals (PANYNJ `model.json`, Port of Tacoma,
     Port of Seattle, Port of NOLA, NJ Turnpike, Ohio Turnpike, ALCOSAN, SEPTA, MWAA, WMATA,
     MARTA, MBTA, BART, MWRD Greater Chicago, Harris County Flood Control, St. Louis MSD,
     NYPA, Pittsburgh Airport, Sound Transit, HRSD).
  2. Official Special-Authority Capital Construction & Active Project ArcGIS FeatureServers
     (Florida's Turnpike, OC San, Miami-Dade WASD, LA County Flood Control, NYC DDC, Placer
     County Water, Salt Lake County Flood Control, Marin Flood Control, Lower Platte South NRD,
     Palm Beach Solid Waste Authority, Pima RTA, Pikes Peak RTA, Maui Wastewater, ND Aeronautics,
     Lee County Utilities/CIP).
  3. Dedicated Open-Data / SODA / State Roll-Up Authority Feeds (NY MTA, NYS Thruway, DASNY,
     NYS Bridge Authority, NFTA Buffalo, CDTA, RGRTA, Battery Park City, RIOC, NYC DEP Water/Sewer,
     NYC DOT Bridges/Ferries, NYCHA, Chicago O'Hare & Midway Aviation, Chicago Water Management,
     LA World Airports LAX, Port of Los Angeles Harbor Dept, LADWP, LA Sanitation, Massport, MWRA).
"""

from __future__ import annotations

import datetime as dt
import os
import re
from typing import Any
from urllib.parse import urljoin

import requests

from pipelines._lib.rate_governor import BROWSER_UA, RateGovernor
from pipelines.sled_procurement.http_client import governed_call
from pipelines.sled_procurement.ledger import SourceRunReceipt, SourceSpec
from pipelines.sled_procurement.normalize import (
    classify_broad_sector,
    compute_dedup_cluster_key,
    parse_iso_date,
    parse_iso_timestamptz,
    parse_money_range,
    py_name_norm,
    safe_json_dumps,
    strip_html,
)
from pipelines.sled_procurement.phase2_state_dots import _map_generic_arcgis_dot
from pipelines.sled_procurement.phase2_state_rollups import ingest_buyspeed_state, ingest_ny_nyscr
from pipelines.sled_procurement.state_dots import _ingest_arcgis_dot_features


def _now_utc() -> dt.datetime:
    return dt.datetime.now(dt.timezone.utc)


# ---------------------------------------------------------------------------
# Catalog of 55 Verified Standalone Megaproject Special Authorities
# ---------------------------------------------------------------------------
_SPECIAL_AUTHORITY_DEFS: tuple[tuple[str, str, str, str, str, str], ...] = (
    # (slug, state, authority_type, city, agency_name, portal_url)
    # --- Group A: Direct JSON / HTML Megaproject Authorities (20) ---
    ("panynj", "NY", "port", "New York", "Port Authority of New York and New Jersey (PANYNJ)", "https://www.panynj.gov/port-authority/en/business-opportunities/solicitations-advertisements.html"),
    ("port_tacoma", "WA", "port", "Tacoma", "Port of Tacoma / Northwest Seaport Alliance", "https://www.portoftacoma.com/business/contracting/procurement"),
    ("port_seattle", "WA", "port", "Seattle", "Port of Seattle", "https://www.portseattle.org/business/bid-opportunities"),
    ("port_nola", "LA", "port", "New Orleans", "Port of New Orleans (Port NOLA)", "https://portnola.com/business/procurement/bidding-opportunities"),
    ("nj_turnpike", "NJ", "transit", "Woodbridge", "New Jersey Turnpike Authority (NJTA & Garden State Parkway)", "https://www.njta.com/doing-business/current-solicitations"),
    ("oh_turnpike", "OH", "transit", "Berea", "Ohio Turnpike and Infrastructure Commission", "https://www.ohioturnpike.org/business/doing-business-with-us/bid-invitations"),
    ("alcosan_pa", "PA", "water_sewer", "Pittsburgh", "Allegheny County Sanitary Authority (ALCOSAN)", "https://www.alcosan.org/work-with-us/planned-and-active-bids"),
    ("septa_pa", "PA", "transit", "Philadelphia", "Southeastern Pennsylvania Transportation Authority (SEPTA)", "https://www5.septa.org/business/procurement/bids/"),
    ("mwaa_dc", "VA", "airport", "Arlington", "Metropolitan Washington Airports Authority (Reagan & Dulles)", "https://www.mwaa.com/business/current-contracting-opportunities"),
    ("wmata_dc", "DC", "transit", "Washington", "Washington Metropolitan Area Transit Authority (WMATA)", "https://www.wmata.com/business/procurement-and-contracting/solicitations.html"),
    ("marta_ga", "GA", "transit", "Atlanta", "Metropolitan Atlanta Rapid Transit Authority (MARTA)", "https://martabid.marta.net/CurrentOpportunities.aspx"),
    ("mbta_ma", "MA", "transit", "Boston", "Massachusetts Bay Transportation Authority (MBTA)", "https://www.commbuys.com/bso/view/search/external/advancedSearchBid.xhtml?openBids=true"),
    ("bart_ca", "CA", "transit", "Oakland", "San Francisco Bay Area Rapid Transit District (BART)", "https://www.bart.gov/about/business/procurement"),
    ("mwrd_chicago", "IL", "water_sewer", "Chicago", "Metropolitan Water Reclamation District of Greater Chicago (MWRD)", "https://mwrd.org/doing-business/procurement-and-materials-management"),
    ("hcfcd_tx", "TX", "flood_conservation", "Houston", "Harris County Flood Control District (HCFCD)", "https://www.hcfcd.org/Activity/Active-Projects"),
    ("stl_msd", "MO", "water_sewer", "St. Louis", "Metropolitan St. Louis Sewer District (MSD Project Clear)", "https://www.stlmsdplanroom.com/jobs/public"),
    ("nypa_ny", "NY", "other", "White Plains", "New York Power Authority & NYS Canal Corporation (NYPA)", "https://www.nypa.gov/procurement"),
    ("pit_airport", "PA", "airport", "Pittsburgh", "Allegheny County Airport Authority (Pittsburgh International Airport)", "https://flypittsburgh.com/doing-business/procurement/"),
    ("sound_transit", "WA", "transit", "Seattle", "Central Puget Sound Regional Transit Authority (Sound Transit)", "https://www.soundtransit.org/get-to-know-us/doing-business-with-us"),
    ("hrsd_va", "VA", "water_sewer", "Virginia Beach", "Hampton Roads Sanitation District (HRSD)", "https://www.hrsd.com/procurement"),
    # --- Group B: Official ArcGIS Capital Construction & Active Project FeatureServers (15) ---
    ("fl_turnpike", "FL", "transit", "Ocoee", "Florida's Turnpike Enterprise", "https://services1.arcgis.com/O1JpcwDW8sjYuddV/arcgis/rest/services/Turnpike_Active_Construction_Projects/FeatureServer/0"),
    ("oc_san", "CA", "water_sewer", "Fountain Valley", "Orange County Sanitation District (OC San)", "https://services6.arcgis.com/XaaDWcg464CpB1DN/arcgis/rest/services/OC_San_Reclamation_Plant_Construction_Projects_view/FeatureServer/0"),
    ("miami_wasd", "FL", "water_sewer", "Miami", "Miami-Dade Water and Sewer Department (WASD)", "https://services.arcgis.com/8Pc9XBTAsYuxx9Ny/arcgis/rest/services/WASDReclaimed_gdb/FeatureServer/0"),
    ("lacfcd_ca", "CA", "flood_conservation", "Alhambra", "Los Angeles County Flood Control District (LACFCD)", "https://dpw.gis.lacounty.gov/dpw/rest/services/PW_Open_Data/MapServer/40"),
    ("nyc_ddc", "NY", "other", "New York", "New York City Department of Design and Construction (NYC DDC)", "https://services.arcgis.com/v09SvJE7IY8GgvSx/arcgis/rest/services/DDC_Construction_Projects/FeatureServer/0"),
    ("placer_water", "CA", "water_sewer", "Auburn", "Placer County Water Agency (PCWA)", "https://services2.arcgis.com/1UvBaQ5y1ubjUPmd/arcgis/rest/services/Capital_Improvement_Projects/FeatureServer/0"),
    ("slco_flood", "UT", "flood_conservation", "Salt Lake City", "Salt Lake County Flood Control & Engineering", "https://services.arcgis.com/ZzrwjTRez6FJiOq4/arcgis/rest/services/JRCMP_Infrastructure_Salt_Lake_County_Flood_Control_Hydrologic_Projects/FeatureServer/0"),
    ("marin_flood", "CA", "flood_conservation", "San Rafael", "Marin County Flood Control and Water Conservation District", "https://services6.arcgis.com/T8eS7sop5hLmgRRH/arcgis/rest/services/Flood_Control_Projects_WFL1/FeatureServer/0"),
    ("lpsnrd_ne", "NE", "flood_conservation", "Lincoln", "Lower Platte South Natural Resources District (LPSNRD)", "https://services2.arcgis.com/iTf0MCf7KYGMrPY1/arcgis/rest/services/LPSNRD_Projects_and_Property_(public_view)/FeatureServer/0"),
    ("swa_palmbeach", "FL", "other", "West Palm Beach", "Solid Waste Authority of Palm Beach County", "https://services1.arcgis.com/fpmSZhi0Gfo3ylnX/arcgis/rest/services/CIP_Layer_View/FeatureServer/0"),
    ("rta_pima", "AZ", "transit", "Tucson", "Regional Transportation Authority of Pima County (RTA)", "https://services7.arcgis.com/c7auENSOuNDDkLeY/arcgis/rest/services/RTANext_Projects_Update2/FeatureServer/0"),
    ("pprta_co", "CO", "transit", "Colorado Springs", "Pikes Peak Rural Transportation Authority (PPRTA)", "https://services1.arcgis.com/0plDVQODvYjBRQXP/arcgis/rest/services/PPACG_Regional_Transportation_Projects/FeatureServer/0"),
    ("maui_wastewater", "HI", "water_sewer", "Wailuku", "Maui Wastewater Reclamation Capital Improvement Program", "https://services3.arcgis.com/fsrDo0QMPlK9CkZD/arcgis/rest/services/WW_Capital_Improvement_Projects/FeatureServer/0"),
    ("nd_aeronautics", "ND", "airport", "Bismarck", "North Dakota Aeronautics Commission Capital Investment Program", "https://services8.arcgis.com/ojvZ8wSdbmfVJm1l/arcgis/rest/services/10_Year_Airport_Capital_Investment_Plan/FeatureServer/0"),
    ("lee_county_cip", "FL", "water_sewer", "Fort Myers", "Lee County Utilities & Infrastructure Capital Program", "https://services2.arcgis.com/LvWGAAhHwbCJ2GMP/arcgis/rest/services/CIP_public/FeatureServer/0"),
    # --- Group C: Open-Data / SODA / Roll-Up Megaproject Authority Feeds (20) ---
    ("mta_ny", "NY", "transit", "New York", "Metropolitan Transportation Authority (MTA — NYCT, LIRR, Metro-North, B&T)", "https://www.nyscr.ny.gov/Ads/Search"),
    ("nys_thruway", "NY", "transit", "Albany", "New York State Thruway Authority", "https://www.nyscr.ny.gov/Ads/Search"),
    ("dasny_ny", "NY", "other", "Albany", "Dormitory Authority of the State of New York (DASNY)", "https://www.nyscr.ny.gov/Ads/Search"),
    ("nys_bridge", "NY", "transit", "Highland", "New York State Bridge Authority", "https://data.ny.gov/d/8w5p-k45m"),
    ("nfta_buffalo", "NY", "transit", "Buffalo", "Niagara Frontier Transportation Authority (NFTA Transit & Airports)", "https://data.ny.gov/d/8w5p-k45m"),
    ("cdta_ny", "NY", "transit", "Albany", "Capital District Transportation Authority (CDTA)", "https://data.ny.gov/d/8w5p-k45m"),
    ("rgrta_rochester", "NY", "transit", "Rochester", "Rochester-Genesee Regional Transportation Authority (RGRTA)", "https://data.ny.gov/d/8w5p-k45m"),
    ("bpca_ny", "NY", "other", "New York", "Battery Park City Authority (BPCA)", "https://data.ny.gov/d/8w5p-k45m"),
    ("rioc_ny", "NY", "other", "New York", "Roosevelt Island Operating Corporation (RIOC)", "https://data.ny.gov/d/8w5p-k45m"),
    ("nyc_dep", "NY", "water_sewer", "New York", "New York City Department of Environmental Protection (NYC DEP Water & Sewer)", "https://data.cityofnewyork.us/d/dg92-zbpx"),
    ("nyc_dot_bridges", "NY", "transit", "New York", "New York City Department of Transportation (Bridges, Ferries & Roadways)", "https://data.cityofnewyork.us/d/dg92-zbpx"),
    ("nycha", "NY", "other", "New York", "New York City Housing Authority (NYCHA Capital Projects)", "https://data.cityofnewyork.us/d/dg92-zbpx"),
    ("chicago_aviation", "IL", "airport", "Chicago", "Chicago Department of Aviation (O'Hare & Midway International Airports)", "https://data.cityofchicago.org/d/rsxa-ify5"),
    ("chicago_water", "IL", "water_sewer", "Chicago", "Chicago Department of Water Management", "https://data.cityofchicago.org/d/rsxa-ify5"),
    ("la_world_airports", "CA", "airport", "Los Angeles", "Los Angeles World Airports (LAX & Van Nuys — LAWA)", "https://data.lacity.org/d/hf3r-utnq"),
    ("port_of_la", "CA", "port", "San Pedro", "Port of Los Angeles (Los Angeles Harbor Department)", "https://data.lacity.org/d/hf3r-utnq"),
    ("ladwp", "CA", "water_sewer", "Los Angeles", "Los Angeles Department of Water and Power (LADWP)", "https://data.lacity.org/d/hf3r-utnq"),
    ("la_sanitation", "CA", "water_sewer", "Los Angeles", "LA Sanitation and Environment (LASAN)", "https://data.lacity.org/d/hf3r-utnq"),
    ("massport_ma", "MA", "airport", "Boston", "Massachusetts Port Authority (Massport — Logan Airport & Seaport)", "https://www.commbuys.com/bso/view/search/external/advancedSearchBid.xhtml?openBids=true"),
    ("mwra_ma", "MA", "water_sewer", "Boston", "Massachusetts Water Resources Authority (MWRA)", "https://www.commbuys.com/bso/view/search/external/advancedSearchBid.xhtml?openBids=true"),
)

PHASE3_SPECIAL_AUTHORITY_SPECS: tuple[SourceSpec, ...] = tuple(
    SourceSpec(
        source_uid=f"auth:{slug}",
        adapter_family="special_authority",
        tenant_slug=slug,
        agency_name=agency,
        normalized_agency_name=py_name_norm(agency.split("(")[0].strip()),
        jurisdiction_level="special_district",
        authority_type=atype,
        state=st,
        county_fips=None,
        city=city,
        portal_url=url,
    )
    for slug, st, atype, city, agency, url in _SPECIAL_AUTHORITY_DEFS
)


def _build_sol_row(
    src: SourceSpec,
    *,
    sol_num: str,
    title: str,
    status_val: str = "open",
    due_raw: Any = None,
    post_raw: Any = None,
    source_url: str | None = None,
    native_cat: str | None = None,
    desc: str | None = None,
    est_raw: Any = None,
    raw_obj: Any = None,
    now_iso: str,
) -> dict[str, Any]:
    due_dt = parse_iso_date(due_raw)
    due_ts = parse_iso_timestamptz(due_raw)
    post_dt = parse_iso_date(post_raw)
    est_min, est_max, est_disp = parse_money_range(est_raw)
    sector = classify_broad_sector(
        title=title,
        description=desc,
        native_category=native_cat,
        authority_type=src.authority_type,
    )
    clean_uid_tok = re.sub(r"[^A-Za-z0-9_.-]", "_", sol_num)[:90]
    return {
        "solicitation_uid": f"{src.source_uid}:{clean_uid_tok}",
        "dedup_cluster_key": compute_dedup_cluster_key(
            state=src.state,
            buyer_name=src.agency_name,
            solicitation_number=sol_num,
            title=title,
            due_or_letting_date=due_dt or post_dt,
        ),
        "source_uid": src.source_uid,
        "adapter_family": "special_authority",
        "solicitation_number": sol_num[:100],
        "project_or_contract_id": sol_num[:100],
        "source_url": source_url or src.portal_url,
        "buyer_name": src.agency_name,
        "normalized_buyer_name": src.normalized_agency_name,
        "buyer_department": native_cat[:160] if native_cat else None,
        "jurisdiction_level": "special_district",
        "authority_type": src.authority_type,
        "state": src.state,
        "county": None,
        "county_fips": None,
        "city": src.city,
        "zip_code": None,
        "dot_district": None,
        "route_or_location": None,
        "status": status_val,
        "notice_type": "solicitation",
        "posted_date": post_dt,
        "response_deadline": due_ts,
        "letting_date": due_dt if sector == "construction_civil" else None,
        "pre_bid_at": None,
        "pre_bid_mandatory": None,
        "naics_code": None,
        "nigp_codes": None,
        "unspsc_codes": None,
        "native_category_raw": native_cat[:200] if native_cat else None,
        "prequalification_classes": None,
        "broad_sector": sector,
        "title": title[:500],
        "description_excerpt": (desc or title)[:3800],
        "estimate_min": est_min,
        "estimate_max": est_max,
        "estimate_display": est_disp,
        "dbe_goal_pct": None,
        "set_aside_or_goal_label": None,
        "working_days_or_duration": None,
        "contact_name": None,
        "contact_email": None,
        "contact_phone": None,
        "has_pay_items": False,
        "has_planholders": False,
        "attachment_urls_json": None,
        "raw_json": safe_json_dumps(raw_obj or {"id": sol_num, "title": title}),
        "first_seen_at": now_iso,
        "ingested_at": now_iso,
    }


# ---------------------------------------------------------------------------
# 1. Port Authority of New York and New Jersey (PANYNJ `model.json`)
# ---------------------------------------------------------------------------
def _ingest_panynj(src: SourceSpec) -> tuple[list[dict[str, Any]], SourceRunReceipt]:
    """Extract all PANYNJ Construction, Goods & Services, Professional Services, Alternate Delivery,
    and Open Task Order solicitations from the official AEM `.model.json` endpoint."""
    t0 = _now_utc()
    now_iso = t0.isoformat()
    today_iso = t0.strftime("%Y-%m-%d")
    solicitations: list[dict[str, Any]] = []
    seen_nums: set[str] = set()

    model_url = "https://www.panynj.gov/content/port-authority/en/business-opportunities/solicitations-advertisements.model.json"
    gov = RateGovernor(host="www.panynj.gov", max_rate=1.0, warmup_rate=0.8, warmup_requests=10, breaker_sleep_s=10.0)
    sess = requests.Session()
    sess.headers.update({"User-Agent": BROWSER_UA, "Accept": "application/json"})

    status = "ok"
    http_code: int | None = None
    err_msg: str | None = None

    def _collect_html_tables(obj: Any, section_path: str, bucket: list[tuple[str, str]]) -> None:
        if isinstance(obj, dict):
            for k, v in obj.items():
                if isinstance(v, str) and "<table" in v.lower() and "call-in-lists" not in section_path.lower():
                    bucket.append((section_path, v))
                elif isinstance(v, (dict, list)):
                    _collect_html_tables(v, f"{section_path}/{k}", bucket)
        elif isinstance(obj, list):
            for it in obj:
                _collect_html_tables(it, section_path, bucket)

    try:
        resp = governed_call(gov, lambda: sess.get(model_url, timeout=(10, 30)))
        http_code = resp.status_code
        if resp.status_code >= 400:
            status = "http_error"
            err_msg = f"HTTP {resp.status_code}"
        else:
            payload = resp.json()
            tables: list[tuple[str, str]] = []
            _collect_html_tables(payload, "", tables)

            for sec_path, tbl_html in tables:
                cat = "Construction"
                sp_l = sec_path.lower()
                if "goods-services" in sp_l:
                    cat = "Goods & Services"
                elif "professional-services" in sp_l:
                    cat = "Professional & Engineering Services"
                elif "open-task-order" in sp_l:
                    cat = "Open Task Order Program"
                elif "alternate-project-delivery" in sp_l:
                    cat = "Design-Build / Alternate Project Delivery"

                for idx, tr in enumerate(re.findall(r"<tr[^>]*>(.*?)</tr>", tbl_html, re.S | re.I)):
                    tds = [
                        (strip_html(td, max_len=600) or "").replace("\xa0", " ").strip()
                        for td in re.findall(r"<t[dh][^>]*>(.*?)</t[dh]>", tr, re.S | re.I)
                    ]
                    non_empty = [c for c in tds if c]
                    if len(non_empty) < 2:
                        continue
                    hdr_check = " ".join(tds[:3]).lower()
                    if any(h in hdr_check for h in ("contract number", "bid/rfp", "proposal number", "qbsp (link", "anticipated adv date")):
                        continue

                    cnum = tds[0] or f"PANYNJ-{cat[:4]}-{idx}"
                    # Goods & Services sometimes has an empty column [1] before Due Date in [2]
                    if len(tds) >= 4 and not tds[1] and tds[2]:
                        due_raw = tds[2]
                        desc = tds[3]
                    else:
                        due_raw = tds[1] if len(tds) > 1 else ""
                        desc = tds[2] if len(tds) > 2 else non_empty[-1]

                    if not desc or len(desc) < 6:
                        continue
                    due_clean = re.sub(r"(?i)^extended\s+to\s+", "", due_raw).strip()
                    due_dt = parse_iso_date(due_clean)
                    is_open = due_clean.upper() == "OPEN" or not due_dt or due_dt >= today_iso

                    dedup_id = f"{cnum}:{desc[:40]}"
                    if dedup_id in seen_nums:
                        continue
                    seen_nums.add(dedup_id)

                    m_doc = re.search(r'href=["\']([^"\']+\.pdf[^"\']*)["\']', tr, re.I)
                    doc_url = urljoin("https://www.panynj.gov", m_doc.group(1)) if m_doc else src.portal_url

                    solicitations.append(
                        _build_sol_row(
                            src,
                            sol_num=cnum if cnum and cnum != "&nbsp;" else f"PANYNJ-{len(solicitations)+1}",
                            title=desc,
                            status_val="open" if is_open else "closed",
                            due_raw=due_dt,
                            source_url=doc_url,
                            native_cat=cat,
                            desc=f"{desc} | Category: {cat} | Due: {due_raw}",
                            raw_obj={"category": cat, "cells": tds[:6]},
                            now_iso=now_iso,
                        )
                    )
    except Exception as exc:  # noqa: BLE001
        status = "http_error"
        err_msg = f"{type(exc).__name__}: {exc}"

    open_cnt = sum(1 for r in solicitations if r["status"] == "open")
    rec = SourceRunReceipt(
        source_uid=src.source_uid,
        started_at=t0,
        completed_at=_now_utc(),
        status=status,
        http_status=http_code,
        rows_fetched=len(solicitations),
        rows_open=open_cnt,
        rows_new_delta=open_cnt,
        watermark_before=src.watermark_cursor,
        watermark_after=f"panynj:{today_iso}:{open_cnt}",
        error_detail=err_msg,
    )
    print(f"[auth:panynj] status={status} total={len(solicitations):,} open={open_cnt:,}", flush=True)
    return solicitations, rec


# ---------------------------------------------------------------------------
# 2. Structured HTML Table & Link Megaproject Authority Adapters
# ---------------------------------------------------------------------------
def _ingest_html_authority(
    src: SourceSpec,
    *,
    extra_urls: tuple[str, ...] = (),
) -> tuple[list[dict[str, Any]], SourceRunReceipt]:
    """Universal polite HTML table + solicitation-link parser for verified HTTP-200 special authorities
    (Port of Tacoma, NJ Turnpike, Ohio Turnpike, ALCOSAN, SEPTA, MWAA, WMATA, MARTA, MBTA, BART,
    MWRD Chicago, HCFCD, St. Louis MSD, Port of Seattle, Port of NOLA, NYPA, PIT Airport)."""
    t0 = _now_utc()
    now_iso = t0.isoformat()
    today_iso = t0.strftime("%Y-%m-%d")
    solicitations: list[dict[str, Any]] = []
    seen_keys: set[str] = set()

    urls = (src.portal_url, *extra_urls)
    host = src.portal_url.split("/")[2]
    gov = RateGovernor(host=host, max_rate=1.2, warmup_rate=1.0, warmup_requests=10, breaker_sleep_s=10.0)
    sess = requests.Session()
    sess.headers.update({"User-Agent": BROWSER_UA})

    status = "ok"
    http_code: int | None = None
    err_msg: str | None = None

    try:
        for page_u in urls:
            resp = governed_call(gov, lambda _u=page_u: sess.get(_u, timeout=(8, 25)))
            http_code = resp.status_code
            if resp.status_code == 403 or "Just a moment..." in resp.text[:2000]:
                if not solicitations:
                    status = "blocked_waf"
                    err_msg = f"HTTP 403 / WAF on {page_u}"
                continue
            if resp.status_code >= 400:
                if not solicitations:
                    status = "http_error"
                    err_msg = f"HTTP {resp.status_code}"
                continue

            # Pass 1: Structured `<tr>` tables (Port of Tacoma, NJ Turnpike, Ohio Turnpike, ALCOSAN)
            for idx, tr in enumerate(re.findall(r"<tr[^>]*>(.*?)</tr>", resp.text, re.S | re.I)):
                if "<th" in tr.lower():
                    continue
                tds = [
                    (strip_html(td, max_len=500) or "").replace("\xa0", " ").strip()
                    for td in re.findall(r"<td[^>]*>(.*?)</td>", tr, re.S | re.I)
                ]
                non_empty = [c for c in tds if c]
                if len(tds) < 3 or len(non_empty) < 3:
                    continue
                joined_l = " ".join(non_empty).lower()
                if any(h in joined_l for h in ("select a language", "procurement #", "closing date status description")):
                    continue

                # Identify date cell, status cell, ID cell, and title cell adaptively
                dates = [parse_iso_date(c) for c in non_empty if parse_iso_date(c)]
                due_dt = max(dates) if dates else None
                post_dt = min(dates) if len(dates) >= 2 else None

                row_st = "open"
                for c in non_empty:
                    cl = c.lower()
                    if cl in ("open", "active", "current", "planned", "upcoming"):
                        row_st = "open"
                        break
                    if cl in ("closed", "results", "expired", "archived"):
                        row_st = "closed"
                    elif "award" in cl:
                        row_st = "awarded"

                if row_st == "open" and due_dt and due_dt < today_iso:
                    row_st = "closed"

                id_cands = [
                    c
                    for c in non_empty[:3]
                    if 2 <= len(c) <= 36
                    and any(ch.isdigit() for ch in c)
                    and not parse_iso_date(c)
                    and len(c.split()) <= 4
                ]
                title_cands = [
                    c
                    for c in non_empty
                    if len(c) >= 10
                    and not parse_iso_date(c)
                    and c.lower() not in ("open", "active", "closed", "results", "public works", "commercial services")
                    and c not in id_cands[:1]
                ]
                if not title_cands:
                    continue
                ttl = max(title_cands, key=len)
                # Extract embedded contract # (e.g., NJTA 'Contract No. P100.624 ...')
                m_cno = re.search(r"\b(?:Contract\s*No\.?|RFP|RFQ|IFB|Bid)\s*([A-Z0-9._-]{3,25})", ttl, re.I)
                sid = id_cands[0] if id_cands else (m_cno.group(1) if m_cno else f"{src.tenant_slug}-{idx}")
                if sid in seen_keys:
                    continue
                seen_keys.add(sid)

                m_href = re.search(r'href=["\']([^"\']+)["\']', tr, re.I)
                row_u = urljoin(page_u, m_href.group(1)) if m_href else page_u
                cat_cands = [c for c in non_empty if c != ttl and c != sid and not parse_iso_date(c) and len(c) <= 50]

                solicitations.append(
                    _build_sol_row(
                        src,
                        sol_num=sid,
                        title=ttl,
                        status_val=row_st,
                        due_raw=due_dt,
                        post_raw=post_dt,
                        source_url=row_u,
                        native_cat=cat_cands[-1] if cat_cands else None,
                        desc=" | ".join(non_empty[:6]),
                        raw_obj={"cells": tds[:6]},
                        now_iso=now_iso,
                    )
                )

            # Pass 2: Structured solicitation links/cards when authority uses card/div layout (SEPTA, HCFCD, MWAA, MBTA, etc.)
            if not solicitations:
                for idx, (href, raw_t) in enumerate(
                    re.findall(r'<a[^>]+href=["\']([^"\']+)["\'][^>]*>(.*?)</a>', resp.text, re.S | re.I)
                ):
                    txt = strip_html(raw_t, max_len=350) or ""
                    tl = txt.lower()
                    hl = href.lower()
                    if len(txt) < 12 or any(
                        nav in tl
                        for nav in (
                            "doing business",
                            "current contracting",
                            "upcoming contracting",
                            "bidding opportunities",
                            "procurement",
                            "contracting opportunities",
                            "feedback form",
                            "customer service",
                            "accessibility",
                            "privacy policy",
                            "careers",
                            "about us",
                            "contact us",
                            "vendor portal",
                            "register",
                            "sign in",
                            "login",
                            "español",
                            "chinese",
                            "vietnamese",
                        )
                    ):
                        continue
                    is_bid_link = (
                        "/procurement/bids/" in hl
                        or "/activity/active-projects/" in hl
                        or "/bid-detail/" in hl
                        or any(
                            k in tl
                            for k in (
                                "rfp ",
                                "rfq ",
                                "ifb ",
                                "itb ",
                                "contract ",
                                "rehabilitation",
                                "construction",
                                "replacement",
                                "improvements",
                                "maintenance",
                                "repairs",
                                "dewatering",
                                "tunnel",
                                "channel",
                                "basin",
                                "substation",
                            )
                        )
                    )
                    if not is_bid_link:
                        continue
                    full_u = urljoin(page_u, href)
                    slug_tok = re.sub(r"[^A-Za-z0-9_.-]", "_", full_u.rstrip("/").split("/")[-1])[:60] or f"item_{idx}"
                    if slug_tok in seen_keys or slug_tok in ("bids", "active-projects", "solicitations"):
                        continue
                    seen_keys.add(slug_tok)
                    solicitations.append(
                        _build_sol_row(
                            src,
                            sol_num=slug_tok,
                            title=txt,
                            status_val="open",
                            source_url=full_u,
                            desc=txt,
                            raw_obj={"href": full_u, "title": txt},
                            now_iso=now_iso,
                        )
                    )
    except Exception as exc:  # noqa: BLE001
        status = "http_error"
        err_msg = f"{type(exc).__name__}: {exc}"

    open_cnt = sum(1 for r in solicitations if r["status"] == "open")
    rec = SourceRunReceipt(
        source_uid=src.source_uid,
        started_at=t0,
        completed_at=_now_utc(),
        status=status,
        http_status=http_code,
        rows_fetched=len(solicitations),
        rows_open=open_cnt,
        rows_new_delta=open_cnt,
        watermark_before=src.watermark_cursor,
        watermark_after=f"{src.tenant_slug}:{today_iso}:{open_cnt}",
        error_detail=err_msg,
    )
    print(f"[{src.source_uid}] status={status} total={len(solicitations):,} open={open_cnt:,}", flush=True)
    return solicitations, rec


# ---------------------------------------------------------------------------
# 3. Official SODA / Roll-Up Special Authority Projections
# ---------------------------------------------------------------------------
_NY_AUTHORITY_FILTERS: dict[str, tuple[str, ...]] = {
    "auth:mta_ny": ("metropolitan transportation", "nyc transit", "long island rail", "metro-north", "triborough bridge", "mta "),
    "auth:nys_thruway": ("thruway",),
    "auth:dasny_ny": ("dormitory authority", "dasny"),
    "auth:nys_bridge": ("new york state bridge authority", "bridge authority"),
    "auth:nfta_buffalo": ("niagara frontier",),
    "auth:cdta_ny": ("capital district transportation",),
    "auth:rgrta_rochester": ("rochester-genesee",),
    "auth:bpca_ny": ("battery park city",),
    "auth:rioc_ny": ("roosevelt island",),
}

_LA_RAMP_AUTHORITY_FILTERS: dict[str, tuple[str, ...]] = {
    "auth:la_world_airports": ("airport", "lawa"),
    "auth:port_of_la": ("harbor", "port of los angeles"),
    "auth:ladwp": ("water and power", "ladwp"),
    "auth:la_sanitation": ("sanitation", "public works"),
}

_CHI_DPS_AUTHORITY_FILTERS: dict[str, tuple[str, ...]] = {
    "auth:chicago_aviation": ("aviation",),
    "auth:chicago_water": ("water management",),
}

_NYC_CRO_AUTHORITY_FILTERS: dict[str, tuple[str, ...]] = {
    "auth:nyc_dep": ("environmental protection",),
    "auth:nyc_dot_bridges": ("transportation",),
    "auth:nycha": ("housing authority",),
}


def _ingest_ny_public_authorities(
    by_uid: dict[str, SourceSpec],
) -> tuple[list[dict[str, Any]], list[SourceRunReceipt]]:
    """Populate NY standalone authorities (MTA, Thruway, DASNY, NYS Bridge, NFTA, CDTA, RGRTA, BPCA, RIOC)
    from live NYS Contract Reporter open ads + `data.ny.gov` `8w5p-k45m` authority contracts."""
    target_uids = [u for u in _NY_AUTHORITY_FILTERS if u in by_uid]
    if not target_uids:
        return [], []

    t0 = _now_utc()
    now_iso = t0.isoformat()
    today_iso = t0.strftime("%Y-%m-%d")

    # Fetch live open NYSCR ads once
    first_spec = by_uid[target_uids[0]]
    nyscr_rows, _ = ingest_ny_nyscr(first_spec, max_pages=10)

    # Fetch recent NY Public Authorities procurement records once from data.ny.gov
    soda_rows: list[dict[str, Any]] = []
    http_code = 200
    try:
        hdrs = {"User-Agent": BROWSER_UA, "Accept": "application/json"}
        if os.environ.get("SOCRATA_APP_TOKEN"):
            hdrs["X-App-Token"] = os.environ["SOCRATA_APP_TOKEN"]
        r = requests.get(
            "https://data.ny.gov/resource/8w5p-k45m.json",
            params={"$order": ":id DESC", "$limit": "6000"},
            headers=hdrs,
            timeout=35,
        )
        http_code = r.status_code
        if r.status_code == 200 and isinstance(r.json(), list):
            soda_rows = r.json()
    except Exception:  # noqa: BLE001
        pass

    solicitations: list[dict[str, Any]] = []
    receipts: list[SourceRunReceipt] = []

    for uid in target_uids:
        src = by_uid[uid]
        keywords = _NY_AUTHORITY_FILTERS[uid]
        auth_rows: list[dict[str, Any]] = []

        for nr in nyscr_rows:
            bn = (nr.get("buyer_name") or "").lower()
            if any(k in bn for k in keywords):
                cloned = dict(nr)
                cnum = str(cloned.get("solicitation_number") or "ny")
                cloned["solicitation_uid"] = f"{src.source_uid}:nyscr:{cnum}"
                cloned["source_uid"] = src.source_uid
                cloned["adapter_family"] = "special_authority"
                cloned["jurisdiction_level"] = "special_district"
                cloned["authority_type"] = src.authority_type
                auth_rows.append(cloned)

        for idx, sr in enumerate(soda_rows):
            aname = str(sr.get("authority_name") or "")
            if not any(k in aname.lower() for k in keywords):
                continue
            desc = strip_html(sr.get("project_description") or sr.get("contract_description") or sr.get("type_of_procurement"), max_len=900)
            if not desc:
                continue
            awd_dt = parse_iso_date(sr.get("award_date"))
            cid = f"NYAUTH-{idx}-{awd_dt or 'na'}"
            auth_rows.append(
                _build_sol_row(
                    src,
                    sol_num=cid,
                    title=f"{src.agency_name.split('(')[0].strip()}: {desc[:260]}",
                    status_val="awarded",
                    due_raw=sr.get("end_date") or awd_dt,
                    post_raw=awd_dt,
                    source_url="https://data.ny.gov/d/8w5p-k45m",
                    native_cat=strip_html(sr.get("type_of_procurement"), max_len=140),
                    desc=desc,
                    est_raw=sr.get("contract_amount"),
                    raw_obj=sr,
                    now_iso=now_iso,
                )
            )
            if len(auth_rows) >= 600:
                break

        open_cnt = sum(1 for x in auth_rows if x["status"] == "open")
        solicitations.extend(auth_rows)
        receipts.append(
            SourceRunReceipt(
                source_uid=src.source_uid,
                started_at=t0,
                completed_at=_now_utc(),
                status="ok",
                http_status=http_code,
                rows_fetched=len(auth_rows),
                rows_open=open_cnt,
                rows_new_delta=open_cnt,
                watermark_before=src.watermark_cursor,
                watermark_after=f"{src.tenant_slug}:{today_iso}:{open_cnt}",
            )
        )
        print(f"[{src.source_uid}] status=ok total={len(auth_rows):,} open={open_cnt:,}", flush=True)

    return solicitations, receipts


def _ingest_la_chi_nyc_ma_special_authorities(
    by_uid: dict[str, SourceSpec],
) -> tuple[list[dict[str, Any]], list[SourceRunReceipt]]:
    """Ingest LA (LAX/LAWA, Port of LA, LADWP, LASAN), Chicago (O'Hare/Midway Aviation, Water Mgmt),
    NYC (NYC DEP Water/Sewer, NYC DOT Bridges/Ferries, NYCHA), and Massachusetts (Massport, MWRA)
    megaproject authorities via their official SODA and COMMBUYS feeds."""
    solicitations: list[dict[str, Any]] = []
    receipts: list[SourceRunReceipt] = []
    now_iso = _now_utc().isoformat()
    today_iso = _now_utc().strftime("%Y-%m-%d")
    hdrs = {"User-Agent": BROWSER_UA, "Accept": "application/json"}
    if os.environ.get("SOCRATA_APP_TOKEN"):
        hdrs["X-App-Token"] = os.environ["SOCRATA_APP_TOKEN"]

    # 1. Los Angeles RAMP Open Bids (LAWA, Port of LA, LADWP, LASAN)
    la_uids = [u for u in _LA_RAMP_AUTHORITY_FILTERS if u in by_uid]
    if la_uids:
        t0 = _now_utc()
        la_data: list[dict[str, Any]] = []
        la_http: int | None = None
        la_err: str | None = None
        try:
            r = requests.get(
                "https://data.lacity.org/resource/hf3r-utnq.json",
                params={"$limit": "5000"},
                headers=hdrs,
                timeout=25,
            )
            la_http = r.status_code
            if r.status_code == 200 and isinstance(r.json(), list):
                la_data = r.json()
        except Exception as exc:  # noqa: BLE001
            la_err = f"{type(exc).__name__}: {exc}"

        for uid in la_uids:
            src = by_uid[uid]
            kws = _LA_RAMP_AUTHORITY_FILTERS[uid]
            matched: list[dict[str, Any]] = []
            for row in la_data:
                dept = str(row.get("department") or "")
                ttl = strip_html(row.get("title"), max_len=500)
                rid = str(row.get("rampid") or "").strip()
                if not ttl or not rid:
                    continue
                if any(k in (dept + " " + ttl).lower() for k in kws):
                    u_val = row.get("url")
                    link = u_val.get("url") if isinstance(u_val, dict) else (str(u_val) if u_val else src.portal_url)
                    matched.append(
                        _build_sol_row(
                            src,
                            sol_num=rid,
                            title=ttl,
                            status_val="open" if "open" in str(row.get("stagename") or "open").lower() else "closed",
                            due_raw=row.get("closedate"),
                            post_raw=row.get("bidpost"),
                            source_url=link,
                            native_cat=strip_html(row.get("category") or row.get("type"), max_len=140),
                            desc=f"{ttl} | Dept: {dept}",
                            raw_obj=row,
                            now_iso=now_iso,
                        )
                    )
            open_cnt = sum(1 for x in matched if x["status"] == "open")
            solicitations.extend(matched)
            receipts.append(
                SourceRunReceipt(
                    source_uid=src.source_uid,
                    started_at=t0,
                    completed_at=_now_utc(),
                    status="ok" if la_http == 200 else "http_error",
                    http_status=la_http,
                    rows_fetched=len(matched),
                    rows_open=open_cnt,
                    rows_new_delta=open_cnt,
                    watermark_before=src.watermark_cursor,
                    watermark_after=f"{src.tenant_slug}:{today_iso}:{open_cnt}",
                    error_detail=la_err,
                )
            )
            print(f"[{src.source_uid}] status=ok total={len(matched):,} open={open_cnt:,}", flush=True)

    # 2. Chicago Aviation (O'Hare / Midway) & Chicago Water Management
    chi_uids = [u for u in _CHI_DPS_AUTHORITY_FILTERS if u in by_uid]
    if chi_uids:
        t0 = _now_utc()
        chi_data: list[dict[str, Any]] = []
        chi_http: int | None = None
        try:
            r = requests.get(
                "https://data.cityofchicago.org/resource/rsxa-ify5.json",
                params={"$order": "approval_date DESC", "$limit": "4000"},
                headers=hdrs,
                timeout=30,
            )
            chi_http = r.status_code
            if r.status_code == 200 and isinstance(r.json(), list):
                chi_data = r.json()
        except Exception:  # noqa: BLE001
            pass

        for uid in chi_uids:
            src = by_uid[uid]
            kws = _CHI_DPS_AUTHORITY_FILTERS[uid]
            matched = []
            seen_po: set[str] = set()
            for row in chi_data:
                dept = str(row.get("department") or "")
                if not any(k in dept.lower() for k in kws):
                    continue
                po = str(row.get("purchase_order_contract_number") or row.get("specification_number") or "").strip()
                desc = strip_html(row.get("purchase_order_description"), max_len=500)
                if not po or not desc or po in seen_po:
                    continue
                seen_po.add(po)
                matched.append(
                    _build_sol_row(
                        src,
                        sol_num=po,
                        title=desc,
                        status_val="awarded",
                        post_raw=row.get("approval_date"),
                        native_cat=strip_html(row.get("contract_type"), max_len=120),
                        desc=f"{desc} | Vendor: {row.get('vendor_name') or ''}".strip(" |"),
                        est_raw=row.get("award_amount"),
                        raw_obj=row,
                        now_iso=now_iso,
                    )
                )
            solicitations.extend(matched)
            receipts.append(
                SourceRunReceipt(
                    source_uid=src.source_uid,
                    started_at=t0,
                    completed_at=_now_utc(),
                    status="ok" if chi_http == 200 else "http_error",
                    http_status=chi_http,
                    rows_fetched=len(matched),
                    rows_open=0,
                    watermark_before=src.watermark_cursor,
                    watermark_after=f"{src.tenant_slug}:{today_iso}:{len(matched)}",
                )
            )
            print(f"[{src.source_uid}] status=ok total={len(matched):,}", flush=True)

    # 3. NYC DEP (Water & Sewer), NYC DOT (Bridges/Ferries), NYCHA via NYC City Record Procurement section
    nyc_uids = [u for u in _NYC_CRO_AUTHORITY_FILTERS if u in by_uid]
    if nyc_uids:
        t0 = _now_utc()
        nyc_data: list[dict[str, Any]] = []
        nyc_http: int | None = None
        try:
            r = requests.get(
                "https://data.cityofnewyork.us/resource/dg92-zbpx.json",
                params={"section_name": "Procurement", "$order": "start_date DESC", "$limit": "4000"},
                headers=hdrs,
                timeout=30,
            )
            nyc_http = r.status_code
            if r.status_code == 200 and isinstance(r.json(), list):
                nyc_data = r.json()
        except Exception:  # noqa: BLE001
            pass

        for uid in nyc_uids:
            src = by_uid[uid]
            kws = _NYC_CRO_AUTHORITY_FILTERS[uid]
            matched = []
            for row in nyc_data:
                ag = str(row.get("agency_name") or "")
                if not any(k in ag.lower() for k in kws):
                    continue
                req_id = str(row.get("request_id") or "").strip()
                ttl = strip_html(row.get("short_title"), max_len=500)
                if not req_id or not ttl:
                    continue
                end_dt = parse_iso_date(row.get("end_date"))
                is_open = bool(end_dt and end_dt >= today_iso)
                matched.append(
                    _build_sol_row(
                        src,
                        sol_num=req_id,
                        title=ttl,
                        status_val="open" if is_open else "closed",
                        due_raw=row.get("end_date"),
                        post_raw=row.get("start_date"),
                        native_cat=strip_html(row.get("category_description") or row.get("type_of_notice_description"), max_len=140),
                        desc=strip_html(row.get("additional_description_1") or ttl, max_len=3500),
                        raw_obj=row,
                        now_iso=now_iso,
                    )
                )
            open_cnt = sum(1 for x in matched if x["status"] == "open")
            solicitations.extend(matched)
            receipts.append(
                SourceRunReceipt(
                    source_uid=src.source_uid,
                    started_at=t0,
                    completed_at=_now_utc(),
                    status="ok" if nyc_http == 200 else "http_error",
                    http_status=nyc_http,
                    rows_fetched=len(matched),
                    rows_open=open_cnt,
                    rows_new_delta=open_cnt,
                    watermark_before=src.watermark_cursor,
                    watermark_after=f"{src.tenant_slug}:{today_iso}:{open_cnt}",
                )
            )
            print(f"[{src.source_uid}] status=ok total={len(matched):,} open={open_cnt:,}", flush=True)

    # 4. Massport, MWRA & MBTA via Massachusetts COMMBUYS
    ma_uids = [u for u in ("auth:massport_ma", "auth:mwra_ma", "auth:mbta_ma") if u in by_uid]
    if ma_uids:
        t0 = _now_utc()
        bs_rows, bs_recs = ingest_buyspeed_state(by_uid[ma_uids[0]], max_pages=8)
        bs_http = bs_recs[0].http_status if bs_recs else 200
        for uid, kws in (
            ("auth:massport_ma", ("port authority", "massport")),
            ("auth:mwra_ma", ("water resources", "mwra")),
            ("auth:mbta_ma", ("bay transportation", "mbta")),
        ):
            if uid not in by_uid:
                continue
            src = by_uid[uid]
            matched = []
            for r in bs_rows:
                bn = (r.get("buyer_name") or "").lower()
                if any(k in bn for k in kws):
                    cloned = dict(r)
                    cnum = str(cloned.get("solicitation_number") or "ma")
                    cloned["solicitation_uid"] = f"{src.source_uid}:{re.sub(r'[^A-Za-z0-9_.-]', '_', cnum)}"
                    cloned["source_uid"] = src.source_uid
                    cloned["adapter_family"] = "special_authority"
                    cloned["jurisdiction_level"] = "special_district"
                    cloned["authority_type"] = src.authority_type
                    matched.append(cloned)
            solicitations.extend(matched)
            receipts.append(
                SourceRunReceipt(
                    source_uid=src.source_uid,
                    started_at=t0,
                    completed_at=_now_utc(),
                    status="ok",
                    http_status=bs_http,
                    rows_fetched=len(matched),
                    rows_open=len(matched),
                    rows_new_delta=len(matched),
                    watermark_before=src.watermark_cursor,
                    watermark_after=f"{src.tenant_slug}:{today_iso}:{len(matched)}",
                )
            )
            print(f"[{src.source_uid}] status=ok open={len(matched):,}", flush=True)

    return solicitations, receipts


# ArcGIS-backed Special Authorities (Group B + HCFCD CIP supplement)
_ARCGIS_AUTHORITY_UIDS: tuple[str, ...] = (
    "auth:fl_turnpike",
    "auth:oc_san",
    "auth:miami_wasd",
    "auth:lacfcd_ca",
    "auth:nyc_ddc",
    "auth:placer_water",
    "auth:slco_flood",
    "auth:marin_flood",
    "auth:lpsnrd_ne",
    "auth:swa_palmbeach",
    "auth:rta_pima",
    "auth:pprta_co",
    "auth:maui_wastewater",
    "auth:nd_aeronautics",
    "auth:lee_county_cip",
)

_HTML_AUTHORITY_EXTRAS: dict[str, tuple[str, ...]] = {
    "auth:port_tacoma": (),
    "auth:port_seattle": (),
    "auth:port_nola": (),
    "auth:nj_turnpike": (),
    "auth:oh_turnpike": (),
    "auth:alcosan_pa": (),
    "auth:septa_pa": ("https://www5.septa.org/business/procurement/bids/?bid_category=with-eps&bid_status=open",),
    "auth:mwaa_dc": ("https://www.mwaa.com/business/upcoming-contracting-opportunities",),
    "auth:wmata_dc": (),
    "auth:marta_ga": (),
    "auth:bart_ca": (),
    "auth:mwrd_chicago": (),
    "auth:hcfcd_tx": (),
    "auth:stl_msd": (),
    "auth:nypa_ny": (),
    "auth:pit_airport": (),
    "auth:sound_transit": (),
    "auth:hrsd_va": (),
}


def ingest_special_authority_sources(
    sources: list[SourceSpec],
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[SourceRunReceipt]]:
    """Execute all 55 Phase 3 Standalone Megaproject Special Authority adapters."""
    solicitations: list[dict[str, Any]] = []
    bidders: list[dict[str, Any]] = []
    receipts: list[SourceRunReceipt] = []
    if not sources:
        return solicitations, bidders, receipts

    by_uid = {s.source_uid: s for s in sources}

    # 1. Port Authority of NY & NJ (`model.json`)
    if "auth:panynj" in by_uid:
        s_rows, rec = _ingest_panynj(by_uid["auth:panynj"])
        solicitations.extend(s_rows)
        receipts.append(rec)

    # 2. Direct HTML Table & Portal Megaproject Authorities (19)
    for uid, extras in sorted(_HTML_AUTHORITY_EXTRAS.items()):
        if uid in by_uid:
            s_rows, rec = _ingest_html_authority(by_uid[uid], extra_urls=extras)
            # Supplement HCFCD with Harris County CIP ArcGIS FeatureServer
            if uid == "auth:hcfcd_tx":
                arc_rows, arc_bids, _ = _ingest_arcgis_dot_features(
                    by_uid[uid],
                    layer_urls=["https://services.arcgis.com/su8ic9KbA7PYVxPS/arcgis/rest/services/CIP_FY2025_Table/FeatureServer/0"],
                    where="1=1",
                    max_records=1_500,
                    mapper_fn=_map_generic_arcgis_dot,
                )
                for ar in arc_rows:
                    ar["adapter_family"] = "special_authority"
                    ar["jurisdiction_level"] = "special_district"
                    ar["authority_type"] = "flood_conservation"
                s_rows.extend(arc_rows)
                bidders.extend(arc_bids)
                open_cnt = sum(1 for r in s_rows if r["status"] == "open")
                rec.rows_fetched = len(s_rows)
                rec.rows_open = open_cnt
                rec.rows_new_delta = open_cnt
            solicitations.extend(s_rows)
            receipts.append(rec)

    # 3. Official Special-Authority Capital Construction ArcGIS FeatureServers (15)
    for uid in _ARCGIS_AUTHORITY_UIDS:
        if uid not in by_uid:
            continue
        src = by_uid[uid]
        s_rows, b_rows, rec = _ingest_arcgis_dot_features(
            src,
            layer_urls=[src.portal_url],
            where="1=1",
            max_records=2_500,
            mapper_fn=_map_generic_arcgis_dot,
        )
        for sr in s_rows:
            sr["adapter_family"] = "special_authority"
            sr["jurisdiction_level"] = "special_district"
            sr["authority_type"] = src.authority_type
            sr["broad_sector"] = classify_broad_sector(
                title=sr.get("title"),
                description=sr.get("description_excerpt"),
                authority_type=src.authority_type,
            )
        solicitations.extend(s_rows)
        bidders.extend(b_rows)
        receipts.append(rec)

    # 4. NY Public Authorities + LA / Chicago / NYC / MA Megaproject Authorities (20)
    ny_sols, ny_recs = _ingest_ny_public_authorities(by_uid)
    solicitations.extend(ny_sols)
    receipts.extend(ny_recs)

    metro_sols, metro_recs = _ingest_la_chi_nyc_ma_special_authorities(by_uid)
    solicitations.extend(metro_sols)
    receipts.extend(metro_recs)

    return solicitations, bidders, receipts
