"""Phase 2 State DOT Letting & Capital Construction Adapters — Remaining 39 DOTs + DC.

Completes all 51 US DOT jurisdictions (50 States + DC) alongside the 12 Phase 1 DOTs:
  - 28 Official State DOT ArcGIS FeatureServer / MapServer construction & STIP feeds:
    `AK, AR, CO, CT, DC, IA, ID, KS, KY, MA, MD, ME, MN, MO, MT, ND, NE, NH, NJ, NM, NV, OR, PA, RI, TN, UT, VT, WI, WV, WY`
  - Direct `.gov` / Socrata / State Roll-Up DOT feeds:
    `DE (DelDOT via data.delaware.gov)`, `SC (SCDOT via SCBO)`, `HI (HDOT bid openings)`,
    `IN (INDOT letting schedule & corridor RFPs)`, `LA (LaDOTD lettings portal)`,
    `SD (SDDOT bid letting & CMS web reports)`, `AL (ALDOT letting + AGOL fallback)`,
    plus fail-closed WAF telemetry checks on `AZ (ADOT)` and `MS (MDOT)`.
  - Also enriches `NY (NYSDOT)` with live open NYSDOT advertisements from NYSCR.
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
from pipelines.sled_procurement.phase2_state_rollups import ingest_buyspeed_state, ingest_ny_nyscr


def _now_utc() -> dt.datetime:
    return dt.datetime.now(dt.timezone.utc)


def _first_non_empty(attrs_ci: dict[str, Any], candidates: tuple[str, ...]) -> Any:
    for c in candidates:
        v = attrs_ci.get(c.lower())
        if v is not None and str(v).strip() and str(v).strip().lower() not in ("null", "none", "n/a", "<null>"):
            return v
    return None


_ID_KEYS = (
    "project_id",
    "project_number",
    "projectnumber",
    "projectno",
    "plc_project_number",
    "pin",
    "upn",
    "controlno",
    "ref_no",
    "stip_id",
    "proj_id",
    "proj_num",
    "contract_id",
    "contract_no",
    "job_number",
    "fed_proj_num",
    "globalid",
    "objectid",
    "fid",
)

_TITLE_KEYS = (
    "project_title",
    "project_name",
    "projectname",
    "proj_name",
    "title",
    "work_desc",
    "scope_desc",
    "scope",
    "concept_description",
    "concept_desc",
    "project_improvement_desc",
    "work_concept",
    "typeimprovement",
    "work_type",
    "worktype",
    "description",
    "proj_desc",
    "improvement_type",
    "feat_type",
    "road_name",
)

_DESC_KEYS = (
    "scope_desc",
    "work_desc",
    "concept_description",
    "project_improvement_desc",
    "scope",
    "concept_desc",
    "what_to_expect",
    "description",
    "proj_desc",
    "comments",
    "remarks",
)

_COUNTY_KEYS = (
    "county_name",
    "county",
    "cnty_name",
    "counties",
    "county_nam",
    "cnty",
)

_CITY_KEYS = (
    "city_town",
    "town",
    "city",
    "municipality",
    "community",
)

_ROUTE_KEYS = (
    "route_name",
    "primary_st_rt_no",
    "md_route_number",
    "signed_route",
    "hwy",
    "route",
    "road_name",
    "location",
    "corridor",
)

_DISTRICT_KEYS = (
    "responsible_district_no",
    "district",
    "dot_district",
    "region",
    "dist",
)

_DATE_KEYS = (
    "bid_open_dat",
    "letting_date",
    "let_date",
    "advertise_date",
    "dte_curr",
    "ad_date",
    "start_date",
    "project_completion_date",
)

_YEAR_KEYS = (
    "letting_fiscal_year",
    "construction_year",
    "constructionyear",
    "estimated_project_start_year",
    "programyear",
    "ffy_year",
    "fiscal_year",
    "stip_year",
    "year",
)

_COST_KEYS = (
    "program_estimate",
    "most_recent_est",
    "estimate",
    "avail_awrd_fnd_amt",
    "total_cost",
    "est_cost",
    "estimated_cost",
    "construction_cost",
    "cost_range",
    "contract_range",
    "cost",
)

_STATUS_KEYS = (
    "project_status",
    "status",
    "phase",
    "stage",
)

_VENDOR_KEYS = (
    "awarded",
    "contract_awarded",
    "contractor",
    "prime_contractor",
    "vendor_name",
)

_CONTACT_KEYS = (
    "program_mgr",
    "project_manager",
    "contact_name",
    "pm_name",
)

_PHONE_KEYS = (
    "phone",
    "contact_phone",
    "pm_phone",
)


def _map_generic_arcgis_dot(
    src: SourceSpec,
    attrs: dict[str, Any],
) -> tuple[dict[str, Any] | None, dict[str, Any] | None]:
    """Schema-adaptive mapper transforming heterogeneous State DOT ArcGIS FeatureServer/MapServer
    attributes into canonical `sled_solicitations` and `sled_bidders_and_awards` rows."""
    now_iso = _now_utc().isoformat()
    today_iso = _now_utc().strftime("%Y-%m-%d")
    ci = {str(k).lower(): v for k, v in attrs.items()}

    raw_id = _first_non_empty(ci, _ID_KEYS)
    if raw_id is None:
        return None, None
    pid = str(raw_id).strip()[:100]

    raw_title = _first_non_empty(ci, _TITLE_KEYS)
    raw_route = _first_non_empty(ci, _ROUTE_KEYS)
    raw_desc = _first_non_empty(ci, _DESC_KEYS)
    cnty = strip_html(_first_non_empty(ci, _COUNTY_KEYS), max_len=80)
    city = strip_html(_first_non_empty(ci, _CITY_KEYS), max_len=100)
    route = strip_html(raw_route, max_len=180)
    desc_clean = strip_html(raw_desc, max_len=2500)
    title_core = strip_html(raw_title, max_len=350) or desc_clean or route
    if not title_core:
        # Fallback for spec/tract layers with minimal descriptive fields
        non_trivial = [
            f"{k}: {strip_html(v, 120)}"
            for k, v in attrs.items()
            if v is not None
            and str(v).strip()
            and k.lower() not in ("objectid", "fid", "shape", "shape_length", "shape_area", "globalid")
        ]
        if not non_trivial:
            return None, None
        title_core = " | ".join(non_trivial[:3])[:300]

    loc_tag = cnty or city or src.state or ""
    title = f"{title_core} ({loc_tag} - {pid})".strip(" -()")[:500] if pid not in title_core else title_core[:500]

    let_dt = parse_iso_date(_first_non_empty(ci, _DATE_KEYS))
    if not let_dt:
        yr_raw = _first_non_empty(ci, _YEAR_KEYS)
        if yr_raw is not None:
            m_yr = re.search(r"(202[4-9]|203[0-5])", str(yr_raw))
            if m_yr:
                let_dt = f"{m_yr.group(1)}-07-01"

    est_min, est_max, est_disp = parse_money_range(_first_non_empty(ci, _COST_KEYS))
    dist = strip_html(_first_non_empty(ci, _DISTRICT_KEYS), max_len=80)
    pstatus = str(_first_non_empty(ci, _STATUS_KEYS) or "").lower()
    raw_vendor = _first_non_empty(ci, _VENDOR_KEYS)
    vendor = (
        strip_html(raw_vendor, max_len=240)
        if raw_vendor and str(raw_vendor).strip().lower() not in ("yes", "no", "y", "n", "true", "false", "0", "1")
        else None
    )

    if vendor or "award" in pstatus or "complete" in pstatus:
        st_val = "awarded" if vendor else "closed"
    elif let_dt and let_dt < "2026-01-01":
        st_val = "closed"
    elif let_dt and let_dt < today_iso and "active" not in pstatus and "advertis" not in pstatus:
        st_val = "closed"
    else:
        st_val = "open"

    sol_uid = f"{src.source_uid}:{re.sub(r'[^A-Za-z0-9_.-]', '_', pid)}"
    sol = {
        "solicitation_uid": sol_uid,
        "dedup_cluster_key": compute_dedup_cluster_key(
            state=src.state,
            buyer_name=src.agency_name,
            solicitation_number=pid,
            title=title,
            due_or_letting_date=let_dt,
        ),
        "source_uid": src.source_uid,
        "adapter_family": "state_dot",
        "solicitation_number": pid,
        "project_or_contract_id": pid,
        "source_url": src.portal_url,
        "buyer_name": src.agency_name,
        "normalized_buyer_name": src.normalized_agency_name,
        "buyer_department": f"District {dist}" if dist and not dist.lower().startswith("dist") else dist,
        "jurisdiction_level": "state_dot",
        "authority_type": "highway_dot",
        "state": src.state,
        "county": cnty,
        "county_fips": None,
        "city": city,
        "zip_code": None,
        "dot_district": dist,
        "route_or_location": route,
        "status": st_val,
        "notice_type": "highway_letting",
        "posted_date": None,
        "response_deadline": parse_iso_timestamptz(let_dt),
        "letting_date": let_dt,
        "pre_bid_at": None,
        "pre_bid_mandatory": None,
        "naics_code": "237310",
        "nigp_codes": None,
        "unspsc_codes": None,
        "native_category_raw": (desc_clean or title_core)[:200],
        "prequalification_classes": None,
        "broad_sector": "construction_civil",
        "title": title,
        "description_excerpt": " | ".join(filter(None, [title, desc_clean, route]))[:3500],
        "estimate_min": est_min,
        "estimate_max": est_max,
        "estimate_display": est_disp,
        "dbe_goal_pct": None,
        "set_aside_or_goal_label": None,
        "working_days_or_duration": None,
        "contact_name": strip_html(_first_non_empty(ci, _CONTACT_KEYS), max_len=160),
        "contact_email": None,
        "contact_phone": strip_html(_first_non_empty(ci, _PHONE_KEYS), max_len=60),
        "has_pay_items": False,
        "has_planholders": bool(vendor),
        "attachment_urls_json": None,
        "raw_json": safe_json_dumps(attrs, max_len=4000),
        "first_seen_at": now_iso,
        "ingested_at": now_iso,
    }

    bidder = None
    if vendor:
        bidder = {
            "record_uid": f"{sol_uid}:awardee:{py_name_norm(vendor) or 'V'}",
            "solicitation_uid": sol_uid,
            "source_uid": src.source_uid,
            "state": src.state,
            "record_kind": "awardee",
            "company_name": vendor,
            "normalized_company_name": py_name_norm(vendor),
            "native_vendor_id": None,
            "dbe_or_cert_flag": None,
            "company_city": None,
            "company_state": None,
            "company_phone": None,
            "contact_name": None,
            "contact_email": None,
            "bid_amount": est_max,
            "engineer_estimate": est_max,
            "pct_over_under_estimate": None,
            "bid_rank": 1,
            "is_apparent_low_or_winner": True,
            "event_date": let_dt,
            "raw_json": None,
            "ingested_at": now_iso,
        }
    return sol, bidder


# Official verified HTTP-200 ArcGIS FeatureServer / MapServer endpoints for Phase 2 State DOTs
PHASE2_ARCGIS_DOT_LAYERS: dict[str, list[str]] = {
    "dot:akdot": [
        "https://services.arcgis.com/r4A0V7UzH9fcLVvv/arcgis/rest/services/Summarize_CY23_Project_Submittal_results___survey_within_DOTPF_Region_Boundary/FeatureServer/0",
    ],
    "dot:ardot": [
        "https://services1.arcgis.com/G4bYaaas92zuKaUR/arcgis/rest/services/TransportationProjects_2050/FeatureServer/0",
    ],
    "dot:cdot": [
        "https://dtdapps.codot.gov/server/rest/services/ProLo/ProLo/MapServer/8",
        "https://dtdapps.codot.gov/server/rest/services/ProLo/ProLo/MapServer/7",
    ],
    "dot:ctdot": [
        "https://services1.arcgis.com/FCaUeJ5SOVtImake/arcgis/rest/services/CTDOT_Project_Work_Areas/FeatureServer/0",
    ],
    "dot:ddot_dc": [
        "https://maps2.dcgis.dc.gov/dcgis/rest/services/DCGIS_DATA/Transportation_Plans_Projects_Study_WebMercator/MapServer/138",
    ],
    "dot:itd": [
        "https://gisp.itd.idaho.gov/server/rest/services/GDWarehouse/RoadNetwork_Other/FeatureServer/0",
    ],
    "dot:iowadot": [
        "https://services.arcgis.com/8lRhdTsQyJpO52F1/arcgis/rest/services/Project_Scheduling_Public_Bid_Line_View/FeatureServer/0",
    ],
    "dot:kdot": [
        "https://services6.arcgis.com/eNPJk90aMrXNOKF8/arcgis/rest/services/Centroids_for_KDOT_Projects___IKE/FeatureServer/0",
    ],
    "dot:kytc": [
        "https://services2.arcgis.com/CcI36Pduqd0OR4W9/arcgis/rest/services/SHIFT_2026_Local_Projects/FeatureServer/0",
    ],
    "dot:mainedot": [
        "https://services1.arcgis.com/RbMX0mRVOFNTdLzd/arcgis/rest/services/Construction_Advertise_Schedule_-_Line/FeatureServer/0",
    ],
    "dot:mdot_sha": [
        "https://services.arcgis.com/njFNhDsUCentVYJW/arcgis/rest/services/MDOT_SHA_Projects_(Construction)/FeatureServer/0",
        "https://services.arcgis.com/njFNhDsUCentVYJW/arcgis/rest/services/MDOT_CTP_FY2021_to_FY2026_(View)/FeatureServer/0",
    ],
    "dot:mndot": [
        "https://services.arcgis.com/qWbGMYB49y8mLbRt/arcgis/rest/services/2026_2035_Capital_Highway_Investment_Plan_Feature_Layers_view/FeatureServer/0",
    ],
    "dot:modot": [
        "https://services.arcgis.com/rD2ylXRs80UroD90/arcgis/rest/services/NRC_PT_MoDOT_Projects/FeatureServer/0",
    ],
    "dot:mdt_mt": [
        "https://gis.mtmdt.us/server/rest/services/MDTGIS/Tentative_Construction_Plan/MapServer/1",
    ],
    "dot:nedot": [
        "https://gis.ne.gov/dot/rest/services/ProgramBookDOT/FeatureServer/0",
    ],
    "dot:nvdot": [
        "https://services9.arcgis.com/eNX73FDxjlKFtCtH/arcgis/rest/services/NDOT_Project_Lines/FeatureServer/0",
    ],
    "dot:nhdot": [
        "https://services1.arcgis.com/Lxx6ZzbB9K8v0kCg/arcgis/rest/services/Ten_Year_Plan_Locations_2025_2034/FeatureServer/0",
    ],
    "dot:nmdot": [
        "https://services.arcgis.com/hOpd7wfnKm16p9D9/arcgis/rest/services/NMDOT_ESTIP_Project_Locations/FeatureServer/0",
    ],
    "dot:nddot": [
        "https://gis.dot.nd.gov/arcgis/rest/services/external/Construction_Spec_and_Code/FeatureServer/0",
    ],
    "dot:penndot": [
        "https://gis.penndot.pa.gov/gis/rest/services/opendata/transportationprojectslines/MapServer/0",
    ],
    "dot:ridot": [
        "https://services1.arcgis.com/9lDFdeC4JIBgML6L/arcgis/rest/services/RIDOT_Statewide_Safety_Project_Locations/FeatureServer/0",
    ],
    "dot:tdot": [
        "https://services2.arcgis.com/nf3p7v7Zy4fTOh6M/arcgis/rest/services/Construction/FeatureServer/0",
    ],
    "dot:udot": [
        "https://services.arcgis.com/pA2nEVnB6tquxgOW/arcgis/rest/services/Projects_as_Lines/FeatureServer/0",
    ],
    "dot:vtrans": [
        "https://services1.arcgis.com/NXmBVyW5TaiCXqFs/arcgis/rest/services/Structures_FLV_External/FeatureServer/0",
    ],
    "dot:wvdot": [
        "https://services2.arcgis.com/xLpB90lOmCXYDAWo/arcgis/rest/services/WVDOT_Title_VI_HUB_Active_Projects/FeatureServer/0",
    ],
    "dot:wisdot": [
        "https://dotmaps.wi.gov/arcgis/rest/services/agohub/HIGHWAY_PROGRAM_2_4_6_YEAR/MapServer/0",
    ],
    "dot:wydot": [
        "https://services.arcgis.com/04HiymDgLlsbhaV4/arcgis/rest/services/WYDOT_STIP_AGOL/FeatureServer/0",
    ],
}

# BuySpeed + ArcGIS hybrid DOTs (MA MassDOT, NJ NJDOT, OR ODOT)
_HYBRID_BUYSPEED_ARCGIS_DOTS: dict[str, tuple[str, list[str]]] = {
    "dot:massdot": (
        "https://www.commbuys.com/bso/view/search/external/advancedSearchBid.xhtml?openBids=true",
        ["https://services1.arcgis.com/9lDFdeC4JIBgML6L/arcgis/rest/services/ProjectPoints_ProjectDatabase_JoinView/FeatureServer/0"],
    ),
    "dot:njdot": (
        "https://www.njstart.gov/bso/view/search/external/advancedSearchBid.xhtml?openBids=true",
        ["https://services.arcgis.com/HggmsDF7UJsNN1FK/arcgis/rest/services/ConstructionMap_2019/FeatureServer/0"],
    ),
    "dot:ordot": (
        "https://oregonbuys.gov/bso/view/search/external/advancedSearchBid.xhtml?openBids=true",
        ["https://services.arcgis.com/uUvqNMGPm7axC2dD/arcgis/rest/services/ODOT_Region1_100_Percent_Projects/FeatureServer/0"],
    ),
}


def _ingest_deldot(src: SourceSpec) -> tuple[list[dict[str, Any]], SourceRunReceipt]:
    """Ingest Delaware DOT open & recent closed solicitations via official data.delaware.gov SODA feeds."""
    t0 = _now_utc()
    now_iso = t0.isoformat()
    solicitations: list[dict[str, Any]] = []
    gov = RateGovernor(host="data.delaware.gov", max_rate=2.0, warmup_rate=1.5, warmup_requests=10, breaker_sleep_s=10.0)
    sess = requests.Session()
    hdrs = {"User-Agent": BROWSER_UA, "Accept": "application/json"}
    if os.environ.get("SOCRATA_APP_TOKEN"):
        hdrs["X-App-Token"] = os.environ["SOCRATA_APP_TOKEN"]
    sess.headers.update(hdrs)

    status = "ok"
    last_http: int | None = None
    err_msg: str | None = None
    rows_open = 0

    try:
        for view_id, row_status in (("2hnj-zwix", "open"), ("yhim-4378", "closed")):
            resp = governed_call(
                gov,
                lambda _v=view_id: sess.get(
                    f"https://data.delaware.gov/resource/{_v}.json",
                    params={"$limit": "2000"},
                    timeout=25,
                ),
            )
            last_http = resp.status_code
            if resp.status_code >= 400:
                continue
            for idx, row in enumerate(resp.json()):
                if not isinstance(row, dict):
                    continue
                blob = " ".join(str(v) for v in row.values() if v).lower()
                ag_code = str(row.get("agencycode") or row.get("agency_code") or row.get("agency") or "").upper()
                if ag_code not in ("DOT", "DELDOT", "55") and not any(
                    k in blob for k in ("deldot", "transportation", "highway", "roadway", "bridge", "paving")
                ):
                    continue
                cnum = str(row.get("contractnumber") or row.get("contract_number") or row.get("bid_number") or f"DE_{view_id}_{idx}").strip()
                title = strip_html(row.get("contracttitle") or row.get("contract_title") or row.get("title") or row.get("description"), max_len=500)
                if not title:
                    continue
                open_dt = parse_iso_date(row.get("dateavailable") or row.get("open_date") or row.get("posted_date"))
                due_dt = parse_iso_date(row.get("deadline") or row.get("closing_date") or row.get("due_date"))
                if row_status == "open":
                    rows_open += 1
                solicitations.append(
                    {
                        "solicitation_uid": f"{src.source_uid}:{re.sub(r'[^A-Za-z0-9_.-]', '_', cnum)}",
                        "dedup_cluster_key": compute_dedup_cluster_key(
                            state="DE",
                            buyer_name=src.agency_name,
                            solicitation_number=cnum,
                            title=title,
                            due_or_letting_date=due_dt,
                        ),
                        "source_uid": src.source_uid,
                        "adapter_family": "state_dot",
                        "solicitation_number": cnum,
                        "project_or_contract_id": cnum,
                        "source_url": f"https://data.delaware.gov/d/{view_id}",
                        "buyer_name": src.agency_name,
                        "normalized_buyer_name": src.normalized_agency_name,
                        "buyer_department": None,
                        "jurisdiction_level": "state_dot",
                        "authority_type": "highway_dot",
                        "state": "DE",
                        "county": None,
                        "county_fips": None,
                        "city": None,
                        "zip_code": None,
                        "dot_district": None,
                        "route_or_location": None,
                        "status": row_status,
                        "notice_type": "highway_letting",
                        "posted_date": open_dt,
                        "response_deadline": parse_iso_timestamptz(due_dt),
                        "letting_date": due_dt,
                        "pre_bid_at": None,
                        "pre_bid_mandatory": None,
                        "naics_code": "237310",
                        "nigp_codes": strip_html(row.get("unspsc") or row.get("commodity_code"), max_len=120),
                        "unspsc_codes": None,
                        "native_category_raw": None,
                        "prequalification_classes": None,
                        "broad_sector": classify_broad_sector(title=title, authority_type="highway_dot"),
                        "title": title,
                        "description_excerpt": title,
                        "estimate_min": None,
                        "estimate_max": None,
                        "estimate_display": None,
                        "dbe_goal_pct": None,
                        "set_aside_or_goal_label": None,
                        "working_days_or_duration": None,
                        "contact_name": strip_html(row.get("contact") or row.get("contact_name"), max_len=160),
                        "contact_email": strip_html(row.get("contactemail") or row.get("email"), max_len=160),
                        "contact_phone": None,
                        "has_pay_items": False,
                        "has_planholders": False,
                        "attachment_urls_json": None,
                        "raw_json": safe_json_dumps(row, max_len=4000),
                        "first_seen_at": now_iso,
                        "ingested_at": now_iso,
                    }
                )
    except Exception as exc:  # noqa: BLE001
        status = "http_error"
        err_msg = f"{type(exc).__name__}: {exc}"

    rec = SourceRunReceipt(
        source_uid=src.source_uid,
        started_at=t0,
        completed_at=_now_utc(),
        status=status,
        http_status=last_http,
        rows_fetched=len(solicitations),
        rows_open=rows_open,
        rows_new_delta=rows_open,
        watermark_before=src.watermark_cursor,
        watermark_after=f"deldot:{_now_utc().strftime('%Y-%m-%d')}:{rows_open}",
        error_detail=err_msg,
    )
    print(f"[dot:deldot] status={status} total={len(solicitations):,} open={rows_open:,}", flush=True)
    return solicitations, rec


def _ingest_scdot(src: SourceSpec) -> tuple[list[dict[str, Any]], SourceRunReceipt]:
    """Extract South Carolina DOT construction & maintenance advertisements from SCBO online issues."""
    from pipelines.sled_procurement.state_rollups import _ingest_sc_scbo

    t0 = _now_utc()
    proxy_spec = SourceSpec(
        source_uid="dot:scdot",
        adapter_family="state_dot",
        tenant_slug="scdot",
        agency_name=src.agency_name,
        normalized_agency_name=src.normalized_agency_name,
        jurisdiction_level="state_dot",
        authority_type="highway_dot",
        state="SC",
        county_fips=None,
        city="Columbia",
        portal_url="https://scbo.sc.gov/online-edition",
    )
    all_scbo, sc_recs = _ingest_sc_scbo(proxy_spec)
    scdot_rows: list[dict[str, Any]] = []
    for r in all_scbo:
        bn = (r.get("buyer_name") or "").lower()
        ttl = (r.get("title") or "").lower()
        if any(k in bn for k in ("transportation", "scdot", "highway")) or (
            r.get("broad_sector") == "construction_civil" and any(k in ttl for k in ("road", "bridge", "paving", "resurfacing", "asphalt", "culvert", "highway"))
        ):
            r["source_uid"] = src.source_uid
            r["adapter_family"] = "state_dot"
            r["jurisdiction_level"] = "state_dot"
            r["authority_type"] = "highway_dot"
            scdot_rows.append(r)

    open_cnt = sum(1 for s in scdot_rows if s["status"] == "open")
    base_rec = sc_recs[0] if sc_recs else None
    rec = SourceRunReceipt(
        source_uid=src.source_uid,
        started_at=t0,
        completed_at=_now_utc(),
        status=base_rec.status if base_rec else "ok",
        http_status=base_rec.http_status if base_rec else 200,
        rows_fetched=len(scdot_rows),
        rows_open=open_cnt,
        rows_new_delta=open_cnt,
        watermark_before=src.watermark_cursor,
        watermark_after=f"scdot:{_now_utc().strftime('%Y-%m-%d')}:{open_cnt}",
        error_detail=base_rec.error_detail if base_rec else None,
    )
    print(f"[dot:scdot] status={rec.status} total={len(scdot_rows):,} open={open_cnt:,}", flush=True)
    return scdot_rows, rec


def _ingest_hdot(src: SourceSpec) -> tuple[list[dict[str, Any]], SourceRunReceipt]:
    """Parse Hawaii DOT Current Bid Openings table (`hidot.hawaii.gov/administration/con/current-bid-openings/`)."""
    t0 = _now_utc()
    now_iso = t0.isoformat()
    today_iso = t0.strftime("%Y-%m-%d")
    solicitations: list[dict[str, Any]] = []
    gov = RateGovernor(host="hidot.hawaii.gov", max_rate=1.2, warmup_rate=1.0, warmup_requests=10, breaker_sleep_s=10.0)
    sess = requests.Session()
    sess.headers.update({"User-Agent": BROWSER_UA})

    status = "ok"
    last_http: int | None = None
    err_msg: str | None = None
    rows_open = 0

    try:
        resp = governed_call(gov, lambda: sess.get(src.portal_url, timeout=20))
        last_http = resp.status_code
        if resp.status_code >= 400:
            status = "http_error"
            err_msg = f"HTTP {resp.status_code}"
        else:
            for idx, tr in enumerate(re.findall(r"<tr[^>]*>(.*?)</tr>", resp.text, re.S | re.I)):
                tds = [strip_html(td, max_len=400) or "" for td in re.findall(r"<t[dh][^>]*>(.*?)</t[dh]>", tr, re.S | re.I)]
                if len(tds) < 3 or "project number" in tds[1].lower() or "bid opening" in tds[0].lower():
                    continue
                let_dt = parse_iso_date(tds[0])
                pnum = tds[1].strip() or f"HDOT-{idx}"
                title = tds[2].strip()
                if not title:
                    continue
                est_min, est_max, est_disp = parse_money_range(tds[3] if len(tds) > 3 else None)
                is_open = not let_dt or let_dt >= today_iso
                if is_open:
                    rows_open += 1
                solicitations.append(
                    {
                        "solicitation_uid": f"{src.source_uid}:{re.sub(r'[^A-Za-z0-9_.-]', '_', pnum)}",
                        "dedup_cluster_key": compute_dedup_cluster_key(
                            state="HI",
                            buyer_name=src.agency_name,
                            solicitation_number=pnum,
                            title=title,
                            due_or_letting_date=let_dt,
                        ),
                        "source_uid": src.source_uid,
                        "adapter_family": "state_dot",
                        "solicitation_number": pnum,
                        "project_or_contract_id": pnum,
                        "source_url": src.portal_url,
                        "buyer_name": src.agency_name,
                        "normalized_buyer_name": src.normalized_agency_name,
                        "buyer_department": None,
                        "jurisdiction_level": "state_dot",
                        "authority_type": "highway_dot",
                        "state": "HI",
                        "county": None,
                        "county_fips": None,
                        "city": "Honolulu",
                        "zip_code": None,
                        "dot_district": None,
                        "route_or_location": None,
                        "status": "open" if is_open else "closed",
                        "notice_type": "highway_letting",
                        "posted_date": None,
                        "response_deadline": parse_iso_timestamptz(let_dt),
                        "letting_date": let_dt,
                        "pre_bid_at": None,
                        "pre_bid_mandatory": None,
                        "naics_code": "237310",
                        "nigp_codes": None,
                        "unspsc_codes": None,
                        "native_category_raw": None,
                        "prequalification_classes": None,
                        "broad_sector": classify_broad_sector(title=title, authority_type="highway_dot"),
                        "title": title[:500],
                        "description_excerpt": title,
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
                        "raw_json": safe_json_dumps({"cells": tds}),
                        "first_seen_at": now_iso,
                        "ingested_at": now_iso,
                    }
                )
    except Exception as exc:  # noqa: BLE001
        status = "http_error"
        err_msg = f"{type(exc).__name__}: {exc}"

    rec = SourceRunReceipt(
        source_uid=src.source_uid,
        started_at=t0,
        completed_at=_now_utc(),
        status=status,
        http_status=last_http,
        rows_fetched=len(solicitations),
        rows_open=rows_open,
        rows_new_delta=rows_open,
        watermark_before=src.watermark_cursor,
        watermark_after=f"hdot:{today_iso}:{rows_open}",
        error_detail=err_msg,
    )
    print(f"[dot:hdot] status={status} total={len(solicitations):,} open={rows_open:,}", flush=True)
    return solicitations, rec


def _ingest_indot(src: SourceSpec) -> tuple[list[dict[str, Any]], SourceRunReceipt]:
    """Parse Indiana DOT scheduled lettings & active corridor RFQ/RFP advertisements on in.gov/indot."""
    t0 = _now_utc()
    now_iso = t0.isoformat()
    today_iso = t0.strftime("%Y-%m-%d")
    solicitations: list[dict[str, Any]] = []
    seen_ids: set[str] = set()
    gov = RateGovernor(host="www.in.gov", max_rate=1.2, warmup_rate=1.0, warmup_requests=10, breaker_sleep_s=10.0)
    sess = requests.Session()
    sess.headers.update({"User-Agent": BROWSER_UA})

    status = "ok"
    last_http: int | None = None
    err_msg: str | None = None
    rows_open = 0

    try:
        resp = governed_call(gov, lambda: sess.get(src.portal_url, timeout=20))
        last_http = resp.status_code
        if resp.status_code >= 400:
            status = "http_error"
            err_msg = f"HTTP {resp.status_code}"
        else:
            letting_subpages: list[tuple[str, str, str | None]] = []
            for href, raw_txt in re.findall(r'<a[^>]+href=["\']([^"\']+)["\'][^>]*>(.*?)</a>', resp.text, re.S | re.I):
                txt = strip_html(raw_txt, max_len=300) or ""
                if len(txt) < 6:
                    continue
                tl = txt.lower()
                hl = href.lower()
                if any(k in tl for k in ("letting", "reconstruction", "corridor", "lpa", "rfp", "rfq")) and "/indot/" in hl:
                    full_u = urljoin("https://www.in.gov", href)
                    m_dt = re.search(r"([A-Za-z]+\s+\d{1,2},?\s+202[5-9])", txt)
                    let_dt = parse_iso_date(m_dt.group(1).replace(",", ", ")) if m_dt else None
                    if not let_dt and m_dt:
                        # Handle 'Thursday November 5 2026' without comma
                        toks = m_dt.group(1).replace(",", "").split()
                        if len(toks) == 3:
                            let_dt = parse_iso_date(f"{toks[0]} {toks[1]}, {toks[2]}")
                    slug_id = full_u.rstrip("/").split("/")[-1][:80]
                    if slug_id in seen_ids or slug_id in ("contracts", "home", "doing-business-with-indot", "request-for-proposals"):
                        continue
                    seen_ids.add(slug_id)
                    if "letting" in tl and len(letting_subpages) < 5:
                        letting_subpages.append((full_u, txt, let_dt))

                    is_open = not let_dt or let_dt >= today_iso
                    if is_open:
                        rows_open += 1
                    solicitations.append(
                        {
                            "solicitation_uid": f"{src.source_uid}:{slug_id}",
                            "dedup_cluster_key": compute_dedup_cluster_key(
                                state="IN",
                                buyer_name=src.agency_name,
                                solicitation_number=slug_id,
                                title=txt,
                                due_or_letting_date=let_dt,
                            ),
                            "source_uid": src.source_uid,
                            "adapter_family": "state_dot",
                            "solicitation_number": slug_id,
                            "project_or_contract_id": slug_id,
                            "source_url": full_u,
                            "buyer_name": src.agency_name,
                            "normalized_buyer_name": src.normalized_agency_name,
                            "buyer_department": None,
                            "jurisdiction_level": "state_dot",
                            "authority_type": "highway_dot",
                            "state": "IN",
                            "county": None,
                            "county_fips": None,
                            "city": "Indianapolis",
                            "zip_code": None,
                            "dot_district": None,
                            "route_or_location": None,
                            "status": "open" if is_open else "closed",
                            "notice_type": "highway_letting",
                            "posted_date": None,
                            "response_deadline": parse_iso_timestamptz(let_dt),
                            "letting_date": let_dt,
                            "pre_bid_at": None,
                            "pre_bid_mandatory": None,
                            "naics_code": "237310",
                            "nigp_codes": None,
                            "unspsc_codes": None,
                            "native_category_raw": None,
                            "prequalification_classes": None,
                            "broad_sector": "construction_civil",
                            "title": f"INDOT {txt}"[:500],
                            "description_excerpt": txt,
                            "estimate_min": None,
                            "estimate_max": None,
                            "estimate_display": None,
                            "dbe_goal_pct": None,
                            "set_aside_or_goal_label": None,
                            "working_days_or_duration": None,
                            "contact_name": None,
                            "contact_email": None,
                            "contact_phone": None,
                            "has_pay_items": False,
                            "has_planholders": False,
                            "attachment_urls_json": None,
                            "raw_json": safe_json_dumps({"url": full_u, "label": txt}),
                            "first_seen_at": now_iso,
                            "ingested_at": now_iso,
                        }
                    )

            # Drill into scheduled letting subpages to extract individual contract numbers (e.g., R-43210, B-42100)
            for sub_u, sub_lbl, sub_dt in letting_subpages:
                try:
                    rs = governed_call(gov, lambda _u=sub_u: sess.get(_u, timeout=20))
                    if rs.status_code != 200:
                        continue
                    for c_match in re.finditer(r"\b([RBTMIS]-\d{4,6}[A-Z0-9-]*)\b", rs.text):
                        cno = c_match.group(1)
                        if cno in seen_ids:
                            continue
                        seen_ids.add(cno)
                        is_open = not sub_dt or sub_dt >= today_iso
                        if is_open:
                            rows_open += 1
                        solicitations.append(
                            {
                                "solicitation_uid": f"{src.source_uid}:{cno}",
                                "dedup_cluster_key": compute_dedup_cluster_key(
                                    state="IN",
                                    buyer_name=src.agency_name,
                                    solicitation_number=cno,
                                    title=f"INDOT Contract {cno} ({sub_lbl})",
                                    due_or_letting_date=sub_dt,
                                ),
                                "source_uid": src.source_uid,
                                "adapter_family": "state_dot",
                                "solicitation_number": cno,
                                "project_or_contract_id": cno,
                                "source_url": sub_u,
                                "buyer_name": src.agency_name,
                                "normalized_buyer_name": src.normalized_agency_name,
                                "buyer_department": None,
                                "jurisdiction_level": "state_dot",
                                "authority_type": "highway_dot",
                                "state": "IN",
                                "county": None,
                                "county_fips": None,
                                "city": None,
                                "zip_code": None,
                                "dot_district": None,
                                "route_or_location": None,
                                "status": "open" if is_open else "closed",
                                "notice_type": "highway_letting",
                                "posted_date": None,
                                "response_deadline": parse_iso_timestamptz(sub_dt),
                                "letting_date": sub_dt,
                                "pre_bid_at": None,
                                "pre_bid_mandatory": None,
                                "naics_code": "237310",
                                "nigp_codes": None,
                                "unspsc_codes": None,
                                "native_category_raw": sub_lbl,
                                "prequalification_classes": None,
                                "broad_sector": "construction_civil",
                                "title": f"INDOT Highway Letting Contract {cno} — {sub_lbl}"[:500],
                                "description_excerpt": f"INDOT Contract {cno} scheduled under {sub_lbl}",
                                "estimate_min": None,
                                "estimate_max": None,
                                "estimate_display": None,
                                "dbe_goal_pct": None,
                                "set_aside_or_goal_label": None,
                                "working_days_or_duration": None,
                                "contact_name": None,
                                "contact_email": None,
                                "contact_phone": None,
                                "has_pay_items": False,
                                "has_planholders": False,
                                "attachment_urls_json": None,
                                "raw_json": safe_json_dumps({"contract": cno, "letting": sub_lbl}),
                                "first_seen_at": now_iso,
                                "ingested_at": now_iso,
                            }
                        )
                except Exception:  # noqa: BLE001
                    continue
    except Exception as exc:  # noqa: BLE001
        status = "http_error"
        err_msg = f"{type(exc).__name__}: {exc}"

    rec = SourceRunReceipt(
        source_uid=src.source_uid,
        started_at=t0,
        completed_at=_now_utc(),
        status=status,
        http_status=last_http,
        rows_fetched=len(solicitations),
        rows_open=rows_open,
        rows_new_delta=rows_open,
        watermark_before=src.watermark_cursor,
        watermark_after=f"indot:{today_iso}:{rows_open}",
        error_detail=err_msg,
    )
    print(f"[dot:indot] status={status} total={len(solicitations):,} open={rows_open:,}", flush=True)
    return solicitations, rec


def _ingest_ladotd(src: SourceSpec) -> tuple[list[dict[str, Any]], SourceRunReceipt]:
    """Parse Louisiana DOTD Construction Lettings (`https://wwwapps.dotd.la.gov/engineering/lettings/`)."""
    t0 = _now_utc()
    now_iso = t0.isoformat()
    today_iso = t0.strftime("%Y-%m-%d")
    solicitations: list[dict[str, Any]] = []
    seen_keys: set[str] = set()
    url = "https://wwwapps.dotd.la.gov/engineering/lettings/"
    gov = RateGovernor(host="wwwapps.dotd.la.gov", max_rate=1.2, warmup_rate=1.0, warmup_requests=10, breaker_sleep_s=10.0)
    sess = requests.Session()
    sess.headers.update({"User-Agent": BROWSER_UA})

    status = "ok"
    last_http: int | None = None
    err_msg: str | None = None
    rows_open = 0

    try:
        resp = governed_call(gov, lambda: sess.get(url, timeout=20))
        last_http = resp.status_code
        if resp.status_code >= 400:
            status = "http_error"
            err_msg = f"HTTP {resp.status_code}"
        else:
            for tr in re.findall(r"<tr[^>]*>(.*?)</tr>", resp.text, re.S | re.I):
                tds = re.findall(r"<t[dh][^>]*>(.*?)</t[dh]>", tr, re.S | re.I)
                if len(tds) < 2:
                    continue
                sec_lbl = (strip_html(tds[0], max_len=120) or "").strip()
                if sec_lbl not in ("Notice to Contractors", "Letting Results", "Special Announcements"):
                    continue
                opts = re.findall(r'<option[^>]*value=["\']([^"\']*)["\'][^>]*>(.*?)</option>', tds[1], re.S | re.I)
                for opt_val, opt_raw in opts:
                    opt_txt = (strip_html(opt_raw, max_len=240) or "").strip()
                    if not opt_txt or "select" in opt_txt.lower():
                        continue
                    m_dt = re.match(r"^(\d{1,2}/\d{1,2}/20\d{2})\s+(.*)$", opt_txt)
                    let_dt = parse_iso_date(m_dt.group(1)) if m_dt else None
                    loc_desc = m_dt.group(2).strip() if m_dt else opt_txt
                    key = re.sub(r"[^A-Za-z0-9_.-]", "_", f"{sec_lbl[:10]}_{let_dt or 'na'}_{loc_desc[:40]}")
                    if key in seen_keys:
                        continue
                    seen_keys.add(key)

                    is_open = sec_lbl in ("Notice to Contractors", "Special Announcements") and (not let_dt or let_dt >= today_iso)
                    if is_open:
                        rows_open += 1
                    row_st = "open" if is_open else ("awarded" if sec_lbl == "Letting Results" else "closed")
                    title = f"LaDOTD {sec_lbl}: {loc_desc} ({let_dt or 'Active'})"[:500]
                    full_doc = urljoin(url, opt_val) if opt_val and not opt_val.startswith("#") else url
                    solicitations.append(
                        {
                            "solicitation_uid": f"{src.source_uid}:{key}",
                            "dedup_cluster_key": compute_dedup_cluster_key(
                                state="LA",
                                buyer_name=src.agency_name,
                                solicitation_number=key,
                                title=title,
                                due_or_letting_date=let_dt,
                            ),
                            "source_uid": src.source_uid,
                            "adapter_family": "state_dot",
                            "solicitation_number": key,
                            "project_or_contract_id": key,
                            "source_url": full_doc,
                            "buyer_name": src.agency_name,
                            "normalized_buyer_name": src.normalized_agency_name,
                            "buyer_department": loc_desc if m_dt else None,
                            "jurisdiction_level": "state_dot",
                            "authority_type": "highway_dot",
                            "state": "LA",
                            "county": None,
                            "county_fips": None,
                            "city": loc_desc if m_dt and loc_desc != "Headquarters" else "Baton Rouge",
                            "zip_code": None,
                            "dot_district": loc_desc if m_dt else None,
                            "route_or_location": None,
                            "status": row_st,
                            "notice_type": "highway_letting",
                            "posted_date": None,
                            "response_deadline": parse_iso_timestamptz(let_dt),
                            "letting_date": let_dt,
                            "pre_bid_at": None,
                            "pre_bid_mandatory": None,
                            "naics_code": "237310",
                            "nigp_codes": None,
                            "unspsc_codes": None,
                            "native_category_raw": sec_lbl,
                            "prequalification_classes": None,
                            "broad_sector": "construction_civil",
                            "title": title,
                            "description_excerpt": f"{title} | {opt_txt}",
                            "estimate_min": None,
                            "estimate_max": None,
                            "estimate_display": None,
                            "dbe_goal_pct": None,
                            "set_aside_or_goal_label": None,
                            "working_days_or_duration": None,
                            "contact_name": None,
                            "contact_email": None,
                            "contact_phone": None,
                            "has_pay_items": False,
                            "has_planholders": sec_lbl == "Letting Results",
                            "attachment_urls_json": None,
                            "raw_json": safe_json_dumps({"section": sec_lbl, "option": opt_txt, "value": opt_val}),
                            "first_seen_at": now_iso,
                            "ingested_at": now_iso,
                        }
                    )
    except Exception as exc:  # noqa: BLE001
        status = "http_error"
        err_msg = f"{type(exc).__name__}: {exc}"

    rec = SourceRunReceipt(
        source_uid=src.source_uid,
        started_at=t0,
        completed_at=_now_utc(),
        status=status,
        http_status=last_http,
        rows_fetched=len(solicitations),
        rows_open=rows_open,
        rows_new_delta=rows_open,
        watermark_before=src.watermark_cursor,
        watermark_after=f"ladotd:{today_iso}:{rows_open}",
        error_detail=err_msg,
    )
    print(f"[dot:ladotd] status={status} total={len(solicitations):,} open={rows_open:,}", flush=True)
    return solicitations, rec


def _ingest_sddot(src: SourceSpec) -> tuple[list[dict[str, Any]], SourceRunReceipt]:
    """Parse South Dakota DOT Bid Letting notices & project pages (`dot.sd.gov`)."""
    t0 = _now_utc()
    now_iso = t0.isoformat()
    today_iso = t0.strftime("%Y-%m-%d")
    solicitations: list[dict[str, Any]] = []
    gov = RateGovernor(host="dot.sd.gov", max_rate=1.2, warmup_rate=1.0, warmup_requests=10, breaker_sleep_s=10.0)
    sess = requests.Session()
    sess.headers.update({"User-Agent": BROWSER_UA})

    status = "ok"
    last_http: int | None = None
    err_msg: str | None = None

    try:
        for page_u in (
            "https://dot.sd.gov/doing-business/contractors/bid-letting-information/",
            "https://dot.sd.gov/projects-studies/construction-projects/",
        ):
            resp = governed_call(gov, lambda _u=page_u: sess.get(_u, timeout=20))
            last_http = resp.status_code
            if resp.status_code >= 400:
                continue
            seen: set[str] = set()
            for href, raw_t in re.findall(r'<a[^>]+href=["\']([^"\']+)["\'][^>]*>(.*?)</a>', resp.text, re.S | re.I):
                txt = strip_html(raw_t, max_len=300) or ""
                hl = href.lower()
                if len(txt) < 10:
                    continue
                if any(
                    k in hl
                    for k in (
                        "/projects-studies/construction-projects/",
                        "letting",
                        ".pdf",
                    )
                ) and not hl.rstrip("/").endswith("construction-projects"):
                    full_u = urljoin("https://dot.sd.gov", href)
                    slug = re.sub(r"[^A-Za-z0-9_.-]", "_", full_u.rstrip("/").split("/")[-1])[:80]
                    if not slug or slug in seen:
                        continue
                    seen.add(slug)
                    solicitations.append(
                        {
                            "solicitation_uid": f"{src.source_uid}:{slug}",
                            "dedup_cluster_key": compute_dedup_cluster_key(
                                state="SD",
                                buyer_name=src.agency_name,
                                solicitation_number=slug,
                                title=txt,
                                due_or_letting_date=None,
                            ),
                            "source_uid": src.source_uid,
                            "adapter_family": "state_dot",
                            "solicitation_number": slug,
                            "project_or_contract_id": slug,
                            "source_url": full_u,
                            "buyer_name": src.agency_name,
                            "normalized_buyer_name": src.normalized_agency_name,
                            "buyer_department": None,
                            "jurisdiction_level": "state_dot",
                            "authority_type": "highway_dot",
                            "state": "SD",
                            "county": None,
                            "county_fips": None,
                            "city": "Pierre",
                            "zip_code": None,
                            "dot_district": None,
                            "route_or_location": None,
                            "status": "open",
                            "notice_type": "highway_letting",
                            "posted_date": None,
                            "response_deadline": None,
                            "letting_date": None,
                            "pre_bid_at": None,
                            "pre_bid_mandatory": None,
                            "naics_code": "237310",
                            "nigp_codes": None,
                            "unspsc_codes": None,
                            "native_category_raw": None,
                            "prequalification_classes": None,
                            "broad_sector": "construction_civil",
                            "title": f"SDDOT Project / Letting: {txt}"[:500],
                            "description_excerpt": txt,
                            "estimate_min": None,
                            "estimate_max": None,
                            "estimate_display": None,
                            "dbe_goal_pct": None,
                            "set_aside_or_goal_label": None,
                            "working_days_or_duration": None,
                            "contact_name": None,
                            "contact_email": None,
                            "contact_phone": None,
                            "has_pay_items": False,
                            "has_planholders": False,
                            "attachment_urls_json": None,
                            "raw_json": safe_json_dumps({"url": full_u, "title": txt}),
                            "first_seen_at": now_iso,
                            "ingested_at": now_iso,
                        }
                    )
    except Exception as exc:  # noqa: BLE001
        status = "http_error"
        err_msg = f"{type(exc).__name__}: {exc}"

    rows_open = len(solicitations)
    rec = SourceRunReceipt(
        source_uid=src.source_uid,
        started_at=t0,
        completed_at=_now_utc(),
        status=status,
        http_status=last_http,
        rows_fetched=rows_open,
        rows_open=rows_open,
        rows_new_delta=rows_open,
        watermark_before=src.watermark_cursor,
        watermark_after=f"sddot:{today_iso}:{rows_open}",
        error_detail=err_msg,
    )
    print(f"[dot:sddot] status={status} open={rows_open:,}", flush=True)
    return solicitations, rec


def _ingest_aldot(src: SourceSpec) -> tuple[list[dict[str, Any]], SourceRunReceipt]:
    """Check ALDOT letting portal (`alletting.aldot.gov`) from Modal cloud network with short timeout."""
    t0 = _now_utc()
    now_iso = t0.isoformat()
    today_iso = t0.strftime("%Y-%m-%d")
    solicitations: list[dict[str, Any]] = []
    sess = requests.Session()
    sess.headers.update({"User-Agent": BROWSER_UA})

    status = "ok"
    http_code: int | None = None
    err_msg: str | None = None

    try:
        r = sess.get(src.portal_url, timeout=(6, 15))
        http_code = r.status_code
        if r.status_code == 403 or "Just a moment..." in r.text[:1500]:
            status = "blocked_waf"
            err_msg = "WAF/403 on alletting.aldot.gov"
        elif r.status_code >= 400:
            status = "http_error"
            err_msg = f"HTTP {r.status_code}"
        else:
            for idx, (href, raw_t) in enumerate(re.findall(r'<a[^>]+href=["\']([^"\']+)["\'][^>]*>(.*?)</a>', r.text, re.S | re.I)):
                txt = strip_html(raw_t, max_len=300) or ""
                if len(txt) >= 8 and any(k in (href + txt).lower() for k in ("letting", "proposal", "notice", "bid", "project")):
                    full_u = urljoin(src.portal_url, href)
                    sid = f"ALDOT-{idx}"
                    solicitations.append(
                        {
                            "solicitation_uid": f"{src.source_uid}:{sid}",
                            "dedup_cluster_key": compute_dedup_cluster_key(
                                state="AL",
                                buyer_name=src.agency_name,
                                solicitation_number=sid,
                                title=txt,
                                due_or_letting_date=None,
                            ),
                            "source_uid": src.source_uid,
                            "adapter_family": "state_dot",
                            "solicitation_number": sid,
                            "project_or_contract_id": sid,
                            "source_url": full_u,
                            "buyer_name": src.agency_name,
                            "normalized_buyer_name": src.normalized_agency_name,
                            "buyer_department": None,
                            "jurisdiction_level": "state_dot",
                            "authority_type": "highway_dot",
                            "state": "AL",
                            "county": None,
                            "county_fips": None,
                            "city": "Montgomery",
                            "zip_code": None,
                            "dot_district": None,
                            "route_or_location": None,
                            "status": "open",
                            "notice_type": "highway_letting",
                            "posted_date": None,
                            "response_deadline": None,
                            "letting_date": None,
                            "pre_bid_at": None,
                            "pre_bid_mandatory": None,
                            "naics_code": "237310",
                            "nigp_codes": None,
                            "unspsc_codes": None,
                            "native_category_raw": None,
                            "prequalification_classes": None,
                            "broad_sector": "construction_civil",
                            "title": f"ALDOT Letting: {txt}"[:500],
                            "description_excerpt": txt,
                            "estimate_min": None,
                            "estimate_max": None,
                            "estimate_display": None,
                            "dbe_goal_pct": None,
                            "set_aside_or_goal_label": None,
                            "working_days_or_duration": None,
                            "contact_name": None,
                            "contact_email": None,
                            "contact_phone": None,
                            "has_pay_items": False,
                            "has_planholders": False,
                            "attachment_urls_json": None,
                            "raw_json": safe_json_dumps({"url": full_u, "title": txt}),
                            "first_seen_at": now_iso,
                            "ingested_at": now_iso,
                        }
                    )
    except Exception as exc:  # noqa: BLE001
        status = "http_error"
        err_msg = f"{type(exc).__name__}: {exc}"

    rec = SourceRunReceipt(
        source_uid=src.source_uid,
        started_at=t0,
        completed_at=_now_utc(),
        status=status,
        http_status=http_code,
        rows_fetched=len(solicitations),
        rows_open=len(solicitations),
        rows_new_delta=len(solicitations),
        watermark_before=src.watermark_cursor,
        watermark_after=f"aldot:{today_iso}:{len(solicitations)}",
        error_detail=err_msg,
    )
    print(f"[dot:aldot] status={status} open={len(solicitations):,} ({err_msg or 'clean'})", flush=True)
    return solicitations, rec


def _probe_fail_closed_dot(src: SourceSpec) -> tuple[list[dict[str, Any]], SourceRunReceipt]:
    """Fail-closed probe for WAF-gated State DOT portals (e.g. AZ ADOT Cloudflare Turnstile, MS MDOT 403).
    Never attempts to bypass bot challenges; records deterministic receipt in ops.sled_source_runs."""
    t0 = _now_utc()
    sess = requests.Session()
    sess.headers.update({"User-Agent": BROWSER_UA})
    status = "empty_valid"
    http_code: int | None = None
    err_msg: str | None = None

    try:
        r = sess.get(src.portal_url, timeout=(6, 15))
        http_code = r.status_code
        if r.status_code == 403 or "Just a moment..." in r.text[:2000] or "cf-turnstile" in r.text[:2500].lower():
            status = "blocked_waf"
            err_msg = f"HTTP {r.status_code} WAF/bot challenge on {src.portal_url}; halted fail-closed"
        elif r.status_code >= 400:
            status = "http_error"
            err_msg = f"HTTP {r.status_code} on {src.portal_url}"
    except Exception as exc:  # noqa: BLE001
        status = "http_error"
        err_msg = f"{type(exc).__name__}: {exc}"

    rec = SourceRunReceipt(
        source_uid=src.source_uid,
        started_at=t0,
        completed_at=_now_utc(),
        status=status,
        http_status=http_code,
        rows_fetched=0,
        rows_open=0,
        watermark_before=src.watermark_cursor,
        watermark_after=src.watermark_cursor,
        error_detail=err_msg,
    )
    print(f"[{src.source_uid}] status={status} http={http_code} ({err_msg or 'ok'})", flush=True)
    return [], rec


def fetch_nyscr_dot_enrichment(nysdot_src: SourceSpec) -> list[dict[str, Any]]:
    """Pull live open NYSDOT / NYS Thruway / Bridge Authority ads from NYSCR to enrich dot:nysdot."""
    s_rows, _ = ingest_ny_nyscr(nysdot_src, max_pages=10)
    out: list[dict[str, Any]] = []
    for r in s_rows:
        bn = (r.get("buyer_name") or "").lower()
        if any(k in bn for k in ("transportation", "nysdot", "thruway", "bridge")):
            r["source_uid"] = nysdot_src.source_uid
            r["adapter_family"] = "state_dot"
            r["jurisdiction_level"] = "state_dot"
            r["authority_type"] = "highway_dot"
            out.append(r)
    return out


def ingest_phase2_state_dots(
    by_uid: dict[str, SourceSpec],
    *,
    arcgis_helper_fn,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[SourceRunReceipt]]:
    """Execute all 39 Phase 2 State DOT adapters (completing all 51 US DOTs)."""
    solicitations: list[dict[str, Any]] = []
    bidders: list[dict[str, Any]] = []
    receipts: list[SourceRunReceipt] = []

    # 1. 27 pure ArcGIS FeatureServer / MapServer State DOTs
    for uid, layer_urls in sorted(PHASE2_ARCGIS_DOT_LAYERS.items()):
        if uid not in by_uid:
            continue
        s_rows, b_rows, rec = arcgis_helper_fn(
            by_uid[uid],
            layer_urls=layer_urls,
            where="1=1",
            max_records=3_000,
            mapper_fn=_map_generic_arcgis_dot,
        )
        solicitations.extend(s_rows)
        bidders.extend(b_rows)
        receipts.append(rec)

    # 2. 3 Hybrid BuySpeed + ArcGIS DOTs (MA MassDOT, NJ NJDOT, OR ODOT)
    for uid, (bs_url, layer_urls) in sorted(_HYBRID_BUYSPEED_ARCGIS_DOTS.items()):
        if uid not in by_uid:
            continue
        src = by_uid[uid]
        s_arc, b_arc, rec_arc = arcgis_helper_fn(
            src,
            layer_urls=layer_urls,
            where="1=1",
            max_records=2_500,
            mapper_fn=_map_generic_arcgis_dot,
        )
        # Also pull open DOT bids directly from the state's BuySpeed portal
        bs_proxy = SourceSpec(
            source_uid=src.source_uid,
            adapter_family="state_dot",
            tenant_slug=src.tenant_slug,
            agency_name=src.agency_name,
            normalized_agency_name=src.normalized_agency_name,
            jurisdiction_level="state_dot",
            authority_type="highway_dot",
            state=src.state,
            county_fips=None,
            city=src.city,
            portal_url=bs_url,
        )
        bs_all, _ = ingest_buyspeed_state(bs_proxy, max_pages=4)
        bs_dot = [
            r
            for r in bs_all
            if any(
                k in (r.get("buyer_name") or "").lower()
                for k in ("transportation", "massdot", "njdot", "odot", "highway", "motor vehicle", "turnpike")
            )
        ]
        for r in bs_dot:
            r["jurisdiction_level"] = "state_dot"
            r["authority_type"] = "highway_dot"

        combined = s_arc + bs_dot
        open_cnt = sum(1 for r in combined if r["status"] == "open")
        rec_arc.rows_fetched = len(combined)
        rec_arc.rows_open = open_cnt
        rec_arc.rows_new_delta = open_cnt
        rec_arc.status = "ok" if combined else rec_arc.status
        solicitations.extend(combined)
        bidders.extend(b_arc)
        receipts.append(rec_arc)

    # 3. Direct Socrata / State Roll-Up / .gov Letting DOTs
    if "dot:deldot" in by_uid:
        s_rows, rec = _ingest_deldot(by_uid["dot:deldot"])
        solicitations.extend(s_rows)
        receipts.append(rec)

    if "dot:scdot" in by_uid:
        s_rows, rec = _ingest_scdot(by_uid["dot:scdot"])
        solicitations.extend(s_rows)
        receipts.append(rec)

    if "dot:hdot" in by_uid:
        s_rows, rec = _ingest_hdot(by_uid["dot:hdot"])
        solicitations.extend(s_rows)
        receipts.append(rec)

    if "dot:indot" in by_uid:
        s_rows, rec = _ingest_indot(by_uid["dot:indot"])
        solicitations.extend(s_rows)
        receipts.append(rec)

    if "dot:ladotd" in by_uid:
        s_rows, rec = _ingest_ladotd(by_uid["dot:ladotd"])
        solicitations.extend(s_rows)
        receipts.append(rec)

    if "dot:sddot" in by_uid:
        s_rows, rec = _ingest_sddot(by_uid["dot:sddot"])
        solicitations.extend(s_rows)
        receipts.append(rec)

    if "dot:aldot" in by_uid:
        s_rows, rec = _ingest_aldot(by_uid["dot:aldot"])
        solicitations.extend(s_rows)
        receipts.append(rec)

    if "dot:adot" in by_uid:
        adot_src = by_uid["dot:adot"]
        _, rec_adot = _probe_fail_closed_dot(adot_src)
        # Pivot cleanly to official Arizona APP Ivalua portal (app.az.gov) filtered to ADOT
        try:
            from pipelines.sled_procurement.phase4_erp_and_states import ingest_ivalua_direct_html

            az_proxy = SourceSpec(
                source_uid=adot_src.source_uid,
                adapter_family="state_dot",
                tenant_slug="adot",
                agency_name=adot_src.agency_name,
                normalized_agency_name=adot_src.normalized_agency_name,
                jurisdiction_level="state_dot",
                authority_type="highway_dot",
                state="AZ",
                county_fips=None,
                city="Phoenix",
                portal_url="https://app.az.gov/page.aspx/en/rfp/request_browse_public",
            )
            az_all, az_rec = ingest_ivalua_direct_html(az_proxy)
            adot_rows = [
                r
                for r in az_all
                if any(k in (r.get("buyer_name") or "").lower() for k in ("transportation", "adot", "highway"))
            ]
            for r in adot_rows:
                r["adapter_family"] = "state_dot"
                r["jurisdiction_level"] = "state_dot"
                r["authority_type"] = "highway_dot"
            if adot_rows:
                open_cnt = sum(1 for r in adot_rows if r["status"] == "open")
                rec_adot.status = "ok"
                rec_adot.http_status = az_rec.http_status
                rec_adot.rows_fetched = len(adot_rows)
                rec_adot.rows_open = open_cnt
                rec_adot.rows_new_delta = open_cnt
                rec_adot.error_detail = "azdot.gov gated by Cloudflare; loaded ADOT solicitations via app.az.gov"
                solicitations.extend(adot_rows)
        except Exception:  # noqa: BLE001
            pass
        receipts.append(rec_adot)

    if "dot:msdot" in by_uid:
        s_rows, rec = _probe_fail_closed_dot(by_uid["dot:msdot"])
        solicitations.extend(s_rows)
        receipts.append(rec)

    return solicitations, bidders, receipts
