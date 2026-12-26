"""Phase 4 Shared Enterprise ERP Drivers & 51/51 State Central Procurement Portal Completion.

Brings central state-level procurement coverage to all 51 US jurisdictions (50 States + DC = 51/51,
matching the 51/51 State DOT coverage) while onboarding 37+ multi-tenant Jaggaer / SciQuest
public university, academic medical center, county, and municipal portals (`adapter_family='jaggaer'`).

Shared Enterprise ERP Family Drivers implemented / orchestrated here:
  1. Jaggaer / SciQuest (`bids.sciquest.com/apps/Router/PublicEvent?CustomerOrg=<org>`)
     - State Central ERPs: Montana (`StateOfMontana`), New Mexico (`StateOfNewMexico`),
       Iowa (`DASIowa`), Idaho (`StateofIdaho`), plus supplements for PA (`CommonwealthPA`),
       CO (`Colorado`), MN (`MnSCU`), KY (`EKU`), UT, GA, FL.
     - Multi-Tenant Higher-Ed / Medical / Local (`adapter_family='jaggaer'`): Texas A&M (`TAMU`),
       Texas Tech, MD Anderson Cancer Center, UC System (`UCOP`), Florida State (`FSU`), FIU, FAU,
       Georgia Tech (`GIT`), Ohio State (`OSU`, `OSUWMC`), Univ. of Oklahoma Health (`OUHSC`),
       Arizona State (`ASU`), Auburn, New Mexico State (`NMSU`), UPenn, Princeton, E&I Cooperative,
       Multnomah County OR, Milwaukee County WI, Lexington County SC, City of Boise, City of Vancouver,
       City of Charleston, City of Riverside.
  2. Ivalua (`<host>/page.aspx/en/rfp/request_browse_public`)
     - Direct HTTP-200 HTML parser (`Arizona APP` `app.az.gov`, which also enriches `dot:adot`
       with live open Arizona DOT solicitations without touching `azdot.gov`'s Cloudflare Turnstile).
     - Headless Chromium SPA Ivalua / WebProcure / PeopleSoft driver (`AlabamaBuys`, `OhioBuys`,
       `Connecticut CTsource`, `Rhode Island OSP`, `MissouriBUYS`, `Wisconsin eSupplier`, `DC OCP`,
       `Mississippi MAGIC`).
  3. Periscope BuySpeed (`Arkansas ARBuy` via shared `ingest_buyspeed_state`).
  4. PeopleSoft Strategic Sourcing (`Oklahoma OMES` `SCP_PUB_BID_CMP_FL.GBL`).
  5. PublicPurchase State Central (`Wyoming GSD` via shared `ingest_publicpurchase_sources`).
  6. Direct `.gov` & SODA State Central Portals (`NE DAS` NIGP grid, `TN CPO`, `VT Business Registry`,
     `LA LaPAC` department boards, `DE MyMarketplace` SODA, `PA eMarketplace`, `IN IDOA`, `AK OPN`,
     `ME DAFS`, `MI ContractConnect`, `KS Procurement`, `ND NDBuys`, `SD OPM`, `WV Bulletin`,
     `CO SPCO`, plus fail-closed Radware/403 checks on `MN OSP` and `NH DAS`).
"""

from __future__ import annotations

import datetime as dt
import os
import re
from typing import Any
from urllib.parse import urljoin

import requests

from pipelines._lib.rate_governor import BROWSER_UA, RateGovernor, ThrottleHalt
from pipelines.sled_procurement.http_client import governed_call
from pipelines.sled_procurement.ionwave_and_publicpurchase import ingest_publicpurchase_sources
from pipelines.sled_procurement.ledger import SourceRunReceipt, SourceSpec
from pipelines.sled_procurement.normalize import (
    classify_broad_sector,
    compute_dedup_cluster_key,
    parse_iso_date,
    parse_iso_timestamptz,
    py_name_norm,
    safe_json_dumps,
    strip_html,
)
from pipelines.sled_procurement.phase2_state_rollups import (
    _infer_buyer_jurisdiction,
    _ingest_phase2_spa_rollups_playwright,
    ingest_buyspeed_state,
)


def _now_utc() -> dt.datetime:
    return dt.datetime.now(dt.timezone.utc)


def _is_bot_gate(html_text: str, final_url: str = "") -> bool:
    head = ((html_text or "")[:3500] + " " + (final_url or "")).lower()
    return any(
        m in head
        for m in (
            "<title>just a moment",
            "validate.perfdrive.com",
            "radware",
            "anubis_challenge",
            "cf-turnstile",
            "g-recaptcha",
            "hcaptcha",
            "altcha",
            "verify you are human",
        )
    )


# ---------------------------------------------------------------------------
# 1. Catalog of Remaining 34 State Central Portals (17 + 34 = 51/51 States + DC)
# ---------------------------------------------------------------------------
_PHASE4_STATE_CENTRAL_DEFS: tuple[tuple[str, str, str, str, str], ...] = (
    # (tenant_slug, state, city, agency_name, portal_url)
    ("al_alabamabuys", "AL", "Montgomery", "Alabama Division of Procurement (AlabamaBuys Ivalua)", "https://www.alabamabuys.gov/page.aspx/en/rfp/request_browse_public"),
    ("ak_opn", "AK", "Juneau", "Alaska Online Public Notices — Statewide Procurement", "https://aws.state.ak.us/OnlinePublicNotices/Notices/Browse.aspx?Category=4"),
    ("az_app", "AZ", "Phoenix", "Arizona Procurements Portal (APP Ivalua)", "https://app.az.gov/page.aspx/en/rfp/request_browse_public"),
    ("ar_arbuy", "AR", "Little Rock", "Arkansas Office of State Procurement (ARBuy BuySpeed)", "https://arbuy.arkansas.gov/bso/view/search/external/advancedSearchBid.xhtml?openBids=true"),
    ("co_vss", "CO", "Denver", "Colorado State Purchasing & Contracts Office (VSS)", "https://osc.colorado.gov/spco/solicitations"),
    ("ct_ctsource", "CT", "Hartford", "Connecticut DAS CTsource Statewide Bid Board (WebProcure)", "https://webprocure.proactiscloud.com/wp-web-public/en/#/bidboard?customerid=51"),
    ("dc_ocp", "DC", "Washington", "District of Columbia Office of Contracting and Procurement (OCP)", "https://contracts.ocp.dc.gov/solicitations/search"),
    ("de_mmp", "DE", "Dover", "Delaware Government Support Services (MyMarketplace)", "https://data.delaware.gov/d/2hnj-zwix"),
    ("ia_impacs", "IA", "Des Moines", "Iowa Department of Administrative Services (IMPACS Jaggaer)", "https://bids.sciquest.com/apps/Router/PublicEvent?CustomerOrg=DASIowa"),
    ("id_idop", "ID", "Boise", "Idaho Division of Purchasing (Open Solicitations & Jaggaer)", "https://purchasing.idaho.gov/open-and-future-solicitations/"),
    ("in_idoa", "IN", "Indianapolis", "Indiana Department of Administration State Procurement", "https://www.in.gov/idoa/procurement/current-business-opportunities/"),
    ("ks_procure", "KS", "Topeka", "Kansas Office of Procurement and Contracts", "https://admin.ks.gov/offices/procurement-contracts/bidding--contracts"),
    ("ky_vss", "KY", "Frankfort", "Kentucky Finance and Administration eProcurement", "https://bids.sciquest.com/apps/Router/PublicEvent?CustomerOrg=EKU"),
    ("la_lapac", "LA", "Baton Rouge", "Louisiana Procurement and Contract Network (LaPAC)", "https://wwwcfprd.doa.louisiana.gov/osp/lapac/deptbids.cfm"),
    ("me_dafs", "ME", "Augusta", "Maine Division of Procurement Services", "https://www.maine.gov/dafs/bbm/procurementservices/vendors/rfps"),
    ("mi_sigma", "MI", "Lansing", "Michigan DTMB Central Procurement (ContractConnect & SIGMA)", "https://www.michigan.gov/dtmb/procurement/contractconnect/bid-proposals"),
    ("mn_swift", "MN", "Saint Paul", "Minnesota Office of State Procurement (OSP & MnSCU)", "https://mn.gov/admin/osp/government/procurements-and-contracts/"),
    ("mo_missouribuys", "MO", "Jefferson City", "Missouri Office of Administration (MissouriBUYS)", "https://missouribuys.mo.gov/bid-board"),
    ("ms_magic", "MS", "Jackson", "Mississippi Department of Finance and Administration (MAGIC Bid Search)", "https://www.ms.gov/dfa/contract_bid_search/Bid?autoloadGrid=True"),
    ("mt_emacs", "MT", "Helena", "Montana State Procurement Bureau (eMACS Jaggaer)", "https://bids.sciquest.com/apps/Router/PublicEvent?CustomerOrg=StateOfMontana"),
    ("nd_spo", "ND", "Bismarck", "North Dakota State Procurement Office (NDBuys)", "https://www.omb.nd.gov/doing-business-state/bidders/bidding-opportunities-and-resources"),
    ("ne_das", "NE", "Lincoln", "Nebraska DAS Materiel State Purchasing Bureau", "https://das.nebraska.gov/materiel/bid-opportunities.html"),
    ("nh_das", "NH", "Concord", "New Hampshire DAS Bureau of Purchase and Property", "https://apps.das.nh.gov/bidscontracts/bids.aspx"),
    ("nm_spd", "NM", "Santa Fe", "New Mexico General Services State Purchasing Division (Jaggaer)", "https://bids.sciquest.com/apps/Router/PublicEvent?CustomerOrg=StateOfNewMexico"),
    ("oh_ohiobuys", "OH", "Columbus", "Ohio Department of Administrative Services (OhioBuys Ivalua)", "https://ohiobuys.ohio.gov/page.aspx/en/rfp/request_browse_public"),
    ("ok_omes", "OK", "Oklahoma City", "Oklahoma OMES Central Purchasing (PeopleSoft Supplier Portal)", "https://financials.ok.gov/psc/SOKLFP1DS/SUPPLIER/ERP/c/SCP_PUBLIC_MENU_FL.SCP_PUB_BID_CMP_FL.GBL"),
    ("pa_emarketplace", "PA", "Harrisburg", "Pennsylvania DGS eMarketplace & Commonwealth Jaggaer", "https://www.emarketplace.state.pa.us/Search.aspx"),
    ("ri_osp", "RI", "Providence", "Rhode Island Division of Purchases (Ocean State Procures WebProcure)", "https://webprocure.proactiscloud.com/wp-web-public/en/#/bidboard?customerid=46"),
    ("sd_opm", "SD", "Pierre", "South Dakota Office of Procurement Management", "https://www.sd.gov/bhra"),
    ("tn_cpo", "TN", "Nashville", "Tennessee Central Procurement Office (CPO)", "https://www.tn.gov/generalservices/procurement/central-procurement-office--cpo-/supplier-information/request-for-proposals--rfp--opportunities.html"),
    ("vt_vbr", "VT", "Montpelier", "Vermont Business Registry & Statewide Bid System", "https://www.vermontbusinessregistry.com/BidSearch.aspx?type=1"),
    ("wi_esupplier", "WI", "Madison", "Wisconsin DOA State Bureau of Procurement (eSupplier)", "https://esupplier.wi.gov/psp/esupplier/SUPPLIER/ERP/c/WI_SS_SELF_SERVICE.WI_SS_BIDDER_BIDS.GBL"),
    ("wv_oasis", "WV", "Charleston", "West Virginia Purchasing Division Bulletin & wvOASIS", "https://www.state.wv.us/admin/purchase/newbul.htm"),
    ("wy_purchasing", "WY", "Cheyenne", "Wyoming A&I General Services State Procurement (PublicPurchase)", "https://www.publicpurchase.com/gems/wyominggsd,wy/buyer/public/publicInfo"),
)

PHASE4_STATE_ERP_SPECS: tuple[SourceSpec, ...] = tuple(
    SourceSpec(
        source_uid=f"state:{slug}",
        adapter_family="state_rollup",
        tenant_slug=slug,
        agency_name=agency,
        normalized_agency_name=py_name_norm(agency.split("(")[0].strip()),
        jurisdiction_level="state_agency",
        authority_type="general_government",
        state=st,
        county_fips=None,
        city=city,
        portal_url=url,
    )
    for slug, st, city, agency, url in _PHASE4_STATE_CENTRAL_DEFS
)

# ---------------------------------------------------------------------------
# 2. Multi-Tenant Jaggaer / SciQuest Enterprise ERP Roster (`adapter_family='jaggaer'`)
# ---------------------------------------------------------------------------
_JAGGAER_TENANT_DEFS: tuple[tuple[str, str, str, str, str], ...] = (
    # (customer_org, state, jurisdiction_level, authority_type, agency_name)
    ("TAMU", "TX", "education", "university_school", "Texas A&M University System (AggieBid Jaggaer)"),
    ("TexasTech", "TX", "education", "university_school", "Texas Tech University System (TechBid Jaggaer)"),
    ("MDAndersonPS", "TX", "education", "university_school", "UT MD Anderson Cancer Center Procurement (Jaggaer)"),
    ("SamHoustonState", "TX", "education", "university_school", "Sam Houston State University (BearKatBuy Jaggaer)"),
    ("LamarU", "TX", "education", "university_school", "Lamar University Procurement (Jaggaer)"),
    ("Alamo", "TX", "education", "university_school", "Alamo Colleges District Purchasing (Jaggaer)"),
    ("DCCCD", "TX", "education", "university_school", "Dallas College Procurement (Jaggaer)"),
    ("HoustonCC", "TX", "education", "university_school", "Houston Community College System (Jaggaer)"),
    ("UCOP", "CA", "education", "university_school", "University of California Systemwide Procurement (CalUsource Jaggaer)"),
    ("FSU", "FL", "education", "university_school", "Florida State University Procurement Services (SpearMart Jaggaer)"),
    ("FIU", "FL", "education", "university_school", "Florida International University Procurement (Jaggaer)"),
    ("FAU", "FL", "education", "university_school", "Florida Atlantic University Procurement (Jaggaer)"),
    ("Florida", "FL", "education", "university_school", "University of Florida Procurement (UF Jaggaer)"),
    ("GIT", "GA", "education", "university_school", "Georgia Institute of Technology Procurement (Georgia Tech Jaggaer)"),
    ("Georgia", "GA", "state_agency", "general_government", "Georgia eSource Statewide Jaggaer Sourcing Events"),
    ("MnSCU", "MN", "education", "university_school", "Minnesota State Colleges and Universities System (MnSCU Jaggaer)"),
    ("NMSU", "NM", "education", "university_school", "New Mexico State University Purchasing (Jaggaer)"),
    ("OSU", "OH", "education", "university_school", "The Ohio State University Procurement (Buckeye Buy Jaggaer)"),
    ("OSUWMC", "OH", "education", "university_school", "Ohio State Wexner Medical Center Supply Chain (Jaggaer)"),
    ("OUHSC", "OK", "education", "university_school", "University of Oklahoma Health Sciences & System (Jaggaer)"),
    ("ASU", "AZ", "education", "university_school", "Arizona State University Procurement (Jaggaer)"),
    ("Auburn", "AL", "education", "university_school", "Auburn University Procurement Services (Jaggaer)"),
    ("CoastalCarolina", "SC", "education", "university_school", "Coastal Carolina University Procurement (Jaggaer)"),
    ("UPenn", "PA", "education", "university_school", "University of Pennsylvania Purchasing Services (Jaggaer)"),
    ("CommonwealthPA", "PA", "state_agency", "general_government", "Commonwealth of Pennsylvania DGS Jaggaer Sourcing Portal"),
    ("Princeton", "NJ", "education", "university_school", "Princeton University Procurement Services (Jaggaer)"),
    ("StateOfUtah", "UT", "state_agency", "general_government", "Utah Higher Education & Public Entities Jaggaer Portal"),
    ("EandICooperative", "NY", "education", "university_school", "E&I Cooperative Services National Higher-Ed Purchasing (Jaggaer)"),
    ("CityofBoise", "ID", "municipal", "general_government", "City of Boise Purchasing (Jaggaer)"),
    ("CityofVancouver", "WA", "municipal", "general_government", "City of Vancouver Procurement Services (Jaggaer)"),
    ("Multnomah", "OR", "county", "general_government", "Multnomah County Purchasing (Marketplace Jaggaer)"),
    ("MilwaukeeCounty", "WI", "county", "general_government", "Milwaukee County Procurement Division (Jaggaer)"),
    ("LexingtonCounty", "SC", "county", "general_government", "County of Lexington Procurement (Jaggaer)"),
    ("Charleston", "SC", "municipal", "general_government", "City of Charleston Procurement Division (Jaggaer)"),
    ("Riverside", "CA", "municipal", "general_government", "City of Riverside Purchasing (Jaggaer)"),
    ("PNMResources", "NM", "special_district", "other", "PNM Electric Utility Sourcing (Jaggaer)"),
)

PHASE4_JAGGAER_MULTI_TENANT_SPECS: tuple[SourceSpec, ...] = tuple(
    SourceSpec(
        source_uid=f"jaggaer:{org.lower()}",
        adapter_family="jaggaer",
        tenant_slug=org,
        agency_name=name,
        normalized_agency_name=py_name_norm(name.split("(")[0].strip()),
        jurisdiction_level=jl,
        authority_type=at,
        state=st,
        county_fips=None,
        city=None,
        portal_url=f"https://bids.sciquest.com/apps/Router/PublicEvent?CustomerOrg={org}",
    )
    for org, st, jl, at, name in _JAGGAER_TENANT_DEFS
)


def _make_sol(
    src: SourceSpec,
    *,
    sol_num: str,
    title: str,
    buyer_name: str | None = None,
    buyer_dept: str | None = None,
    status_val: str = "open",
    notice_type: str = "solicitation",
    posted_raw: Any = None,
    due_raw: Any = None,
    source_url: str | None = None,
    nigp_codes: str | None = None,
    native_cat: str | None = None,
    desc: str | None = None,
    raw_obj: Any = None,
    now_iso: str,
) -> dict[str, Any]:
    buyer = (buyer_name or src.agency_name).strip()[:250]
    jlevel, atype = (
        _infer_buyer_jurisdiction(buyer, default_level=src.jurisdiction_level)
        if buyer_name
        else (src.jurisdiction_level, src.authority_type)
    )
    post_dt = parse_iso_date(posted_raw)
    due_dt = parse_iso_date(due_raw)
    due_ts = parse_iso_timestamptz(due_raw)
    sector = classify_broad_sector(
        title=title,
        description=desc,
        native_category=native_cat,
        nigp_codes=nigp_codes,
        authority_type=atype,
    )
    clean_tok = re.sub(r"[^A-Za-z0-9_.-]", "_", sol_num)[:90]
    return {
        "solicitation_uid": f"{src.source_uid}:{clean_tok}",
        "dedup_cluster_key": compute_dedup_cluster_key(
            state=src.state,
            buyer_name=buyer,
            solicitation_number=sol_num,
            title=title,
            due_or_letting_date=due_dt or post_dt,
        ),
        "source_uid": src.source_uid,
        "adapter_family": src.adapter_family,
        "solicitation_number": sol_num[:100],
        "project_or_contract_id": sol_num[:100],
        "source_url": source_url or src.portal_url,
        "buyer_name": buyer,
        "normalized_buyer_name": py_name_norm(buyer),
        "buyer_department": buyer_dept[:160] if buyer_dept else None,
        "jurisdiction_level": jlevel,
        "authority_type": atype,
        "state": src.state,
        "county": None,
        "county_fips": src.county_fips,
        "city": src.city,
        "zip_code": None,
        "dot_district": None,
        "route_or_location": None,
        "status": status_val,
        "notice_type": (notice_type or "solicitation")[:80],
        "posted_date": post_dt,
        "response_deadline": due_ts,
        "letting_date": due_dt if sector == "construction_civil" else None,
        "pre_bid_at": None,
        "pre_bid_mandatory": None,
        "naics_code": None,
        "nigp_codes": nigp_codes[:120] if nigp_codes else None,
        "unspsc_codes": None,
        "native_category_raw": native_cat[:200] if native_cat else None,
        "prequalification_classes": None,
        "broad_sector": sector,
        "title": title[:500],
        "description_excerpt": (desc or title)[:3800],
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
        "raw_json": safe_json_dumps(raw_obj or {"id": sol_num, "title": title}),
        "first_seen_at": now_iso,
        "ingested_at": now_iso,
    }


# ---------------------------------------------------------------------------
# Driver 1: Jaggaer / SciQuest Shared Enterprise ERP Driver
# ---------------------------------------------------------------------------
def parse_jaggaer_public_events_html(
    html_text: str,
    *,
    src: SourceSpec,
    now_iso: str,
    today_iso: str,
) -> list[dict[str, Any]]:
    """Parse `SourcingPublicSite` event rows from a Jaggaer / SciQuest `PublicEvent` page."""
    solicitations: list[dict[str, Any]] = []
    seen_nums: set[str] = set()

    for idx, tr in enumerate(re.findall(r"<tr[^>]*>(.*?)</tr>", html_text, re.S | re.I)):
        if "ViewSourcingEvent" not in tr and "SourcingPublicSite_LABEL_NUMBER" not in tr:
            continue

        m_link = re.search(
            r'<a[^>]*class=["\'][^"\']*btn-link-header[^"\']*["\'][^>]*href=["\']([^"\']+)["\'][^>]*>(.*?)</a>',
            tr,
            re.S | re.I,
        )
        if not m_link:
            m_link = re.search(r'<a[^>]*href=["\']([^"\']*ViewSourcingEvent[^"\']+)["\'][^>]*>(.*?)</a>', tr, re.S | re.I)
        if not m_link:
            continue

        ev_url = m_link.group(1).replace("&amp;", "&")
        title = strip_html(m_link.group(2), max_len=500)
        if not title:
            continue

        def _extract_jag_field(label_id: str, _tr: str = tr) -> str | None:
            m = re.search(
                rf'id=["\']{label_id}["\'].*?class=["\'][^"\']*data-row-content[^"\']*["\'][^>]*>(.*?)</div>',
                _tr,
                re.S | re.I,
            )
            return strip_html(m.group(1), max_len=160) if m else None

        ev_num = _extract_jag_field("SourcingPublicSite_LABEL_NUMBER") or f"JAG-{src.tenant_slug}-{idx}"
        if ev_num in seen_nums:
            continue
        seen_nums.add(ev_num)

        ev_type = _extract_jag_field("SourcingPublicSite_LABEL_TYPE") or "RFx"
        open_raw = _extract_jag_field("SourcingPublicSite_LABEL_OPEN")
        close_raw = _extract_jag_field("SourcingPublicSite_LABEL_CLOSE")
        dept_raw = _extract_jag_field("SourcingPublicSite_LABEL_DEPT") or _extract_jag_field("SourcingPublicSite_LABEL_ORG")

        # Strip trailing timezone abbreviation like '12/2/2026, 2:00 PM MST' for clean date parsing
        open_clean = re.sub(r",?\s+\d{1,2}:\d{2}\s*[AP]M.*$", "", open_raw or "", flags=re.I).strip()
        close_clean = re.sub(r",?\s+\d{1,2}:\d{2}\s*[AP]M.*$", "", close_raw or "", flags=re.I).strip()

        m_desc = re.search(r'class=["\'][^"\']*label-mini[^"\']*["\'][^>]*>(.*?)</div>', tr, re.S | re.I)
        desc = strip_html(m_desc.group(1), max_len=3500) if m_desc else title

        m_st = re.search(r'class=["\'][^"\']*status-badge[^"\']*["\'][^>]*>(.*?)</span>', tr, re.S | re.I)
        st_raw = (strip_html(m_st.group(1), max_len=40) or "Open").lower() if m_st else "open"
        due_dt = parse_iso_date(close_clean)
        is_open = ("open" in st_raw) and (not due_dt or due_dt >= today_iso)

        solicitations.append(
            _make_sol(
                src,
                sol_num=ev_num,
                title=title,
                buyer_dept=dept_raw,
                status_val="open" if is_open else ("awarded" if "award" in st_raw else "closed"),
                notice_type=ev_type,
                posted_raw=open_clean,
                due_raw=close_clean,
                source_url=ev_url if ev_url.startswith("http") else src.portal_url,
                native_cat=ev_type,
                desc=desc,
                raw_obj={"number": ev_num, "type": ev_type, "open": open_raw, "close": close_raw, "status": st_raw},
                now_iso=now_iso,
            )
        )

    return solicitations


def ingest_jaggaer_sources(
    sources: list[SourceSpec],
) -> tuple[list[dict[str, Any]], list[SourceRunReceipt]]:
    """Ingest all open & visible sourcing events across Jaggaer / SciQuest `PublicEvent` portals."""
    solicitations: list[dict[str, Any]] = []
    receipts: list[SourceRunReceipt] = []
    if not sources:
        return solicitations, receipts

    gov = RateGovernor(host="bids.sciquest.com", max_rate=1.2, warmup_rate=1.0, warmup_requests=20, breaker_sleep_s=10.0)
    sess = requests.Session()
    sess.headers.update({"User-Agent": BROWSER_UA, "Accept-Encoding": "identity"})
    now_iso = _now_utc().isoformat()
    today_iso = _now_utc().strftime("%Y-%m-%d")

    for src in sources:
        t0 = _now_utc()
        status = "ok"
        http_code: int | None = None
        err_msg: str | None = None
        rows: list[dict[str, Any]] = []

        url = (
            src.portal_url
            if "bids.sciquest.com" in src.portal_url
            else f"https://bids.sciquest.com/apps/Router/PublicEvent?CustomerOrg={src.tenant_slug}"
        )
        try:
            resp = governed_call(gov, lambda _u=url: sess.get(_u, timeout=(8, 25)))
            http_code = resp.status_code
            if resp.status_code == 403 or _is_bot_gate(resp.text, resp.url):
                status = "blocked_waf"
                err_msg = f"WAF/bot gate on {url}"
            elif resp.status_code >= 400:
                status = "http_error"
                err_msg = f"HTTP {resp.status_code}"
            else:
                rows = parse_jaggaer_public_events_html(resp.text, src=src, now_iso=now_iso, today_iso=today_iso)
        except ThrottleHalt:
            receipts.append(
                SourceRunReceipt(
                    source_uid=src.source_uid,
                    started_at=t0,
                    completed_at=_now_utc(),
                    status="throttled",
                    http_status=http_code,
                    error_detail="ThrottleHalt on bids.sciquest.com",
                )
            )
            break
        except Exception as exc:  # noqa: BLE001
            status = "http_error"
            err_msg = f"{type(exc).__name__}: {exc}"

        open_cnt = sum(1 for r in rows if r["status"] == "open")
        solicitations.extend(rows)
        receipts.append(
            SourceRunReceipt(
                source_uid=src.source_uid,
                started_at=t0,
                completed_at=_now_utc(),
                status=status,
                http_status=http_code,
                rows_fetched=len(rows),
                rows_open=open_cnt,
                rows_new_delta=open_cnt,
                watermark_before=src.watermark_cursor,
                watermark_after=f"jag:{today_iso}:{open_cnt}",
                error_detail=err_msg,
            )
        )

    print(
        f"[jaggaer] polled {len(receipts):,} portals -> {len(solicitations):,} rows "
        f"(open={sum(r.rows_open for r in receipts):,})",
        flush=True,
    )
    return solicitations, receipts


# ---------------------------------------------------------------------------
# Driver 2: Ivalua Direct HTTP-200 Public RFx Grid (Arizona APP + ADOT Enrichment)
# ---------------------------------------------------------------------------
def ingest_ivalua_direct_html(
    src: SourceSpec,
) -> tuple[list[dict[str, Any]], SourceRunReceipt]:
    """Parse an Ivalua `page.aspx/en/rfp/request_browse_public` portal directly over HTTP
    (e.g., Arizona Procurements Portal `app.az.gov`)."""
    t0 = _now_utc()
    now_iso = t0.isoformat()
    today_iso = t0.strftime("%Y-%m-%d")
    solicitations: list[dict[str, Any]] = []
    seen_codes: set[str] = set()

    host = src.portal_url.split("/")[2]
    gov = RateGovernor(host=host, max_rate=1.0, warmup_rate=0.8, warmup_requests=10, breaker_sleep_s=10.0)
    sess = requests.Session()
    sess.headers.update({"User-Agent": BROWSER_UA})

    status = "ok"
    http_code: int | None = None
    err_msg: str | None = None

    try:
        resp = governed_call(gov, lambda: sess.get(src.portal_url, timeout=(10, 30)))
        http_code = resp.status_code
        if resp.status_code == 403 or _is_bot_gate(resp.text, resp.url):
            status = "blocked_waf"
            err_msg = f"WAF/bot gate on {host}"
        elif resp.status_code >= 400:
            status = "http_error"
            err_msg = f"HTTP {resp.status_code}"
        else:
            for tr in re.findall(r"<tr[^>]*>(.*?)</tr>", resp.text, re.S | re.I):
                tds = [strip_html(td, max_len=450) or "" for td in re.findall(r"<td[^>]*>(.*?)</td>", tr, re.S | re.I)]
                if len(tds) < 6:
                    continue
                # Typical Ivalua columns: [Edit tooltip, Code (BPM...), Label, Begin Date, Commodity, Agency, End Date, Status]
                code = next((c.strip() for c in tds[:3] if re.match(r"^(?:BPM|SRC|RFP|RFQ|IFB|DOC)[A-Za-z0-9_-]{3,}$", c.strip(), re.I)), None)
                if not code or code in seen_codes:
                    continue
                seen_codes.add(code)

                code_idx = tds.index(code)
                title = tds[code_idx + 1].strip() if len(tds) > code_idx + 1 else ""
                if not title:
                    continue
                begin_raw = tds[code_idx + 2] if len(tds) > code_idx + 2 else None
                commodity = tds[code_idx + 3] if len(tds) > code_idx + 3 else None
                agency_raw = tds[code_idx + 4] if len(tds) > code_idx + 4 else ""
                end_raw = tds[code_idx + 5] if len(tds) > code_idx + 5 else None
                st_raw = (tds[code_idx + 6] if len(tds) > code_idx + 6 else "Open").lower()

                # Deduplicate doubled Ivalua agency labels like 'Arizona DEQ Arizona DEQ'
                ag_words = agency_raw.split()
                half = len(ag_words) // 2
                if half >= 2 and ag_words[:half] == ag_words[half:]:
                    agency_clean = " ".join(ag_words[:half])
                else:
                    agency_clean = agency_raw.strip() or src.agency_name

                due_dt = parse_iso_date(end_raw)
                is_open = ("open" in st_raw or not st_raw) and (not due_dt or due_dt >= today_iso)
                m_href = re.search(r'href=["\']([^"\']*process_manage_extranet[^"\']+)["\']', tr, re.I)
                detail_u = urljoin(f"https://{host}", m_href.group(1)) if m_href else src.portal_url

                solicitations.append(
                    _make_sol(
                        src,
                        sol_num=code,
                        title=title,
                        buyer_name=agency_clean,
                        status_val="open" if is_open else ("awarded" if "award" in st_raw else "closed"),
                        posted_raw=begin_raw,
                        due_raw=end_raw,
                        source_url=detail_u,
                        native_cat=commodity,
                        desc=f"{title} | Commodity: {commodity or ''} | Agency: {agency_clean}".strip(" |"),
                        raw_obj={"code": code, "cells": tds[1:8]},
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
        watermark_after=f"ivalua:{today_iso}:{open_cnt}",
        error_detail=err_msg,
    )
    print(f"[{src.source_uid}] status={status} total={len(solicitations):,} open={open_cnt:,}", flush=True)
    return solicitations, rec


# ---------------------------------------------------------------------------
# Driver 3: PeopleSoft Strategic Sourcing Public Bid Grid (Oklahoma OMES)
# ---------------------------------------------------------------------------
def _ingest_peoplesoft_ok(src: SourceSpec) -> tuple[list[dict[str, Any]], SourceRunReceipt]:
    t0 = _now_utc()
    now_iso = t0.isoformat()
    today_iso = t0.strftime("%Y-%m-%d")
    solicitations: list[dict[str, Any]] = []
    seen_ids: set[str] = set()

    gov = RateGovernor(host="financials.ok.gov", max_rate=1.0, warmup_rate=0.8, warmup_requests=10, breaker_sleep_s=10.0)
    sess = requests.Session()
    sess.headers.update({"User-Agent": BROWSER_UA})

    status = "ok"
    http_code: int | None = None
    err_msg: str | None = None

    try:
        resp = governed_call(gov, lambda: sess.get(src.portal_url, timeout=(10, 30)))
        http_code = resp.status_code
        if resp.status_code >= 400:
            status = "http_error"
            err_msg = f"HTTP {resp.status_code}"
        else:
            for tr in re.findall(r"<tr[^>]*>(.*?)</tr>", resp.text, re.S | re.I):
                tds = [strip_html(td, max_len=400) or "" for td in re.findall(r"<td[^>]*>(.*?)</td>", tr, re.S | re.I)]
                if len(tds) < 5 or tds[0].lower() == "event name" or not tds[0]:
                    continue
                ev_name, bus_unit, ev_id, _ev_fmt, ev_type = tds[0], tds[1], tds[2], tds[3], tds[4]
                if not ev_id or ev_id in seen_ids:
                    continue
                seen_ids.add(ev_id)
                solicitations.append(
                    _make_sol(
                        src,
                        sol_num=ev_id,
                        title=ev_name,
                        buyer_name=bus_unit or src.agency_name,
                        status_val="open",
                        notice_type=ev_type or "RFx",
                        native_cat=ev_type,
                        desc=f"{ev_name} | Agency: {bus_unit} | Ends In: {tds[5] if len(tds) > 5 else ''}".strip(" |"),
                        raw_obj={"cells": tds[:6]},
                        now_iso=now_iso,
                    )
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
        watermark_after=f"ok_omes:{today_iso}:{len(solicitations)}",
        error_detail=err_msg,
    )
    print(f"[rollup:ok_omes] status={status} open={len(solicitations):,}", flush=True)
    return solicitations, rec


# ---------------------------------------------------------------------------
# Driver 4: Direct State Central Boards (NE DAS, TN CPO, VT VBR, LA LaPAC, DE MMP, etc.)
# ---------------------------------------------------------------------------
def _ingest_ne_das(src: SourceSpec) -> tuple[list[dict[str, Any]], SourceRunReceipt]:
    """Parse Nebraska DAS Materiel open bid table (`Posted | Description | Category - NIGP Code | Opening | Type | Solicitation | Buyer`)."""
    t0 = _now_utc()
    now_iso = t0.isoformat()
    today_iso = t0.strftime("%Y-%m-%d")
    solicitations: list[dict[str, Any]] = []
    seen_ids: set[str] = set()
    sess = requests.Session()
    sess.headers.update({"User-Agent": BROWSER_UA})
    status, http_code, err_msg = "ok", None, None

    try:
        r = sess.get(src.portal_url, timeout=25)
        http_code = r.status_code
        if r.status_code >= 400:
            status, err_msg = "http_error", f"HTTP {r.status_code}"
        else:
            for idx, tr in enumerate(re.findall(r"<tr[^>]*>(.*?)</tr>", r.text, re.S | re.I)):
                if "<th" in tr.lower():
                    continue
                tds = [strip_html(td, max_len=450) or "" for td in re.findall(r"<td[^>]*>(.*?)</td>", tr, re.S | re.I)]
                if len(tds) < 5 or not tds[1]:
                    continue
                post_raw, desc, cat_nigp, open_raw, btype = tds[0], tds[1], tds[2], tds[3], tds[4]
                sol_no = (tds[5].strip() if len(tds) > 5 and tds[5].strip() else None) or f"NE-{idx}"
                if sol_no in seen_ids:
                    continue
                seen_ids.add(sol_no)
                m_nigp = re.search(r"\b(\d{3,5})\b", cat_nigp)
                due_dt = parse_iso_date(open_raw)
                is_open = not due_dt or due_dt >= today_iso
                m_href = re.search(r'href=["\']([^"\']+)["\']', tr, re.I)
                doc_u = urljoin(src.portal_url, m_href.group(1)) if m_href else src.portal_url
                solicitations.append(
                    _make_sol(
                        src,
                        sol_num=sol_no,
                        title=desc,
                        status_val="open" if is_open else "closed",
                        notice_type=btype or "solicitation",
                        posted_raw=post_raw,
                        due_raw=open_raw,
                        source_url=doc_u,
                        nigp_codes=m_nigp.group(1) if m_nigp else None,
                        native_cat=cat_nigp,
                        desc=f"{desc} | {cat_nigp}",
                        raw_obj={"cells": tds[:7]},
                        now_iso=now_iso,
                    )
                )
    except Exception as exc:  # noqa: BLE001
        status, err_msg = "http_error", f"{type(exc).__name__}: {exc}"

    open_cnt = sum(1 for x in solicitations if x["status"] == "open")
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
        watermark_after=f"ne_das:{today_iso}:{open_cnt}",
        error_detail=err_msg,
    )
    print(f"[rollup:ne_das] status={status} total={len(solicitations):,} open={open_cnt:,}", flush=True)
    return solicitations, rec


def _ingest_tn_cpo(src: SourceSpec) -> tuple[list[dict[str, Any]], SourceRunReceipt]:
    """Parse Tennessee Central Procurement Office open RFP & solicitation tables."""
    t0 = _now_utc()
    now_iso = t0.isoformat()
    today_iso = t0.strftime("%Y-%m-%d")
    solicitations: list[dict[str, Any]] = []
    seen: set[str] = set()
    sess = requests.Session()
    sess.headers.update({"User-Agent": BROWSER_UA})
    status, http_code, err_msg = "ok", None, None

    try:
        r = sess.get(src.portal_url, timeout=25)
        http_code = r.status_code
        if r.status_code >= 400:
            status, err_msg = "http_error", f"HTTP {r.status_code}"
        else:
            for idx, tr in enumerate(re.findall(r"<tr[^>]*>(.*?)</tr>", r.text, re.S | re.I)):
                tds = [strip_html(td, max_len=500) or "" for td in re.findall(r"<td[^>]*>(.*?)</td>", tr, re.S | re.I)]
                if len(tds) < 3:
                    continue
                sol_no = tds[0].strip()
                if not sol_no or "rfp #" in sol_no.lower() or "solicitation" in sol_no.lower() or sol_no in seen:
                    continue
                dates_found = [parse_iso_date(tok) for tok in re.findall(r"\d{1,2}/\d{1,2}/20\d{2}", " ".join(tds[:3]))]
                dates_clean = [d for d in dates_found if d]
                post_dt = min(dates_clean) if len(dates_clean) >= 2 else None
                due_dt = max(dates_clean) if dates_clean else None
                title = max(tds[1:], key=len).strip()
                if len(title) < 6:
                    continue
                seen.add(sol_no)
                is_open = not due_dt or due_dt >= today_iso
                m_href = re.search(r'href=["\']([^"\']+)["\']', tr, re.I)
                doc_u = urljoin("https://www.tn.gov", m_href.group(1)) if m_href else src.portal_url
                solicitations.append(
                    _make_sol(
                        src,
                        sol_num=sol_no or f"TN-{idx}",
                        title=title,
                        status_val="open" if is_open else "closed",
                        posted_raw=post_dt,
                        due_raw=due_dt,
                        source_url=doc_u,
                        desc=title,
                        raw_obj={"cells": tds[:5]},
                        now_iso=now_iso,
                    )
                )
    except Exception as exc:  # noqa: BLE001
        status, err_msg = "http_error", f"{type(exc).__name__}: {exc}"

    open_cnt = sum(1 for x in solicitations if x["status"] == "open")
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
        watermark_after=f"tn_cpo:{today_iso}:{open_cnt}",
        error_detail=err_msg,
    )
    print(f"[rollup:tn_cpo] status={status} total={len(solicitations):,} open={open_cnt:,}", flush=True)
    return solicitations, rec


def _ingest_vt_vbr(src: SourceSpec) -> tuple[list[dict[str, Any]], SourceRunReceipt]:
    """Parse Vermont Business Registry (`BidSearch.aspx?type=1`) statewide, municipal, and school open bids."""
    t0 = _now_utc()
    now_iso = t0.isoformat()
    today_iso = t0.strftime("%Y-%m-%d")
    solicitations: list[dict[str, Any]] = []
    seen: set[str] = set()
    sess = requests.Session()
    sess.headers.update({"User-Agent": BROWSER_UA})
    status, http_code, err_msg = "ok", None, None

    try:
        r = sess.get(src.portal_url, timeout=25)
        http_code = r.status_code
        if r.status_code >= 400:
            status, err_msg = "http_error", f"HTTP {r.status_code}"
        else:
            for tr in re.findall(r"<tr[^>]*>(.*?)</tr>", r.text, re.S | re.I):
                m_pv = re.search(r"BidPreview\.aspx\?BidID=(\d+)", tr, re.I)
                if not m_pv:
                    continue
                bid_id = m_pv.group(1)
                if bid_id in seen:
                    continue
                seen.add(bid_id)
                tds = [strip_html(td, max_len=400) or "" for td in re.findall(r"<td[^>]*>(.*?)</td>", tr, re.S | re.I)]
                non_empty = [c for c in tds if c]
                if not non_empty:
                    continue
                title = non_empty[0]
                buyer = non_empty[1] if len(non_empty) > 1 and not parse_iso_date(non_empty[1]) else src.agency_name
                dates = [parse_iso_date(c) for c in non_empty if parse_iso_date(c)]
                due_dt = max(dates) if dates else None
                solicitations.append(
                    _make_sol(
                        src,
                        sol_num=f"VBR-{bid_id}",
                        title=title,
                        buyer_name=buyer,
                        status_val="open",
                        due_raw=due_dt,
                        source_url=f"https://www.vermontbusinessregistry.com/BidPreview.aspx?BidID={bid_id}",
                        desc=" | ".join(non_empty[:4]),
                        raw_obj={"bid_id": bid_id, "cells": non_empty[:5]},
                        now_iso=now_iso,
                    )
                )
    except Exception as exc:  # noqa: BLE001
        status, err_msg = "http_error", f"{type(exc).__name__}: {exc}"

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
        watermark_after=f"vt_vbr:{today_iso}:{len(solicitations)}",
        error_detail=err_msg,
    )
    print(f"[rollup:vt_vbr] status={status} open={len(solicitations):,}", flush=True)
    return solicitations, rec


def _ingest_la_lapac(src: SourceSpec) -> tuple[list[dict[str, Any]], SourceRunReceipt]:
    """Traverse Louisiana LaPAC `deptbids.cfm` active department boards (`dspBid.cfm?search=department&term=...`)."""
    t0 = _now_utc()
    now_iso = t0.isoformat()
    today_iso = t0.strftime("%Y-%m-%d")
    solicitations: list[dict[str, Any]] = []
    seen_bids: set[str] = set()

    gov = RateGovernor(host="wwwcfprd.doa.louisiana.gov", max_rate=1.5, warmup_rate=1.0, warmup_requests=15, breaker_sleep_s=10.0)
    sess = requests.Session()
    sess.headers.update({"User-Agent": BROWSER_UA})
    status, http_code, err_msg = "ok", None, None

    try:
        r_idx = governed_call(gov, lambda: sess.get(src.portal_url, timeout=20))
        http_code = r_idx.status_code
        if r_idx.status_code >= 400:
            status, err_msg = "http_error", f"HTTP {r_idx.status_code}"
        else:
            dept_links = re.findall(
                r'href=["\'](dspBid\.cfm\?search=department&term=[^"\']+)["\'][^>]*>(.*?)</a>',
                r_idx.text,
                re.S | re.I,
            )
            for rel_u, raw_lbl in dept_links[:22]:
                dept_clean = re.sub(r"\s*-\s*\(\d+\)\s*$", "", (strip_html(raw_lbl, 200) or "").lstrip("+ ").strip())
                full_u = urljoin("https://wwwcfprd.doa.louisiana.gov/osp/lapac/", rel_u)
                rd = governed_call(gov, lambda _u=full_u: sess.get(_u, timeout=20))
                if rd.status_code >= 400:
                    continue
                for tr in re.findall(r"<tr[^>]*>(.*?)</tr>", rd.text, re.S | re.I):
                    tds = [strip_html(td, max_len=450) or "" for td in re.findall(r"<td[^>]*>(.*?)</td>", tr, re.S | re.I)]
                    if len(tds) < 4 or tds[0].lower() == "bid number" or not re.match(r"^[A-Za-z0-9-]+$", tds[0]):
                        continue
                    bno, desc, iss_raw, open_raw = tds[0], tds[1], tds[2], tds[3]
                    if bno in seen_bids or not desc:
                        continue
                    seen_bids.add(bno)
                    open_clean = re.sub(r"\s+\d{1,2}:\d{2}.*$", "", open_raw).strip()
                    due_dt = parse_iso_date(open_clean)
                    is_open = not due_dt or due_dt >= today_iso
                    solicitations.append(
                        _make_sol(
                            src,
                            sol_num=bno,
                            title=desc,
                            buyer_name=dept_clean or src.agency_name,
                            status_val="open" if is_open else "closed",
                            posted_raw=iss_raw,
                            due_raw=open_clean,
                            source_url=full_u,
                            desc=f"{desc} | Agency: {dept_clean}",
                            raw_obj={"cells": tds[:5], "agency": dept_clean},
                            now_iso=now_iso,
                        )
                    )
    except Exception as exc:  # noqa: BLE001
        status, err_msg = "http_error", f"{type(exc).__name__}: {exc}"

    open_cnt = sum(1 for x in solicitations if x["status"] == "open")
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
        watermark_after=f"la_lapac:{today_iso}:{open_cnt}",
        error_detail=err_msg,
    )
    print(f"[rollup:la_lapac] status={status} total={len(solicitations):,} open={open_cnt:,}", flush=True)
    return solicitations, rec


def _ingest_de_mmp(src: SourceSpec) -> tuple[list[dict[str, Any]], SourceRunReceipt]:
    """Ingest all-commodity Delaware MyMarketplace Open & Closed Bids via official `data.delaware.gov` SODA."""
    t0 = _now_utc()
    now_iso = t0.isoformat()
    today_iso = t0.strftime("%Y-%m-%d")
    solicitations: list[dict[str, Any]] = []
    hdrs = {"User-Agent": BROWSER_UA, "Accept": "application/json"}
    if os.environ.get("SOCRATA_APP_TOKEN"):
        hdrs["X-App-Token"] = os.environ["SOCRATA_APP_TOKEN"]
    status, http_code, err_msg = "ok", None, None

    try:
        for vid, st_val in (("2hnj-zwix", "open"), ("yhim-4378", "closed")):
            r = requests.get(f"https://data.delaware.gov/resource/{vid}.json", params={"$limit": "2500"}, headers=hdrs, timeout=25)
            http_code = r.status_code
            if r.status_code == 200 and isinstance(r.json(), list):
                for idx, row in enumerate(r.json()):
                    cnum = str(row.get("contractnumber") or row.get("contract_number") or f"DE-{vid}-{idx}").strip()
                    ttl = strip_html(row.get("contracttitle") or row.get("contract_title") or row.get("title"), max_len=500)
                    if not ttl:
                        continue
                    ag = strip_html(row.get("agency") or row.get("agencycode"), max_len=200) or src.agency_name
                    solicitations.append(
                        _make_sol(
                            src,
                            sol_num=cnum,
                            title=ttl,
                            buyer_name=ag,
                            status_val=st_val,
                            posted_raw=row.get("dateavailable") or row.get("open_date"),
                            due_raw=row.get("deadline") or row.get("closing_date"),
                            source_url=f"https://data.delaware.gov/d/{vid}",
                            nigp_codes=strip_html(row.get("unspsc"), max_len=80),
                            raw_obj=row,
                            now_iso=now_iso,
                        )
                    )
    except Exception as exc:  # noqa: BLE001
        status, err_msg = "http_error", f"{type(exc).__name__}: {exc}"

    open_cnt = sum(1 for x in solicitations if x["status"] == "open")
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
        watermark_after=f"de_mmp:{today_iso}:{open_cnt}",
        error_detail=err_msg,
    )
    print(f"[rollup:de_mmp] status={status} total={len(solicitations):,} open={open_cnt:,}", flush=True)
    return solicitations, rec


def _ingest_generic_state_board(
    src: SourceSpec,
    *,
    jaggaer_org_supplement: str | None = None,
) -> tuple[list[dict[str, Any]], SourceRunReceipt]:
    """Polite HTML table / solicitation-link parser + optional Jaggaer state org supplement
    for remaining `.gov` state procurement portals (PA, ID, IN, AK, ME, MI, KS, ND, SD, WV, CO, MN, NH)."""
    t0 = _now_utc()
    now_iso = t0.isoformat()
    today_iso = t0.strftime("%Y-%m-%d")
    solicitations: list[dict[str, Any]] = []
    seen: set[str] = set()

    sess = requests.Session()
    sess.headers.update({"User-Agent": BROWSER_UA})
    status = "ok"
    http_code: int | None = None
    err_msg: str | None = None

    try:
        r = sess.get(src.portal_url, timeout=(8, 25), allow_redirects=True)
        http_code = r.status_code
        if r.status_code == 403 or _is_bot_gate(r.text, r.url):
            status = "blocked_waf"
            err_msg = f"WAF/bot gate detected on {r.url[:90]}; halted fail-closed"
        elif r.status_code >= 400:
            status = "http_error"
            err_msg = f"HTTP {r.status_code}"
        else:
            # Extract structured solicitation links (PDF/XLSX RFPs, BidInfo links, solicitation detail pages)
            for idx, (href, raw_t) in enumerate(re.findall(r'<a[^>]+href=["\']([^"\']+)["\'][^>]*>(.*?)</a>', r.text, re.S | re.I)):
                txt = strip_html(raw_t, max_len=350) or ""
                tl = txt.lower()
                hl = href.lower()
                if len(txt) < 8 or any(
                    skip in tl
                    for skip in (
                        "skip to",
                        "privacy",
                        "accessibility",
                        "about us",
                        "careers",
                        "contact",
                        "home",
                        "login",
                        "register",
                        "directory",
                        "feedback",
                    )
                ):
                    continue
                if any(
                    k in (hl + " " + tl)
                    for k in ("rfp", "rfq", "ifb", "itb", "solicit", "bidinfo", "notices/view.aspx", "newbul", ".pdf")
                ) and not hl.startswith(("mailto:", "javascript:")):
                    full_u = urljoin(src.portal_url, href)
                    tok = re.sub(r"[^A-Za-z0-9_.-]", "_", full_u.rstrip("/").split("/")[-1])[:60] or f"item_{idx}"
                    if tok in seen or len(tok) < 3:
                        continue
                    seen.add(tok)
                    solicitations.append(
                        _make_sol(
                            src,
                            sol_num=tok,
                            title=txt,
                            status_val="open",
                            source_url=full_u,
                            desc=txt,
                            raw_obj={"url": full_u, "title": txt},
                            now_iso=now_iso,
                        )
                    )
    except Exception as exc:  # noqa: BLE001
        status = "http_error"
        err_msg = f"{type(exc).__name__}: {exc}"

    if jaggaer_org_supplement:
        jag_proxy = SourceSpec(
            source_uid=src.source_uid,
            adapter_family="state_rollup",
            tenant_slug=jaggaer_org_supplement,
            agency_name=src.agency_name,
            normalized_agency_name=src.normalized_agency_name,
            jurisdiction_level="state_agency",
            authority_type="general_government",
            state=src.state,
            county_fips=None,
            city=src.city,
            portal_url=f"https://bids.sciquest.com/apps/Router/PublicEvent?CustomerOrg={jaggaer_org_supplement}",
        )
        jag_rows, jag_recs = ingest_jaggaer_sources([jag_proxy])
        if jag_rows:
            solicitations.extend(jag_rows)
            status = "ok"
            http_code = jag_recs[0].http_status if jag_recs else http_code

    open_cnt = sum(1 for x in solicitations if x["status"] == "open")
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
# Master Phase 4 State Central Orchestrator
# ---------------------------------------------------------------------------
_PHASE4_PLAYWRIGHT_SPA_UIDS = (
    "state:al_alabamabuys",
    "state:oh_ohiobuys",
    "state:ct_ctsource",
    "state:ri_osp",
    "state:mo_missouribuys",
    "state:wi_esupplier",
    "state:dc_ocp",
    "state:ms_magic",
)

_JAGGAER_PRIMARY_STATE_UIDS: dict[str, str] = {
    "state:mt_emacs": "StateOfMontana",
    "state:nm_spd": "StateOfNewMexico",
    "state:ia_impacs": "DASIowa",
    "state:ky_vss": "EKU",
}

_GENERIC_STATE_SUPPLEMENTS: dict[str, str | None] = {
    "state:pa_emarketplace": "CommonwealthPA",
    "state:id_idop": "StateofIdaho",
    "state:co_vss": "Colorado",
    "state:mn_swift": "MnSCU",
    "state:ak_opn": None,
    "state:in_idoa": None,
    "state:ks_procure": None,
    "state:me_dafs": None,
    "state:mi_sigma": None,
    "state:nd_spo": None,
    "state:nh_das": None,
    "state:sd_opm": None,
    "state:wv_oasis": None,
}


def ingest_phase4_state_erps(
    by_uid: dict[str, SourceSpec],
) -> tuple[list[dict[str, Any]], list[SourceRunReceipt]]:
    """Execute all 34 Phase 4 State Central Procurement Portal adapters."""
    solicitations: list[dict[str, Any]] = []
    receipts: list[SourceRunReceipt] = []

    # 1. Jaggaer-primary State Central ERPs (MT, NM, IA, KY)
    jag_state_specs: list[SourceSpec] = []
    for uid, org in sorted(_JAGGAER_PRIMARY_STATE_UIDS.items()):
        if uid in by_uid:
            s = by_uid[uid]
            jag_state_specs.append(
                SourceSpec(
                    source_uid=s.source_uid,
                    adapter_family="state_rollup",
                    tenant_slug=org,
                    agency_name=s.agency_name,
                    normalized_agency_name=s.normalized_agency_name,
                    jurisdiction_level=s.jurisdiction_level,
                    authority_type=s.authority_type,
                    state=s.state,
                    county_fips=s.county_fips,
                    city=s.city,
                    portal_url=f"https://bids.sciquest.com/apps/Router/PublicEvent?CustomerOrg={org}",
                    watermark_cursor=s.watermark_cursor,
                )
            )
    if jag_state_specs:
        s_rows, recs = ingest_jaggaer_sources(jag_state_specs)
        solicitations.extend(s_rows)
        receipts.extend(recs)

    # 2. Ivalua Direct HTTP-200 State Portal (Arizona APP)
    if "state:az_app" in by_uid:
        s_rows, rec = ingest_ivalua_direct_html(by_uid["state:az_app"])
        solicitations.extend(s_rows)
        receipts.append(rec)

    # 3. Periscope BuySpeed State Portal (Arkansas ARBuy)
    if "state:ar_arbuy" in by_uid:
        s_rows, recs = ingest_buyspeed_state(by_uid["state:ar_arbuy"])
        solicitations.extend(s_rows)
        receipts.extend(recs)

    # 4. PeopleSoft Strategic Sourcing State Portal (Oklahoma OMES)
    if "state:ok_omes" in by_uid:
        s_rows, rec = _ingest_peoplesoft_ok(by_uid["state:ok_omes"])
        solicitations.extend(s_rows)
        receipts.append(rec)

    # 5. PublicPurchase State Central Portal (Wyoming GSD)
    if "state:wy_purchasing" in by_uid:
        wy_src = by_uid["state:wy_purchasing"]
        wy_proxy = SourceSpec(
            source_uid=wy_src.source_uid,
            adapter_family="state_rollup",
            tenant_slug="wyominggsd,wy",
            agency_name=wy_src.agency_name,
            normalized_agency_name=wy_src.normalized_agency_name,
            jurisdiction_level="state_agency",
            authority_type="general_government",
            state="WY",
            county_fips=None,
            city="Cheyenne",
            portal_url=wy_src.portal_url,
            watermark_cursor=wy_src.watermark_cursor,
        )
        s_rows, recs = ingest_publicpurchase_sources([wy_proxy])
        for sr in s_rows:
            sr["adapter_family"] = "state_rollup"
        solicitations.extend(s_rows)
        receipts.extend(recs)

    # 6. Dedicated High-Yield Direct State Boards (NE, TN, VT, LA, DE)
    for uid, fn in (
        ("state:ne_das", _ingest_ne_das),
        ("state:tn_cpo", _ingest_tn_cpo),
        ("state:vt_vbr", _ingest_vt_vbr),
        ("state:la_lapac", _ingest_la_lapac),
        ("state:de_mmp", _ingest_de_mmp),
    ):
        if uid in by_uid:
            s_rows, rec = fn(by_uid[uid])
            solicitations.extend(s_rows)
            receipts.append(rec)

    # 7. Remaining `.gov` State Portals (+ Jaggaer state supplements on PA, ID, CO, MN)
    for uid, jag_sup in sorted(_GENERIC_STATE_SUPPLEMENTS.items()):
        if uid in by_uid:
            s_rows, rec = _ingest_generic_state_board(by_uid[uid], jaggaer_org_supplement=jag_sup)
            solicitations.extend(s_rows)
            receipts.append(rec)

    # 8. Headless Chromium SPA ERP Portals (Ivalua AL/OH, WebProcure CT/RI/MO, PeopleSoft WI, DC OCP, MS MAGIC)
    spa_list = [by_uid[u] for u in _PHASE4_PLAYWRIGHT_SPA_UIDS if u in by_uid]
    if spa_list:
        s_rows, recs = _ingest_phase2_spa_rollups_playwright(spa_list)
        solicitations.extend(s_rows)
        receipts.extend(recs)

    return solicitations, receipts
