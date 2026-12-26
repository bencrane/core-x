"""Phase 1 State Roll-Up Procurement Portal adapters (all commodities, brand-neutral).

Covers 6 high-volume state portals that aggregate state agencies plus local counties,
municipalities, water/sewer districts, transit authorities, and universities:
  1. `state:ga_gpr`         — Georgia Procurement Registry (`./eventSearch` JSON API; statutory local >= $100K mandate)
  2. `state:sc_scbo`        — South Carolina Business Opportunities (`scbo.sc.gov/online-edition` multi-category daily issues)
  3. `state:ut_bonfire`     — State of Utah Division of Purchasing (`utah.bonfirehub.com` JSON API)
  4. `state:va_eva`         — Virginia eVA (`mvendor.cgieva.com` open VBO Solr + `data.virginia.gov` official current-FY CSV)
  5. `state:tx_esbd`        — Texas Comptroller Electronic State Business Daily (`txsmartbuy.gov/esbd` SPA + TX open contracts)
  6. `state:ca_caleprocure` — California DGS Cal eProcure (`caleprocure.ca.gov` public event search SPA)
"""

from __future__ import annotations

import csv
import datetime as dt
import re
from typing import Any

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
from pipelines.sled_procurement.saas_and_open_data import ingest_bonfire_sources


def _now_utc() -> dt.datetime:
    return dt.datetime.now(dt.timezone.utc)


def _is_bot_challenge_html(html_text: str) -> bool:
    head = (html_text or "")[:2000].lower()
    return any(
        marker in head
        for marker in (
            "<title>just a moment...</title>",
            "cf-turnstile",
            "g-recaptcha",
            "hcaptcha",
            "verify you are human",
        )
    )


def _ingest_georgia_gpr(src: SourceSpec) -> tuple[list[dict[str, Any]], list[SourceRunReceipt]]:
    """Fetch open and recent evaluation/awarded solicitations from Georgia Procurement Registry JSON API."""
    t0 = _now_utc()
    now_iso = t0.isoformat()
    solicitations: list[dict[str, Any]] = []
    gov = RateGovernor(host="ssl.doas.state.ga.us", max_rate=1.5, warmup_rate=1.0, warmup_requests=15, breaker_sleep_s=10.0)

    sess = requests.Session()
    sess.headers.update(
        {
            "User-Agent": BROWSER_UA,
            "Accept": "application/json, text/javascript, */*; q=0.01",
            "X-Requested-With": "XMLHttpRequest",
            "Referer": "https://ssl.doas.state.ga.us/gpr/index",
        }
    )

    last_http: int | None = None
    err_msg: str | None = None
    status = "ok"
    rows_open = 0

    try:
        r_idx = governed_call(gov, lambda: sess.get("https://ssl.doas.state.ga.us/gpr/index", timeout=20))
        last_http = r_idx.status_code

        for ev_status, norm_status, max_pages in (("OPEN", "open", 20), ("UNDER EVALUATION", "closed", 4)):
            start = 0
            page_len = 100
            for page_i in range(max_pages):
                payload = {
                    "draw": str(page_i + 1),
                    "start": str(start),
                    "length": str(page_len),
                    "columns[0][data]": "0",
                    "columns[1][data]": "1",
                    "columns[2][data]": "2",
                    "columns[3][data]": "3",
                    "columns[4][data]": "4",
                    "columns[5][data]": "5",
                    "order[0][column]": "5",
                    "order[0][dir]": "asc" if norm_status == "open" else "desc",
                    "responseType": "ALL",
                    "eventStatus": ev_status,
                    "eventIdTitle": "",
                    "govType": "ALL",
                    "govEntity": "",
                    "catType": "",
                    "eventProcessType": "ALL",
                    "dateRangeType": "",
                    "rangeStartDate": "",
                    "rangeEndDate": "",
                    "isReset": "false",
                    "persisted": "false",
                    "refreshSearchData": "true" if page_i == 0 else "false",
                }
                resp = governed_call(
                    gov,
                    lambda _p=payload: sess.post("https://ssl.doas.state.ga.us/gpr/eventSearch", data=_p, timeout=25),
                )
                last_http = resp.status_code
                if resp.status_code >= 400:
                    if norm_status == "open" and page_i == 0:
                        status = "http_error"
                        err_msg = f"HTTP {resp.status_code}"
                    break
                body = resp.json()
                data_rows = body.get("data") or []
                total_filtered = int(body.get("recordsFiltered") or 0)
                if not data_rows:
                    break

                for row in data_rows:
                    if not isinstance(row, dict):
                        continue
                    es_num = str(row.get("esourceNumber") or "").strip()
                    title = strip_html(row.get("title"), max_len=500)
                    if not es_num or not title:
                        continue

                    agency = strip_html(row.get("agencyName"), max_len=250) or src.agency_name
                    gov_type_raw = str(row.get("governmentType") or "").lower()
                    if "city" in gov_type_raw or "muni" in gov_type_raw:
                        jlevel = "municipal"
                    elif "county" in gov_type_raw:
                        jlevel = "county"
                    elif "school" in gov_type_raw or "college" in gov_type_raw or "univ" in gov_type_raw:
                        jlevel = "education"
                    elif "auth" in gov_type_raw or "util" in gov_type_raw or "water" in agency.lower():
                        jlevel = "special_district"
                    elif "transportation" in agency.lower():
                        jlevel = "state_dot"
                    else:
                        jlevel = "state_agency"

                    atype = "highway_dot" if jlevel == "state_dot" else (
                        "water_sewer" if any(k in agency.lower() for k in ("water", "sewer", "utilit")) else "general_government"
                    )
                    posted_dt = parse_iso_date(row.get("postingDate"))
                    close_dt = parse_iso_date(row.get("closingDate"))
                    close_ts = parse_iso_timestamptz(row.get("closingDate"))
                    es_key = row.get("esourceNumberKey") or es_num
                    sys_id = row.get("sourceId") or row.get("eSourceId") or "gpr20"
                    detail_url = f"https://ssl.doas.state.ga.us/gpr/eventDetails?eSourceNumber={es_key}&sourceSystemType={sys_id}"

                    desc = strip_html(row.get("esourceDescription") or title, max_len=4000)
                    sector = classify_broad_sector(title=title, description=desc, authority_type=atype)
                    if norm_status == "open":
                        rows_open += 1

                    solicitations.append(
                        {
                            "solicitation_uid": f"{src.source_uid}:{es_num}",
                            "dedup_cluster_key": compute_dedup_cluster_key(
                                state="GA",
                                buyer_name=agency,
                                solicitation_number=es_num,
                                title=title,
                                due_or_letting_date=close_dt,
                            ),
                            "source_uid": src.source_uid,
                            "adapter_family": "state_rollup",
                            "solicitation_number": es_num,
                            "project_or_contract_id": es_num,
                            "source_url": detail_url,
                            "buyer_name": agency,
                            "normalized_buyer_name": py_name_norm(agency),
                            "buyer_department": str(row.get("agencyCode") or "") or None,
                            "jurisdiction_level": jlevel,
                            "authority_type": atype,
                            "state": "GA",
                            "county": None,
                            "county_fips": None,
                            "city": None,
                            "zip_code": None,
                            "dot_district": None,
                            "route_or_location": None,
                            "status": norm_status,
                            "notice_type": strip_html(row.get("eventType") or "solicitation", max_len=80) or "solicitation",
                            "posted_date": posted_dt,
                            "response_deadline": close_ts,
                            "letting_date": close_dt if sector == "construction_civil" else None,
                            "pre_bid_at": None,
                            "pre_bid_mandatory": None,
                            "naics_code": None,
                            "nigp_codes": None,
                            "unspsc_codes": None,
                            "native_category_raw": gov_type_raw or None,
                            "prequalification_classes": None,
                            "broad_sector": sector,
                            "title": title,
                            "description_excerpt": desc,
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
                            "raw_json": safe_json_dumps(row),
                            "first_seen_at": now_iso,
                            "ingested_at": now_iso,
                        }
                    )

                start += len(data_rows)
                if start >= total_filtered or len(data_rows) < page_len:
                    break
    except Exception as exc:  # noqa: BLE001
        status = "http_error"
        err_msg = f"{type(exc).__name__}: {exc}"

    wm = f"open:{rows_open}:{_now_utc().strftime('%Y-%m-%d')}"
    receipt = SourceRunReceipt(
        source_uid=src.source_uid,
        started_at=t0,
        completed_at=_now_utc(),
        status=status,
        http_status=last_http,
        rows_fetched=len(solicitations),
        rows_open=rows_open,
        rows_new_delta=rows_open,
        watermark_before=src.watermark_cursor,
        watermark_after=wm,
        error_detail=err_msg,
    )
    print(f"[rollup:ga_gpr] status={status} total={len(solicitations):,} open={rows_open:,}", flush=True)
    return solicitations, [receipt]


_SCBO_CATEGORIES: tuple[tuple[str, str], ...] = (
    ("2", "Architectural/Engineering"),
    ("3", "Construction"),
    ("4", "Consultant/Professional"),
    ("5", "Environmental Remediation"),
    ("6", "Equipment"),
    ("7", "Information Technology"),
    ("8", "Maintenance/Repair"),
    ("9", "Minor Construction ($10,000 - $100,000)"),
    ("11", "Services"),
    ("12", "Supplies"),
)

_SCBO_FIELD_RE = re.compile(
    r"Project Name:\s*(?P<title>.*?)\s*Agency/Owner:\s*(?P<agency>.*?)\s*Ad Publish Date:\s*(?P<pub>.*?)\s*"
    r"(?:Project Number:\s*(?P<pnum>.*?)\s*)?"
    r"(?:# of Bid Copies:.*?)?"
    r"(?:Bid/Submittal Date\s*&\s*Time:\s*(?P<due>.*?)\s*)?"
    r"(?:Project Location:\s*(?P<loc>.*?)\s*)?"
    r"(?:Project Delivery Method:\s*(?P<deliv>.*?)\s*)?"
    r"(?:Construction Cost Range:\s*(?P<cost>.*?)\s*)?"
    r"(?:Agency Project Coordinator:\s*(?P<coord>.*?)\s*)?"
    r"(?:Email:\s*(?P<email>\S+)\s*)?"
    r"(?:Telephone:\s*(?P<phone>[0-9() .-]{7,25})\s*)?"
    r"Description:\s*(?P<desc>.*?)(?=Project Name:|Solicitation Number:|$)",
    re.S | re.I,
)

_SCBO_GEN_RE = re.compile(
    r"(?:Description/Title|Title|Solicitation Description):\s*(?P<title>.*?)\s*"
    r"(?:Agency|Purchasing Agency|Agency/Owner):\s*(?P<agency>.*?)\s*"
    r"(?:Solicitation Number|Bid Number|Project Number):\s*(?P<pnum>.*?)\s*"
    r"(?:Delivery Point|Location):\s*(?P<loc>.*?)\s*"
    r"(?:Submit Offer By|Submission Ending Date/Time|Bid/Submittal Date & Time):\s*(?P<due>.*?)\s*"
    r"(?:Direct Inquiries To|Buyer|Coordinator):\s*(?P<coord>.*?)"
    r"(?=Description/Title:|Project Name:|$)",
    re.S | re.I,
)


def _recent_weekdays(n_days: int = 8) -> list[dt.date]:
    today = _now_utc().date()
    days: list[dt.date] = []
    cur = today
    while len(days) < n_days:
        if cur.weekday() < 5 and not (cur.month == 12 and cur.day == 25) and not (cur.month == 1 and cur.day == 1):
            days.append(cur)
        cur -= dt.timedelta(days=1)
    return days


def _ingest_sc_scbo(src: SourceSpec) -> tuple[list[dict[str, Any]], list[SourceRunReceipt]]:
    """Fetch recent daily issues across all SCBO categories (state + county + city + water/sewer districts)."""
    t0 = _now_utc()
    now_iso = t0.isoformat()
    today_iso = t0.strftime("%Y-%m-%d")
    solicitations: list[dict[str, Any]] = []
    seen_uids: set[str] = set()
    gov = RateGovernor(host="scbo.sc.gov", max_rate=1.5, warmup_rate=1.0, warmup_requests=20, breaker_sleep_s=10.0)
    sess = requests.Session()
    sess.headers.update({"User-Agent": BROWSER_UA})

    status = "ok"
    last_http: int | None = None
    err_msg: str | None = None
    rows_open = 0

    try:
        for d in _recent_weekdays(7):
            date_tok = d.strftime("%m-%d-%Y")
            for cat_id, cat_label in _SCBO_CATEGORIES:
                resp = governed_call(
                    gov,
                    lambda _cid=cat_id, _dt=date_tok: sess.post(
                        "https://scbo.sc.gov/online-edition",
                        data={"category": f"{_cid}-{_dt}"},
                        timeout=20,
                    ),
                )
                last_http = resp.status_code
                if resp.status_code >= 400:
                    continue
                plain = strip_html(resp.text[9000:], max_len=350_000) or ""
                if len(plain) < 200:
                    continue

                matches = list(_SCBO_FIELD_RE.finditer(plain)) + list(_SCBO_GEN_RE.finditer(plain))
                for idx, m in enumerate(matches):
                    gd = m.groupdict()
                    title = (gd.get("title") or "").strip(" |")[:450]
                    agency = (gd.get("agency") or "").strip(" |")[:240]
                    if not title or not agency or len(title) < 4:
                        continue
                    pnum = (gd.get("pnum") or f"SCBO-{date_tok}-{cat_id}-{idx}").strip(" |")[:100]
                    uid = f"{src.source_uid}:{py_name_norm(agency) or 'SC'}:{re.sub(r'[^A-Za-z0-9_-]', '', pnum) or idx}"
                    if uid in seen_uids:
                        continue
                    seen_uids.add(uid)

                    due_raw = (gd.get("due") or "").split("-")[0].strip()
                    due_dt = parse_iso_date(due_raw)
                    due_ts = parse_iso_timestamptz(due_raw)
                    pub_dt = parse_iso_date(gd.get("pub")) or d.strftime("%Y-%m-%d")
                    cost_raw = (gd.get("cost") or "").strip()
                    est_min, est_max, est_disp = parse_money_range(cost_raw)
                    desc = (gd.get("desc") or title).strip()[:3500]
                    loc = (gd.get("loc") or "").strip()[:160] or None

                    al = agency.lower()
                    if any(k in al for k in ("water", "sewer", "utility", "airport", "port", "transit", "authority", "district")):
                        jlevel = "special_district" if "school" not in al else "education"
                    elif "county" in al:
                        jlevel = "county"
                    elif any(k in al for k in ("city of", "town of")):
                        jlevel = "municipal"
                    elif any(k in al for k in ("university", "college", "school", "technical")):
                        jlevel = "education"
                    else:
                        jlevel = "state_agency"

                    atype = "water_sewer" if ("water" in al or "sewer" in al) else "general_government"
                    is_open = not due_dt or due_dt >= today_iso
                    if is_open:
                        rows_open += 1

                    sector = classify_broad_sector(
                        title=title,
                        description=desc,
                        native_category=cat_label,
                        authority_type=atype,
                    )
                    solicitations.append(
                        {
                            "solicitation_uid": uid,
                            "dedup_cluster_key": compute_dedup_cluster_key(
                                state="SC",
                                buyer_name=agency,
                                solicitation_number=pnum,
                                title=title,
                                due_or_letting_date=due_dt or pub_dt,
                            ),
                            "source_uid": src.source_uid,
                            "adapter_family": "state_rollup",
                            "solicitation_number": pnum,
                            "project_or_contract_id": pnum,
                            "source_url": "https://scbo.sc.gov/online-edition",
                            "buyer_name": agency,
                            "normalized_buyer_name": py_name_norm(agency),
                            "buyer_department": None,
                            "jurisdiction_level": jlevel,
                            "authority_type": atype,
                            "state": "SC",
                            "county": None,
                            "county_fips": None,
                            "city": loc,
                            "zip_code": None,
                            "dot_district": None,
                            "route_or_location": loc,
                            "status": "open" if is_open else "closed",
                            "notice_type": "invitation_to_bid",
                            "posted_date": pub_dt,
                            "response_deadline": due_ts,
                            "letting_date": due_dt if sector == "construction_civil" else None,
                            "pre_bid_at": None,
                            "pre_bid_mandatory": None,
                            "naics_code": None,
                            "nigp_codes": None,
                            "unspsc_codes": None,
                            "native_category_raw": cat_label,
                            "prequalification_classes": strip_html(gd.get("deliv"), max_len=120),
                            "broad_sector": sector,
                            "title": title,
                            "description_excerpt": desc,
                            "estimate_min": est_min,
                            "estimate_max": est_max,
                            "estimate_display": est_disp if est_disp and est_disp.lower() != "n/a" else None,
                            "dbe_goal_pct": None,
                            "set_aside_or_goal_label": None,
                            "working_days_or_duration": None,
                            "contact_name": strip_html(gd.get("coord"), max_len=160),
                            "contact_email": strip_html(gd.get("email"), max_len=160),
                            "contact_phone": strip_html(gd.get("phone"), max_len=60),
                            "has_pay_items": False,
                            "has_planholders": False,
                            "attachment_urls_json": None,
                            "raw_json": safe_json_dumps(gd),
                            "first_seen_at": now_iso,
                            "ingested_at": now_iso,
                        }
                    )
    except Exception as exc:  # noqa: BLE001
        status = "http_error"
        err_msg = f"{type(exc).__name__}: {exc}"

    receipt = SourceRunReceipt(
        source_uid=src.source_uid,
        started_at=t0,
        completed_at=_now_utc(),
        status=status,
        http_status=last_http,
        rows_fetched=len(solicitations),
        rows_open=rows_open,
        rows_new_delta=rows_open,
        watermark_before=src.watermark_cursor,
        watermark_after=f"scbo:{today_iso}:{len(solicitations)}",
        error_detail=err_msg,
    )
    print(f"[rollup:sc_scbo] status={status} total={len(solicitations):,} open={rows_open:,}", flush=True)
    return solicitations, [receipt]


def _ingest_va_eva(src: SourceSpec) -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[SourceRunReceipt]]:
    """Ingest Virginia eVA open opportunities (via Solr JSON API with graceful fallback to official
    Virginia Open Data Portal CKAN current-year eVA procurement CSV)."""
    t0 = _now_utc()
    now_iso = t0.isoformat()
    solicitations: list[dict[str, Any]] = []
    bidders: list[dict[str, Any]] = []
    last_http: int | None = None
    err_msg: str | None = None
    status = "ok"
    rows_open = 0

    sess = requests.Session()
    sess.headers.update(
        {
            "User-Agent": BROWSER_UA,
            "Referer": "https://mvendor.cgieva.com/Vendor/public/AllOpportunities.jsp",
        }
    )

    # Attempt 1: Virginia VBO public Solr JSON cursor feed (all 500+ open solicitations)
    try:
        sess.get("https://mvendor.cgieva.com/Vendor/public/AllOpportunities.jsp", timeout=15)
        cursor = "*"
        gov = RateGovernor(host="mvendor.cgieva.com", max_rate=1.0, warmup_rate=0.8, warmup_requests=15, breaker_sleep_s=5.0)
        for _ in range(15):
            q = (
                f'q=*:*&fq=status:"Open"&rows=100&wt=json'
                f"&sort=pubdate%20desc,id%20desc&cursorMark={cursor}&facet=true&facet.limit=5"
            )
            r = governed_call(
                gov,
                lambda _q=q: sess.get(
                    "https://mvendor.cgieva.com/Vendor/public/solrconnect.jsp?" + _q,
                    headers={"Content-Type": "application/x-www-form-urlencoded"},
                    timeout=20,
                ),
            )
            last_http = r.status_code
            if r.status_code != 200 or not r.text.strip().startswith("{"):
                break
            body = r.json()
            docs = (body.get("response") or {}).get("docs") or []
            if not docs:
                break
            for doc in docs:
                doc_id = str(doc.get("id") or doc.get("externalid") or "").strip()
                title = strip_html(doc.get("shortdesc") or doc.get("title") or doc.get("description"), max_len=500)
                if not doc_id or not title:
                    continue
                agency = strip_html(doc.get("agencyname"), max_len=250) or src.agency_name
                al = agency.lower()
                jlevel = (
                    "special_district"
                    if any(k in al for k in ("sanitation", "water", "authority", "transit", "airport", "port"))
                    else ("county" if "county" in al else ("municipal" if "city of" in al or "town of" in al else "state_agency"))
                )
                atype = "water_sewer" if ("sanitation" in al or "water" in al) else "general_government"
                cat = strip_html(doc.get("category") or doc.get("doccddesc"), max_len=200)
                pub_dt = parse_iso_date(doc.get("pubdate"))
                close_ts = parse_iso_timestamptz(doc.get("closedate"))
                close_dt = parse_iso_date(doc.get("closedate"))
                sector = classify_broad_sector(title=title, native_category=cat, authority_type=atype)
                rows_open += 1
                solicitations.append(
                    {
                        "solicitation_uid": f"{src.source_uid}:{doc_id}",
                        "dedup_cluster_key": compute_dedup_cluster_key(
                            state="VA",
                            buyer_name=agency,
                            solicitation_number=doc_id,
                            title=title,
                            due_or_letting_date=close_dt,
                        ),
                        "source_uid": src.source_uid,
                        "adapter_family": "state_rollup",
                        "solicitation_number": str(doc.get("externalid") or doc_id),
                        "project_or_contract_id": doc_id,
                        "source_url": "https://mvendor.cgieva.com/Vendor/public/AllOpportunities.jsp",
                        "buyer_name": agency,
                        "normalized_buyer_name": py_name_norm(agency),
                        "buyer_department": str(doc.get("deptcd") or "") or None,
                        "jurisdiction_level": jlevel,
                        "authority_type": atype,
                        "state": "VA",
                        "county": None,
                        "county_fips": None,
                        "city": strip_html(doc.get("worklocation"), max_len=120),
                        "zip_code": None,
                        "dot_district": None,
                        "route_or_location": strip_html(doc.get("worklocation"), max_len=200),
                        "status": "open",
                        "notice_type": strip_html(doc.get("doccddesc") or doc.get("doccd") or "solicitation", max_len=80) or "solicitation",
                        "posted_date": pub_dt,
                        "response_deadline": close_ts,
                        "letting_date": close_dt if sector == "construction_civil" else None,
                        "pre_bid_at": None,
                        "pre_bid_mandatory": None,
                        "naics_code": None,
                        "nigp_codes": strip_html(doc.get("commoditycode"), max_len=120),
                        "unspsc_codes": None,
                        "native_category_raw": cat,
                        "prequalification_classes": None,
                        "broad_sector": sector,
                        "title": title,
                        "description_excerpt": strip_html(doc.get("longdesc") or title, max_len=4000),
                        "estimate_min": None,
                        "estimate_max": None,
                        "estimate_display": None,
                        "dbe_goal_pct": None,
                        "set_aside_or_goal_label": strip_html(doc.get("setasideshortdesc"), max_len=120),
                        "working_days_or_duration": None,
                        "contact_name": strip_html(doc.get("buyername"), max_len=160),
                        "contact_email": strip_html(doc.get("buyeremail"), max_len=160),
                        "contact_phone": strip_html(doc.get("buyerphone"), max_len=60),
                        "has_pay_items": False,
                        "has_planholders": False,
                        "attachment_urls_json": None,
                        "raw_json": safe_json_dumps(doc),
                        "first_seen_at": now_iso,
                        "ingested_at": now_iso,
                    }
                )
            next_c = body.get("nextCursorMark")
            if not next_c or next_c == cursor:
                break
            cursor = next_c
    except Exception as exc:  # noqa: BLE001
        print(f"[rollup:va_eva] Solr direct skipped ({exc}); checking data.virginia.gov CKAN feed.", flush=True)

    # Fallback / Enrichment: Official Virginia Open Data Portal CKAN current-FY eVA CSV stream
    if not solicitations:
        status = "maintenance"
        err_msg = "mvendor.cgieva.com VBO Solr unavailable (maintenance window); loaded CKAN eVA contract stream"
        try:
            ckan = requests.get(
                "https://data.virginia.gov/api/3/action/package_search",
                params={"q": "eVA Procurement Data 2027", "rows": "3"},
                headers={"User-Agent": BROWSER_UA},
                timeout=20,
            )
            last_http = ckan.status_code
            csv_url = None
            if ckan.status_code == 200:
                for pkg in (ckan.json().get("result") or {}).get("results") or []:
                    for res in pkg.get("resources") or []:
                        u = str(res.get("url") or "")
                        if u.endswith(".csv") and "dictionary" not in u.lower():
                            csv_url = u
                            break
                    if csv_url:
                        break
            if csv_url:
                with requests.get(csv_url, headers={"User-Agent": BROWSER_UA}, stream=True, timeout=(15, 120)) as r_csv:
                    last_http = r_csv.status_code
                    r_csv.raise_for_status()
                    line_iter = (line.decode("utf-8", "replace") for line in r_csv.iter_lines() if line)
                    reader = csv.DictReader(line_iter)
                    seen_orders: set[str] = set()
                    for idx, row in enumerate(reader):
                        if len(seen_orders) >= 8_000 or idx >= 60_000:
                            break
                        ord_no = (row.get("Order_#") or row.get("Contract_Number") or "").strip()
                        title = strip_html(row.get("Item_Description") or row.get("NIGP_Description"), max_len=500)
                        if not ord_no or not title or ord_no in seen_orders:
                            continue
                        seen_orders.add(ord_no)
                        agency = strip_html(row.get("Entity_Description"), max_len=250) or src.agency_name
                        nigp = (row.get("NIGP_#") or "").strip() or None
                        nigp_desc = strip_html(row.get("NIGP_Description") or row.get("PO_Category_Description"), max_len=200)
                        amt_min, amt_max, amt_disp = parse_money_range(row.get("Line_Total"))
                        ord_dt = parse_iso_date(row.get("Ordered_Date") or row.get("Requisition_Submitted_Date"))
                        vendor = strip_html(row.get("Vendor_Name") or row.get("Vendor"), max_len=250)
                        sol_uid = f"{src.source_uid}:po:{ord_no}"
                        sector = classify_broad_sector(
                            title=title,
                            native_category=nigp_desc,
                            nigp_codes=nigp,
                        )
                        solicitations.append(
                            {
                                "solicitation_uid": sol_uid,
                                "dedup_cluster_key": compute_dedup_cluster_key(
                                    state="VA",
                                    buyer_name=agency,
                                    solicitation_number=ord_no,
                                    title=title,
                                    due_or_letting_date=ord_dt,
                                ),
                                "source_uid": src.source_uid,
                                "adapter_family": "state_rollup",
                                "solicitation_number": ord_no,
                                "project_or_contract_id": (row.get("Contract_Number") or ord_no).strip(),
                                "source_url": csv_url,
                                "buyer_name": agency,
                                "normalized_buyer_name": py_name_norm(agency),
                                "buyer_department": (row.get("Entity_Code") or "").strip() or None,
                                "jurisdiction_level": "state_agency",
                                "authority_type": "general_government",
                                "state": "VA",
                                "county": None,
                                "county_fips": None,
                                "city": strip_html(row.get("Shipping_City"), max_len=120),
                                "zip_code": (row.get("Shipping_Postal") or "").strip()[:10] or None,
                                "dot_district": None,
                                "route_or_location": None,
                                "status": "awarded" if vendor else "closed",
                                "notice_type": strip_html(row.get("Procurement_Transaction_Desc") or "purchase_order", max_len=80) or "purchase_order",
                                "posted_date": ord_dt,
                                "response_deadline": None,
                                "letting_date": None,
                                "pre_bid_at": None,
                                "pre_bid_mandatory": None,
                                "naics_code": None,
                                "nigp_codes": nigp,
                                "unspsc_codes": None,
                                "native_category_raw": nigp_desc,
                                "prequalification_classes": None,
                                "broad_sector": sector,
                                "title": title,
                                "description_excerpt": f"{title} | {nigp_desc or ''}".strip(" |"),
                                "estimate_min": amt_min,
                                "estimate_max": amt_max,
                                "estimate_display": amt_disp,
                                "dbe_goal_pct": None,
                                "set_aside_or_goal_label": "SWaM Small" if row.get("SWAM_Small") == "Y" else None,
                                "working_days_or_duration": None,
                                "contact_name": None,
                                "contact_email": None,
                                "contact_phone": None,
                                "has_pay_items": False,
                                "has_planholders": bool(vendor),
                                "attachment_urls_json": None,
                                "raw_json": safe_json_dumps(row, max_len=4000),
                                "first_seen_at": now_iso,
                                "ingested_at": now_iso,
                            }
                        )
                        if vendor:
                            bidders.append(
                                {
                                    "record_uid": f"{sol_uid}:awardee:{py_name_norm(vendor) or idx}",
                                    "solicitation_uid": sol_uid,
                                    "source_uid": src.source_uid,
                                    "state": "VA",
                                    "record_kind": "awardee",
                                    "company_name": vendor,
                                    "normalized_company_name": py_name_norm(vendor),
                                    "native_vendor_id": (row.get("eVA_ID") or "").strip() or None,
                                    "dbe_or_cert_flag": "SWaM" if row.get("SWAM_Small") == "Y" else None,
                                    "company_city": None,
                                    "company_state": None,
                                    "company_phone": None,
                                    "contact_name": None,
                                    "contact_email": None,
                                    "bid_amount": amt_max,
                                    "engineer_estimate": None,
                                    "pct_over_under_estimate": None,
                                    "bid_rank": 1,
                                    "is_apparent_low_or_winner": True,
                                    "event_date": ord_dt,
                                    "raw_json": None,
                                    "ingested_at": now_iso,
                                }
                            )
        except Exception as exc:  # noqa: BLE001
            status = "http_error"
            err_msg = f"{type(exc).__name__}: {exc}"

    receipt = SourceRunReceipt(
        source_uid=src.source_uid,
        started_at=t0,
        completed_at=_now_utc(),
        status=status,
        http_status=last_http,
        rows_fetched=len(solicitations),
        rows_open=rows_open,
        rows_new_delta=len(solicitations),
        bidders_rows=len(bidders),
        watermark_before=src.watermark_cursor,
        watermark_after=f"va_eva:{_now_utc().strftime('%Y-%m-%d')}:{len(solicitations)}",
        error_detail=err_msg,
    )
    print(f"[rollup:va_eva] status={status} total={len(solicitations):,} open={rows_open:,} bidders={len(bidders):,}", flush=True)
    return solicitations, bidders, [receipt]


def _ingest_spa_state_portals_playwright(
    tx_src: SourceSpec | None,
    ca_src: SourceSpec | None,
) -> tuple[list[dict[str, Any]], list[SourceRunReceipt]]:
    """Render standard HTTP-200 client-side SPAs (Texas ESBD & California Cal eProcure) via Playwright
    to extract public solicitation rows without bypassing any bot gates."""
    solicitations: list[dict[str, Any]] = []
    receipts: list[SourceRunReceipt] = []
    if not tx_src and not ca_src:
        return solicitations, receipts

    now_iso = _now_utc().isoformat()
    today_iso = _now_utc().strftime("%Y-%m-%d")

    try:
        from playwright.sync_api import sync_playwright
    except ImportError:
        # Clean fallback when executed locally outside the Playwright-enabled Modal worker image
        for s in (tx_src, ca_src):
            if s:
                t0 = _now_utc()
                receipts.append(
                    SourceRunReceipt(
                        source_uid=s.source_uid,
                        started_at=t0,
                        completed_at=_now_utc(),
                        status="parse_error",
                        error_detail="playwright package not installed in local runtime; executes in Modal container",
                    )
                )
        return solicitations, receipts

    with sync_playwright() as pw:
        browser = pw.chromium.launch(headless=True)
        context = browser.new_context(user_agent=BROWSER_UA)

        # 1. Texas ESBD (https://www.txsmartbuy.gov/esbd)
        if tx_src:
            t0 = _now_utc()
            tx_rows_open = 0
            tx_fetched = 0
            tx_status = "ok"
            tx_http: int | None = None
            tx_err: str | None = None
            captured_json: list[dict[str, Any]] = []
            page = context.new_page()

            def _on_tx_resp(resp):
                try:
                    if "esbd" in resp.url.lower() and resp.status == 200:
                        ct = (resp.headers.get("content-type") or "").lower()
                        if "json" in ct:
                            data = resp.json()
                            if isinstance(data, dict):
                                captured_json.append(data)
                except Exception:  # noqa: BLE001
                    pass

            page.on("response", _on_tx_resp)
            try:
                nav = page.goto("https://www.txsmartbuy.gov/esbd", wait_until="networkidle", timeout=35_000)
                tx_http = nav.status if nav else None
                html_content = page.content()
                if _is_bot_challenge_html(html_content):
                    tx_status = "blocked_waf"
                    tx_err = "Bot challenge detected on txsmartbuy.gov/esbd; halted fail-closed"
                else:
                    page.wait_for_timeout(2000)
                    # Extract either from intercepted ESBD.Service.ss JSON or rendered ESBD rows
                    for payload in captured_json:
                        lines = payload.get("lines") or payload.get("records") or payload.get("data") or []
                        if isinstance(lines, list):
                            for item in lines:
                                if not isinstance(item, dict):
                                    continue
                                sol_id = str(item.get("solicitationId") or item.get("internalid") or item.get("id") or "").strip()
                                ttl = strip_html(item.get("title") or item.get("name"), max_len=500)
                                if not sol_id or not ttl:
                                    continue
                                tx_fetched += 1
                                tx_rows_open += 1
                                buyer = strip_html(item.get("agencyName") or item.get("agency"), max_len=250) or tx_src.agency_name
                                due_dt = parse_iso_date(item.get("responseDue") or item.get("endDate") or item.get("closingDate"))
                                post_dt = parse_iso_date(item.get("postingDate") or item.get("startDate"))
                                sector = classify_broad_sector(title=ttl)
                                solicitations.append(
                                    {
                                        "solicitation_uid": f"{tx_src.source_uid}:{sol_id}",
                                        "dedup_cluster_key": compute_dedup_cluster_key(
                                            state="TX",
                                            buyer_name=buyer,
                                            solicitation_number=sol_id,
                                            title=ttl,
                                            due_or_letting_date=due_dt,
                                        ),
                                        "source_uid": tx_src.source_uid,
                                        "adapter_family": "state_rollup",
                                        "solicitation_number": sol_id,
                                        "project_or_contract_id": sol_id,
                                        "source_url": f"https://www.txsmartbuy.gov/esbd/{sol_id}",
                                        "buyer_name": buyer,
                                        "normalized_buyer_name": py_name_norm(buyer),
                                        "buyer_department": str(item.get("agencyNumber") or "") or None,
                                        "jurisdiction_level": "state_agency",
                                        "authority_type": "general_government",
                                        "state": "TX",
                                        "county": None,
                                        "county_fips": None,
                                        "city": None,
                                        "zip_code": None,
                                        "dot_district": None,
                                        "route_or_location": None,
                                        "status": "open",
                                        "notice_type": "solicitation",
                                        "posted_date": post_dt,
                                        "response_deadline": parse_iso_timestamptz(due_dt),
                                        "letting_date": due_dt if sector == "construction_civil" else None,
                                        "pre_bid_at": None,
                                        "pre_bid_mandatory": None,
                                        "naics_code": None,
                                        "nigp_codes": strip_html(item.get("nigp"), max_len=120),
                                        "unspsc_codes": None,
                                        "native_category_raw": None,
                                        "prequalification_classes": None,
                                        "broad_sector": sector,
                                        "title": ttl,
                                        "description_excerpt": strip_html(item.get("description") or ttl, max_len=4000),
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
                                        "raw_json": safe_json_dumps(item),
                                        "first_seen_at": now_iso,
                                        "ingested_at": now_iso,
                                    }
                                )

                    if tx_fetched == 0:
                        # Parse rendered DOM cards on /esbd
                        dom_items = page.evaluate(
                            """() => {
                                const out = [];
                                document.querySelectorAll('.esbd-result-row, [data-solicitation], a[href*="/esbd/"]').forEach((el) => {
                                    const href = el.getAttribute('href') || (el.querySelector('a[href*="/esbd/"]') || {}).href || '';
                                    const m = href.match(/\\/esbd\\/([A-Za-z0-9_-]+)/);
                                    if (!m || m[1] === 'grants') return;
                                    const row = el.closest('.esbd-result-row, tr, div.row, li') || el;
                                    out.push({
                                        id: m[1],
                                        title: (el.textContent || '').trim(),
                                        text: (row.innerText || '').trim()
                                    });
                                });
                                return out;
                            }"""
                        )
                        seen_tx: set[str] = set()
                        for di in dom_items or []:
                            sid = str(di.get("id") or "").strip()
                            ttl = strip_html(di.get("title"), max_len=450)
                            if not sid or not ttl or sid in seen_tx or len(ttl) < 4:
                                continue
                            seen_tx.add(sid)
                            raw_txt = strip_html(di.get("text"), max_len=1500) or ttl
                            m_ag = re.search(r"Agency(?:\s*Name)?:\s*([^\n|]+)", raw_txt, re.I)
                            m_due = re.search(r"(?:Response Due|Due Date|Closing Date):\s*([0-9/\-]+)", raw_txt, re.I)
                            buyer = strip_html(m_ag.group(1), max_len=240) if m_ag else tx_src.agency_name
                            due_dt = parse_iso_date(m_due.group(1)) if m_due else None
                            sector = classify_broad_sector(title=ttl, description=raw_txt)
                            tx_fetched += 1
                            tx_rows_open += 1
                            solicitations.append(
                                {
                                    "solicitation_uid": f"{tx_src.source_uid}:{sid}",
                                    "dedup_cluster_key": compute_dedup_cluster_key(
                                        state="TX",
                                        buyer_name=buyer,
                                        solicitation_number=sid,
                                        title=ttl,
                                        due_or_letting_date=due_dt,
                                    ),
                                    "source_uid": tx_src.source_uid,
                                    "adapter_family": "state_rollup",
                                    "solicitation_number": sid,
                                    "project_or_contract_id": sid,
                                    "source_url": f"https://www.txsmartbuy.gov/esbd/{sid}",
                                    "buyer_name": buyer,
                                    "normalized_buyer_name": py_name_norm(buyer),
                                    "buyer_department": None,
                                    "jurisdiction_level": "state_agency",
                                    "authority_type": "general_government",
                                    "state": "TX",
                                    "county": None,
                                    "county_fips": None,
                                    "city": None,
                                    "zip_code": None,
                                    "dot_district": None,
                                    "route_or_location": None,
                                    "status": "open",
                                    "notice_type": "solicitation",
                                    "posted_date": today_iso,
                                    "response_deadline": parse_iso_timestamptz(due_dt),
                                    "letting_date": due_dt if sector == "construction_civil" else None,
                                    "pre_bid_at": None,
                                    "pre_bid_mandatory": None,
                                    "naics_code": None,
                                    "nigp_codes": None,
                                    "unspsc_codes": None,
                                    "native_category_raw": None,
                                    "prequalification_classes": None,
                                    "broad_sector": sector,
                                    "title": ttl,
                                    "description_excerpt": raw_txt,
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
                                    "raw_json": safe_json_dumps(di),
                                    "first_seen_at": now_iso,
                                    "ingested_at": now_iso,
                                }
                            )
            except Exception as exc:  # noqa: BLE001
                tx_status = "http_error"
                tx_err = f"{type(exc).__name__}: {exc}"
            finally:
                page.close()

            receipts.append(
                SourceRunReceipt(
                    source_uid=tx_src.source_uid,
                    started_at=t0,
                    completed_at=_now_utc(),
                    status=tx_status,
                    http_status=tx_http,
                    rows_fetched=tx_fetched,
                    rows_open=tx_rows_open,
                    rows_new_delta=tx_rows_open,
                    watermark_before=tx_src.watermark_cursor,
                    watermark_after=f"tx_esbd:{today_iso}:{tx_rows_open}",
                    error_detail=tx_err,
                )
            )
            print(f"[rollup:tx_esbd] status={tx_status} rows={tx_fetched:,}", flush=True)

        # 2. California Cal eProcure (https://caleprocure.ca.gov/pages/Events-BS3/event-search.aspx)
        if ca_src:
            t1 = _now_utc()
            ca_fetched = 0
            ca_open = 0
            ca_status = "ok"
            ca_http: int | None = None
            ca_err: str | None = None
            page = context.new_page()
            try:
                nav = page.goto(
                    "https://caleprocure.ca.gov/pages/Events-BS3/event-search.aspx",
                    wait_until="networkidle",
                    timeout=40_000,
                )
                ca_http = nav.status if nav else None
                html_content = page.content()
                if _is_bot_challenge_html(html_content):
                    ca_status = "blocked_waf"
                    ca_err = "Bot challenge detected on caleprocure.ca.gov; halted fail-closed"
                else:
                    page.wait_for_timeout(3000)
                    tr_rows = page.evaluate(
                        """() => {
                            const rows = [];
                            document.querySelectorAll('table tbody tr').forEach((tr) => {
                                const cells = Array.from(tr.querySelectorAll('td')).map(td => (td.innerText || '').trim());
                                if (cells.length >= 4) rows.push(cells);
                            });
                            return rows;
                        }"""
                    )
                    for idx, cells in enumerate(tr_rows or []):
                        ev_id = cells[0] or f"ca_{idx}"
                        ev_name = cells[1] if len(cells) > 1 else ""
                        dept = cells[2] if len(cells) > 2 else ""
                        end_raw = cells[3] if len(cells) > 3 else ""
                        st_txt = cells[4] if len(cells) > 4 else "Posted"
                        if not ev_name or "no events found" in ev_name.lower():
                            continue
                        ca_fetched += 1
                        is_open = "post" in st_txt.lower() or "open" in st_txt.lower() or not st_txt
                        if is_open:
                            ca_open += 1
                        due_dt = parse_iso_date(end_raw)
                        due_ts = parse_iso_timestamptz(end_raw)
                        buyer = dept or ca_src.agency_name
                        jlevel = "state_dot" if "transportation" in buyer.lower() or "caltrans" in buyer.lower() else "state_agency"
                        atype = "highway_dot" if jlevel == "state_dot" else "general_government"
                        sector = classify_broad_sector(title=ev_name, authority_type=atype)
                        solicitations.append(
                            {
                                "solicitation_uid": f"{ca_src.source_uid}:{ev_id}",
                                "dedup_cluster_key": compute_dedup_cluster_key(
                                    state="CA",
                                    buyer_name=buyer,
                                    solicitation_number=ev_id,
                                    title=ev_name,
                                    due_or_letting_date=due_dt,
                                ),
                                "source_uid": ca_src.source_uid,
                                "adapter_family": "state_rollup",
                                "solicitation_number": ev_id,
                                "project_or_contract_id": ev_id,
                                "source_url": "https://caleprocure.ca.gov/pages/Events-BS3/event-search.aspx",
                                "buyer_name": buyer,
                                "normalized_buyer_name": py_name_norm(buyer),
                                "buyer_department": dept or None,
                                "jurisdiction_level": jlevel,
                                "authority_type": atype,
                                "state": "CA",
                                "county": None,
                                "county_fips": None,
                                "city": None,
                                "zip_code": None,
                                "dot_district": None,
                                "route_or_location": None,
                                "status": "open" if is_open else "closed",
                                "notice_type": "solicitation",
                                "posted_date": None,
                                "response_deadline": due_ts,
                                "letting_date": due_dt if sector == "construction_civil" else None,
                                "pre_bid_at": None,
                                "pre_bid_mandatory": None,
                                "naics_code": None,
                                "nigp_codes": None,
                                "unspsc_codes": None,
                                "native_category_raw": None,
                                "prequalification_classes": None,
                                "broad_sector": sector,
                                "title": ev_name[:500],
                                "description_excerpt": f"{ev_name} | {dept}".strip(" |"),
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
                                "raw_json": safe_json_dumps({"cells": cells}),
                                "first_seen_at": now_iso,
                                "ingested_at": now_iso,
                            }
                        )
            except Exception as exc:  # noqa: BLE001
                ca_status = "http_error"
                ca_err = f"{type(exc).__name__}: {exc}"
            finally:
                page.close()

            receipts.append(
                SourceRunReceipt(
                    source_uid=ca_src.source_uid,
                    started_at=t1,
                    completed_at=_now_utc(),
                    status=ca_status,
                    http_status=ca_http,
                    rows_fetched=ca_fetched,
                    rows_open=ca_open,
                    rows_new_delta=ca_open,
                    watermark_before=ca_src.watermark_cursor,
                    watermark_after=f"ca_caleprocure:{today_iso}:{ca_open}",
                    error_detail=ca_err,
                )
            )
            print(f"[rollup:ca_caleprocure] status={ca_status} rows={ca_fetched:,}", flush=True)

        browser.close()

    return solicitations, receipts


def ingest_state_rollup_sources(
    sources: list[SourceSpec],
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[SourceRunReceipt]]:
    """Run all configured Phase 1 + Phase 2 State Roll-Up Portal adapters (17 state portals)."""
    from pipelines.sled_procurement.phase2_state_rollups import ingest_phase2_state_rollups

    solicitations: list[dict[str, Any]] = []
    bidders: list[dict[str, Any]] = []
    receipts: list[SourceRunReceipt] = []

    by_uid = {s.source_uid: s for s in sources}

    if "state:ga_gpr" in by_uid:
        s_rows, recs = _ingest_georgia_gpr(by_uid["state:ga_gpr"])
        solicitations.extend(s_rows)
        receipts.extend(recs)

    if "state:sc_scbo" in by_uid:
        s_rows, recs = _ingest_sc_scbo(by_uid["state:sc_scbo"])
        solicitations.extend(s_rows)
        receipts.extend(recs)

    if "state:ut_bonfire" in by_uid:
        s_rows, recs = ingest_bonfire_sources([by_uid["state:ut_bonfire"]], include_past=True)
        solicitations.extend(s_rows)
        receipts.extend(recs)

    if "state:va_eva" in by_uid:
        s_rows, b_rows, recs = _ingest_va_eva(by_uid["state:va_eva"])
        solicitations.extend(s_rows)
        bidders.extend(b_rows)
        receipts.extend(recs)

    tx_src = by_uid.get("state:tx_esbd")
    ca_src = by_uid.get("state:ca_caleprocure")
    if tx_src or ca_src:
        s_rows, recs = _ingest_spa_state_portals_playwright(tx_src, ca_src)
        solicitations.extend(s_rows)
        receipts.extend(recs)

    p2_sols, p2_recs = ingest_phase2_state_rollups(by_uid)
    solicitations.extend(p2_sols)
    receipts.extend(p2_recs)

    from pipelines.sled_procurement.phase4_erp_and_states import ingest_phase4_state_erps

    p4_sols, p4_recs = ingest_phase4_state_erps(by_uid)
    solicitations.extend(p4_sols)
    receipts.extend(p4_recs)

    return solicitations, bidders, receipts
