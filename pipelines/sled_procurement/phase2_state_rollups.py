"""Phase 2 State Roll-Up Procurement Portal adapters (11 portals -> 17 total state roll-ups).

Covers:
  1. `state:ny_nyscr`      — New York State Contract Reporter (`nyscr.ny.gov/Ads/Search`)
  2. `state:wa_webs`       — Washington WEBS (`pr-webs-vendor.des.wa.gov/BidCalendar.aspx`)
  3. `state:ma_commbuys`   — Massachusetts COMMBUYS (Periscope BuySpeed)
  4. `state:nj_njstart`    — New Jersey NJSTART (Periscope BuySpeed)
  5. `state:il_bidbuy`     — Illinois BidBuy (Periscope BuySpeed)
  6. `state:nv_nevp`       — NevadaEPro (Periscope BuySpeed)
  7. `state:or_oregonbuys` — OregonBuys (Periscope BuySpeed)
  8. `state:md_emma`       — Maryland eMMA (Playwright HTTP-200 public browse)
  9. `state:nc_evp`        — North Carolina eVP (Playwright HTTP-200 PowerPages entitygrid)
 10. `state:fl_vip`        — Florida MyFloridaMarketPlace VIP (Playwright HTTP-200 SPA)
 11. `state:hi_hands`      — Hawaii HANDS (Playwright HTTP-200 SPA)
"""

from __future__ import annotations

import datetime as dt
import re
from typing import Any
from urllib.parse import urlparse

import requests

from pipelines._lib.rate_governor import BROWSER_UA, RateGovernor, ThrottleHalt
from pipelines.sled_procurement.http_client import governed_call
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


def _now_utc() -> dt.datetime:
    return dt.datetime.now(dt.timezone.utc)


def _is_bot_challenge_html(html_text: str) -> bool:
    head = (html_text or "")[:3000].lower()
    return any(
        marker in head
        for marker in (
            "<title>just a moment",
            "validate.perfdrive.com",
            "anubis_challenge",
            "cf-turnstile",
            "g-recaptcha",
            "hcaptcha",
            "verify you are human",
        )
    )


def _infer_buyer_jurisdiction(buyer_name: str, default_level: str = "state_agency") -> tuple[str, str]:
    al = (buyer_name or "").lower()
    if any(k in al for k in ("dept. of transportation", "department of transportation", "highway", "massdot", "njdot", "nysdot")):
        return "state_dot", "highway_dot"
    if any(k in al for k in ("thruway", "transit", "mta", "rail", "turnpike", "bridge authority")):
        return "special_district", "transit"
    if any(k in al for k in ("port authority", "seaport")):
        return "special_district", "port"
    if any(k in al for k in ("airport", "aviation")):
        return "special_district", "airport"
    if any(k in al for k in ("water", "sewer", "wastewater", "sanitation", "environmental facilities")):
        return "special_district", "water_sewer"
    if any(k in al for k in ("suny", "cuny", "university", "college", "school", "isd", "usd", "dormitory")):
        return "education", "university_school"
    if "county" in al:
        return "county", "general_government"
    if any(k in al for k in ("city of", "town of", "village of", "borough of", "municipality")):
        return "municipal", "general_government"
    return default_level, "general_government"


# ---------------------------------------------------------------------------
# 1. New York State Contract Reporter (NYSCR)
# ---------------------------------------------------------------------------
def ingest_ny_nyscr(
    src: SourceSpec,
    *,
    max_pages: int = 20,
) -> tuple[list[dict[str, Any]], list[SourceRunReceipt]]:
    """Parse unauthenticated public procurement advertisements from https://www.nyscr.ny.gov/Ads/Search."""
    t0 = _now_utc()
    now_iso = t0.isoformat()
    today_iso = t0.strftime("%Y-%m-%d")
    solicitations: list[dict[str, Any]] = []
    seen_cr: set[str] = set()

    gov = RateGovernor(host="www.nyscr.ny.gov", max_rate=1.2, warmup_rate=1.0, warmup_requests=10, breaker_sleep_s=10.0)
    sess = requests.Session()
    sess.headers.update({"User-Agent": BROWSER_UA})

    status = "ok"
    last_http: int | None = None
    err_msg: str | None = None
    rows_open = 0

    try:
        for page_idx in range(max_pages):
            skip_val = page_idx * 25
            url = (
                "https://www.nyscr.ny.gov/Ads/Search"
                if skip_val == 0
                else f"https://www.nyscr.ny.gov/Ads/Search?Skip={skip_val}&Status=Open"
            )
            resp = governed_call(gov, lambda _u=url: sess.get(_u, timeout=(10, 25)))
            last_http = resp.status_code
            if resp.status_code == 403 or _is_bot_challenge_html(resp.text):
                if page_idx == 0:
                    status = "blocked_waf"
                    err_msg = "WAF/challenge on nyscr.ny.gov"
                break
            if resp.status_code >= 400:
                if page_idx == 0:
                    status = "http_error"
                    err_msg = f"HTTP {resp.status_code}"
                break

            blocks = re.split(r">\s*Title:\s*</div>", resp.text, flags=re.I)[1:]
            if not blocks:
                break

            page_added = 0
            for blk in blocks:
                chunk = blk[:4500]
                m_full = re.search(r'title=["\']Full Title:\s*([^"\']+)["\']', chunk, re.I)
                m_div = re.search(r"<div[^>]*>(.*?)</div>", chunk, re.S | re.I)
                title = strip_html(m_full.group(1) if m_full else (m_div.group(1) if m_div else None), max_len=500)
                if not title:
                    continue

                kv_pairs = re.findall(
                    r">\s*(CR#|Agency|Division|Issue date|Due date|Location|Category|Ad type|Note):\s*</div>\s*<div[^>]*>(.*?)</div>",
                    chunk,
                    re.S | re.I,
                )
                fields = {k.strip().lower(): (strip_html(v, max_len=500) or "") for k, v in kv_pairs}
                cr_no = fields.get("cr#", "").strip()
                if not cr_no or cr_no in seen_cr:
                    continue
                seen_cr.add(cr_no)
                page_added += 1

                agency = fields.get("agency") or src.agency_name
                division = fields.get("division") or None
                issue_dt = parse_iso_date(fields.get("issue date"))
                due_dt = parse_iso_date(fields.get("due date"))
                due_ts = parse_iso_timestamptz(fields.get("due date"))
                loc = fields.get("location") or None
                cat = fields.get("category") or None
                ad_type = fields.get("ad type") or "solicitation"
                note = fields.get("note") or ""

                jlevel, atype = _infer_buyer_jurisdiction(agency)
                sector = classify_broad_sector(
                    title=title,
                    description=f"{cat or ''} {note}",
                    native_category=cat,
                    authority_type=atype,
                )
                is_open = not due_dt or due_dt >= today_iso
                if is_open:
                    rows_open += 1

                solicitations.append(
                    {
                        "solicitation_uid": f"{src.source_uid}:{cr_no}",
                        "dedup_cluster_key": compute_dedup_cluster_key(
                            state="NY",
                            buyer_name=agency,
                            solicitation_number=cr_no,
                            title=title,
                            due_or_letting_date=due_dt or issue_dt,
                        ),
                        "source_uid": src.source_uid,
                        "adapter_family": src.adapter_family,
                        "solicitation_number": cr_no,
                        "project_or_contract_id": cr_no,
                        "source_url": "https://www.nyscr.ny.gov/Ads/Search",
                        "buyer_name": agency,
                        "normalized_buyer_name": py_name_norm(agency),
                        "buyer_department": division,
                        "jurisdiction_level": jlevel,
                        "authority_type": atype,
                        "state": "NY",
                        "county": None,
                        "county_fips": None,
                        "city": loc[:120] if loc else None,
                        "zip_code": None,
                        "dot_district": None,
                        "route_or_location": loc[:200] if loc else None,
                        "status": "open" if is_open else "closed",
                        "notice_type": ad_type[:80],
                        "posted_date": issue_dt,
                        "response_deadline": due_ts,
                        "letting_date": due_dt if sector == "construction_civil" else None,
                        "pre_bid_at": None,
                        "pre_bid_mandatory": None,
                        "naics_code": None,
                        "nigp_codes": None,
                        "unspsc_codes": None,
                        "native_category_raw": cat[:200] if cat else None,
                        "prequalification_classes": None,
                        "broad_sector": sector,
                        "title": title,
                        "description_excerpt": f"{title} | {cat or ''} | {note}".strip(" |"),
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
                        "raw_json": safe_json_dumps(fields),
                        "first_seen_at": now_iso,
                        "ingested_at": now_iso,
                    }
                )
            if page_added == 0:
                break
    except ThrottleHalt:
        status = "throttled"
        err_msg = "ThrottleHalt on www.nyscr.ny.gov"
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
        watermark_after=f"nyscr:{today_iso}:{rows_open}",
        error_detail=err_msg,
    )
    print(f"[rollup:ny_nyscr] status={status} total={len(solicitations):,} open={rows_open:,}", flush=True)
    return solicitations, [receipt]


# ---------------------------------------------------------------------------
# 2. Washington WEBS (BidCalendar.aspx)
# ---------------------------------------------------------------------------
def ingest_wa_webs(src: SourceSpec) -> tuple[list[dict[str, Any]], list[SourceRunReceipt]]:
    """Parse public open solicitations from Washington WEBS BidCalendar.aspx."""
    t0 = _now_utc()
    now_iso = t0.isoformat()
    today_iso = t0.strftime("%Y-%m-%d")
    solicitations: list[dict[str, Any]] = []
    seen_ids: set[str] = set()

    gov = RateGovernor(host="pr-webs-vendor.des.wa.gov", max_rate=1.2, warmup_rate=1.0, warmup_requests=10, breaker_sleep_s=10.0)
    sess = requests.Session()
    sess.headers.update({"User-Agent": BROWSER_UA})

    status = "ok"
    last_http: int | None = None
    err_msg: str | None = None

    try:
        resp = governed_call(gov, lambda: sess.get(src.portal_url, timeout=(10, 25)))
        last_http = resp.status_code
        if resp.status_code == 403 or _is_bot_challenge_html(resp.text):
            status = "blocked_waf"
            err_msg = "WAF/challenge on pr-webs-vendor.des.wa.gov"
        elif resp.status_code >= 400:
            status = "http_error"
            err_msg = f"HTTP {resp.status_code}"
        else:
            # Walk table rows in order, tracking date headers when WEBS groups bids by closing date
            current_cal_date: str | None = None
            for tr in re.findall(r"<tr[^>]*>(.*?)</tr>", resp.text, re.S | re.I):
                m_hdr_dt = re.search(
                    r"(?:Monday|Tuesday|Wednesday|Thursday|Friday|Saturday|Sunday),\s+([A-Za-z]+\s+\d{1,2},\s+20\d{2})",
                    strip_html(tr, max_len=300) or "",
                    re.I,
                )
                if m_hdr_dt and "Search_BidDetails.aspx" not in tr:
                    parsed_hdr = parse_iso_date(m_hdr_dt.group(1))
                    if parsed_hdr:
                        current_cal_date = parsed_hdr

                m_link = re.search(
                    r'href=["\']Search_BidDetails\.aspx\?ID=(\d+)["\'][^>]*>(.*?)</a>',
                    tr,
                    re.S | re.I,
                )
                if not m_link:
                    continue
                bid_id = m_link.group(1).strip()
                if bid_id in seen_ids:
                    continue
                seen_ids.add(bid_id)

                title = strip_html(m_link.group(2), max_len=500)
                if not title:
                    continue

                plain_tr = strip_html(tr, max_len=2500) or title
                m_ref = re.search(r"Ref#:\s*([^\n\r<|]+)", tr, re.I)
                ref_no = (strip_html(m_ref.group(1), max_len=100) if m_ref else None) or bid_id

                # Extract explicit date if present in row cells, otherwise use calendar section date
                m_row_dt = re.search(r"\b(\d{1,2}/\d{1,2}/20\d{2})\b", plain_tr)
                due_dt = parse_iso_date(m_row_dt.group(1)) if m_row_dt else current_cal_date
                due_ts = parse_iso_timestamptz(due_dt)

                # Extract agency hint if named in summary ("<Agency> is seeking/soliciting...")
                m_buyer = re.search(
                    r"(?:Ref#:[^\n<]+)\s*(?:<br\s*/?>|\s)+([A-Z][A-Za-z0-9 &.,'()-]{3,90}?)\s+(?:is seeking|is soliciting|invites|requests)",
                    tr,
                    re.I,
                )
                buyer = (strip_html(m_buyer.group(1), max_len=200) if m_buyer else None) or src.agency_name
                jlevel, atype = _infer_buyer_jurisdiction(buyer)
                sector = classify_broad_sector(title=title, description=plain_tr, authority_type=atype)

                solicitations.append(
                    {
                        "solicitation_uid": f"{src.source_uid}:{bid_id}",
                        "dedup_cluster_key": compute_dedup_cluster_key(
                            state="WA",
                            buyer_name=buyer,
                            solicitation_number=ref_no,
                            title=title,
                            due_or_letting_date=due_dt,
                        ),
                        "source_uid": src.source_uid,
                        "adapter_family": "state_rollup",
                        "solicitation_number": ref_no,
                        "project_or_contract_id": bid_id,
                        "source_url": f"https://pr-webs-vendor.des.wa.gov/Search_BidDetails.aspx?ID={bid_id}",
                        "buyer_name": buyer,
                        "normalized_buyer_name": py_name_norm(buyer),
                        "buyer_department": None,
                        "jurisdiction_level": jlevel,
                        "authority_type": atype,
                        "state": "WA",
                        "county": None,
                        "county_fips": None,
                        "city": None,
                        "zip_code": None,
                        "dot_district": None,
                        "route_or_location": None,
                        "status": "open",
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
                        "title": title,
                        "description_excerpt": plain_tr[:3500],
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
                        "raw_json": safe_json_dumps({"bid_id": bid_id, "ref_no": ref_no, "due_date": due_dt}),
                        "first_seen_at": now_iso,
                        "ingested_at": now_iso,
                    }
                )
    except Exception as exc:  # noqa: BLE001
        status = "http_error"
        err_msg = f"{type(exc).__name__}: {exc}"

    rows_open = len(solicitations)
    receipt = SourceRunReceipt(
        source_uid=src.source_uid,
        started_at=t0,
        completed_at=_now_utc(),
        status=status,
        http_status=last_http,
        rows_fetched=rows_open,
        rows_open=rows_open,
        rows_new_delta=rows_open,
        watermark_before=src.watermark_cursor,
        watermark_after=f"wa_webs:{today_iso}:{rows_open}",
        error_detail=err_msg,
    )
    print(f"[rollup:wa_webs] status={status} open={rows_open:,}", flush=True)
    return solicitations, [receipt]


# ---------------------------------------------------------------------------
# 3. Periscope BuySpeed Shared State Roll-Up Engine (MA, NJ, IL, NV, OR)
# ---------------------------------------------------------------------------
BUYSPEED_UIDS = {
    "state:ma_commbuys",
    "state:nj_njstart",
    "state:il_bidbuy",
    "state:nv_nevp",
    "state:or_oregonbuys",
}


def _parse_buyspeed_tbody_rows(
    tbody_html: str,
    *,
    src: SourceSpec,
    base_origin: str,
    seen_bids: set[str],
    now_iso: str,
) -> list[dict[str, Any]]:
    rows_out: list[dict[str, Any]] = []
    for tr in re.findall(r"<tr[^>]*>(.*?)</tr>", tbody_html, re.S | re.I):
        tds = [strip_html(td, max_len=450) or "" for td in re.findall(r"<td[^>]*>(.*?)</td>", tr, re.S | re.I)]
        if len(tds) < 8:
            continue
        bid_no = (tds[0] or tds[1]).strip()
        if not bid_no or "no records found" in bid_no.lower() or bid_no in seen_bids:
            continue
        org = tds[2].strip() or src.agency_name
        buyer_person = tds[5].strip() or None
        desc = tds[6].strip() or bid_no
        open_raw = tds[7].strip()
        seen_bids.add(bid_no)

        m_href = re.search(r'href=["\']([^"\']*externalBidDetail[^"\']+)["\']', tr, re.I)
        detail_url = (
            f"{base_origin}{m_href.group(1)}"
            if (m_href and m_href.group(1).startswith("/"))
            else src.portal_url
        )

        due_dt = parse_iso_date(open_raw)
        due_ts = parse_iso_timestamptz(open_raw)
        jlevel, atype = _infer_buyer_jurisdiction(org)
        sector = classify_broad_sector(title=desc, description=org, authority_type=atype)

        rows_out.append(
            {
                "solicitation_uid": f"{src.source_uid}:{re.sub(r'[^A-Za-z0-9_.-]', '_', bid_no)}",
                "dedup_cluster_key": compute_dedup_cluster_key(
                    state=src.state,
                    buyer_name=org,
                    solicitation_number=bid_no,
                    title=desc,
                    due_or_letting_date=due_dt,
                ),
                "source_uid": src.source_uid,
                "adapter_family": src.adapter_family,
                "solicitation_number": bid_no,
                "project_or_contract_id": tds[1].strip() or bid_no,
                "source_url": detail_url,
                "buyer_name": org[:250],
                "normalized_buyer_name": py_name_norm(org),
                "buyer_department": None,
                "jurisdiction_level": jlevel,
                "authority_type": atype,
                "state": src.state,
                "county": None,
                "county_fips": None,
                "city": None,
                "zip_code": None,
                "dot_district": None,
                "route_or_location": None,
                "status": "open",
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
                "title": desc[:500],
                "description_excerpt": f"{desc} | Agency: {org}",
                "estimate_min": None,
                "estimate_max": None,
                "estimate_display": None,
                "dbe_goal_pct": None,
                "set_aside_or_goal_label": None,
                "working_days_or_duration": None,
                "contact_name": buyer_person,
                "contact_email": None,
                "contact_phone": None,
                "has_pay_items": False,
                "has_planholders": False,
                "attachment_urls_json": None,
                "raw_json": safe_json_dumps({"cells": tds[:10]}),
                "first_seen_at": now_iso,
                "ingested_at": now_iso,
            }
        )
    return rows_out


def ingest_buyspeed_state(
    src: SourceSpec,
    *,
    max_pages: int = 8,
) -> tuple[list[dict[str, Any]], list[SourceRunReceipt]]:
    """Ingest open solicitations from a Periscope BuySpeed statewide portal (COMMBUYS, NJSTART,
    BidBuy, NevadaEPro, OregonBuys) using identity encoding and PrimeFaces DataTable pagination."""
    t0 = _now_utc()
    now_iso = t0.isoformat()
    today_iso = t0.strftime("%Y-%m-%d")
    parsed_u = urlparse(src.portal_url)
    host = parsed_u.netloc
    base_origin = f"{parsed_u.scheme}://{host}"

    solicitations: list[dict[str, Any]] = []
    seen_bids: set[str] = set()

    gov = RateGovernor(host=host, max_rate=1.0, warmup_rate=0.8, warmup_requests=10, breaker_sleep_s=10.0)
    sess = requests.Session()
    # CRITICAL: BuySpeed Tomcat servers (especially COMMBUYS) emit malformed gzip headers; force identity
    sess.headers.update(
        {
            "User-Agent": BROWSER_UA,
            "Accept-Encoding": "identity",
            "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        }
    )

    status = "ok"
    last_http: int | None = None
    err_msg: str | None = None

    try:
        resp = governed_call(gov, lambda: sess.get(src.portal_url, timeout=(12, 35)))
        last_http = resp.status_code
        if resp.status_code == 403 or _is_bot_challenge_html(resp.text):
            status = "blocked_waf"
            err_msg = f"WAF/challenge on {host}"
        elif resp.status_code >= 400:
            status = "http_error"
            err_msg = f"HTTP {resp.status_code}"
        else:
            m_tb = re.search(r'<tbody[^>]*id=["\']([^"\']*bidResultId_data)["\'][^>]*>(.*?)</tbody>', resp.text, re.S | re.I)
            if m_tb:
                tbody_id = m_tb.group(1)
                table_id = tbody_id[: -len("_data")]
                form_id = table_id.split(":")[0]
                solicitations.extend(
                    _parse_buyspeed_tbody_rows(
                        m_tb.group(2),
                        src=src,
                        base_origin=base_origin,
                        seen_bids=seen_bids,
                        now_iso=now_iso,
                    )
                )

                # PrimeFaces AJAX pagination for pages 2..max_pages (25 rows/page)
                m_vs = re.search(r'name=["\']javax\.faces\.ViewState["\'][^>]*value=["\']([^"\']+)["\']', resp.text, re.I)
                m_csrf = re.search(r'name=["\']_csrf["\'][^>]*value=["\']([^"\']+)["\']', resp.text, re.I)
                if m_vs and len(solicitations) >= 25:
                    view_state = m_vs.group(1)
                    csrf_tok = m_csrf.group(1) if m_csrf else None
                    post_url = src.portal_url.split("?")[0]
                    for page_idx in range(1, max_pages):
                        first_offset = page_idx * 25
                        form_data = {
                            "javax.faces.partial.ajax": "true",
                            "javax.faces.source": table_id,
                            "javax.faces.partial.execute": table_id,
                            "javax.faces.partial.render": table_id,
                            f"{table_id}_pagination": "true",
                            f"{table_id}_first": str(first_offset),
                            f"{table_id}_rows": "25",
                            f"{table_id}_encodeFeature": "true",
                            form_id: form_id,
                            "javax.faces.ViewState": view_state,
                        }
                        if csrf_tok:
                            form_data["_csrf"] = csrf_tok
                        r_pg = governed_call(
                            gov,
                            lambda _fd=form_data, _pu=post_url: sess.post(
                                _pu,
                                data=_fd,
                                headers={
                                    "Faces-Request": "partial/ajax",
                                    "X-Requested-With": "XMLHttpRequest",
                                    "Referer": src.portal_url,
                                    "Accept-Encoding": "identity",
                                },
                                timeout=(10, 30),
                            ),
                        )
                        if r_pg.status_code >= 400:
                            break
                        m_cdata = re.search(r"<!\[CDATA\[(.*?)\]\]>", r_pg.text, re.S)
                        chunk_html = m_cdata.group(1) if m_cdata else r_pg.text
                        added = _parse_buyspeed_tbody_rows(
                            chunk_html,
                            src=src,
                            base_origin=base_origin,
                            seen_bids=seen_bids,
                            now_iso=now_iso,
                        )
                        if not added:
                            break
                        solicitations.extend(added)
                        if len(added) < 25:
                            break
    except ThrottleHalt:
        status = "throttled"
        err_msg = f"ThrottleHalt on {host}"
    except Exception as exc:  # noqa: BLE001
        status = "http_error"
        err_msg = f"{type(exc).__name__}: {exc}"

    rows_open = len(solicitations)
    receipt = SourceRunReceipt(
        source_uid=src.source_uid,
        started_at=t0,
        completed_at=_now_utc(),
        status=status,
        http_status=last_http,
        rows_fetched=rows_open,
        rows_open=rows_open,
        rows_new_delta=rows_open,
        watermark_before=src.watermark_cursor,
        watermark_after=f"{src.tenant_slug}:{today_iso}:{rows_open}",
        error_detail=err_msg,
    )
    print(f"[rollup:{src.tenant_slug}] status={status} open={rows_open:,}", flush=True)
    return solicitations, [receipt]


# ---------------------------------------------------------------------------
# 4. Playwright-Rendered Phase 2 State SPAs (MD eMMA, NC eVP, FL VIP, HI HANDS)
# ---------------------------------------------------------------------------
PHASE2_SPA_UIDS = (
    "state:md_emma",
    "state:nc_evp",
    "state:fl_vip",
    "state:hi_hands",
)


def _extract_dict_candidates(obj: Any, out: list[dict[str, Any]], depth: int = 0) -> None:
    """Recursively collect JSON record dicts that look like solicitation rows from SPA XHR responses."""
    if depth > 5 or len(out) >= 1000:
        return
    if isinstance(obj, list):
        for item in obj:
            if isinstance(item, dict):
                keys_l = {str(k).lower() for k in item.keys()}
                # PowerPages entitygrid Attributes list
                if "attributes" in keys_l and isinstance(item.get("Attributes"), list):
                    flat = {
                        str(a.get("Name") or ""): (a.get("DisplayValue") or a.get("Value"))
                        for a in item["Attributes"]
                        if isinstance(a, dict)
                    }
                    flat["_id"] = item.get("Id")
                    out.append(flat)
                elif any(k in keys_l for k in ("title", "name", "description", "subject", "advertisementtitle", "solicitationtitle", "biddescription")):
                    out.append(item)
                else:
                    _extract_dict_candidates(item, out, depth + 1)
    elif isinstance(obj, dict):
        for val in obj.values():
            if isinstance(val, (list, dict)):
                _extract_dict_candidates(val, out, depth + 1)


def _ingest_phase2_spa_rollups_playwright(
    spa_sources: list[SourceSpec],
) -> tuple[list[dict[str, Any]], list[SourceRunReceipt]]:
    """Render standard HTTP-200 state SPAs (MD eMMA, NC eVP, FL VIP, HI HANDS) in a single shared
    headless Chromium instance, failing closed immediately if any bot challenge is detected."""
    solicitations: list[dict[str, Any]] = []
    receipts: list[SourceRunReceipt] = []
    if not spa_sources:
        return solicitations, receipts

    now_iso = _now_utc().isoformat()
    today_iso = _now_utc().strftime("%Y-%m-%d")

    try:
        from playwright.sync_api import sync_playwright
    except ImportError:
        for s in spa_sources:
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

        for src in spa_sources:
            t0 = _now_utc()
            fetched = 0
            rows_open = 0
            st_code = "ok"
            http_code: int | None = None
            err_msg: str | None = None
            captured_payloads: list[Any] = []
            seen_keys: set[str] = set()

            page = context.new_page()

            def _make_on_resp(bucket: list[Any]):
                def _on_resp(resp):
                    try:
                        if resp.status == 200:
                            ct = (resp.headers.get("content-type") or "").lower()
                            if "json" in ct:
                                bucket.append(resp.json())
                    except Exception:  # noqa: BLE001
                        pass

                return _on_resp

            page.on("response", _make_on_resp(captured_payloads))

            try:
                nav = page.goto(src.portal_url, wait_until="networkidle", timeout=45_000)
                http_code = nav.status if nav else None
                html_text = page.content()
                if http_code == 403 or _is_bot_challenge_html(html_text):
                    st_code = "blocked_waf"
                    err_msg = f"Bot challenge/403 detected on {src.portal_url}; halted fail-closed"
                else:
                    page.wait_for_timeout(3500)

                    # On FL VIP, click Search button if initial load requires triggering search
                    if src.source_uid == "state:fl_vip":
                        try:
                            btn = page.locator("button:has-text('Search')").first
                            if btn.count() > 0:
                                btn.click(timeout=4000)
                                page.wait_for_timeout(3000)
                        except Exception:  # noqa: BLE001
                            pass

                    # 1. Inspect intercepted JSON API records first
                    cand_dicts: list[dict[str, Any]] = []
                    for p in captured_payloads:
                        _extract_dict_candidates(p, cand_dicts)

                    for idx, rec in enumerate(cand_dicts):
                        ttl = None
                        for tk in (
                            "title",
                            "Title",
                            "advertisementTitle",
                            "solicitationTitle",
                            "bidDescription",
                            "name",
                            "Name",
                            "evp_title",
                            "evp_description",
                            "description",
                            "subject",
                        ):
                            if rec.get(tk) and isinstance(rec.get(tk), str) and len(str(rec.get(tk)).strip()) >= 5:
                                ttl = strip_html(rec.get(tk), max_len=500)
                                break
                        if not ttl:
                            continue

                        sid = None
                        for ik in (
                            "solicitationNumber",
                            "advertisementNumber",
                            "bidNumber",
                            "opportunityNumber",
                            "noticeId",
                            "evp_solicitationnumber",
                            "evp_name",
                            "number",
                            "code",
                            "id",
                            "_id",
                        ):
                            if rec.get(ik) is not None and str(rec.get(ik)).strip():
                                sid = str(rec.get(ik)).strip()[:100]
                                break
                        if not sid:
                            sid = f"{src.tenant_slug}_{idx}"
                        if sid in seen_keys:
                            continue
                        seen_keys.add(sid)

                        buyer = None
                        for bk in ("agency", "agencyName", "department", "departmentName", "organization", "buyerName", "evp_agency", "evp_department"):
                            v = rec.get(bk)
                            if isinstance(v, str) and v.strip():
                                buyer = strip_html(v, max_len=240)
                                break
                        buyer = buyer or src.agency_name

                        due_raw = None
                        for dk in ("closeDate", "closingDate", "dueDate", "endDate", "responseDeadline", "bidOpeningDate", "evp_openingdate", "deadline"):
                            if rec.get(dk):
                                due_raw = rec.get(dk)
                                break
                        post_raw = None
                        for pk in ("publishDate", "postedDate", "openDate", "startDate", "issueDate", "evp_posteddate"):
                            if rec.get(pk):
                                post_raw = rec.get(pk)
                                break

                        due_dt = parse_iso_date(due_raw)
                        due_ts = parse_iso_timestamptz(due_raw)
                        post_dt = parse_iso_date(post_raw)
                        is_open = not due_dt or due_dt >= today_iso
                        jlevel, atype = _infer_buyer_jurisdiction(buyer)
                        sector = classify_broad_sector(title=ttl, authority_type=atype)

                        fetched += 1
                        if is_open:
                            rows_open += 1

                        solicitations.append(
                            {
                                "solicitation_uid": f"{src.source_uid}:{re.sub(r'[^A-Za-z0-9_.-]', '_', sid)}",
                                "dedup_cluster_key": compute_dedup_cluster_key(
                                    state=src.state,
                                    buyer_name=buyer,
                                    solicitation_number=sid,
                                    title=ttl,
                                    due_or_letting_date=due_dt or post_dt,
                                ),
                                "source_uid": src.source_uid,
                                "adapter_family": "state_rollup",
                                "solicitation_number": sid,
                                "project_or_contract_id": sid,
                                "source_url": src.portal_url,
                                "buyer_name": buyer,
                                "normalized_buyer_name": py_name_norm(buyer),
                                "buyer_department": None,
                                "jurisdiction_level": jlevel,
                                "authority_type": atype,
                                "state": src.state,
                                "county": None,
                                "county_fips": None,
                                "city": None,
                                "zip_code": None,
                                "dot_district": None,
                                "route_or_location": None,
                                "status": "open" if is_open else "closed",
                                "notice_type": "solicitation",
                                "posted_date": post_dt,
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
                                "title": ttl,
                                "description_excerpt": ttl,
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
                                "raw_json": safe_json_dumps(rec, max_len=4000),
                                "first_seen_at": now_iso,
                                "ingested_at": now_iso,
                            }
                        )

                    # 2. Fallback / supplement: parse rendered DOM table rows (`table tbody tr` / `mat-row`)
                    if fetched == 0:
                        dom_rows = page.evaluate(
                            """() => {
                                const out = [];
                                document.querySelectorAll('table tbody tr, mat-row, [role="row"]').forEach((tr) => {
                                    const cells = Array.from(tr.querySelectorAll('td, mat-cell, [role="cell"], [role="gridcell"]'))
                                        .map(c => (c.innerText || '').trim())
                                        .filter(Boolean);
                                    const a = tr.querySelector('a[href]');
                                    if (cells.length >= 2) {
                                        out.push({cells, href: a ? a.href : ''});
                                    }
                                });
                                return out;
                            }"""
                        )
                        for idx, item in enumerate(dom_rows or []):
                            cells = item.get("cells") or []
                            joined_l = " ".join(cells).lower()
                            if any(skip in joined_l for skip in ("no records", "no results", "loading...")):
                                continue
                            # Heuristic: short code token is ID; longest cell >= 8 chars is title
                            code_candidates = [c for c in cells[:3] if 3 <= len(c) <= 45 and any(ch.isdigit() for ch in c) and " " not in c.strip()]
                            sid = code_candidates[0] if code_candidates else (cells[0][:60] if len(cells[0]) <= 60 else f"{src.tenant_slug}_{idx}")
                            text_candidates = [
                                c for c in cells if len(c) >= 8 and c != sid and not re.match(r"^\d{1,2}[/-]\d{1,2}[/-]\d{2,4}", c)
                            ]
                            if not text_candidates:
                                continue
                            ttl = max(text_candidates[:3], key=len)[:500]
                            if sid in seen_keys:
                                continue
                            seen_keys.add(sid)

                            dates_found = [parse_iso_date(c) for c in cells if parse_iso_date(c)]
                            due_dt = max(dates_found) if dates_found else None
                            post_dt = min(dates_found) if len(dates_found) >= 2 else None
                            org_candidates = [c for c in text_candidates if c != ttl and len(c) <= 180]
                            buyer = org_candidates[-1] if org_candidates else src.agency_name
                            jlevel, atype = _infer_buyer_jurisdiction(buyer)
                            sector = classify_broad_sector(title=ttl, authority_type=atype)
                            is_open = not due_dt or due_dt >= today_iso
                            fetched += 1
                            if is_open:
                                rows_open += 1

                            solicitations.append(
                                {
                                    "solicitation_uid": f"{src.source_uid}:{re.sub(r'[^A-Za-z0-9_.-]', '_', sid)}",
                                    "dedup_cluster_key": compute_dedup_cluster_key(
                                        state=src.state,
                                        buyer_name=buyer,
                                        solicitation_number=sid,
                                        title=ttl,
                                        due_or_letting_date=due_dt,
                                    ),
                                    "source_uid": src.source_uid,
                                    "adapter_family": "state_rollup",
                                    "solicitation_number": sid,
                                    "project_or_contract_id": sid,
                                    "source_url": item.get("href") or src.portal_url,
                                    "buyer_name": buyer,
                                    "normalized_buyer_name": py_name_norm(buyer),
                                    "buyer_department": None,
                                    "jurisdiction_level": jlevel,
                                    "authority_type": atype,
                                    "state": src.state,
                                    "county": None,
                                    "county_fips": None,
                                    "city": None,
                                    "zip_code": None,
                                    "dot_district": None,
                                    "route_or_location": None,
                                    "status": "open" if is_open else "closed",
                                    "notice_type": "solicitation",
                                    "posted_date": post_dt,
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
                                    "description_excerpt": " | ".join(cells[:6])[:3500],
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
            except Exception as exc:  # noqa: BLE001
                st_code = "http_error"
                err_msg = f"{type(exc).__name__}: {exc}"
            finally:
                page.close()

            receipts.append(
                SourceRunReceipt(
                    source_uid=src.source_uid,
                    started_at=t0,
                    completed_at=_now_utc(),
                    status=st_code,
                    http_status=http_code,
                    rows_fetched=fetched,
                    rows_open=rows_open,
                    rows_new_delta=rows_open,
                    watermark_before=src.watermark_cursor,
                    watermark_after=f"{src.tenant_slug}:{today_iso}:{rows_open}",
                    error_detail=err_msg,
                )
            )
            print(f"[rollup:{src.tenant_slug}] status={st_code} total={fetched:,} open={rows_open:,}", flush=True)

        browser.close()

    return solicitations, receipts


def ingest_phase2_state_rollups(
    by_uid: dict[str, SourceSpec],
) -> tuple[list[dict[str, Any]], list[SourceRunReceipt]]:
    """Execute all 11 Phase 2 State Roll-Up Portal adapters."""
    solicitations: list[dict[str, Any]] = []
    receipts: list[SourceRunReceipt] = []

    if "state:ny_nyscr" in by_uid:
        s_rows, recs = ingest_ny_nyscr(by_uid["state:ny_nyscr"])
        solicitations.extend(s_rows)
        receipts.extend(recs)

    if "state:wa_webs" in by_uid:
        s_rows, recs = ingest_wa_webs(by_uid["state:wa_webs"])
        solicitations.extend(s_rows)
        receipts.extend(recs)

    for bs_uid in sorted(BUYSPEED_UIDS):
        if bs_uid in by_uid:
            s_rows, recs = ingest_buyspeed_state(by_uid[bs_uid])
            solicitations.extend(s_rows)
            receipts.extend(recs)

    spa_list = [by_uid[u] for u in PHASE2_SPA_UIDS if u in by_uid]
    if spa_list:
        s_rows, recs = _ingest_phase2_spa_rollups_playwright(spa_list)
        solicitations.extend(s_rows)
        receipts.extend(recs)

    return solicitations, receipts
