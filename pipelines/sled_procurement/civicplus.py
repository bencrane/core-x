"""Phase 3 National CivicPlus `/Bids.aspx` Municipal, County & Special-District Engine.

Discovers live local-government CivicPlus CivicEngage `/Bids.aspx` portals across all 50 states
using the official CISA `.gov` domain inventory (`cisagov/dotgov-data`), and parses all-commodity
open and recently closed solicitations through one standardized DOM parser.

Strict Compliance & Rate Governance:
  - Discovery probes at most 1 GET request per independent `.gov` host (`https://www.<domain>/Bids.aspx`),
    skipping any domain already registered in `ops.sled_sources`.
  - Any anti-bot / proof-of-work challenge (`anubis_challenge`, `cf-turnstile`, `<title>Just a moment`,
    `g-recaptcha`, `hcaptcha`, `altcha`) is rejected fail-closed without retry or bypass.
  - Retains 100% of commodity categories across every municipal, county, and special-district department.
"""

from __future__ import annotations

import concurrent.futures
import csv
import datetime as dt
import io
import re
from collections import defaultdict
from typing import Any
from urllib.parse import urljoin, urlparse

import requests

from pipelines._lib.rate_governor import BROWSER_UA
from pipelines.sled_procurement.ledger import (
    SourceRunReceipt,
    SourceSpec,
    load_probed_civicplus_domains,
    record_civicplus_probes,
)
from pipelines.sled_procurement.normalize import (
    classify_broad_sector,
    compute_dedup_cluster_key,
    normalize_state,
    parse_iso_date,
    parse_iso_timestamptz,
    py_name_norm,
    safe_json_dumps,
    strip_html,
)

CISA_DOTGOV_CSV_URL = "https://raw.githubusercontent.com/cisagov/dotgov-data/main/current-full.csv"

_BOT_CHALLENGE_MARKERS: tuple[str, ...] = (
    "<title>just a moment",
    "anubis_challenge",
    "/.within.website/x/cmd/anubis",
    "cf-turnstile",
    "g-recaptcha",
    "hcaptcha",
    "altcha-widget",
    "verify you are human",
)

_CIVICPLUS_TRUE_MARKERS: tuple[str, ...] = (
    "listitemsrow bid",
    'class="biditems',
    "class='biditems",
    "bids.aspx?bidid=",
    'id="bidstatus',
    'class="bidsheader',
)


def _now_utc() -> dt.datetime:
    return dt.datetime.now(dt.timezone.utc)


def _is_bot_challenge(html_text: str) -> bool:
    head = (html_text or "")[:3500].lower()
    return any(m in head for m in _BOT_CHALLENGE_MARKERS)


def _is_authentic_civicplus_bids_html(html_text: str) -> bool:
    if not html_text or _is_bot_challenge(html_text):
        return False
    low = html_text.lower()
    return any(m in low for m in _CIVICPLUS_TRUE_MARKERS)


def _map_cisa_domain_meta(domain_type: str, org_name: str) -> tuple[str, str]:
    dt_low = (domain_type or "").strip().lower()
    org_low = (org_name or "").strip().lower()

    if "county" in dt_low or "parish" in org_low or "borough" in org_low and "alaska" in org_low:
        jlevel = "county"
    elif "school" in dt_low:
        jlevel = "education"
    elif "special" in dt_low or "interstate" in dt_low:
        jlevel = "special_district"
    else:
        jlevel = "municipal"

    if any(k in org_low for k in ("water", "sewer", "wastewater", "sanitation", "utility", "utilities", "mud")):
        atype = "water_sewer"
    elif any(k in org_low for k in ("flood", "drainage", "levee", "conservation", "watershed", "reclamation")):
        atype = "flood_conservation"
    elif any(k in org_low for k in ("transit", "transportation authority", "rail", "bus", "metro")):
        atype = "transit"
    elif any(k in org_low for k in ("airport", "aviation")):
        atype = "airport"
    elif any(k in org_low for k in ("port ", "seaport", "harbor")):
        atype = "port"
    elif jlevel == "education":
        atype = "university_school"
    else:
        atype = "general_government"

    return jlevel, atype


def _stratified_domain_candidates(
    rows: list[dict[str, str]],
    existing_domains: set[str],
    max_probe: int,
) -> list[dict[str, str]]:
    """Select up to `max_probe` unprobed CISA local-government `.gov` domains stratified across all
    50 states + DC, prioritizing Counties and Special Districts before Cities."""
    type_priority = {
        "County": 0,
        "Special district": 1,
        "Interstate": 1,
        "City": 2,
        "School district": 3,
    }
    eligible: list[dict[str, str]] = []
    seen_dom: set[str] = set()
    for r in rows:
        dtype = (r.get("Domain type") or "").strip()
        if dtype not in type_priority:
            continue
        dom = (r.get("Domain name") or "").strip().lower()
        if not dom or not dom.endswith(".gov") or dom in existing_domains or dom in seen_dom:
            continue
        if any(skip in dom for skip in ("court", "sheriff", "police", "library", "elections", "vote", "911", "da.")):
            continue
        seen_dom.add(dom)
        eligible.append(r)

    by_state: dict[str, list[dict[str, str]]] = defaultdict(list)
    for r in eligible:
        st = normalize_state(r.get("State")) or "US"
        by_state[st].append(r)

    for st_rows in by_state.values():
        st_rows.sort(key=lambda x: (type_priority.get((x.get("Domain type") or "").strip(), 9), x.get("Domain name") or ""))

    selected: list[dict[str, str]] = []
    states_sorted = sorted(by_state.keys())
    idx = 0
    while len(selected) < max_probe:
        added_in_round = False
        for st in states_sorted:
            bucket = by_state[st]
            if idx < len(bucket):
                selected.append(bucket[idx])
                added_in_round = True
                if len(selected) >= max_probe:
                    break
        if not added_in_round:
            break
        idx += 1
    return selected


def _probe_single_civicplus_domain(row: dict[str, str]) -> tuple[str, int | None, SourceSpec | None]:
    """Send at most 1 GET request to a municipal/county `.gov` domain's `/Bids.aspx` endpoint."""
    dom = (row.get("Domain name") or "").strip().lower()
    if not dom:
        return "", None, None
    hdrs = {
        "User-Agent": BROWSER_UA,
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    }
    last_code: int | None = None
    for base in (f"https://www.{dom}", f"https://{dom}"):
        url = f"{base}/Bids.aspx"
        try:
            resp = requests.get(url, headers=hdrs, timeout=(3.0, 5.5), allow_redirects=True)
            last_code = resp.status_code
        except requests.RequestException:
            # Try bare domain if www.<dom> failed DNS/TLS
            continue

        if resp.status_code == 200 and _is_authentic_civicplus_bids_html(resp.text):
            org = (row.get("Organization name") or "").strip() or dom
            city = (row.get("City") or "").strip() or None
            state = normalize_state(row.get("State"))
            jlevel, atype = _map_cisa_domain_meta(row.get("Domain type") or "", org)
            final_u = resp.url if "/bids.aspx" in resp.url.lower() else url
            return (
                dom,
                resp.status_code,
                SourceSpec(
                    source_uid=f"civicplus:{dom}",
                    adapter_family="civicplus",
                    tenant_slug=dom,
                    agency_name=f"{org} (CivicPlus Bids)"[:240],
                    normalized_agency_name=py_name_norm(org),
                    jurisdiction_level=jlevel,
                    authority_type=atype,
                    state=state,
                    county_fips=None,
                    city=city,
                    portal_url=final_u,
                ),
            )
        # Got a definitive HTTP response (404, 403, non-CivicPlus homepage redirect); do not re-hit host
        break
    return dom, last_code, None


def discover_civicplus_portals(
    *,
    existing_domains: set[str] | None = None,
    max_probe: int = 10_000,
    max_workers: int = 36,
) -> list[SourceSpec]:
    """Sweep all remaining unprobed CISA local-government `.gov` domains to discover and verify
    live CivicPlus `/Bids.aspx` portals, persisting probe outcomes in `ops.sled_civicplus_probes`."""
    known = set(existing_domains or set()) | load_probed_civicplus_domains()
    try:
        resp = requests.get(CISA_DOTGOV_CSV_URL, headers={"User-Agent": BROWSER_UA}, timeout=25)
        resp.raise_for_status()
        cisa_rows = list(csv.DictReader(io.StringIO(resp.text)))
    except Exception as exc:  # noqa: BLE001
        print(f"[discover:civicplus] CISA dotgov fetch failed: {exc}", flush=True)
        return []

    candidates = _stratified_domain_candidates(cisa_rows, known, max_probe=max_probe)
    if not candidates:
        print(f"[discover:civicplus] 0 unprobed CISA local .gov domains remaining (cached={len(known):,})", flush=True)
        return []

    discovered: list[SourceSpec] = []
    probe_ledger_rows: list[tuple[str, int | None, bool]] = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=max_workers) as pool:
        for dom, http_code, spec in pool.map(_probe_single_civicplus_domain, candidates):
            if dom:
                probe_ledger_rows.append((dom, http_code, spec is not None))
            if spec is not None:
                discovered.append(spec)

    record_civicplus_probes(probe_ledger_rows)
    states_hit = len({s.state for s in discovered if s.state})
    print(
        f"[discover:civicplus] probed {len(candidates):,} new CISA .gov domains -> "
        f"verified {len(discovered):,} new CivicPlus /Bids.aspx portals across {states_hit} states",
        flush=True,
    )
    return discovered


_SOL_NUM_PREFIX_RE = re.compile(
    r"\b(?:Bid|RFP|RFQ|IFB|ITB|RFB|RFI|Solicitation|Contract|Project)\s*(?:No\.?|Number|#|:)\s*([A-Za-z0-9._/-]{3,35})",
    re.I,
)


def parse_civicplus_bids_html(
    html_text: str,
    *,
    src: SourceSpec,
    now_iso: str,
    today_iso: str,
) -> list[dict[str, Any]]:
    """Parse all-commodity solicitation rows from a CivicPlus `/Bids.aspx` page."""
    solicitations: list[dict[str, Any]] = []
    seen_ids: set[str] = set()
    buyer_clean = src.agency_name.replace(" (CivicPlus Bids)", "").strip()

    parsed_base = urlparse(src.portal_url)
    origin_base = f"{parsed_base.scheme}://{parsed_base.netloc}/"

    # Split into category sections via `bidsHeader listHeader` so each bid inherits its department/category
    sections = re.split(r'<div[^>]*class=["\'][^"\']*bidsHeader\s+listHeader[^"\']*["\'][^>]*>', html_text, flags=re.I)

    for sec_idx, sec_html in enumerate(sections):
        dept_cat: str | None = None
        if sec_idx > 0:
            m_cat = re.search(r"<span[^>]*>(.*?)</span>", sec_html[:600], re.S | re.I)
            if m_cat:
                cand_cat = strip_html(m_cat.group(1), max_len=160)
                if cand_cat and not re.match(r"^\d+\s+Bids?$", cand_cat, re.I):
                    dept_cat = cand_cat

        # Split section into individual `listItemsRow bid` cards
        row_chunks = re.split(r'<div[^>]*class=["\'][^"\']*listItemsRow\s+bid[^"\']*["\'][^>]*>', sec_html, flags=re.I)[1:]
        for chunk in row_chunks:
            card = chunk[:6000]
            m_link = re.search(r'href=["\']([^"\']*bids\.aspx\?bidID=(\d+)[^"\']*)["\'][^>]*>(.*?)</a>', card, re.S | re.I)
            if not m_link:
                continue
            rel_href, bid_id, raw_title = m_link.group(1), m_link.group(2).strip(), m_link.group(3)
            if bid_id in seen_ids:
                continue
            seen_ids.add(bid_id)

            title = strip_html(raw_title, max_len=500)
            if not title or title.lower().startswith("read on"):
                continue

            # Extract title-block description & optional Bid Number
            m_title_div = re.search(r'<div[^>]*class=["\'][^"\']*bidTitle[^"\']*["\'][^>]*>(.*?)</div>', card, re.S | re.I)
            title_block_txt = strip_html(m_title_div.group(1) if m_title_div else card[:2500], max_len=3500) or title
            # Clean trailing `[Read on: ...]`
            desc_clean = re.sub(r"\[\s*Read on[^\]]*\]", "", title_block_txt, flags=re.I).strip()

            m_num = _SOL_NUM_PREFIX_RE.search(title_block_txt)
            sol_num = m_num.group(1).strip(" .,:;-") if m_num else f"CP-{bid_id}"

            # Extract Status and Closes date/time from `bidStatus` block
            status_val = "open"
            due_dt: str | None = None
            due_ts: str | None = None
            m_st_div = re.search(r'<div[^>]*class=["\'][^"\']*bidStatus[^"\']*["\'][^>]*>(.*?)</div>\s*</div>', card, re.S | re.I)
            st_chunk = m_st_div.group(1) if m_st_div else card
            spans = [strip_html(s, max_len=120) or "" for s in re.findall(r"<span[^>]*>(.*?)</span>", st_chunk, re.S | re.I)]
            non_label_spans = [s for s in spans if s and s.lower() not in ("status:", "closes:", "closed:", "open date:")]
            for sp in non_label_spans:
                sl = sp.lower()
                if sl in ("open", "active"):
                    status_val = "open"
                elif "award" in sl:
                    status_val = "awarded"
                elif sl in ("closed", "cancelled", "canceled", "expired"):
                    status_val = "cancelled" if "cancel" in sl else "closed"
                elif parse_iso_date(sp):
                    due_dt = parse_iso_date(sp)
                    due_ts = parse_iso_timestamptz(sp)

            if status_val == "open" and due_dt and due_dt < today_iso:
                status_val = "closed"

            detail_url = urljoin(origin_base, rel_href)
            sector = classify_broad_sector(
                title=title,
                description=desc_clean,
                native_category=dept_cat,
                authority_type=src.authority_type,
            )

            solicitations.append(
                {
                    "solicitation_uid": f"{src.source_uid}:{bid_id}",
                    "dedup_cluster_key": compute_dedup_cluster_key(
                        state=src.state,
                        buyer_name=buyer_clean,
                        solicitation_number=sol_num,
                        title=title,
                        due_or_letting_date=due_dt,
                    ),
                    "source_uid": src.source_uid,
                    "adapter_family": "civicplus",
                    "solicitation_number": sol_num,
                    "project_or_contract_id": bid_id,
                    "source_url": detail_url,
                    "buyer_name": buyer_clean[:250],
                    "normalized_buyer_name": src.normalized_agency_name or py_name_norm(buyer_clean),
                    "buyer_department": dept_cat,
                    "jurisdiction_level": src.jurisdiction_level,
                    "authority_type": src.authority_type,
                    "state": src.state,
                    "county": buyer_clean if src.jurisdiction_level == "county" else None,
                    "county_fips": src.county_fips,
                    "city": src.city,
                    "zip_code": None,
                    "dot_district": None,
                    "route_or_location": None,
                    "status": status_val,
                    "notice_type": "solicitation",
                    "posted_date": None,
                    "response_deadline": due_ts,
                    "letting_date": due_dt if sector == "construction_civil" else None,
                    "pre_bid_at": None,
                    "pre_bid_mandatory": None,
                    "naics_code": None,
                    "nigp_codes": None,
                    "unspsc_codes": None,
                    "native_category_raw": dept_cat,
                    "prequalification_classes": None,
                    "broad_sector": sector,
                    "title": title,
                    "description_excerpt": desc_clean[:3800],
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
                    "raw_json": safe_json_dumps(
                        {"bid_id": bid_id, "sol_num": sol_num, "category": dept_cat, "closes": due_ts, "status": status_val}
                    ),
                    "first_seen_at": now_iso,
                    "ingested_at": now_iso,
                }
            )

    return solicitations


def _poll_one_civicplus_source(
    src: SourceSpec,
    now_iso: str,
    today_iso: str,
) -> tuple[list[dict[str, Any]], SourceRunReceipt]:
    t0 = _now_utc()
    hdrs = {"User-Agent": BROWSER_UA}
    status = "ok"
    http_code: int | None = None
    err_msg: str | None = None
    rows: list[dict[str, Any]] = []

    try:
        resp = requests.get(src.portal_url, headers=hdrs, timeout=(5.0, 15.0))
        http_code = resp.status_code
        if resp.status_code == 403 or _is_bot_challenge(resp.text):
            status = "blocked_waf"
            err_msg = f"WAF/bot challenge detected on {src.portal_url}; halted fail-closed"
        elif resp.status_code >= 400:
            status = "http_error"
            err_msg = f"HTTP {resp.status_code}"
        else:
            rows = parse_civicplus_bids_html(resp.text, src=src, now_iso=now_iso, today_iso=today_iso)
    except Exception as exc:  # noqa: BLE001
        status = "http_error"
        err_msg = f"{type(exc).__name__}: {exc}"

    open_cnt = sum(1 for r in rows if r["status"] == "open")
    rec = SourceRunReceipt(
        source_uid=src.source_uid,
        started_at=t0,
        completed_at=_now_utc(),
        status=status,
        http_status=http_code,
        rows_fetched=len(rows),
        rows_open=open_cnt,
        rows_new_delta=open_cnt,
        watermark_before=src.watermark_cursor,
        watermark_after=f"cp:{today_iso}:{open_cnt}",
        error_detail=err_msg,
    )
    return rows, rec


def ingest_civicplus_sources(
    sources: list[SourceSpec],
    *,
    max_workers: int = 16,
) -> tuple[list[dict[str, Any]], list[SourceRunReceipt]]:
    """Poll all registered CivicPlus `/Bids.aspx` local-government portals across independent hosts."""
    solicitations: list[dict[str, Any]] = []
    receipts: list[SourceRunReceipt] = []
    if not sources:
        return solicitations, receipts

    now_iso = _now_utc().isoformat()
    today_iso = _now_utc().strftime("%Y-%m-%d")

    with concurrent.futures.ThreadPoolExecutor(max_workers=max_workers) as pool:
        futs = [pool.submit(_poll_one_civicplus_source, s, now_iso, today_iso) for s in sources]
        for fut in concurrent.futures.as_completed(futs):
            rows, rec = fut.result()
            solicitations.extend(rows)
            receipts.append(rec)

    open_tot = sum(r.rows_open for r in receipts)
    ok_tot = sum(1 for r in receipts if r.status in ("ok", "empty_valid"))
    print(
        f"[civicplus] polled {len(receipts):,} local portals (clean={ok_tot:,}) -> "
        f"{len(solicitations):,} rows (open={open_tot:,})",
        flush=True,
    )
    return solicitations, receipts
