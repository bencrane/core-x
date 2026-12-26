"""Phase 5 All-Vertical Bid-Packet, Buyer-Contact, Commodity-Code & Document Harvester.

Enriches open SLED & DOT solicitations across all commodity categories (IT, healthcare,
professional services, staffing, facilities, environmental, supplies, fleet, and civil)
and materializes the 5th canonical R2 Lance v2.1 dataset:
  `s3://data-sink/active/sled_solicitation_documents/`

Capabilities:
  1. CivicPlus Open Bid Detail Harvester (`/Bids.aspx?bidID=<id>` across independent `.gov` hosts):
     - Extracts `Publication Date/Time` (`posted_date`), full 4,000-char `Description` + `Qualifications`,
       `Contact Person` (`contact_name`, `contact_email` incl. `mailto:` & `data-cfemail` XOR decode,
       `contact_phone`, `zip_code`), `Pre-bid Meeting` (`pre_bid_at`, `pre_bid_mandatory`), multi-year
       contract term duration (`working_days_or_duration`), and downloadable `Related Documents`
       (`DocumentCenter/View/...`, `ViewFile...`, `.pdf`, `.xlsx`, `.docx`, `.zip`).
  2. Periscope BuySpeed Open Bid Detail Harvester (`/bso/external/bidDetail.sdo` across `MA, NJ, IL, NV, OR, AR`):
     - Governed per state host via `RateGovernor`; extracts `Available Date` (`posted_date`), full
       `Bulletin Desc`, `Item #` NIGP/UNSPSC commodity codes, `Purchaser` / `Info Contact` email & phone,
       `Ship-to` city/zip, `Pre Bid Conference`, contract term dates, and `File Attachments` (`downloadFile`).
  3. Universal Open Solicitation Document & Packet Indexer:
     - Normalizes every direct attachment URL and deep-linked solicitation packet across all adapter
       families into `sled_solicitation_documents` with deterministic `doc_role` and `file_format` tags.
"""

from __future__ import annotations

import concurrent.futures
import datetime as dt
import hashlib
import json
import re
from collections import defaultdict
from typing import Any
from urllib.parse import urljoin, urlparse

import requests

from pipelines._lib.rate_governor import BROWSER_UA, RateGovernor
from pipelines.sled_procurement.http_client import governed_call
from pipelines.sled_procurement.normalize import (
    classify_broad_sector,
    parse_iso_date,
    parse_iso_timestamptz,
    strip_html,
)

_EMAIL_RE = re.compile(r"\b([A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,10})\b")
_PHONE_RE = re.compile(r"(?:\+?1[-.\s]?)?\(?\d{3}\)?[-.\s]\d{3}[-.\s]\d{4}")
_ZIP_RE = re.compile(r"\b([0-9]{5})(?:-[0-9]{4})?\b")
_CFEMAIL_RE = re.compile(r'data-cfemail=["\']([0-9a-fA-F]{10,160})["\']')
_TERM_RE = re.compile(
    r"\b((?:one|two|three|four|five|\d+)\s*(?:\(\d+\))?\s*[-\s]?(?:year|month)\s+"
    r"(?:term|contract|agreement|period|base)(?:\s+with\s+[^.;,\n]{3,60}renewals?)?)",
    re.I,
)


def _now_utc() -> dt.datetime:
    return dt.datetime.now(dt.timezone.utc)


def decode_cfemail(hex_str: str) -> str | None:
    """Decode Cloudflare `data-cfemail` hex-encoded email addresses via single-byte XOR."""
    try:
        key = int(hex_str[:2], 16)
        chars = [chr(int(hex_str[i : i + 2], 16) ^ key) for i in range(2, len(hex_str), 2)]
        candidate = "".join(chars).strip()
        return candidate if "@" in candidate and "." in candidate.split("@")[-1] else None
    except Exception:  # noqa: BLE001
        return None


def _extract_email_and_phone(html_fragment: str, plain_text: str) -> tuple[str | None, str | None]:
    email: str | None = None
    m_cf = _CFEMAIL_RE.search(html_fragment)
    if m_cf:
        email = decode_cfemail(m_cf.group(1))
    if not email:
        m_mail = re.search(r'mailto:([A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,10})', html_fragment, re.I)
        if m_mail:
            email = m_mail.group(1).strip()
    if not email:
        m_em = _EMAIL_RE.search(plain_text)
        if m_em and not m_em.group(1).lower().endswith((".png", ".jpg", ".css", ".js")):
            email = m_em.group(1).strip()

    m_ph = _PHONE_RE.search(plain_text)
    phone = m_ph.group(0).strip() if m_ph else None
    return email, phone


def classify_doc_role_and_format(title: str | None, url: str) -> tuple[str, str]:
    """Classify a bid attachment or packet link into `(doc_role, file_format)`."""
    ul = (url or "").lower().split("?")[0]
    tl = ((title or "") + " " + (url or "")).lower()

    if ul.endswith(".pdf") or ".pdf" in tl:
        fmt = "pdf"
    elif ul.endswith((".xlsx", ".xls", ".csv")) or any(k in tl for k in ("xlsx", "excel", "spreadsheet", "price sheet")):
        fmt = "xlsx"
    elif ul.endswith((".docx", ".doc")) or ".doc" in tl:
        fmt = "docx"
    elif ul.endswith(".zip") or ".zip" in tl:
        fmt = "zip"
    elif "documentcenter/view" in tl or "viewfile" in tl or "downloadfile" in tl:
        fmt = "pdf"
    else:
        fmt = "html_portal"

    if any(k in tl for k in ("addend", "amendment", "corrigendum")):
        role = "addendum_or_amendment"
    elif any(k in tl for k in ("q&a", "question", "clarification", "inquiry", "inquiries")):
        role = "qa_clarification"
    elif any(k in tl for k in ("pricing", "price sheet", "cost proposal", "bid form", "fee schedule", "bid schedule", "cost sheet")) or fmt == "xlsx":
        role = "pricing_or_cost_sheet"
    elif any(k in tl for k in ("bid tab", "tabulation", "award", "bid result")):
        role = "bid_tab_or_award"
    elif any(k in tl for k in ("plan set", "drawings", "blueprint", "plans and spec")):
        role = "plans_or_drawings"
    elif fmt in ("pdf", "docx", "zip"):
        role = "rfp_or_bid_packet"
    else:
        role = "portal_detail_packet"

    return role, fmt


def _make_doc_row(
    sol: dict[str, Any],
    *,
    doc_url: str,
    doc_title: str | None,
    amended_date: str | None = None,
    now_iso: str,
) -> dict[str, Any]:
    sol_uid = str(sol["solicitation_uid"])
    url_hash = hashlib.sha1(doc_url.encode("utf-8")).hexdigest()[:14]
    role, fmt = classify_doc_role_and_format(doc_title, doc_url)
    return {
        "doc_uid": f"{sol_uid}:doc:{url_hash}",
        "solicitation_uid": sol_uid,
        "source_uid": sol.get("source_uid"),
        "adapter_family": sol.get("adapter_family"),
        "state": sol.get("state"),
        "broad_sector": sol.get("broad_sector") or "other",
        "doc_role": role,
        "file_format": fmt,
        "doc_title": (doc_title or sol.get("title") or "Solicitation Packet")[:500],
        "doc_url": doc_url,
        "posted_or_amended_date": amended_date or sol.get("posted_date"),
        "ingested_at": now_iso,
    }


# ---------------------------------------------------------------------------
# 1. CivicPlus Open Bid Detail Harvester (`/Bids.aspx?bidID=<id>`)
# ---------------------------------------------------------------------------
def _fetch_one_civicplus_detail(
    sol: dict[str, Any],
    now_iso: str,
) -> list[dict[str, Any]]:
    """Fetch `/Bids.aspx?bidID=<id>` detail page to enrich `sol` in-place and return `doc_rows`."""
    url = str(sol.get("source_url") or "")
    if not url or "bidid=" not in url.lower():
        return []

    docs_out: list[dict[str, Any]] = []
    try:
        resp = requests.get(url, headers={"User-Agent": BROWSER_UA}, timeout=(4.5, 10.0))
        if resp.status_code != 200 or "BidDetail" not in resp.text:
            return []
    except requests.RequestException:
        return []

    idx = resp.text.find("BEGIN BidsCONTENT")
    if idx == -1:
        idx = resp.text.find('summary="Bid details"')
    if idx == -1:
        idx = resp.text.rfind("BidDetailSpec")
    if idx == -1:
        return []

    detail_chunk = resp.text[max(0, idx - 100) : idx + 28_000]

    # Parse label -> value pairs directly from CivicPlus BidListHeader/BidDetail/BidDetailSpec spans
    # (CivicPlus often omits closing `</td>` tags before `</tr>`, so span extraction is 100% immune)
    kv: dict[str, tuple[str, str]] = {}
    pending_key: str | None = None

    for span_cls, raw_inner in re.findall(
        r'<span[^>]*class=["\'](BidListHeader|BidDetail|BidDetailSpec)["\'][^>]*>(.*?)</span>',
        detail_chunk,
        re.S | re.I,
    ):
        cls_l = span_cls.lower()
        txt = (strip_html(raw_inner, max_len=3500) or "").strip()
        if not txt:
            continue
        if cls_l == "bidlistheader" or (cls_l == "biddetail" and txt.endswith(":") and len(txt) <= 45):
            pending_key = txt.rstrip(":").strip().lower()
        elif pending_key:
            kv[pending_key] = (txt, raw_inner)
            pending_key = None

    if "publication date/time" in kv:
        pub_dt = parse_iso_date(kv["publication date/time"][0])
        if pub_dt:
            sol["posted_date"] = pub_dt

    if "closing date/time" in kv:
        cls_ts = parse_iso_timestamptz(kv["closing date/time"][0])
        if cls_ts:
            sol["response_deadline"] = cls_ts

    if "bid number" in kv and kv["bid number"][0]:
        sol["solicitation_number"] = kv["bid number"][0][:100]

    desc_parts = [sol.get("description_excerpt") or ""]
    for dk in ("description", "qualifications", "special requirements", "submittal information", "plan & spec available"):
        if dk in kv and kv[dk][0]:
            desc_parts.append(f"{dk.title()}: {kv[dk][0]}")
    merged_desc = " | ".join(p for p in desc_parts if p)[:3900]
    if merged_desc:
        sol["description_excerpt"] = merged_desc
        m_term = _TERM_RE.search(merged_desc)
        if m_term and not sol.get("working_days_or_duration"):
            sol["working_days_or_duration"] = m_term.group(1)[:120]

    if "pre-bid meeting" in kv and kv["pre-bid meeting"][0]:
        pb_txt = kv["pre-bid meeting"][0]
        sol["pre_bid_at"] = parse_iso_timestamptz(pb_txt)
        sol["pre_bid_mandatory"] = "mandatory" in pb_txt.lower()

    if "contact person" in kv:
        cp_txt, cp_html = kv["contact person"]
        em, ph = _extract_email_and_phone(cp_html, cp_txt)
        if em:
            sol["contact_email"] = em[:160]
        if ph:
            sol["contact_phone"] = ph[:60]
        first_line = re.split(r"[|\n,]", cp_txt)[0].strip()
        if first_line and "@" not in first_line and len(first_line) <= 120:
            sol["contact_name"] = first_line
        m_zip = _ZIP_RE.search(cp_txt)
        if m_zip and not sol.get("zip_code"):
            sol["zip_code"] = m_zip.group(1)

    amended_dt = parse_iso_date(kv["addendum date/time"][0]) if "addendum date/time" in kv else None

    # Re-classify broad_sector with full 4,000-char scope if previously 'other'
    if sol.get("broad_sector") in (None, "other"):
        sol["broad_sector"] = classify_broad_sector(
            title=sol.get("title"),
            description=sol.get("description_excerpt"),
            native_category=sol.get("native_category_raw"),
            authority_type=sol.get("authority_type"),
        )

    # Extract downloadable Related Documents (`DocumentCenter/View/...`, `ViewFile...`, `.pdf`, `.xlsx`, `.docx`, `.zip`)
    parsed_u = urlparse(url)
    origin = f"{parsed_u.scheme}://{parsed_u.netloc}"
    att_urls: list[str] = []
    seen_doc_urls: set[str] = set()

    for href, raw_lbl in re.findall(r'<a[^>]+href=["\']([^"\']+)["\'][^>]*>(.*?)</a>', detail_chunk, re.S | re.I):
        hl = href.lower()
        if any(
            k in hl
            for k in ("documentcenter/view/", "viewfile", ".pdf", ".xlsx", ".xls", ".docx", ".doc", ".zip")
        ) and "print=yes" not in hl:
            full_doc = urljoin(origin, href.replace("&amp;", "&"))
            if full_doc in seen_doc_urls:
                continue
            seen_doc_urls.add(full_doc)
            att_urls.append(full_doc)
            lbl = strip_html(raw_lbl, max_len=300) or sol.get("title")
            docs_out.append(
                _make_doc_row(
                    sol,
                    doc_url=full_doc,
                    doc_title=lbl,
                    amended_date=amended_dt,
                    now_iso=now_iso,
                )
            )

    if att_urls:
        sol["attachment_urls_json"] = json.dumps(att_urls[:25])

    return docs_out


def _enrich_open_civicplus_solicitations(
    all_solicitations: list[dict[str, Any]],
    now_iso: str,
) -> list[dict[str, Any]]:
    cp_open = [
        s
        for s in all_solicitations
        if s.get("adapter_family") == "civicplus" and s.get("status") == "open"
    ]
    if not cp_open:
        return []

    # Cap at most 8 open detail fetches per single municipal host to stay ultra-gentle
    by_host: dict[str, list[dict[str, Any]]] = defaultdict(list)
    selected: list[dict[str, Any]] = []
    for s in cp_open:
        host = urlparse(str(s.get("source_url") or "")).netloc.lower()
        if len(by_host[host]) < 8:
            by_host[host].append(s)
            selected.append(s)

    docs: list[dict[str, Any]] = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=24) as pool:
        futs = [pool.submit(_fetch_one_civicplus_detail, s, now_iso) for s in selected]
        for fut in concurrent.futures.as_completed(futs):
            docs.extend(fut.result())

    emails_found = sum(1 for s in selected if s.get("contact_email"))
    print(
        f"[bid_packets:civicplus] enriched {len(selected):,} open bids -> "
        f"{len(docs):,} attachment files, {emails_found:,} direct buyer emails",
        flush=True,
    )
    return docs


# ---------------------------------------------------------------------------
# 2. Periscope BuySpeed Open Bid Detail Harvester (`bidDetail.sdo`)
# ---------------------------------------------------------------------------
def _enrich_one_buyspeed_host(
    host: str,
    host_sols: list[dict[str, Any]],
    now_iso: str,
    max_per_host: int = 55,
) -> list[dict[str, Any]]:
    gov = RateGovernor(host=host, max_rate=1.4, warmup_rate=1.0, warmup_requests=15, breaker_sleep_s=10.0)
    sess = requests.Session()
    sess.headers.update({"User-Agent": BROWSER_UA, "Accept-Encoding": "identity"})
    docs_out: list[dict[str, Any]] = []

    for sol in host_sols[:max_per_host]:
        bid_no = str(sol.get("solicitation_number") or "").strip()
        if not bid_no:
            continue
        detail_u = f"https://{host}/bso/external/bidDetail.sdo?docId={bid_no}&external=true&parentUrl=close"
        try:
            resp = governed_call(gov, lambda _u=detail_u: sess.get(_u, timeout=(8, 20)))
        except Exception:  # noqa: BLE001
            break
        if resp.status_code != 200 or "t-head-01" not in resp.text:
            continue

        sol["source_url"] = detail_u
        kv: dict[str, tuple[str, str]] = {}
        for m in re.finditer(
            r'<td[^>]*class=["\']t-head-01["\'][^>]*>(.*?)</td>\s*<td[^>]*>(.*?)</td>',
            resp.text,
            re.S | re.I,
        ):
            k = (strip_html(m.group(1), max_len=80) or "").rstrip(":").strip().lower()
            v = (strip_html(m.group(2), max_len=3500) or "").replace("\xa0", " ").strip()
            if k and v:
                kv[k] = (v, m.group(2))

        if "available date" in kv:
            av_dt = parse_iso_date(kv["available date"][0])
            if av_dt:
                sol["posted_date"] = av_dt

        if "bulletin desc" in kv:
            bdesc = kv["bulletin desc"][0]
            sol["description_excerpt"] = f"{bdesc} | Agency: {sol.get('buyer_name') or ''}"[:3900]
            m_term = _TERM_RE.search(bdesc)
            if m_term and not sol.get("working_days_or_duration"):
                sol["working_days_or_duration"] = m_term.group(1)[:120]

        for ck in ("info contact", "ship-to address", "bill-to address"):
            if ck in kv:
                txt, raw_h = kv[ck]
                em, ph = _extract_email_and_phone(raw_h, txt)
                if em and not sol.get("contact_email"):
                    sol["contact_email"] = em[:160]
                if ph and not sol.get("contact_phone"):
                    sol["contact_phone"] = ph[:60]
                m_zip = _ZIP_RE.search(txt)
                if m_zip and not sol.get("zip_code"):
                    sol["zip_code"] = m_zip.group(1)

        if "pre bid conference" in kv:
            pb_txt = kv["pre bid conference"][0]
            sol["pre_bid_at"] = parse_iso_timestamptz(pb_txt)
            sol["pre_bid_mandatory"] = "mandatory" in pb_txt.lower()

        # Extract NIGP / UNSPSC item classification code: `Item # 1: ( 46-19 - 00 )`
        plain_body = (strip_html(resp.text, max_len=60_000) or "").replace("\xa0", " ")
        m_item = re.search(r"Item\s*#\s*1\s*:\s*\(\s*([0-9]{2,4}\s*-\s*[0-9]{2,4}(?:\s*-\s*[0-9]{2,4})?)\s*\)", plain_body, re.I)
        if m_item:
            code_clean = re.sub(r"\s+", "", m_item.group(1))
            sol["nigp_codes"] = code_clean[:120]

        if sol.get("broad_sector") in (None, "other"):
            sol["broad_sector"] = classify_broad_sector(
                title=sol.get("title"),
                description=sol.get("description_excerpt"),
                nigp_codes=sol.get("nigp_codes"),
                authority_type=sol.get("authority_type"),
            )

        # Extract File Attachments (`javascript:downloadFile('2300678')`)
        att_urls: list[str] = []
        for fid, raw_fn in re.findall(
            r"downloadFile\(['\"](\d+)['\"]\)[^>]*>(.*?)</a>",
            resp.text,
            re.S | re.I,
        ):
            fname = strip_html(raw_fn, max_len=300) or f"Attachment {fid}"
            furl = f"{detail_u}#downloadFile={fid}"
            att_urls.append(furl)
            docs_out.append(_make_doc_row(sol, doc_url=furl, doc_title=fname, now_iso=now_iso))

        if att_urls:
            sol["attachment_urls_json"] = json.dumps(att_urls[:25])

    return docs_out


def _enrich_open_buyspeed_solicitations(
    all_solicitations: list[dict[str, Any]],
    now_iso: str,
) -> list[dict[str, Any]]:
    by_host: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for s in all_solicitations:
        if s.get("status") != "open":
            continue
        u = str(s.get("source_url") or "")
        if "/bso/" in u:
            host = urlparse(u).netloc.lower()
            if host:
                by_host[host].append(s)

    if not by_host:
        return []

    docs: list[dict[str, Any]] = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=max(1, len(by_host))) as pool:
        futs = [pool.submit(_enrich_one_buyspeed_host, h, sols, now_iso) for h, sols in by_host.items()]
        for fut in concurrent.futures.as_completed(futs):
            docs.extend(fut.result())

    print(
        f"[bid_packets:buyspeed] enriched {len(by_host)} state BuySpeed hosts -> {len(docs):,} file attachments",
        flush=True,
    )
    return docs


# ---------------------------------------------------------------------------
# 3. Top-Level Open Solicitation Enrichment & Document Table Builder
# ---------------------------------------------------------------------------
def enrich_open_solicitations_and_extract_documents(
    all_solicitations: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    """Enrich active `open` solicitations with detail packets, buyer emails/phones, and commodity
    codes, and return normalized rows for `s3://data-sink/active/sled_solicitation_documents/`."""
    now_iso = _now_utc().isoformat()
    all_docs: dict[str, dict[str, Any]] = {}

    for d in _enrich_open_civicplus_solicitations(all_solicitations, now_iso):
        all_docs[d["doc_uid"]] = d

    for d in _enrich_open_buyspeed_solicitations(all_solicitations, now_iso):
        all_docs[d["doc_uid"]] = d

    # Index direct attachments & deep-linked solicitation packets across all open solicitations
    for sol in all_solicitations:
        if sol.get("status") != "open":
            continue

        # 1. Explicit attachment_urls_json arrays (ODOT plans, etc.)
        att_raw = sol.get("attachment_urls_json")
        if att_raw and isinstance(att_raw, str):
            try:
                parsed_atts = json.loads(att_raw)
                if isinstance(parsed_atts, list):
                    for au in parsed_atts:
                        if isinstance(au, str) and au.startswith("http"):
                            dr = _make_doc_row(sol, doc_url=au, doc_title=sol.get("title"), now_iso=now_iso)
                            all_docs.setdefault(dr["doc_uid"], dr)
            except ValueError:
                pass

        # 2. Direct document URL or deep-linked solicitation detail packet URL
        src_u = str(sol.get("source_url") or "").strip()
        if not src_u.startswith("http"):
            continue
        ul = src_u.lower()
        is_direct_doc_or_packet = any(
            tok in ul
            for tok in (
                ".pdf",
                ".xlsx",
                ".xls",
                ".docx",
                ".zip",
                "viewsourcingevent",
                "/opportunities/",
                "eventdetails?",
                "search_biddetails.aspx?id=",
                "bidpreview.aspx?bidid=",
                "/bids.aspx?bidid=",
                "biddetail.sdo?docid=",
                "/esbd/",
                "/bid-detail/",
                "/procurement/bids/",
            )
        )
        if is_direct_doc_or_packet:
            dr = _make_doc_row(sol, doc_url=src_u, doc_title=sol.get("title"), now_iso=now_iso)
            all_docs.setdefault(dr["doc_uid"], dr)

    doc_list = list(all_docs.values())
    print(f"[bid_packets] total solicitation documents & packets indexed: {len(doc_list):,}", flush=True)
    return doc_list
