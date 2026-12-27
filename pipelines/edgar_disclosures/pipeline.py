"""Modal & CLI pipeline — SEC EDGAR Corporate Disclosures & Longitudinal Footnote Diffs.

Modal app: ``edgar-disclosures-pipelines`` (ledger: ``ops.edgar_disclosures_runs``).
100% brand-neutral declarative SEC EDGAR ingestion producing four Silver/Gold Lance v2.1
tables on Cloudflare R2 (`s3://data-sink/active/`):

  1. ``edgar_filer_profiles``
     Public company size & filer-tier spine joining ``edgar_cik_map``, SEC XBRL
     ``dei:EntityPublicFloat`` frames, and SEC ``submissions`` metadata (`Smaller reporting
     company`, `Non-accelerated filer`, `Accelerated filer`, `Large accelerated filer`).
  2. ``edgar_ma_friction_disclosures``
     Forms 8-K, 10-Q, and 10-K post-acquisition earnout disagreements, working-capital
     adjustment disputes, escrow/indemnification claims, contested purchase agreements,
     and acquisition goodwill write-downs.
  3. ``edgar_8k_item_events``
     Forms 8-K / 8-K/A Items 4.01, 4.02, and 5.02 tracking CEO, CFO, General Counsel/CLO,
     and CAO exits, affirmative disagreement language (negated boilerplate stripped),
     and ±90-day cross-filing pairings with auditor changes (`4.01`) or restatements (`4.02`).
  4. ``edgar_periodic_legal_proceedings``
     Forms 10-Q (Part II Item 1 + Contingencies footnote) and 10-K (Part I Item 3 +
     Contingencies footnote) regulatory subpoena/CID/Wells-notice disclosures diffed
     against each issuer's prior sequential periodic filings (`t-1`, `t-2`) to isolate
     verified first-time SEC, DOJ, FTC, and CFTC disclosures.
"""

from __future__ import annotations

import argparse
import concurrent.futures
import datetime as dt
import json
import os
import shutil
import tempfile
import threading
import time
from typing import Any

import modal

from core.name_norm import legal_name_base, name_norm
from pipelines._shared.public_ingest_common import (
    ACTIVE_BASE,
    MODAL_SECRETS,
    build_ingest_image,
    ledger_finish,
    ledger_start,
    post_trigger_callback,
    publish_duckdb_query_to_lance,
    r2_storage_options,
    utc_watermark,
)
from pipelines.edgar_disclosures.parsing import (
    diff_regulatory_disclosures,
    extract_8k_governance_event,
    extract_legal_proceedings_paragraphs,
    extract_ma_friction_signals,
)

FEED = "edgar_disclosures"
LEDGER_TABLE = "edgar_disclosures_runs"
SEC_UA = os.environ.get("SEC_USER_AGENT", "CoreXDataEngine research-ingest@corex-ops.io")
EFTS_URL = "https://efts.sec.gov/LATEST/search-index"

FILER_PROFILES_URI = ACTIVE_BASE + "edgar_filer_profiles/"
MA_FRICTION_URI = ACTIVE_BASE + "edgar_ma_friction_disclosures/"
ITEM_8K_URI = ACTIVE_BASE + "edgar_8k_item_events/"
LEGAL_PROC_URI = ACTIVE_BASE + "edgar_periodic_legal_proceedings/"

# Targeted EFTS discovery queries (dateRange=custom compatible)
MA_EFTS_QUERIES: tuple[tuple[str, str], ...] = (
    ('"earnout" "dispute"', "8-K,10-Q,10-K"),
    ('"contingent consideration" "dispute"', "8-K,10-Q,10-K"),
    ('"working capital" "dispute"', "8-K,10-Q,10-K"),
    ('"indemnification claim"', "8-K,10-Q,10-K"),
    ('"escrow" "dispute"', "8-K,10-Q,10-K"),
    ('"asset purchase agreement" "breach"', "8-K,10-Q,10-K"),
    ('"merger agreement" "breach"', "8-K,10-Q,10-K"),
    ('"goodwill impairment"', "8-K,10-Q,10-K"),
)

GOV_8K_EFTS_QUERIES: tuple[tuple[str, str], ...] = (
    ('"Item 4.01"', "8-K,8-K/A"),
    ('"Item 4.02"', "8-K,8-K/A"),
    ('non-reliance', "8-K,8-K/A"),
    ('"Chief Financial Officer" "resigned"', "8-K,8-K/A"),
    ('"Chief Financial Officer" "terminated"', "8-K,8-K/A"),
    ('"Chief Financial Officer" "stepped down"', "8-K,8-K/A"),
    ('"Chief Executive Officer" "resigned"', "8-K,8-K/A"),
    ('"Chief Executive Officer" "terminated"', "8-K,8-K/A"),
    ('"General Counsel" "resigned"', "8-K,8-K/A"),
    ('"General Counsel" "terminated"', "8-K,8-K/A"),
    ('"Chief Legal Officer" "resigned"', "8-K,8-K/A"),
)

REG_EFTS_QUERIES: tuple[tuple[str, str], ...] = (
    ('"received a subpoena"', "10-Q,10-K"),
    ('"served with a subpoena"', "10-Q,10-K"),
    ('"civil investigative demand"', "10-Q,10-K"),
    ('"Wells notice"', "10-Q,10-K"),
    ('"formal order of investigation"', "10-Q,10-K"),
)

PUBLIC_FLOAT_FRAMES: tuple[str, ...] = (
    "CY2026Q3I",
    "CY2026Q2I",
    "CY2026Q1I",
    "CY2025Q4I",
    "CY2025Q3I",
    "CY2025Q2I",
    "CY2024Q2I",
)

image = build_ingest_image(local_packages=("pipelines.edgar_disclosures",))
app = modal.App("edgar-disclosures-pipelines", image=image)


class _SecRateLimiter:
    """Thread-safe limiter keeping SEC EDGAR traffic safely below 10 requests/second."""

    def __init__(self, rps: float = 5.0) -> None:
        self._interval = 1.0 / rps
        self._lock = threading.Lock()
        self._next = 0.0

    def acquire(self) -> None:
        with self._lock:
            now = time.monotonic()
            if now < self._next:
                sleep_for = self._next - now
                self._next += self._interval
            else:
                sleep_for = 0.0
                self._next = now + self._interval
        if sleep_for > 0:
            time.sleep(sleep_for)


def _sec_get_json(client: Any, url: str, limiter: _SecRateLimiter, *, params: dict[str, str] | None = None, allow_404: bool = False) -> dict[str, Any] | None:
    hdrs = {"User-Agent": SEC_UA, "Accept": "application/json"}
    for attempt in range(4):
        limiter.acquire()
        try:
            resp = client.get(url, params=params, headers=hdrs, timeout=30)
            if allow_404 and resp.status_code == 404:
                return None
            if resp.status_code in (429, 500, 502, 503, 504):
                time.sleep(1.5 * (attempt + 1))
                continue
            resp.raise_for_status()
            return resp.json()
        except Exception as exc:  # noqa: BLE001
            if attempt == 3:
                print(f"  WARN SEC JSON GET failed {url} params={params}: {exc}", flush=True)
                return None
            time.sleep(1.5 * (attempt + 1))
    return None


def _sec_get_text(client: Any, url: str, limiter: _SecRateLimiter, *, max_bytes: int = 8_000_000) -> str | None:
    hdrs = {"User-Agent": SEC_UA, "Accept-Encoding": "gzip, deflate"}
    for attempt in range(3):
        limiter.acquire()
        try:
            resp = client.get(url, headers=hdrs, timeout=30)
            if resp.status_code == 404:
                return None
            if resp.status_code in (429, 500, 502, 503, 504):
                time.sleep(1.5 * (attempt + 1))
                continue
            resp.raise_for_status()
            raw = resp.content[:max_bytes]
            return raw.decode("utf-8", errors="replace")
        except Exception as exc:  # noqa: BLE001
            if attempt == 2:
                print(f"  WARN SEC HTML GET failed {url}: {exc}", flush=True)
                return None
            time.sleep(1.5 * (attempt + 1))
    return None


def _fetch_public_float_map(client: Any, limiter: _SecRateLimiter) -> dict[str, tuple[float, str]]:
    """Fetch latest reported USD EntityPublicFloat per CIK10 from SEC XBRL frames API."""
    float_map: dict[str, tuple[float, str]] = {}
    for frame in PUBLIC_FLOAT_FRAMES:
        url = f"https://data.sec.gov/api/xbrl/frames/dei/EntityPublicFloat/USD/{frame}.json"
        payload = _sec_get_json(client, url, limiter, allow_404=True)
        if not payload:
            continue
        for item in payload.get("data") or []:
            cik10 = str(item.get("cik") or "").strip().zfill(10)
            val = item.get("val")
            end_dt = str(item.get("end") or frame)
            if cik10 == "0000000000" or val is None:
                continue
            try:
                fval = float(val)
            except (TypeError, ValueError):
                continue
            prev = float_map.get(cik10)
            if prev is None or end_dt > prev[1]:
                float_map[cik10] = (fval, end_dt)
    print(f"[edgar_disclosures] loaded XBRL EntityPublicFloat for {len(float_map):,} CIKs", flush=True)
    return float_map


def _classify_market_cap_tier(public_float_usd: float | None, filer_category: str | None) -> tuple[str, bool]:
    cat = (filer_category or "").lower()
    if public_float_usd is not None and public_float_usd > 0:
        if public_float_usd > 10_000_000_000:
            return "large_cap", False
        if public_float_usd >= 2_000_000_000:
            return "mid_cap", True
        if public_float_usd >= 250_000_000:
            return "small_cap", True
        return "micro_cap", True
    if "large accelerated" in cat:
        return "large_cap", False
    if "accelerated filer" in cat and "non-accelerated" not in cat:
        return "mid_cap", True
    if "smaller reporting" in cat or "non-accelerated" in cat:
        return "small_cap", True
    return "unclassified_public", True


def _efts_collect_candidates(
    client: Any,
    limiter: _SecRateLimiter,
    queries: tuple[tuple[str, str], ...],
    start_date: str,
    end_date: str,
    max_per_query: int,
) -> dict[str, dict[str, Any]]:
    """Collect unique accession candidates from SEC EFTS across a set of phrase queries."""
    candidates: dict[str, dict[str, Any]] = {}
    page_size = min(100, max_per_query)

    for q, forms in queries:
        fetched = 0
        offset = 0
        while fetched < max_per_query:
            params = {
                "q": q,
                "forms": forms,
                "dateRange": "custom",
                "startdt": start_date,
                "enddt": end_date,
                "from": str(offset),
                "size": str(page_size),
            }
            payload = _sec_get_json(client, EFTS_URL, limiter, params=params)
            if not payload:
                break
            hits = payload.get("hits", {}).get("hits") or []
            if not hits:
                break
            for h in hits:
                src = h.get("_source") or {}
                raw_id = str(h.get("_id") or "")
                adsh = str(src.get("adsh") or (raw_id.split(":")[0] if ":" in raw_id else "")).strip()
                doc_name = raw_id.split(":", 1)[1].strip() if ":" in raw_id else ""
                file_type = str(src.get("file_type") or "").upper()
                root_forms = src.get("root_forms") or []
                form = str(src.get("form") or (root_forms[0] if root_forms else "")).strip()
                ciks = src.get("ciks") or []
                if not adsh or not ciks:
                    continue
                # Skip contract/exhibit attachments (EX-2.*, EX-10.*, EX-4.*, GRAPHIC, XML)
                if file_type.startswith(("EX-2", "EX-4", "EX-10", "EX-21", "EX-31", "EX-32", "GRAPHIC", "XML")):
                    continue
                cik10 = str(ciks[0]).strip().zfill(10)
                existing = candidates.get(adsh)
                if existing is None:
                    candidates[adsh] = {
                        "accession_number": adsh,
                        "cik10": cik10,
                        "form_type": form,
                        "filing_date": str(src.get("file_date") or ""),
                        "period_of_report": str(src.get("period_ending") or ""),
                        "efts_doc_name": doc_name,
                        "efts_file_type": file_type,
                        "items": list(src.get("items") or []),
                        "display_names": list(src.get("display_names") or []),
                        "matched_queries": [q],
                    }
                else:
                    if q not in existing["matched_queries"]:
                        existing["matched_queries"].append(q)
            fetched += len(hits)
            offset += len(hits)
            total_val = int((payload.get("hits", {}).get("total") or {}).get("value") or 0)
            if offset >= total_val or len(hits) < page_size:
                break
    return candidates


def _parse_submissions_index(sub: dict[str, Any]) -> dict[str, Any]:
    """Index a CIK's submissions JSON for O(1) accession lookup, ±90d 8-K pairing, and prior 10-Q/10-K lookup."""
    cik10 = str(sub.get("cik") or "").strip().zfill(10)
    tickers = sub.get("tickers") or []
    exchanges = sub.get("exchanges") or []
    recent = (sub.get("filings") or {}).get("recent") or {}

    accns = recent.get("accessionNumber") or []
    forms = recent.get("form") or []
    fdates = recent.get("filingDate") or []
    rdates = recent.get("reportDate") or []
    items_col = recent.get("items") or []
    pdocs = recent.get("primaryDocument") or []

    by_accn: dict[str, dict[str, Any]] = {}
    all_8ks: list[dict[str, Any]] = []
    periodic_filings: list[dict[str, Any]] = []

    for i, acc in enumerate(accns):
        form = str(forms[i] if i < len(forms) else "")
        fdate = str(fdates[i] if i < len(fdates) else "")
        rdate = str(rdates[i] if i < len(rdates) else "")
        raw_items = items_col[i] if i < len(items_col) else []
        if isinstance(raw_items, str):
            items_list = [x.strip() for x in raw_items.split(",") if x.strip()]
        elif isinstance(raw_items, list):
            items_list = [str(x).strip() for x in raw_items if str(x).strip()]
        else:
            items_list = []
        pdoc = str(pdocs[i] if i < len(pdocs) else "")
        rec = {
            "accession_number": acc,
            "form_type": form,
            "filing_date": fdate,
            "report_date": rdate,
            "items": items_list,
            "primary_document": pdoc,
        }
        by_accn[acc] = rec
        if form in ("8-K", "8-K/A"):
            all_8ks.append(rec)
        elif form in ("10-Q", "10-K", "10-Q/A", "10-K/A") and pdoc:
            periodic_filings.append(rec)

    periodic_filings.sort(key=lambda r: (r["filing_date"], r["accession_number"]), reverse=True)
    return {
        "cik10": cik10,
        "entity_name": str(sub.get("name") or "").strip(),
        "ticker": str(tickers[0]).strip() if tickers else None,
        "exchange": str(exchanges[0]).strip() if exchanges else None,
        "sic_code": str(sub.get("sic") or "").strip() or None,
        "sic_description": str(sub.get("sicDescription") or "").strip() or None,
        "state_of_incorporation": str(sub.get("stateOfIncorporation") or "").strip() or None,
        "filer_category": str(sub.get("category") or "").strip() or None,
        "by_accn": by_accn,
        "all_8ks": all_8ks,
        "periodic_filings": periodic_filings,
    }


def _doc_url(cik10: str, accession_number: str, doc_name: str) -> str:
    cik_int = str(int(cik10))
    acc_nodash = accession_number.replace("-", "")
    return f"https://www.sec.gov/Archives/edgar/data/{cik_int}/{acc_nodash}/{doc_name}"


def run_edgar_disclosures_ingest(
    *,
    lookback_days: int = 45,
    end_date: str | None = None,
    max_per_query: int = 60,
    max_candidates_per_category: int = 160,
    preserve_existing: bool = True,
    trigger_callback_url: str | None = None,
) -> dict[str, Any]:
    """Execute end-to-end SEC EDGAR corporate disclosure & footnote-diff extraction."""
    import duckdb
    import lance
    import requests

    stage = tempfile.mkdtemp(prefix="edgar_disc_")
    wm = utc_watermark()
    end_dt = dt.date.fromisoformat(end_date) if end_date else dt.date.today()
    start_dt = end_dt - dt.timedelta(days=lookback_days)
    start_str, end_str = start_dt.isoformat(), end_dt.isoformat()

    rid_fp = ledger_start(LEDGER_TABLE, FEED, "edgar_filer_profiles", FILER_PROFILES_URI)
    rid_ma = ledger_start(LEDGER_TABLE, FEED, "edgar_ma_friction_disclosures", MA_FRICTION_URI)
    rid_8k = ledger_start(LEDGER_TABLE, FEED, "edgar_8k_item_events", ITEM_8K_URI)
    rid_lp = ledger_start(LEDGER_TABLE, FEED, "edgar_periodic_legal_proceedings", LEGAL_PROC_URI)

    limiter = _SecRateLimiter(rps=6.5)
    so = r2_storage_options()

    try:
        with requests.Session() as client:
            # 1. Load public float map from SEC XBRL frames
            float_map = _fetch_public_float_map(client, limiter)

            # 2. Discover candidate accessions across all 3 SEC disclosure categories
            print(f"[edgar_disclosures] querying SEC EFTS window {start_str}..{end_str} ...", flush=True)
            ma_cands = _efts_collect_candidates(client, limiter, MA_EFTS_QUERIES, start_str, end_str, max_per_query)
            gov_cands = _efts_collect_candidates(client, limiter, GOV_8K_EFTS_QUERIES, start_str, end_str, max_per_query)
            reg_cands = _efts_collect_candidates(client, limiter, REG_EFTS_QUERIES, start_str, end_str, max_per_query)

            def _not_megacap(c: dict[str, Any]) -> bool:
                fe = float_map.get(c["cik10"])
                return not (fe is not None and fe[0] > 15_000_000_000)

            # Prioritize multi-query hits and newest filings within cap (excluding >$15B mega-caps on SMID queues)
            def _cap_cands(cdict: dict[str, dict[str, Any]], *, smid_only: bool = False) -> list[dict[str, Any]]:
                vals = [c for c in cdict.values() if (not smid_only or _not_megacap(c))]
                ranked = sorted(
                    vals,
                    key=lambda x: (len(x["matched_queries"]), x["filing_date"], x["accession_number"]),
                    reverse=True,
                )
                return ranked[:max_candidates_per_category]

            ma_list = _cap_cands(ma_cands, smid_only=True)
            gov_list = _cap_cands(gov_cands, smid_only=False)
            reg_list = _cap_cands(reg_cands, smid_only=True)
            print(
                f"[edgar_disclosures] candidate accessions -> ma={len(ma_list)} (of {len(ma_cands)}), "
                f"8k_gov={len(gov_list)} (of {len(gov_cands)}), reg_10q_10k={len(reg_list)} (of {len(reg_cands)})",
                flush=True,
            )

            # 3. Fetch & cache submissions JSON once per unique candidate CIK
            unique_ciks = sorted({c["cik10"] for c in (*ma_list, *gov_list, *reg_list)})
            sub_cache: dict[str, dict[str, Any]] = {}
            cache_lock = threading.Lock()

            def _load_sub(cik10: str) -> None:
                raw = _sec_get_json(client, f"https://data.sec.gov/submissions/CIK{cik10}.json", limiter, allow_404=True)
                if raw:
                    parsed = _parse_submissions_index(raw)
                    with cache_lock:
                        sub_cache[cik10] = parsed

            with concurrent.futures.ThreadPoolExecutor(max_workers=8) as ex:
                list(ex.map(_load_sub, unique_ciks))
            print(f"[edgar_disclosures] loaded submissions metadata for {len(sub_cache):,}/{len(unique_ciks):,} CIKs", flush=True)

            # 4. Build edgar_filer_profiles spine (base edgar_cik_map + XBRL float + hydrated submissions metadata)
            cik_ds = lance.dataset(ACTIVE_BASE + "edgar_cik_map/", storage_options=so)
            base_ciks = cik_ds.to_table().to_pylist()
            seen_cik10: set[str] = set()
            profile_rows: list[dict[str, Any]] = []

            for row in base_ciks:
                c10 = str(row.get("cik10") or "").strip().zfill(10)
                if not c10 or c10 in seen_cik10:
                    continue
                seen_cik10.add(c10)
                sub_meta = sub_cache.get(c10) or {}
                f_entry = float_map.get(c10)
                pfloat = f_entry[0] if f_entry else None
                pfloat_period = f_entry[1] if f_entry else None
                fcat = sub_meta.get("filer_category")
                tier, is_smid = _classify_market_cap_tier(pfloat, fcat)
                profile_rows.append(
                    {
                        "cik10": c10,
                        "ticker": row.get("ticker") or sub_meta.get("ticker"),
                        "entity_name": sub_meta.get("entity_name") or row.get("title"),
                        "exchange": row.get("exchange") or sub_meta.get("exchange"),
                        "sic_code": sub_meta.get("sic_code"),
                        "sic_description": sub_meta.get("sic_description"),
                        "state_of_incorporation": sub_meta.get("state_of_incorporation"),
                        "filer_category": fcat,
                        "public_float_usd": pfloat,
                        "public_float_period": pfloat_period,
                        "market_cap_tier": tier,
                        "is_small_or_mid_cap": is_smid,
                        "snapshot_date": wm,
                    }
                )

            # Add any reporting CIKs from sub_cache not listed in company_tickers.json
            for c10, sub_meta in sub_cache.items():
                if c10 in seen_cik10:
                    continue
                seen_cik10.add(c10)
                f_entry = float_map.get(c10)
                pfloat = f_entry[0] if f_entry else None
                pfloat_period = f_entry[1] if f_entry else None
                fcat = sub_meta.get("filer_category")
                tier, is_smid = _classify_market_cap_tier(pfloat, fcat)
                profile_rows.append(
                    {
                        "cik10": c10,
                        "ticker": sub_meta.get("ticker"),
                        "entity_name": sub_meta.get("entity_name"),
                        "exchange": sub_meta.get("exchange"),
                        "sic_code": sub_meta.get("sic_code"),
                        "sic_description": sub_meta.get("sic_description"),
                        "state_of_incorporation": sub_meta.get("state_of_incorporation"),
                        "filer_category": fcat,
                        "public_float_usd": pfloat,
                        "public_float_period": pfloat_period,
                        "market_cap_tier": tier,
                        "is_small_or_mid_cap": is_smid,
                        "snapshot_date": wm,
                    }
                )

            profile_by_cik = {r["cik10"]: r for r in profile_rows}

            # Shared primary-document HTML cache so overlapping candidates across categories download once
            html_cache: dict[str, tuple[str, str]] = {}
            html_lock = threading.Lock()

            def _fetch_primary_html(cik10: str, accn: str, fallback_doc: str) -> tuple[str | None, str | None]:
                with html_lock:
                    if accn in html_cache:
                        return html_cache[accn]
                sub_meta = sub_cache.get(cik10) or {}
                rec = (sub_meta.get("by_accn") or {}).get(accn) or {}
                doc_name = rec.get("primary_document") or fallback_doc
                if not doc_name or not doc_name.lower().endswith((".htm", ".html", ".txt")):
                    return None, None
                url = _doc_url(cik10, accn, doc_name)
                txt = _sec_get_text(client, url, limiter)
                if txt:
                    with html_lock:
                        html_cache[accn] = (txt, url)
                    return txt, url
                return None, None

            # 5. Category 1 — Post-M&A Earnout, Escrow, Working Capital, Indemnification & Goodwill Impairment
            ma_rows: list[dict[str, Any]] = []

            def _proc_ma(cand: dict[str, Any]) -> list[dict[str, Any]]:
                c10 = cand["cik10"]
                accn = cand["accession_number"]
                prof = profile_by_cik.get(c10) or {}
                sub_meta = sub_cache.get(c10) or {}
                rec = (sub_meta.get("by_accn") or {}).get(accn) or {}
                items = rec.get("items") or cand.get("items") or []
                txt, url = _fetch_primary_html(c10, accn, cand["efts_doc_name"])
                if not txt or not url:
                    return []
                signals = extract_ma_friction_signals(txt, cand["form_type"], items)
                out: list[dict[str, Any]] = []
                for sig in signals:
                    out.append(
                        {
                            "disclosure_uid": f"{accn}::{sig['friction_subtype']}",
                            "cik10": c10,
                            "ticker": prof.get("ticker"),
                            "entity_name": prof.get("entity_name") or (cand["display_names"][0] if cand["display_names"] else c10),
                            "filer_category": prof.get("filer_category"),
                            "public_float_usd": prof.get("public_float_usd"),
                            "market_cap_tier": prof.get("market_cap_tier", "unclassified_public"),
                            "is_small_or_mid_cap": bool(prof.get("is_small_or_mid_cap", True)),
                            "accession_number": accn,
                            "form_type": rec.get("form_type") or cand["form_type"],
                            "filing_date": rec.get("filing_date") or cand["filing_date"],
                            "period_of_report": rec.get("report_date") or cand["period_of_report"] or None,
                            "friction_subtype": sig["friction_subtype"],
                            "has_active_litigation_or_arbitration": sig["has_active_litigation_or_arbitration"],
                            "dollar_amount_mentioned": sig["dollar_amount_mentioned"],
                            "filing_url": url,
                            "exact_trigger_excerpt": sig["exact_trigger_excerpt"],
                        }
                    )
                return out

            with concurrent.futures.ThreadPoolExecutor(max_workers=8) as ex:
                for batch in ex.map(_proc_ma, ma_list):
                    ma_rows.extend(batch)
            print(f"[edgar_disclosures] extracted {len(ma_rows):,} verified Post-M&A friction disclosures", flush=True)

            # 6. Category 2 — 8-K Items 4.01, 4.02, 5.02 Executive Departures & Governance Red Flags
            gov_rows: list[dict[str, Any]] = []

            def _proc_gov(cand: dict[str, Any]) -> dict[str, Any] | None:
                c10 = cand["cik10"]
                accn = cand["accession_number"]
                prof = profile_by_cik.get(c10) or {}
                sub_meta = sub_cache.get(c10) or {}
                rec = (sub_meta.get("by_accn") or {}).get(accn) or {}
                items = rec.get("items") or cand.get("items") or []
                txt, url = _fetch_primary_html(c10, accn, cand["efts_doc_name"])
                if not txt or not url:
                    return None
                parsed = extract_8k_governance_event(txt, items)
                if not parsed:
                    return None

                fdate_str = rec.get("filing_date") or cand["filing_date"]
                try:
                    fdt = dt.date.fromisoformat(fdate_str)
                except ValueError:
                    fdt = end_dt

                # Check ±90-day 8-K history on the same CIK for paired Item 4.01 (auditor) or Item 4.02 (restatement)
                paired_401_accn: str | None = accn if parsed["has_item_4_01"] else None
                paired_402_accn: str | None = accn if parsed["has_item_4_02"] else None
                for other in sub_meta.get("all_8ks") or []:
                    if other["accession_number"] == accn:
                        continue
                    try:
                        odt = dt.date.fromisoformat(other["filing_date"])
                    except ValueError:
                        continue
                    if abs((fdt - odt).days) <= 90:
                        oitems = set(other.get("items") or [])
                        if "4.01" in oitems and paired_401_accn is None:
                            paired_401_accn = other["accession_number"]
                        if "4.02" in oitems and paired_402_accn is None:
                            paired_402_accn = other["accession_number"]

                return {
                    "event_uid": f"{accn}::8k_gov",
                    "cik10": c10,
                    "ticker": prof.get("ticker"),
                    "entity_name": prof.get("entity_name") or (cand["display_names"][0] if cand["display_names"] else c10),
                    "filer_category": prof.get("filer_category"),
                    "public_float_usd": prof.get("public_float_usd"),
                    "market_cap_tier": prof.get("market_cap_tier", "unclassified_public"),
                    "is_small_or_mid_cap": bool(prof.get("is_small_or_mid_cap", True)),
                    "accession_number": accn,
                    "form_type": rec.get("form_type") or cand["form_type"],
                    "filing_date": fdate_str,
                    "items_reported": parsed["items_reported"],
                    "has_item_4_01": parsed["has_item_4_01"],
                    "has_item_4_02": parsed["has_item_4_02"],
                    "has_item_5_02": parsed["has_item_5_02"],
                    "departed_roles": parsed["departed_roles"],
                    "has_target_exec_exit": parsed["has_target_exec_exit"],
                    "is_abrupt_departure": parsed["is_abrupt_departure"],
                    "has_affirmative_disagreement": parsed["has_affirmative_disagreement"],
                    "has_non_reliance": parsed["has_non_reliance"],
                    "has_material_weakness": parsed["has_material_weakness"],
                    "paired_4_01_within_90d": paired_401_accn is not None,
                    "paired_4_01_accession": paired_401_accn,
                    "paired_4_02_within_90d": paired_402_accn is not None,
                    "paired_4_02_accession": paired_402_accn,
                    "filing_url": url,
                    "exact_trigger_excerpt": parsed["exact_trigger_excerpt"],
                }

            with concurrent.futures.ThreadPoolExecutor(max_workers=8) as ex:
                for row in ex.map(_proc_gov, gov_list):
                    if row is not None:
                        gov_rows.append(row)
            print(f"[edgar_disclosures] extracted {len(gov_rows):,} verified 8-K governance events", flush=True)

            # 7. Category 3 — 10-Q / 10-K Legal Proceedings & Prior-Period Footnote Diffing
            reg_rows: list[dict[str, Any]] = []

            def _proc_reg(cand: dict[str, Any]) -> dict[str, Any] | None:
                c10 = cand["cik10"]
                accn = cand["accession_number"]
                prof = profile_by_cik.get(c10) or {}
                sub_meta = sub_cache.get(c10) or {}
                rec = (sub_meta.get("by_accn") or {}).get(accn) or {}
                form_type = rec.get("form_type") or cand["form_type"]
                fdate_str = rec.get("filing_date") or cand["filing_date"]

                txt, url = _fetch_primary_html(c10, accn, cand["efts_doc_name"])
                if not txt or not url:
                    return None
                curr_paras = extract_legal_proceedings_paragraphs(txt, form_type)
                if not curr_paras:
                    return None

                # Locate up to 2 immediately preceding periodic reports (10-Q / 10-K) for longitudinal diff
                prior_recs = [
                    p
                    for p in (sub_meta.get("periodic_filings") or [])
                    if p["filing_date"] < fdate_str and p["accession_number"] != accn
                ][:2]

                prior_paras_list: list[list[str]] = []
                prior_accn: str | None = None
                prior_fdate: str | None = None
                for pr in prior_recs:
                    ptxt, _purl = _fetch_primary_html(c10, pr["accession_number"], pr["primary_document"])
                    if ptxt:
                        pparas = extract_legal_proceedings_paragraphs(ptxt, pr["form_type"])
                        prior_paras_list.append(pparas)
                        if prior_accn is None:
                            prior_accn = pr["accession_number"]
                            prior_fdate = pr["filing_date"]

                diff = diff_regulatory_disclosures(curr_paras, prior_paras_list)
                if not diff:
                    return None

                return {
                    "disclosure_uid": f"{accn}::legal_proc",
                    "cik10": c10,
                    "ticker": prof.get("ticker"),
                    "entity_name": prof.get("entity_name") or (cand["display_names"][0] if cand["display_names"] else c10),
                    "filer_category": prof.get("filer_category"),
                    "public_float_usd": prof.get("public_float_usd"),
                    "market_cap_tier": prof.get("market_cap_tier", "unclassified_public"),
                    "is_small_or_mid_cap": bool(prof.get("is_small_or_mid_cap", True)),
                    "accession_number": accn,
                    "form_type": form_type,
                    "filing_date": fdate_str,
                    "period_of_report": rec.get("report_date") or cand["period_of_report"] or None,
                    "prior_accession_number": prior_accn,
                    "prior_filing_date": prior_fdate,
                    "agencies_mentioned": diff["agencies_mentioned"],
                    "instruments_mentioned": diff["instruments_mentioned"],
                    "newly_disclosed_agencies": diff["newly_disclosed_agencies"],
                    "newly_disclosed_instruments": diff["newly_disclosed_instruments"],
                    "prior_agencies_mentioned": diff["prior_agencies_mentioned"],
                    "has_prior_period_baseline": diff["has_prior_period_baseline"],
                    "is_first_time_regulatory_disclosure": diff["is_first_time_regulatory_disclosure"],
                    "filing_url": url,
                    "exact_trigger_excerpt": diff["exact_trigger_excerpt"],
                }

            with concurrent.futures.ThreadPoolExecutor(max_workers=6) as ex:
                for row in ex.map(_proc_reg, reg_list):
                    if row is not None:
                        reg_rows.append(row)
            first_time_cnt = sum(1 for r in reg_rows if r["is_first_time_regulatory_disclosure"])
            print(
                f"[edgar_disclosures] extracted {len(reg_rows):,} periodic regulatory disclosures "
                f"({first_time_cnt:,} verified first-time mentions vs prior period)",
                flush=True,
            )

        # 8. Write staged JSONL -> 100% DuckDB SQL normalization, monotonic union & dedup -> Lance v2.1 on R2
        con = duckdb.connect(":memory:")
        con.execute("PRAGMA threads=4;")
        con.execute(f"PRAGMA temp_directory='{stage}';")

        def _write_jsonl(rows: list[dict[str, Any]], fname: str) -> str:
            path = os.path.join(stage, fname)
            with open(path, "w", encoding="utf-8") as fh:
                for r in rows:
                    fh.write(json.dumps(r, separators=(",", ":")) + "\n")
            return path

        fp_jsonl = _write_jsonl(profile_rows, "filer_profiles.jsonl")
        nln_expr = name_norm("entity_name")
        lbase_expr = legal_name_base(nln_expr)
        fp_sql = f"""
            SELECT
                CAST(cik10 AS VARCHAR) AS cik10,
                CAST(ticker AS VARCHAR) AS ticker,
                CAST(entity_name AS VARCHAR) AS entity_name,
                {nln_expr} AS normalized_legal_name,
                {lbase_expr} AS legal_name_base,
                CAST(exchange AS VARCHAR) AS exchange,
                CAST(sic_code AS VARCHAR) AS sic_code,
                CAST(sic_description AS VARCHAR) AS sic_description,
                CAST(state_of_incorporation AS VARCHAR) AS state_of_incorporation,
                CAST(filer_category AS VARCHAR) AS filer_category,
                TRY_CAST(public_float_usd AS DOUBLE) AS public_float_usd,
                CAST(public_float_period AS VARCHAR) AS public_float_period,
                CAST(market_cap_tier AS VARCHAR) AS market_cap_tier,
                CAST(is_small_or_mid_cap AS BOOLEAN) AS is_small_or_mid_cap,
                CAST(snapshot_date AS VARCHAR) AS snapshot_date,
                now() AS ingested_at
            FROM read_json_auto('{fp_jsonl}', sample_size=-1)
            WHERE cik10 IS NOT NULL
            QUALIFY row_number() OVER (PARTITION BY cik10 ORDER BY public_float_usd DESC NULLS LAST) = 1
        """
        n_fp, idx_fp = publish_duckdb_query_to_lance(
            con,
            fp_sql,
            FILER_PROFILES_URI,
            btree_cols=["cik10", "ticker", "normalized_legal_name", "legal_name_base"],
            bitmap_cols=["filer_category", "market_cap_tier", "sic_code", "state_of_incorporation"],
            stage_root=stage,
        )

        def _publish_monotonic_table(
            rows: list[dict[str, Any]],
            fname: str,
            uri: str,
            pk_col: str,
            select_sql: str,
            btree_cols: list[str],
            bitmap_cols: list[str],
        ) -> tuple[int, list[str]]:
            if not rows:
                try:
                    existing_ds = lance.dataset(uri, storage_options=so)
                    return existing_ds.count_rows(), []
                except Exception:  # noqa: BLE001
                    return 0, []
            jpath = _write_jsonl(rows, fname)
            con.execute(f"CREATE OR REPLACE TEMP VIEW v_new AS {select_sql.format(jpath=jpath)}")
            union_sql = "SELECT * FROM v_new"
            if preserve_existing:
                try:
                    existing_tbl = lance.dataset(uri, storage_options=so).to_table()
                    con.register("t_existing", existing_tbl)
                    union_sql = f"""
                        SELECT * FROM (
                            SELECT * FROM v_new
                            UNION ALL BY NAME
                            SELECT * FROM t_existing
                        )
                        QUALIFY row_number() OVER (PARTITION BY {pk_col} ORDER BY ingested_at DESC) = 1
                    """
                except Exception:  # noqa: BLE001
                    pass
            else:
                union_sql = f"""
                    SELECT * FROM v_new
                    QUALIFY row_number() OVER (PARTITION BY {pk_col} ORDER BY filing_date DESC) = 1
                """
            return publish_duckdb_query_to_lance(
                con,
                union_sql,
                uri,
                btree_cols=btree_cols,
                bitmap_cols=bitmap_cols,
                stage_root=stage,
            )

        n_ma, idx_ma = _publish_monotonic_table(
            ma_rows,
            "ma_friction.jsonl",
            MA_FRICTION_URI,
            "disclosure_uid",
            """
            SELECT
                CAST(disclosure_uid AS VARCHAR) AS disclosure_uid,
                CAST(cik10 AS VARCHAR) AS cik10,
                CAST(ticker AS VARCHAR) AS ticker,
                CAST(entity_name AS VARCHAR) AS entity_name,
                CAST(filer_category AS VARCHAR) AS filer_category,
                TRY_CAST(public_float_usd AS DOUBLE) AS public_float_usd,
                CAST(market_cap_tier AS VARCHAR) AS market_cap_tier,
                CAST(is_small_or_mid_cap AS BOOLEAN) AS is_small_or_mid_cap,
                CAST(accession_number AS VARCHAR) AS accession_number,
                CAST(form_type AS VARCHAR) AS form_type,
                TRY_CAST(filing_date AS DATE) AS filing_date,
                TRY_CAST(period_of_report AS DATE) AS period_of_report,
                CAST(friction_subtype AS VARCHAR) AS friction_subtype,
                CAST(has_active_litigation_or_arbitration AS BOOLEAN) AS has_active_litigation_or_arbitration,
                CAST(dollar_amount_mentioned AS VARCHAR) AS dollar_amount_mentioned,
                CAST(filing_url AS VARCHAR) AS filing_url,
                CAST(exact_trigger_excerpt AS VARCHAR) AS exact_trigger_excerpt,
                now() AS ingested_at
            FROM read_json_auto('{jpath}', sample_size=-1)
            """,
            btree_cols=["disclosure_uid", "cik10", "accession_number", "filing_date"],
            bitmap_cols=["friction_subtype", "form_type", "market_cap_tier"],
        )

        n_8k, idx_8k = _publish_monotonic_table(
            gov_rows,
            "gov_8k.jsonl",
            ITEM_8K_URI,
            "event_uid",
            """
            SELECT
                CAST(event_uid AS VARCHAR) AS event_uid,
                CAST(cik10 AS VARCHAR) AS cik10,
                CAST(ticker AS VARCHAR) AS ticker,
                CAST(entity_name AS VARCHAR) AS entity_name,
                CAST(filer_category AS VARCHAR) AS filer_category,
                TRY_CAST(public_float_usd AS DOUBLE) AS public_float_usd,
                CAST(market_cap_tier AS VARCHAR) AS market_cap_tier,
                CAST(is_small_or_mid_cap AS BOOLEAN) AS is_small_or_mid_cap,
                CAST(accession_number AS VARCHAR) AS accession_number,
                CAST(form_type AS VARCHAR) AS form_type,
                TRY_CAST(filing_date AS DATE) AS filing_date,
                CAST(items_reported AS VARCHAR) AS items_reported,
                CAST(has_item_4_01 AS BOOLEAN) AS has_item_4_01,
                CAST(has_item_4_02 AS BOOLEAN) AS has_item_4_02,
                CAST(has_item_5_02 AS BOOLEAN) AS has_item_5_02,
                CAST(departed_roles AS VARCHAR) AS departed_roles,
                CAST(has_target_exec_exit AS BOOLEAN) AS has_target_exec_exit,
                CAST(is_abrupt_departure AS BOOLEAN) AS is_abrupt_departure,
                CAST(has_affirmative_disagreement AS BOOLEAN) AS has_affirmative_disagreement,
                CAST(has_non_reliance AS BOOLEAN) AS has_non_reliance,
                CAST(has_material_weakness AS BOOLEAN) AS has_material_weakness,
                CAST(paired_4_01_within_90d AS BOOLEAN) AS paired_4_01_within_90d,
                CAST(paired_4_01_accession AS VARCHAR) AS paired_4_01_accession,
                CAST(paired_4_02_within_90d AS BOOLEAN) AS paired_4_02_within_90d,
                CAST(paired_4_02_accession AS VARCHAR) AS paired_4_02_accession,
                CAST(filing_url AS VARCHAR) AS filing_url,
                CAST(exact_trigger_excerpt AS VARCHAR) AS exact_trigger_excerpt,
                now() AS ingested_at
            FROM read_json_auto('{jpath}', sample_size=-1)
            """,
            btree_cols=["event_uid", "cik10", "accession_number", "filing_date"],
            bitmap_cols=["form_type", "market_cap_tier"],
        )

        n_lp, idx_lp = _publish_monotonic_table(
            reg_rows,
            "legal_proc.jsonl",
            LEGAL_PROC_URI,
            "disclosure_uid",
            """
            SELECT
                CAST(disclosure_uid AS VARCHAR) AS disclosure_uid,
                CAST(cik10 AS VARCHAR) AS cik10,
                CAST(ticker AS VARCHAR) AS ticker,
                CAST(entity_name AS VARCHAR) AS entity_name,
                CAST(filer_category AS VARCHAR) AS filer_category,
                TRY_CAST(public_float_usd AS DOUBLE) AS public_float_usd,
                CAST(market_cap_tier AS VARCHAR) AS market_cap_tier,
                CAST(is_small_or_mid_cap AS BOOLEAN) AS is_small_or_mid_cap,
                CAST(accession_number AS VARCHAR) AS accession_number,
                CAST(form_type AS VARCHAR) AS form_type,
                TRY_CAST(filing_date AS DATE) AS filing_date,
                TRY_CAST(period_of_report AS DATE) AS period_of_report,
                CAST(prior_accession_number AS VARCHAR) AS prior_accession_number,
                TRY_CAST(prior_filing_date AS DATE) AS prior_filing_date,
                CAST(agencies_mentioned AS VARCHAR) AS agencies_mentioned,
                CAST(instruments_mentioned AS VARCHAR) AS instruments_mentioned,
                CAST(newly_disclosed_agencies AS VARCHAR) AS newly_disclosed_agencies,
                CAST(newly_disclosed_instruments AS VARCHAR) AS newly_disclosed_instruments,
                CAST(prior_agencies_mentioned AS VARCHAR) AS prior_agencies_mentioned,
                CAST(has_prior_period_baseline AS BOOLEAN) AS has_prior_period_baseline,
                CAST(is_first_time_regulatory_disclosure AS BOOLEAN) AS is_first_time_regulatory_disclosure,
                CAST(filing_url AS VARCHAR) AS filing_url,
                CAST(exact_trigger_excerpt AS VARCHAR) AS exact_trigger_excerpt,
                now() AS ingested_at
            FROM read_json_auto('{jpath}', sample_size=-1)
            """,
            btree_cols=["disclosure_uid", "cik10", "accession_number", "filing_date"],
            bitmap_cols=["form_type", "market_cap_tier"],
        )
        con.close()

        ledger_finish(LEDGER_TABLE, rid_fp, feed=FEED, dataset="edgar_filer_profiles", dataset_uri=FILER_PROFILES_URI, status="success", rows_written=n_fp, indices_built=idx_fp, watermark=end_str)
        ledger_finish(LEDGER_TABLE, rid_ma, feed=FEED, dataset="edgar_ma_friction_disclosures", dataset_uri=MA_FRICTION_URI, status="success", rows_written=n_ma, indices_built=idx_ma, watermark=end_str)
        ledger_finish(LEDGER_TABLE, rid_8k, feed=FEED, dataset="edgar_8k_item_events", dataset_uri=ITEM_8K_URI, status="success", rows_written=n_8k, indices_built=idx_8k, watermark=end_str)
        ledger_finish(LEDGER_TABLE, rid_lp, feed=FEED, dataset="edgar_periodic_legal_proceedings", dataset_uri=LEGAL_PROC_URI, status="success", rows_written=n_lp, indices_built=idx_lp, watermark=end_str)

        payload = {
            "status": "success",
            "feed": FEED,
            "window": f"{start_str}..{end_str}",
            "rows": n_ma + n_8k + n_lp,
            "datasets": {
                "edgar_filer_profiles": n_fp,
                "edgar_ma_friction_disclosures": n_ma,
                "edgar_8k_item_events": n_8k,
                "edgar_periodic_legal_proceedings": n_lp,
                "first_time_regulatory_disclosures": first_time_cnt,
            },
        }
        post_trigger_callback(trigger_callback_url, payload)
        return payload
    except Exception as exc:
        err = f"{type(exc).__name__}: {exc}"
        for rid, dname, duri in (
            (rid_fp, "edgar_filer_profiles", FILER_PROFILES_URI),
            (rid_ma, "edgar_ma_friction_disclosures", MA_FRICTION_URI),
            (rid_8k, "edgar_8k_item_events", ITEM_8K_URI),
            (rid_lp, "edgar_periodic_legal_proceedings", LEGAL_PROC_URI),
        ):
            ledger_finish(LEDGER_TABLE, rid, feed=FEED, dataset=dname, dataset_uri=duri, status="error", rows_written=0, indices_built=[], watermark=end_str, error=err)
        post_trigger_callback(trigger_callback_url, {"status": "error", "feed": FEED, "rows": 0, "error": err[:500]})
        raise
    finally:
        shutil.rmtree(stage, ignore_errors=True)


@app.function(
    secrets=MODAL_SECRETS,
    cpu=8,
    memory=32768,
    ephemeral_disk=524288,
    timeout=5400,
    retries=0,
)
def ingest_edgar_disclosures(
    lookback_days: int = 14,
    end_date: str | None = None,
    max_per_query: int = 100,
    max_candidates_per_category: int = 300,
    preserve_existing: bool = True,
    trigger_callback_url: str | None = None,
) -> dict[str, Any]:
    return run_edgar_disclosures_ingest(
        lookback_days=lookback_days,
        end_date=end_date,
        max_per_query=max_per_query,
        max_candidates_per_category=max_candidates_per_category,
        preserve_existing=preserve_existing,
        trigger_callback_url=trigger_callback_url,
    )


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description="Run SEC EDGAR corporate disclosures pipeline")
    ap.add_argument("--lookback-days", type=int, default=45)
    ap.add_argument("--end-date", type=str, default=None)
    ap.add_argument("--max-per-query", type=int, default=50)
    ap.add_argument("--max-candidates", type=int, default=120)
    ap.add_argument("--overwrite", action="store_true")
    args = ap.parse_args()
    res = run_edgar_disclosures_ingest(
        lookback_days=args.lookback_days,
        end_date=args.end_date,
        max_per_query=args.max_per_query,
        max_candidates_per_category=args.max_candidates,
        preserve_existing=not args.overwrite,
    )
    print(json.dumps(res, indent=2))
