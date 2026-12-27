"""Modal & CLI pipeline — Federal District (PACER RSS + CourtListener/RECAP) & Delaware Chancery Civil Commercial Dockets.

Modal app: ``commercial-dockets-pipelines`` (ledger: ``ops.commercial_dockets_runs``).
100% brand-neutral civil commercial litigation pipeline writing ``s3://data-sink/active/civil_commercial_dockets/``
with monotonic history preservation (`QUALIFY row_number() OVER (PARTITION BY docket_uid ORDER BY ingested_at DESC) = 1`):

  1. Same-Day Federal District Court PACER RSS Adapter (`ecf.<court>.uscourts.gov/cgi-bin/rss_outside.pl`):
     Polls all active US District Courts (`FD`) exposing public RSS feeds in `courtlistener_courts`
     with per-court adapter isolation. Captures civil commercial complaints (`-cv-`), TRO /
     preliminary-injunction motions, removals, and breach-of-contract, fiduciary-duty, M&A/earnout,
     and trade-secret filings the day they hit PACER.
  2. Delaware Court of Chancery & Delaware Superior Court CCLD Adapter (`courts.delaware.gov/opinions/`):
     Scrapes live Delaware Court of Chancery civil rulings, letter reports, and Complex Commercial
     Litigation Division (`CCLD`) commercial filings, optionally extracting verbatim dispute
     excerpts from court PDFs via `pdftotext` (`poppler-utils`) to classify breach-of-contract,
     fiduciary-duty, earnout/escrow/merger, and trade-secret disputes.
  3. CourtListener / RECAP Bulk Civil Commercial Dockets Adapter (`com-courtlistener-storage.s3-us-west-2.amazonaws.com`):
     Optional scheduled bulk refresh (`include_courtlistener_bulk=True`) streaming `dockets` and
     `opinion-clusters` via 8-thread `lbzip2` for Federal District (`FD`) commercial Nature-of-Suit
     codes (`190`, `195`, `196`, `120`, `160`, `880`, `830`, `840`, `850`) and `delch`
     (Court of Chancery of Delaware).
"""

from __future__ import annotations

import argparse
import concurrent.futures
import datetime as dt
import email.utils
import hashlib
import html
import json
import os
import re
import shutil
import subprocess
import tempfile
import xml.etree.ElementTree as ET
from typing import Any
from urllib.parse import urlparse

import modal

from core.name_norm import legal_name_base, name_norm
from pipelines._shared.public_ingest_common import (
    ACTIVE_BASE,
    BROWSER_UA,
    MODAL_SECRETS,
    build_ingest_image,
    download_to_file,
    ledger_finish,
    ledger_start,
    post_trigger_callback,
    publish_duckdb_query_to_lance,
    r2_storage_options,
    utc_watermark,
)

from pipelines.commercial_dockets.parsing import (
    CLAIM_RULES as _CLAIM_RULES,
    CORP_TOKEN_RE as _CORP_TOKEN_RE,
    GOV_PLAINTIFF_EXCLUDE_RE as _GOV_PLAINTIFF_EXCLUDE_RE,
    INITIATING_OR_SUBSTANTIVE_ENTRY_RE as _INITIATING_OR_SUBSTANTIVE_ENTRY_RE,
    NON_COMMERCIAL_EXCLUDE_RE as _NON_COMMERCIAL_EXCLUDE_RE,
    classify_commercial_claims,
    clean_party_raw as _clean_party_raw,
    split_case_caption,
)

FEED = "commercial_dockets"
LEDGER_TABLE = "commercial_dockets_runs"
DATASET_NAME = "civil_commercial_dockets"
DATASET_URI = ACTIVE_BASE + DATASET_NAME + "/"

CL_S3_BASE = "https://com-courtlistener-storage.s3-us-west-2.amazonaws.com"
DE_OPINIONS_URL = "https://courts.delaware.gov/opinions/index.aspx"

# Commercial Nature-of-Suit codes in Federal District Courts / CourtListener RECAP
COMMERCIAL_NOS_CODES: set[str] = {
    "110",  # Insurance Contract
    "120",  # Marine Contract
    "150",  # Recovery of Overpayment / Enforcement of Judgment
    "160",  # Stockholders Suits / Fiduciary Duty
    "190",  # Contract: Other Commercial
    "195",  # Contract Product Liability
    "196",  # Franchise Contract
    "830",  # Patent
    "840",  # Trademark
    "850",  # Securities / Commodities / Exchange
    "880",  # Defend Trade Secrets Act of 2016 (DTSA)
}

image = build_ingest_image(
    local_packages=("pipelines.commercial_dockets",),
    apt_packages=("lbzip2", "poppler-utils"),
)
app = modal.App("commercial-dockets-pipelines", image=image)


def _rss_url_for_court(court_id: str, court_url: str | None) -> str:
    if court_url:
        host = (urlparse(court_url).hostname or "").lower()
        m = re.match(r"^(?:www\.)?([a-z0-9]+)\.uscourts\.gov$", host)
        if m:
            return f"https://ecf.{m.group(1)}.uscourts.gov/cgi-bin/rss_outside.pl"
    return f"https://ecf.{court_id}.uscourts.gov/cgi-bin/rss_outside.pl"


def _fetch_pacer_federal_rss_dockets() -> tuple[list[dict[str, Any]], dict[str, int]]:
    """Poll public PACER RSS feeds across all active US Federal District Courts with adapter isolation."""
    import lance
    import requests

    so = r2_storage_options()
    ds_courts = lance.dataset(ACTIVE_BASE + "courtlistener_courts/", storage_options=so)
    courts_tbl = ds_courts.to_table(
        columns=["id", "full_name", "url", "jurisdiction", "pacer_has_rss_feed"]
    ).to_pylist()
    fd_courts = [
        c for c in courts_tbl if c.get("jurisdiction") == "FD" and c.get("pacer_has_rss_feed") == "t"
    ]

    stats = {"courts_polled": len(fd_courts), "courts_ok": 0, "courts_failed": 0, "items_seen": 0, "commercial_kept": 0}
    rows: list[dict[str, Any]] = []

    def _poll_one(court: dict[str, Any]) -> tuple[bool, int, list[dict[str, Any]]]:
        cid = str(court["id"])
        cname = str(court.get("full_name") or cid)
        rss_url = _rss_url_for_court(cid, court.get("url"))
        try:
            r = requests.get(rss_url, headers={"User-Agent": "CoreXDataEngine/1.0"}, timeout=18)
            if r.status_code != 200 or not r.content:
                return False, 0, []
            root = ET.fromstring(r.content)
        except Exception:  # noqa: BLE001
            return False, 0, []

        items = root.findall("./channel/item")
        kept_here: list[dict[str, Any]] = []
        seen_dockets: set[str] = set()

        for it in items:
            title = (it.findtext("title") or "").strip()
            desc_raw = (it.findtext("description") or "").strip()
            link = (it.findtext("link") or "").strip()
            pub_raw = (it.findtext("pubDate") or "").strip()

            # Civil cases only ('-cv-')
            dm = re.match(r"^((?:\d+:)?\d{2}-cv-\d{3,6}(?:-[A-Za-z0-9]+)*)\s+(.*)$", title, flags=re.I)
            if not dm:
                continue
            docket_num, caption = dm.group(1).strip(), dm.group(2).strip()
            desc_clean = re.sub(r"\s+", " ", html.unescape(re.sub(r"<[^>]+>", " ", desc_raw))).strip()
            combined = f"{caption} | {desc_clean}"

            if _NON_COMMERCIAL_EXCLUDE_RE.search(combined):
                continue
            plaintiff, defendant = split_case_caption(caption)
            if not plaintiff or not defendant:
                continue
            if _GOV_PLAINTIFF_EXCLUDE_RE.search(plaintiff):
                continue

            # Require at least one corporate/business entity party OR explicit commercial claim keyword
            claims = classify_commercial_claims(combined, default_commercial=False)
            both_or_either_corp = bool(_CORP_TOKEN_RE.search(plaintiff)) and bool(_CORP_TOKEN_RE.search(defendant))
            either_corp = bool(_CORP_TOKEN_RE.search(plaintiff)) or bool(_CORP_TOKEN_RE.search(defendant))
            is_substantive_entry = bool(_INITIATING_OR_SUBSTANTIVE_ENTRY_RE.search(desc_clean))

            if not claims and not (both_or_either_corp and is_substantive_entry):
                continue
            if not either_corp:
                continue

            if not claims:
                claims = ["commercial_civil_dispute"]

            filed_date = dt.date.today().isoformat()
            if pub_raw:
                try:
                    filed_date = email.utils.parsedate_to_datetime(pub_raw).date().isoformat()
                except Exception:  # noqa: BLE001
                    pass

            dedup_key = f"{cid}::{docket_num}"
            if dedup_key in seen_dockets:
                continue
            seen_dockets.add(dedup_key)

            uid = hashlib.sha256(f"pacer_rss::{cid}::{docket_num}".encode("utf-8")).hexdigest()[:24]
            kept_here.append(
                {
                    "docket_uid": uid,
                    "source_stream": "pacer_federal_rss",
                    "court_id": cid,
                    "court_name": cname,
                    "jurisdiction_tier": "federal_district",
                    "docket_number": docket_num,
                    "date_filed": filed_date,
                    "case_name": caption,
                    "plaintiff_raw": plaintiff,
                    "defendant_raw": defendant,
                    "nature_of_suit": None,
                    "claim_categories": ",".join(claims),
                    "entry_type": desc_clean[:240],
                    "source_url": link or rss_url,
                    "docket_excerpt": f"{docket_num} ({cname}): {caption} — {desc_clean}"[:600],
                }
            )
        return True, len(items), kept_here

    with concurrent.futures.ThreadPoolExecutor(max_workers=16) as ex:
        for ok, n_items, batch in ex.map(_poll_one, fd_courts):
            if ok:
                stats["courts_ok"] += 1
                stats["items_seen"] += n_items
                stats["commercial_kept"] += len(batch)
                rows.extend(batch)
            else:
                stats["courts_failed"] += 1

    print(f"[commercial_dockets] PACER Federal District RSS stats: {stats}", flush=True)
    return rows, stats


def _extract_pdf_commercial_excerpt(pdf_bytes: bytes, stage_dir: str) -> str | None:
    """Extract first 4 pages of a Delaware Court PDF via pdftotext to capture exact dispute summary."""
    if not pdf_bytes or not shutil.which("pdftotext"):
        return None
    fd, pdf_path = tempfile.mkstemp(suffix=".pdf", dir=stage_dir)
    txt_path = pdf_path + ".txt"
    try:
        with os.fdopen(fd, "wb") as fh:
            fh.write(pdf_bytes)
        subprocess.run(["pdftotext", "-f", "1", "-l", "4", pdf_path, txt_path], check=False, timeout=15)
        if not os.path.exists(txt_path):
            return None
        with open(txt_path, "r", encoding="utf-8", errors="replace") as tf:
            raw = tf.read()
        paras = [re.sub(r"\s+", " ", p).strip() for p in re.split(r"\n{2,}", raw)]
        paras = [p for p in paras if len(p) >= 70 and sum(c.isalpha() for c in p) >= 40]
        for p in paras:
            if any(rx.search(p) for _, rx in _CLAIM_RULES):
                return p[:580] + ("..." if len(p) > 580 else "")
        return (paras[0][:580] + ("..." if len(paras[0]) > 580 else "")) if paras else None
    except Exception:  # noqa: BLE001
        return None
    finally:
        for p in (pdf_path, txt_path):
            if os.path.exists(p):
                os.unlink(p)


def _fetch_delaware_chancery_and_ccld(
    stage_dir: str,
    *,
    period: str = "180",
    max_pages: int = 3,
    max_pdf_extracts: int = 30,
) -> list[dict[str, Any]]:
    """Scrape Delaware Court of Chancery + Superior Court Complex Commercial Litigation Division (CCLD)."""
    import requests

    rows: list[dict[str, Any]] = []
    targets = [
        ("delch", "Delaware Court of Chancery", "delaware_chancery", "Court of Chancery", "court of chancery", ""),
        ("delsuper_ccld", "Delaware Superior Court (CCLD)", "delaware_superior_ccld", "Superior Court", "superior court", "CCLD"),
    ]

    pdf_budget = max_pdf_extracts
    with requests.Session() as client:
        client.headers.update({"User-Agent": BROWSER_UA})
        for court_id, court_label, tier, sel_agency, hdn_agency, division in targets:
            try:
                init_url = f"{DE_OPINIONS_URL}?ag={hdn_agency.replace(' ', '+')}"
                r0 = client.get(init_url, timeout=25)
                if r0.status_code != 200:
                    continue
                base_hidden = dict(
                    re.findall(
                        r"<input[^>]*name=[\"']([^\"']+)[\"'][^>]*value=[\"']([^\"']*)[\"']",
                        r0.text,
                        flags=re.I,
                    )
                )
            except Exception as exc:  # noqa: BLE001
                print(f"  WARN DE {court_label} init failed: {exc}", flush=True)
                continue

            for page_no in range(1, max_pages + 1):
                form = dict(base_hidden)
                form["ctlOpinions1selAgencies"] = sel_agency
                form["ctlOpinions1selperiods"] = period
                form["ctlOpinions1selresults"] = "100"
                form["ctlOpinions1hdnagency"] = hdn_agency
                form["ctlOpinions1hdncasetype"] = "Civil"
                form["ctlOpinions1hdndivision"] = division
                form["ctlOpinions1hdnpageno"] = str(page_no)
                try:
                    rp = client.post(init_url, data=form, timeout=25)
                    if rp.status_code != 200:
                        break
                except Exception:  # noqa: BLE001
                    break

                # Update hidden viewstate for subsequent pages
                next_hidden = dict(
                    re.findall(
                        r"<input[^>]*name=[\"']([^\"']+)[\"'][^>]*value=[\"']([^\"']*)[\"']",
                        rp.text,
                        flags=re.I,
                    )
                )
                if next_hidden:
                    base_hidden.update(next_hidden)

                trs = re.findall(r"<tr[^>]*>(.*?)</tr>", rp.text, flags=re.S | re.I)
                if len(trs) <= 1:
                    break

                added_on_page = 0
                for tr in trs[1:]:
                    tds = re.findall(r"<td[^>]*>(.*?)</td>", tr, flags=re.S | re.I)
                    if len(tds) < 7:
                        continue
                    cells = [re.sub(r"\s+", " ", html.unescape(re.sub(r"<[^>]+>", " ", td))).strip() for td in tds]
                    caption, date_str, docket_num, _court_col, case_type, judge, desc = cells[:7]
                    if case_type.lower() == "criminal":
                        continue
                    if division == "CCLD" and "CCLD" not in docket_num.upper():
                        continue

                    links = re.findall(r"href=[\"']([^\"']*download\.aspx\?id=\d+)[\"']", tds[0], flags=re.I)
                    pdf_url = (
                        ("https://courts.delaware.gov" + links[0])
                        if links and links[0].startswith("/")
                        else (links[0] if links else init_url)
                    )

                    try:
                        filed_date = dt.datetime.strptime(date_str, "%m/%d/%Y").date().isoformat()
                    except ValueError:
                        filed_date = dt.date.today().isoformat()

                    plaintiff, defendant = split_case_caption(caption)
                    # Skip non-commercial probate/guardianship/trust-estate Chancery matters ("In re Estate of...", "IMO...")
                    if re.search(r"\b(?:Estate\s+of|Guardianship|Will\s+of|Trust\s+u/a|Minor)\b", caption, re.I):
                        continue
                    if not plaintiff and not defendant and not _CORP_TOKEN_RE.search(caption):
                        continue

                    pdf_excerpt: str | None = None
                    if pdf_budget > 0 and pdf_url.startswith("https://courts.delaware.gov/opinions/download.aspx"):
                        try:
                            pr = client.get(pdf_url, timeout=25)
                            if pr.status_code == 200 and pr.content[:4] == b"%PDF":
                                pdf_excerpt = _extract_pdf_commercial_excerpt(pr.content, stage_dir)
                                pdf_budget -= 1
                        except Exception:  # noqa: BLE001
                            pass

                    combined_text = f"{caption} | {desc} | {pdf_excerpt or ''}"
                    claims = classify_commercial_claims(combined_text, default_commercial=True)
                    excerpt = pdf_excerpt or f"{caption} ({docket_num}, {court_label}, {judge}): {desc}"
                    uid = hashlib.sha256(f"de::{court_id}::{docket_num}::{filed_date}::{desc[:40]}".encode("utf-8")).hexdigest()[:24]

                    rows.append(
                        {
                            "docket_uid": uid,
                            "source_stream": "delaware_courts",
                            "court_id": court_id,
                            "court_name": court_label,
                            "jurisdiction_tier": tier,
                            "docket_number": docket_num,
                            "date_filed": filed_date,
                            "case_name": caption,
                            "plaintiff_raw": plaintiff or _clean_party_raw(caption),
                            "defendant_raw": defendant,
                            "nature_of_suit": "Delaware Chancery / CCLD Commercial",
                            "claim_categories": ",".join(claims),
                            "entry_type": f"{desc} ({judge})"[:240],
                            "source_url": pdf_url,
                            "docket_excerpt": excerpt[:600],
                        }
                    )
                    added_on_page += 1

                if added_on_page == 0 or len(trs) < 100:
                    break

    print(f"[commercial_dockets] Delaware Chancery + CCLD commercial rows extracted: {len(rows):,}", flush=True)
    return rows


def _fetch_courtlistener_bulk_commercial(stage_dir: str, min_date: str = "2024-01-01") -> list[dict[str, Any]]:
    """Stream CourtListener/RECAP bulk dockets archive via 8-thread lbzip2 on Modal NVMe,
    keeping Federal District ('FD') commercial suits and Delaware Court of Chancery ('delch')."""
    import duckdb
    import requests

    r = requests.get(CL_S3_BASE + "/", params={"prefix": "bulk-data/dockets-"}, headers={"User-Agent": BROWSER_UA}, timeout=30)
    r.raise_for_status()
    keys = sorted(re.findall(r"<Key>(bulk-data/dockets-[^<]+\.csv\.bz2)</Key>", r.text))
    if not keys:
        return []
    dockets_key = keys[-1]
    courts_r = requests.get(CL_S3_BASE + "/", params={"prefix": "bulk-data/courts-"}, headers={"User-Agent": BROWSER_UA}, timeout=30)
    courts_keys = sorted(re.findall(r"<Key>(bulk-data/courts-[^<]+\.csv\.bz2)</Key>", courts_r.text))
    courts_key = courts_keys[-1]

    courts_bz2 = os.path.join(stage_dir, "cl_courts.csv.bz2")
    courts_csv = os.path.join(stage_dir, "cl_courts.csv")
    dockets_bz2 = os.path.join(stage_dir, "cl_dockets.csv.bz2")
    dockets_csv = os.path.join(stage_dir, "cl_dockets.csv")

    print(f"[commercial_dockets] downloading CourtListener {courts_key} and {dockets_key} ...", flush=True)
    download_to_file(f"{CL_S3_BASE}/{courts_key}", courts_bz2, timeout=(20, 120))
    subprocess.run(["lbzip2", "-d", "-f", "-n", "8", courts_bz2], check=True)
    if os.path.exists(courts_bz2):
        os.unlink(courts_bz2)

    download_to_file(f"{CL_S3_BASE}/{dockets_key}", dockets_bz2, timeout=(20, 1800))
    print("[commercial_dockets] decompressing dockets.csv.bz2 with lbzip2 -n 8 ...", flush=True)
    subprocess.run(["lbzip2", "-d", "-f", "-n", "8", dockets_bz2], check=True)
    if os.path.exists(dockets_bz2):
        os.unlink(dockets_bz2)

    spill_dir = os.path.join(stage_dir, "cl_spill")
    os.makedirs(spill_dir, exist_ok=True)
    con = duckdb.connect(":memory:")
    con.execute("PRAGMA threads=8;")
    con.execute(f"PRAGMA temp_directory='{spill_dir}';")
    nos_sql = ",".join(f"'{c}'" for c in sorted(COMMERCIAL_NOS_CODES))
    cur = con.execute(
        f"""
        WITH target_courts AS (
            SELECT id AS court_id, full_name AS court_name, jurisdiction
            FROM read_csv('{courts_csv}', all_varchar=true, header=true, sep=',', quote='"', escape='\\', strict_mode=false, null_padding=true, parallel=false, ignore_errors=true, sample_size=-1)
            WHERE jurisdiction = 'FD' OR id = 'delch'
        )
        SELECT
            d.id,
            d.court_id,
            c.court_name,
            c.jurisdiction,
            d.docket_number,
            d.date_filed,
            COALESCE(NULLIF(TRIM(d.case_name), ''), TRIM(d.case_name_short)) AS case_name,
            d.nature_of_suit,
            d.cause,
            d.slug
        FROM read_csv('{dockets_csv}', all_varchar=true, header=true, sep=',', quote='"', escape='\\', strict_mode=false, null_padding=true, parallel=false, ignore_errors=true, sample_size=-1) d
        INNER JOIN target_courts c ON d.court_id = c.court_id
        WHERE TRY_CAST(d.date_filed AS DATE) >= DATE '{min_date}'
          AND (
              d.court_id = 'delch'
              OR substring(trim(COALESCE(d.nature_of_suit, '')), 1, 3) IN ({nos_sql})
              OR regexp_matches(lower(COALESCE(d.cause, '') || ' ' || COALESCE(d.nature_of_suit, '')), 'breach|contract|fiduciary|trade secret|stockholder|merger|earnout')
          )
        """
    )

    out: list[dict[str, Any]] = []
    while True:
        chunk = cur.fetchmany(25000)
        if not chunk:
            break
        for did, cid, cname, _jur, dnum, dfiled, case_name, nos, cause, slug in chunk:
            if not case_name or _NON_COMMERCIAL_EXCLUDE_RE.search(case_name):
                continue
            p, df = split_case_caption(case_name)
            if not p and not df:
                continue
            combined = f"{case_name} | {nos or ''} | {cause or ''}"
            claims = classify_commercial_claims(combined, default_commercial=True)
            url = f"https://www.courtlistener.com/docket/{did}/{slug}/" if slug else f"https://www.courtlistener.com/docket/{did}/"
            out.append(
                {
                    "docket_uid": f"cl_recap::{did}",
                    "source_stream": "courtlistener_recap",
                    "court_id": cid,
                    "court_name": cname,
                    "jurisdiction_tier": "delaware_chancery" if cid == "delch" else "federal_district",
                    "docket_number": dnum,
                    "date_filed": dfiled,
                    "case_name": case_name,
                    "plaintiff_raw": p or _clean_party_raw(case_name),
                    "defendant_raw": df,
                    "nature_of_suit": nos,
                    "claim_categories": ",".join(claims),
                    "entry_type": cause or nos or "RECAP Docket",
                    "source_url": url,
                    "docket_excerpt": f"{case_name} ({dnum}, {cname}) — NOS: {nos or 'N/A'}; Cause: {cause or 'Commercial Civil'}"[:600],
                }
            )
    con.close()
    for p in (courts_csv, dockets_csv):
        if os.path.exists(p):
            os.unlink(p)
    print(f"[commercial_dockets] CourtListener RECAP bulk commercial rows: {len(out):,}", flush=True)
    return out


def run_commercial_dockets_ingest(
    *,
    delaware_period: str = "180",
    delaware_max_pages: int = 3,
    max_pdf_extracts: int = 30,
    include_courtlistener_bulk: bool = False,
    preserve_existing: bool = True,
    trigger_callback_url: str | None = None,
) -> dict[str, Any]:
    """Execute civil commercial docket ingestion and write Lance v2.1 to R2."""
    import duckdb
    import lance

    stage = tempfile.mkdtemp(prefix="comm_dockets_")
    wm = utc_watermark()
    rid = ledger_start(LEDGER_TABLE, FEED, DATASET_NAME, DATASET_URI)
    so = r2_storage_options()

    try:
        pacer_rows, pacer_stats = _fetch_pacer_federal_rss_dockets()
        de_rows = _fetch_delaware_chancery_and_ccld(
            stage,
            period=delaware_period,
            max_pages=delaware_max_pages,
            max_pdf_extracts=max_pdf_extracts,
        )
        cl_rows = _fetch_courtlistener_bulk_commercial(stage) if include_courtlistener_bulk else []

        all_rows = pacer_rows + de_rows + cl_rows
        if not all_rows:
            raise RuntimeError("Zero commercial docket rows fetched across PACER RSS and Delaware Courts")

        jpath = os.path.join(stage, "commercial_dockets.jsonl")
        with open(jpath, "w", encoding="utf-8") as fh:
            for r in all_rows:
                fh.write(json.dumps(r, separators=(",", ":")) + "\n")

        con = duckdb.connect(":memory:")
        con.execute("PRAGMA threads=4;")
        con.execute(f"PRAGMA temp_directory='{stage}';")

        p_norm = name_norm("plaintiff_raw")
        p_base = legal_name_base(p_norm)
        d_norm = name_norm("defendant_raw")
        d_base = legal_name_base(d_norm)

        con.execute(
            f"""
            CREATE OR REPLACE TEMP VIEW v_new_dockets AS
            SELECT
                CAST(docket_uid AS VARCHAR) AS docket_uid,
                CAST(source_stream AS VARCHAR) AS source_stream,
                CAST(court_id AS VARCHAR) AS court_id,
                CAST(court_name AS VARCHAR) AS court_name,
                CAST(jurisdiction_tier AS VARCHAR) AS jurisdiction_tier,
                CAST(docket_number AS VARCHAR) AS docket_number,
                TRY_CAST(date_filed AS DATE) AS date_filed,
                CAST(case_name AS VARCHAR) AS case_name,
                CAST(plaintiff_raw AS VARCHAR) AS plaintiff_raw,
                {p_norm} AS plaintiff_name_norm,
                {p_base} AS plaintiff_legal_base,
                CAST(defendant_raw AS VARCHAR) AS defendant_raw,
                {d_norm} AS defendant_name_norm,
                {d_base} AS defendant_legal_base,
                CAST(nature_of_suit AS VARCHAR) AS nature_of_suit,
                CAST(claim_categories AS VARCHAR) AS claim_categories,
                CAST(entry_type AS VARCHAR) AS entry_type,
                CAST(source_url AS VARCHAR) AS source_url,
                CAST(docket_excerpt AS VARCHAR) AS docket_excerpt,
                now() AS ingested_at
            FROM read_json_auto('{jpath}', sample_size=-1)
            WHERE docket_uid IS NOT NULL
            """
        )

        final_sql = "SELECT * FROM v_new_dockets QUALIFY row_number() OVER (PARTITION BY docket_uid ORDER BY date_filed DESC NULLS LAST) = 1"
        if preserve_existing:
            try:
                existing_tbl = lance.dataset(DATASET_URI, storage_options=so).to_table()
                con.register("t_existing_dockets", existing_tbl)
                final_sql = """
                    SELECT * FROM (
                        SELECT * FROM v_new_dockets
                        UNION ALL BY NAME
                        SELECT * FROM t_existing_dockets
                    )
                    QUALIFY row_number() OVER (PARTITION BY docket_uid ORDER BY ingested_at DESC) = 1
                """
            except Exception:  # noqa: BLE001
                pass

        n_rows, idxs = publish_duckdb_query_to_lance(
            con,
            final_sql,
            DATASET_URI,
            btree_cols=[
                "docket_uid",
                "docket_number",
                "date_filed",
                "plaintiff_legal_base",
                "defendant_legal_base",
                "plaintiff_name_norm",
                "defendant_name_norm",
            ],
            bitmap_cols=["source_stream", "court_id", "jurisdiction_tier"],
            stage_root=stage,
        )
        con.close()

        ledger_finish(LEDGER_TABLE, rid, feed=FEED, dataset=DATASET_NAME, dataset_uri=DATASET_URI, status="success", rows_written=n_rows, indices_built=idxs, watermark=wm)
        payload = {
            "status": "success",
            "feed": FEED,
            "dataset": DATASET_NAME,
            "rows": n_rows,
            "pacer_rss_rows": len(pacer_rows),
            "delaware_rows": len(de_rows),
            "courtlistener_bulk_rows": len(cl_rows),
            "pacer_stats": pacer_stats,
        }
        post_trigger_callback(trigger_callback_url, payload)
        return payload
    except Exception as exc:
        err = f"{type(exc).__name__}: {exc}"
        ledger_finish(LEDGER_TABLE, rid, feed=FEED, dataset=DATASET_NAME, dataset_uri=DATASET_URI, status="error", rows_written=0, indices_built=[], watermark=wm, error=err)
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
def ingest_commercial_dockets(
    delaware_period: str = "180",
    delaware_max_pages: int = 4,
    max_pdf_extracts: int = 40,
    include_courtlistener_bulk: bool = False,
    preserve_existing: bool = True,
    trigger_callback_url: str | None = None,
) -> dict[str, Any]:
    return run_commercial_dockets_ingest(
        delaware_period=delaware_period,
        delaware_max_pages=delaware_max_pages,
        max_pdf_extracts=max_pdf_extracts,
        include_courtlistener_bulk=include_courtlistener_bulk,
        preserve_existing=preserve_existing,
        trigger_callback_url=trigger_callback_url,
    )


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description="Run Federal District & Delaware Chancery commercial dockets pipeline")
    ap.add_argument("--delaware-period", type=str, default="180")
    ap.add_argument("--delaware-max-pages", type=int, default=2)
    ap.add_argument("--max-pdf-extracts", type=int, default=25)
    ap.add_argument("--include-courtlistener-bulk", action="store_true")
    ap.add_argument("--overwrite", action="store_true")
    args = ap.parse_args()
    res = run_commercial_dockets_ingest(
        delaware_period=args.delaware_period,
        delaware_max_pages=args.delaware_max_pages,
        max_pdf_extracts=args.max_pdf_extracts,
        include_courtlistener_bulk=args.include_courtlistener_bulk,
        preserve_existing=not args.overwrite,
    )
    print(json.dumps(res, indent=2))
