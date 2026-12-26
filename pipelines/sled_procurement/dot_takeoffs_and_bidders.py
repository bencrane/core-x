"""Phase 6 Workstream 6.2 — Multi-State DOT Pay-Item Quantity Schedules, Planholders & Bid Tabulations.

Expands `state_dot_pay_items` and `sled_bidders_and_awards` beyond TxDOT across multi-state
departments of transportation and regional public-works letting feeds:
  1. `MDOT (Michigan)` (`mdotjboss.state.mi.us/BidLetting/`):
     - AASHTOWare `estqua.pdf` Schedule of Pay Items (`state_dot_pay_items`, `state='MI'`)
     - AASHTOWare `bidders.pdf` Preliminary Bid List (`sled_bidders_and_awards`, `record_kind='planholder'`)
     - AASHTOWare `resultar.pdf` As-Submitted Ranked Bid Results (`record_kind='bid_tab_bidder'`)
  2. `NCDOT (North Carolina)` (`xfer.services.ncdot.gov/dsplan/2026 & 2027 Highway Letting/`):
     - AASHTOWare Itemized Proposal Schedules inside `Project Proposal.pdf` (`state_dot_pay_items`, `state='NC'`)
  3. `VDOT (Virginia)` (`vdot.virginia.gov/.../bidding/bidresults_*.pdf`):
     - Monthly As-Read Bid Letting Results PDFs (`sled_bidders_and_awards`, `record_kind='bid_tab_bidder'`, `state='VA'`)
  4. `HDOT (Hawaii)` (`highways.hidot.hawaii.gov` `5f6v-rbhq`):
     - Itemized Hawaii DOT Bid Tabulation Pay Items with State Engineer Unit Prices (`state_dot_pay_items`, `state='HI'`)
  5. `TxDOT (Texas)` Pre-Bid Plan Holders (`data.texas.gov` `jd6h-b87p`):
     - Pre-bid `planholder` rows on active upcoming TxDOT lettings (`record_kind='planholder'`, `state='TX'`)
  6. `Cook County Transportation & Countywide Bid Tabulations` (`datacatalog.cookcountyil.gov` `32au-zaqn`)
     and `NYC Citywide Bid Tabulations` (`data.cityofnewyork.us` `9k82-ys7w`):
     - Computes deterministic `bid_rank` (`1, 2, 3...`) per competition ordered by `bid_amount ASC` so runners-up
       (`bid_rank IN (2, 3)`) and low bidders (`bid_rank = 1`) are structured for Phase 7 & Phase 8 analytics.
"""

from __future__ import annotations

import datetime as dt
import os
import re
import subprocess
import tempfile
from collections import defaultdict
from typing import Any

import requests

from pipelines._lib.rate_governor import BROWSER_UA, RateGovernor
from pipelines.sled_procurement.http_client import governed_call
from pipelines.sled_procurement.normalize import (
    compute_dedup_cluster_key,
    parse_iso_date,
    parse_iso_timestamptz,
    py_name_norm,
    safe_json_dumps,
    strip_html,
)


def _now_utc() -> dt.datetime:
    return dt.datetime.now(dt.timezone.utc)


def extract_pdf_layout_lines(
    pdf_bytes: bytes,
    *,
    start_page: int = 0,
    max_pages: int | None = None,
    tail_pages: int | None = None,
) -> list[str]:
    """Extract layout-preserving horizontal text lines from a PDF byte buffer.

    Uses PyMuPDF (`fitz`) word coordinates sorted by `(y_bucket, x0)` (always available in the
    Modal container image), with a local CLI fallback to `pdftotext -layout` when running inside
    a local virtualenv without `fitz`.
    """
    if not pdf_bytes or not pdf_bytes.startswith(b"%PDF"):
        return []

    try:
        import fitz  # PyMuPDF

        doc = fitz.open(stream=pdf_bytes, filetype="pdf")
        total_pg = len(doc)
        if tail_pages is not None:
            p_from = max(0, total_pg - tail_pages)
            p_to = total_pg
        else:
            p_from = max(0, start_page)
            p_to = min(total_pg, p_from + max_pages) if max_pages is not None else total_pg

        lines_out: list[str] = []
        for pno in range(p_from, p_to):
            words = doc[pno].get_text("words")  # (x0, y0, x1, y1, word, block, line, word_no)
            if not words:
                continue
            # Sort top-to-bottom then left-to-right and cluster words within 2.5pt vertical baseline tolerance
            words_sorted = sorted(words, key=lambda w: (float(w[1]), float(w[0])))
            clustered_rows: list[list[tuple[float, float, str]]] = []
            cur_y: float | None = None
            cur_row: list[tuple[float, float, str]] = []
            for w in words_sorted:
                wy = float(w[1])
                item = (float(w[0]), float(w[2]), str(w[4]))
                if cur_y is None or abs(wy - cur_y) <= 2.5:
                    cur_row.append(item)
                    if cur_y is None:
                        cur_y = wy
                else:
                    clustered_rows.append(cur_row)
                    cur_row = [item]
                    cur_y = wy
            if cur_row:
                clustered_rows.append(cur_row)

            for row_words_unsorted in clustered_rows:
                row_words = sorted(row_words_unsorted, key=lambda t: t[0])
                parts: list[str] = []
                prev_x1: float | None = None
                for x0, x1, tok in row_words:
                    if prev_x1 is not None:
                        gap = x0 - prev_x1
                        if gap > 20.0:
                            parts.append("    ")
                        elif gap > 6.0:
                            parts.append("  ")
                        else:
                            parts.append(" ")
                    parts.append(tok)
                    prev_x1 = x1
                lines_out.append("".join(parts).strip())
            lines_out.append("---PAGE_BREAK---")
        doc.close()
        return lines_out
    except ImportError:
        pass
    except Exception:  # noqa: BLE001
        return []

    # Fallback for local .venv smoke tests via poppler pdftotext
    try:
        with tempfile.NamedTemporaryFile(suffix=".pdf") as tf:
            tf.write(pdf_bytes)
            tf.flush()
            cmd = ["pdftotext", "-layout"]
            if tail_pages is None:
                cmd.extend(["-f", str(start_page + 1)])
                if max_pages is not None:
                    cmd.extend(["-l", str(start_page + max_pages)])
            raw_txt = subprocess.check_output(cmd + [tf.name, "-"], stderr=subprocess.DEVNULL, timeout=15).decode(
                "utf-8",
                "replace",
            )
            if tail_pages is not None:
                pages = raw_txt.split("\f")
                raw_txt = "\f".join(pages[-tail_pages:])
            return [ln.strip() for ln in raw_txt.splitlines()]
    except Exception:  # noqa: BLE001
        return []


def _parse_num(raw: str | None) -> float | None:
    if not raw:
        return None
    s = raw.replace(",", "").replace("$", "").strip()
    try:
        return float(s)
    except ValueError:
        return None


# ---------------------------------------------------------------------------
# 1. Michigan DOT (`dot:mdot_mi`): estqua.pdf + bidders.pdf + resultar.pdf
# ---------------------------------------------------------------------------
_MDOT_CALL_HEADER_RE = re.compile(
    r"Letting Call:\s*(\d{6}\s*\d{3}|\d{4}\s*\d{3}).*?Contract ID:\s*([A-Za-z0-9-]+)",
    re.I,
)
_MDOT_PAY_ITEM_LINE_RE = re.compile(
    r"^(\d{4})\s+(.+?)\s+(\d{7})\s+([\d,]+(?:\.\d+)?)\s+([A-Za-z0-9./%-]{1,12})$"
)
_MDOT_PRELIM_CALL_RE = re.compile(r"Call Number:\s*(\d{3})\s+Contract ID:\s*([A-Za-z0-9-]+)", re.I)
_MDOT_PRELIM_VENDOR_RE = re.compile(
    r"^(\d{4,6})\s+(.+?)\s+-\s+([A-Za-z .'-]+),\s*([A-Z]{2})(?:\s+Ph:\s*(\(?\d{3}\)?[-.\s]?\d{3}[-.\s]?\d{4}))?.*$"
)
_MDOT_RES_CALL_RE = re.compile(r"Letting Call:\s*(\d{4}\s*\d{3}|\d{6}\s*\d{3})", re.I)
_MDOT_RES_EST_RE = re.compile(r"Engineer Estimate:\s*\$([\d,]+(?:\.\d{2})?)", re.I)
_MDOT_RES_BIDDER_RE = re.compile(r"^([A-Za-z0-9&.,'() /-]{4,90}?)\s+\$([\d,]+(?:\.\d{2}))$")


def _ingest_mdot_takeoffs_and_bidders(
    now_iso: str,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Harvest Michigan DOT Schedule of Pay Items (`estqua.pdf`), Preliminary Planholders (`bidders.pdf`),
    and As-Submitted Ranked Bid Results (`resultar.pdf`)."""
    pay_items: list[dict[str, Any]] = []
    bidders: list[dict[str, Any]] = []

    gov = RateGovernor(host="mdotjboss.state.mi.us", max_rate=1.5, warmup_rate=1.0, warmup_requests=10, breaker_sleep_s=10.0)
    sess = requests.Session()
    sess.headers.update({"User-Agent": BROWSER_UA})

    try:
        r_home = governed_call(
            gov,
            lambda: sess.get("https://mdotjboss.state.mi.us/BidLetting/BidLettingHome.htm", timeout=20),
        )
        if r_home.status_code >= 400:
            return [], []

        lettings = re.findall(r"getLettingInfo\.htm\?letting=(\d{4}-\d{2}-\d{2})&index=(\d+)", r_home.text)
        seen_dates: set[str] = set()

        for let_dt, idx_str in lettings[:6]:
            if let_dt in seen_dates:
                continue
            seen_dates.add(let_dt)
            det_url = f"https://mdotjboss.state.mi.us/BidLetting/getLettingInfo.htm?letting={let_dt}&index={idx_str}"
            rd = governed_call(gov, lambda _u=det_url: sess.get(_u, timeout=20))
            if rd.status_code >= 400:
                continue

            sol_uid_base = f"dot:mdot_mi:letting:{let_dt}"
            file_names = set(re.findall(r"getFileByName\.htm\?fileName=([^\"'&\s]+)", rd.text, re.I))

            # A. Schedule of Pay Items (`estqua.pdf`)
            estqua_fn = next((f for f in file_names if f.lower().endswith("estqua.pdf")), None)
            if estqua_fn:
                r_eq = governed_call(
                    gov,
                    lambda _f=estqua_fn: sess.get(
                        f"https://mdotjboss.state.mi.us/BidLetting/getFileByName.htm?fileName={_f}",
                        timeout=30,
                    ),
                )
                if r_eq.status_code == 200:
                    cur_contract = f"MDOT-{let_dt}"
                    for ln in extract_pdf_layout_lines(r_eq.content, max_pages=140):
                        m_hdr = _MDOT_CALL_HEADER_RE.search(ln)
                        if m_hdr:
                            cur_contract = m_hdr.group(2).strip()
                            continue
                        m_it = _MDOT_PAY_ITEM_LINE_RE.match(ln)
                        if m_it:
                            lno, desc, code, qty_s, uom = m_it.groups()
                            pay_items.append(
                                {
                                    "pay_item_uid": f"{sol_uid_base}:{cur_contract}:item:{lno}:{code}",
                                    "solicitation_uid": sol_uid_base,
                                    "source_uid": "dot:mdot_mi",
                                    "state": "MI",
                                    "letting_date": let_dt,
                                    "line_number": lno,
                                    "item_code": code,
                                    "item_description": f"[{cur_contract}] {desc.strip()}"[:400],
                                    "quantity": _parse_num(qty_s),
                                    "unit_of_measure": uom.upper(),
                                    "engineer_unit_price": None,
                                    "engineer_extended_amount": None,
                                    "ingested_at": now_iso,
                                }
                            )

            # B. Pre-Bid Planholders / Preliminary Bid List (`bidders.pdf`)
            bidders_fn = next((f for f in file_names if f.lower().endswith("bidders.pdf")), None)
            if bidders_fn:
                r_bd = governed_call(
                    gov,
                    lambda _f=bidders_fn: sess.get(
                        f"https://mdotjboss.state.mi.us/BidLetting/getFileByName.htm?fileName={_f}",
                        timeout=25,
                    ),
                )
                if r_bd.status_code == 200:
                    cur_contract = f"MDOT-{let_dt}"
                    for ln in extract_pdf_layout_lines(r_bd.content, max_pages=80):
                        m_c = _MDOT_PRELIM_CALL_RE.search(ln)
                        if m_c:
                            cur_contract = m_c.group(2).strip()
                            continue
                        m_v = _MDOT_PRELIM_VENDOR_RE.match(ln)
                        if m_v:
                            vid, vraw, vcity, vst, vph = m_v.groups()
                            vname = vraw.split(" - ")[0].strip()
                            if not vname or "vendor" in vname.lower():
                                continue
                            bidders.append(
                                {
                                    "record_uid": f"{sol_uid_base}:{cur_contract}:planholder:{vid}",
                                    "solicitation_uid": sol_uid_base,
                                    "source_uid": "dot:mdot_mi",
                                    "state": "MI",
                                    "record_kind": "planholder",
                                    "company_name": vname[:240],
                                    "normalized_company_name": py_name_norm(vname),
                                    "native_vendor_id": vid,
                                    "dbe_or_cert_flag": None,
                                    "company_city": vcity.strip() if vcity else None,
                                    "company_state": vst.strip() if vst else None,
                                    "company_phone": vph.strip() if vph else None,
                                    "contact_name": None,
                                    "contact_email": None,
                                    "bid_amount": None,
                                    "engineer_estimate": None,
                                    "pct_over_under_estimate": None,
                                    "bid_rank": None,
                                    "is_apparent_low_or_winner": False,
                                    "event_date": let_dt,
                                    "raw_json": safe_json_dumps({"contract_id": cur_contract, "letting_date": let_dt}),
                                    "ingested_at": now_iso,
                                }
                            )

            # C. Post-Opening Ranked As-Submitted Results (`resultar.pdf`)
            res_fn = next((f for f in file_names if f.lower().endswith("resultar.pdf")), None)
            if res_fn:
                r_rs = governed_call(
                    gov,
                    lambda _f=res_fn: sess.get(
                        f"https://mdotjboss.state.mi.us/BidLetting/getFileByName.htm?fileName={_f}",
                        timeout=25,
                    ),
                )
                if r_rs.status_code == 200:
                    cur_call = "000"
                    cur_est: float | None = None
                    cur_rank = 0
                    for ln in extract_pdf_layout_lines(r_rs.content, max_pages=80):
                        m_cl = _MDOT_RES_CALL_RE.search(ln)
                        if m_cl:
                            cur_call = re.sub(r"\s+", "_", m_cl.group(1).strip())
                            cur_est = None
                            cur_rank = 0
                            continue
                        m_es = _MDOT_RES_EST_RE.search(ln)
                        if m_es:
                            cur_est = _parse_num(m_es.group(1))
                            continue
                        if any(
                            k in ln.lower()
                            for k in ("low bid:", "engineer estimate:", "local agreement:", "letting call:")
                        ):
                            continue
                        m_br = _MDOT_RES_BIDDER_RE.match(ln)
                        if m_br:
                            bname, bamt_s = m_br.groups()
                            bname = bname.strip()
                            if bname.lower() in ("bidder", "contractor", "total"):
                                continue
                            bamt = _parse_num(bamt_s)
                            cur_rank += 1
                            pct_diff = (
                                round(((bamt - cur_est) / cur_est) * 100.0, 2)
                                if (bamt and cur_est and cur_est > 0)
                                else None
                            )
                            bidders.append(
                                {
                                    "record_uid": f"{sol_uid_base}:{cur_call}:bidtab:{cur_rank}:{py_name_norm(bname) or 'V'}",
                                    "solicitation_uid": sol_uid_base,
                                    "source_uid": "dot:mdot_mi",
                                    "state": "MI",
                                    "record_kind": "bid_tab_bidder",
                                    "company_name": bname[:240],
                                    "normalized_company_name": py_name_norm(bname),
                                    "native_vendor_id": None,
                                    "dbe_or_cert_flag": None,
                                    "company_city": None,
                                    "company_state": None,
                                    "company_phone": None,
                                    "contact_name": None,
                                    "contact_email": None,
                                    "bid_amount": bamt,
                                    "engineer_estimate": cur_est,
                                    "pct_over_under_estimate": pct_diff,
                                    "bid_rank": cur_rank,
                                    "is_apparent_low_or_winner": cur_rank == 1,
                                    "event_date": let_dt,
                                    "raw_json": safe_json_dumps({"call": cur_call, "letting_date": let_dt}),
                                    "ingested_at": now_iso,
                                }
                            )
    except Exception as exc:  # noqa: BLE001
        print(f"[takeoff:mdot_mi] warn: {type(exc).__name__}: {exc}", flush=True)

    print(f"[takeoff:mdot_mi] pay_items={len(pay_items):,} bidders={len(bidders):,}", flush=True)
    return pay_items, bidders


# ---------------------------------------------------------------------------
# 2. North Carolina DOT (`dot:ncdot`): Itemized Proposals on xfer.services.ncdot.gov
# ---------------------------------------------------------------------------
_NCDOT_ITEM_START_RE = re.compile(
    r"^(\d{4})\s+([0-9]{7,12}-[A-Z])\s+([A-Z0-9]{1,6})\s+(.+?)\s+([\d,]+(?:\.\d+)?)(?:\s+([A-Z]{2,5}))?$"
)
_NCDOT_UOM_TOKENS = {
    "LF",
    "EA",
    "SY",
    "CY",
    "TON",
    "LS",
    "ACR",
    "GAL",
    "LB",
    "SF",
    "CF",
    "MI",
    "DAY",
    "HR",
    "UDAY",
    "WK",
    "MO",
}


def _ingest_ncdot_proposal_pay_items(
    sol_by_uid: dict[str, dict[str, Any]],
    today_iso: str,
    now_iso: str,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Parse AASHTOWare Itemized Proposal schedules from NCDOT `xfer.services.ncdot.gov/dsplan/`."""
    pay_items: list[dict[str, Any]] = []
    new_sols: list[dict[str, Any]] = []

    gov = RateGovernor(host="xfer.services.ncdot.gov", max_rate=2.0, warmup_rate=1.2, warmup_requests=10, breaker_sleep_s=10.0)
    sess = requests.Session()
    sess.headers.update({"User-Agent": BROWSER_UA})

    year_dirs = ("/dsplan/2027%20Highway%20Letting/", "/dsplan/2026%20Highway%20Letting/")
    letting_dirs: list[tuple[str, str]] = []

    try:
        for yd in year_dirs:
            ry = governed_call(gov, lambda _u=f"https://xfer.services.ncdot.gov{yd}": sess.get(_u, timeout=15))
            if ry.status_code >= 400:
                continue
            subs = sorted(
                {
                    h
                    for h in re.findall(r'href=["\']([^"\']+)["\']', ry.text, re.I)
                    if len(h) > len(yd) and re.search(r"/\d{2}-\d{2}-\d{2}/$", h)
                },
                reverse=True,
            )
            for s_dir in subs[:3]:
                m_dt = re.search(r"/(\d{2})-(\d{2})-(\d{2})/$", s_dir)
                let_iso = f"20{m_dt.group(3)}-{m_dt.group(1)}-{m_dt.group(2)}" if m_dt else None
                if let_iso:
                    letting_dirs.append((let_iso, s_dir))
                if len(letting_dirs) >= 3:
                    break
            if len(letting_dirs) >= 3:
                break

        proposals_parsed = 0
        for let_iso, s_dir in letting_dirs:
            pp_dir = f"{s_dir}Plans%20and%20Proposals/"
            rpp = governed_call(gov, lambda _u=f"https://xfer.services.ncdot.gov{pp_dir}": sess.get(_u, timeout=15))
            if rpp.status_code >= 400:
                continue
            proj_folders = sorted(
                {
                    h
                    for h in re.findall(r'href=["\']([^"\']+)["\']', rpp.text, re.I)
                    if len(h) > len(pp_dir) and "C20" in h.upper()
                }
            )
            for pf in proj_folders:
                if proposals_parsed >= 28:
                    break
                m_cid = re.search(r"(C20\d{4,5})", pf, re.I)
                if not m_cid:
                    continue
                cid = m_cid.group(1).upper()
                sol_uid = f"dot:ncdot:{cid}"
                prop_url = f"https://xfer.services.ncdot.gov{pf}Project%20Proposal.pdf"

                rp = governed_call(gov, lambda _u=prop_url: sess.get(_u, timeout=(10, 30)))
                if rp.status_code != 200 or not rp.content.startswith(b"%PDF"):
                    continue
                proposals_parsed += 1

                # Create or enrich the solicitation record for this NCDOT contract
                folder_slug = pf.rstrip("/").split("/")[-1].replace("%20", " ")
                cnty_guess = folder_slug.split("_")[0].title() if "_" in folder_slug else None
                is_open = let_iso >= today_iso
                if sol_uid not in sol_by_uid:
                    title = f"NCDOT Highway Letting Proposal {cid} - {folder_slug} (Letting {let_iso})"[:500]
                    sol_row = {
                        "solicitation_uid": sol_uid,
                        "dedup_cluster_key": compute_dedup_cluster_key(
                            state="NC",
                            buyer_name="North Carolina Department of Transportation",
                            solicitation_number=cid,
                            title=title,
                            due_or_letting_date=let_iso,
                        ),
                        "source_uid": "dot:ncdot",
                        "adapter_family": "state_dot",
                        "solicitation_number": cid,
                        "project_or_contract_id": cid,
                        "source_url": prop_url,
                        "buyer_name": "North Carolina Department of Transportation",
                        "normalized_buyer_name": py_name_norm("North Carolina Department of Transportation"),
                        "buyer_department": "Central Letting",
                        "jurisdiction_level": "state_dot",
                        "authority_type": "highway_dot",
                        "state": "NC",
                        "county": cnty_guess,
                        "county_fips": None,
                        "city": None,
                        "zip_code": None,
                        "dot_district": None,
                        "route_or_location": None,
                        "status": "open" if is_open else "closed",
                        "notice_type": "highway_letting",
                        "posted_date": None,
                        "response_deadline": parse_iso_timestamptz(let_iso),
                        "letting_date": let_iso,
                        "pre_bid_at": None,
                        "pre_bid_mandatory": None,
                        "naics_code": "237310",
                        "nigp_codes": None,
                        "unspsc_codes": None,
                        "native_category_raw": "Highway Construction Itemized Proposal",
                        "prequalification_classes": None,
                        "broad_sector": "construction_civil",
                        "title": title,
                        "description_excerpt": f"{title} | Direct Proposal PDF: {prop_url}",
                        "estimate_min": None,
                        "estimate_max": None,
                        "estimate_display": None,
                        "dbe_goal_pct": None,
                        "set_aside_or_goal_label": None,
                        "working_days_or_duration": None,
                        "contact_name": None,
                        "contact_email": None,
                        "contact_phone": None,
                        "has_pay_items": True,
                        "has_planholders": False,
                        "attachment_urls_json": f'["{prop_url}"]',
                        "raw_json": safe_json_dumps({"contract_id": cid, "letting_date": let_iso, "proposal_url": prop_url}),
                        "first_seen_at": now_iso,
                        "ingested_at": now_iso,
                    }
                    sol_by_uid[sol_uid] = sol_row
                    new_sols.append(sol_row)
                else:
                    sol_by_uid[sol_uid]["has_pay_items"] = True

                # Itemized Proposal sits in the final ~15 pages of Project Proposal.pdf
                lines = extract_pdf_layout_lines(rp.content, tail_pages=18)
                pending_item: dict[str, Any] | None = None
                for ln in lines:
                    if not ln or ln == "---PAGE_BREAK---":
                        continue
                    m_start = _NCDOT_ITEM_START_RE.match(ln)
                    if m_start:
                        if pending_item:
                            pay_items.append(pending_item)
                        lno, icode, _sec, idesc, qty_s, inline_uom = m_start.groups()
                        pending_item = {
                            "pay_item_uid": f"{sol_uid}:item:{lno}:{icode}",
                            "solicitation_uid": sol_uid,
                            "source_uid": "dot:ncdot",
                            "state": "NC",
                            "letting_date": let_iso,
                            "line_number": lno,
                            "item_code": icode,
                            "item_description": idesc.strip()[:400],
                            "quantity": _parse_num(qty_s),
                            "unit_of_measure": inline_uom.upper() if inline_uom else None,
                            "engineer_unit_price": None,
                            "engineer_extended_amount": None,
                            "ingested_at": now_iso,
                        }
                    elif pending_item:
                        toks = ln.split()
                        if toks and toks[-1].upper().rstrip(".") in _NCDOT_UOM_TOKENS and pending_item["unit_of_measure"] is None:
                            pending_item["unit_of_measure"] = toks[-1].upper().rstrip(".")
                            extra_desc = " ".join(toks[:-1]).strip()
                            if extra_desc and "ITEMIZED PROPOSAL" not in extra_desc.upper():
                                pending_item["item_description"] = f"{pending_item['item_description']} {extra_desc}".strip()[:400]
                if pending_item:
                    pay_items.append(pending_item)
    except Exception as exc:  # noqa: BLE001
        print(f"[takeoff:ncdot] warn: {type(exc).__name__}: {exc}", flush=True)

    print(f"[takeoff:ncdot] pay_items={len(pay_items):,} new_proposals={len(new_sols):,}", flush=True)
    return pay_items, new_sols


# ---------------------------------------------------------------------------
# 3. Virginia DOT (`dot:vdot`): Monthly As-Read Bid Letting Results PDFs
# ---------------------------------------------------------------------------
_VDOT_FIRST_BID_RE = re.compile(
    r"^([A-Z0-9]{2,4})\s+\d{4,7}.*?\s([A-Z]\d{3})\s+([A-Z0-9][A-Za-z0-9&.,'() /-]{3,70}?)\s+\$([\d,]+(?:\.\d{2}))"
)
_VDOT_NEXT_BID_RE = re.compile(
    r"^(?:\d{5,7}\s+[A-Z0-9-]+\s+)?([A-Z]\d{3})\s+([A-Z0-9][A-Za-z0-9&.,'() /-]{3,70}?)\s+\$([\d,]+(?:\.\d{2}))"
)


def _ingest_vdot_bid_results(
    sol_by_uid: dict[str, dict[str, Any]],
    now_iso: str,
) -> list[dict[str, Any]]:
    """Parse VDOT monthly `bidresults_*.pdf` into ranked `bid_tab_bidder` rows."""
    bidders: list[dict[str, Any]] = []
    gov = RateGovernor(host="www.vdot.virginia.gov", max_rate=1.5, warmup_rate=1.0, warmup_requests=10, breaker_sleep_s=10.0)
    sess = requests.Session()
    sess.headers.update({"User-Agent": BROWSER_UA})

    # Map order_no -> canonical solicitation_uid if present in `dot:vdot:*`
    vdot_order_map: dict[str, str] = {}
    for suid, srow in sol_by_uid.items():
        if suid.startswith("dot:vdot:") and srow.get("solicitation_number"):
            vdot_order_map[str(srow["solicitation_number"]).strip().upper()] = suid

    try:
        r_idx = governed_call(
            gov,
            lambda: sess.get(
                "https://www.vdot.virginia.gov/doing-business/business-opportunities/highway-contractors/bidding/",
                timeout=20,
            ),
        )
        if r_idx.status_code >= 400:
            return []

        pdf_paths = sorted(
            set(
                re.findall(
                    r'href=["\'](/media/vdotvirginiagov/[^"\']*bidresults_\d{6,8}[^"\']*\.pdf)["\']',
                    r_idx.text,
                    re.I,
                )
            ),
            reverse=True,
        )[:5]

        for rel_p in pdf_paths:
            m_dt = re.search(r"bidresults_(\d{2})(\d{2})(20\d{2}|\d{2})", rel_p, re.I)
            if m_dt:
                yr = m_dt.group(3) if len(m_dt.group(3)) == 4 else f"20{m_dt.group(3)}"
                let_iso = f"{yr}-{m_dt.group(1)}-{m_dt.group(2)}"
            else:
                let_iso = None

            rp = governed_call(gov, lambda _u=f"https://www.vdot.virginia.gov{rel_p}": sess.get(_u, timeout=25))
            if rp.status_code != 200:
                continue

            cur_order: str | None = None
            cur_rank = 0
            for ln in extract_pdf_layout_lines(rp.content, max_pages=30):
                if not ln or ln == "---PAGE_BREAK---":
                    continue
                m1 = _VDOT_FIRST_BID_RE.match(ln)
                if m1:
                    order_no, vcode, cname, amt_s = m1.groups()
                    cur_order = order_no.strip().upper()
                    cur_rank = 1
                else:
                    m2 = _VDOT_NEXT_BID_RE.match(ln)
                    if not m2 or not cur_order:
                        continue
                    vcode, cname, amt_s = m2.groups()
                    cur_rank += 1

                sol_uid = vdot_order_map.get(cur_order, f"dot:vdot:{cur_order}:{let_iso or 'closed'}")
                if sol_uid in sol_by_uid:
                    sol_by_uid[sol_uid]["has_planholders"] = True
                bidders.append(
                    {
                        "record_uid": f"{sol_uid}:bidtab:{let_iso or 'na'}:{cur_rank}:{vcode}",
                        "solicitation_uid": sol_uid,
                        "source_uid": "dot:vdot",
                        "state": "VA",
                        "record_kind": "bid_tab_bidder",
                        "company_name": cname.strip()[:240],
                        "normalized_company_name": py_name_norm(cname),
                        "native_vendor_id": vcode,
                        "dbe_or_cert_flag": None,
                        "company_city": None,
                        "company_state": None,
                        "company_phone": None,
                        "contact_name": None,
                        "contact_email": None,
                        "bid_amount": _parse_num(amt_s),
                        "engineer_estimate": None,
                        "pct_over_under_estimate": None,
                        "bid_rank": cur_rank,
                        "is_apparent_low_or_winner": cur_rank == 1,
                        "event_date": let_iso,
                        "raw_json": safe_json_dumps({"order_no": cur_order, "letting_date": let_iso, "pdf": rel_p}),
                        "ingested_at": now_iso,
                    }
                )
    except Exception as exc:  # noqa: BLE001
        print(f"[takeoff:vdot] warn: {type(exc).__name__}: {exc}", flush=True)

    print(f"[takeoff:vdot] bid_tab_bidders={len(bidders):,}", flush=True)
    return bidders


# ---------------------------------------------------------------------------
# 4. Hawaii DOT (`dot:hdot`), TxDOT Plan Holders (`jd6h-b87p`), Cook County & NYC Ranked Bid Tabs
# ---------------------------------------------------------------------------
def _ingest_socrata_dot_takeoffs_and_planholders(
    sol_by_uid: dict[str, dict[str, Any]],
    now_iso: str,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Ingest:
      - Hawaii DOT itemized bid-tabulation pay items (`highways.hidot.hawaii.gov` `5f6v-rbhq`)
      - TxDOT pre-bid Plan Holders (`data.texas.gov` `jd6h-b87p`)
      - Cook County Dept. of Transportation & Countywide ranked bid tabulations (`32au-zaqn`)
      - NYC Citywide ranked bid tabulations (`9k82-ys7w`)
    """
    pay_items: list[dict[str, Any]] = []
    bidders: list[dict[str, Any]] = []

    sess = requests.Session()
    hdrs = {"User-Agent": BROWSER_UA, "Accept": "application/json"}
    if os.environ.get("SOCRATA_APP_TOKEN"):
        hdrs["X-App-Token"] = os.environ["SOCRATA_APP_TOKEN"]
    sess.headers.update(hdrs)

    # A. Hawaii DOT Itemized Pay Items (`highways.hidot.hawaii.gov` `5f6v-rbhq`)
    gov_hi = RateGovernor(host="highways.hidot.hawaii.gov", max_rate=2.0, warmup_rate=1.2, warmup_requests=10, breaker_sleep_s=10.0)
    hi_cnt = 0
    for offset in (0, 6_000):
        try:
            r_hi = governed_call(
                gov_hi,
                lambda _off=offset: sess.get(
                    "https://highways.hidot.hawaii.gov/resource/5f6v-rbhq.json",
                    params={"$order": ":id DESC", "$limit": "6000", "$offset": str(_off)},
                    timeout=(15, 60),
                ),
            )
            if r_hi.status_code >= 400:
                break
            batch = r_hi.json()
            if not isinstance(batch, list) or not batch:
                break
            for idx, r in enumerate(batch):
                pno = str(r.get("project_no") or r.get("project_no_1") or "").strip()
                icode = str(r.get("item_no") or "").strip()
                idesc = strip_html(r.get("item"), max_len=400)
                if not pno or not (icode or idesc):
                    continue
                yr = str(r.get("year") or "").strip()
                let_dt = parse_iso_date(r.get("date_advertised")) or (f"{yr}-07-01" if re.match(r"^20\d{2}$", yr) else None)
                safe_pno = re.sub(r"[^A-Za-z0-9_.-]", "_", pno)[:60]
                sol_uid = f"dot:hdot:{safe_pno}"
                seq = str(offset + idx + 1)
                pay_items.append(
                    {
                        "pay_item_uid": f"{sol_uid}:item:{icode or 'NA'}:{seq}",
                        "solicitation_uid": sol_uid,
                        "source_uid": "dot:hdot",
                        "state": "HI",
                        "letting_date": let_dt,
                        "line_number": seq,
                        "item_code": icode or None,
                        "item_description": idesc,
                        "quantity": _parse_num(str(r.get("quantity") or "")),
                        "unit_of_measure": str(r.get("unit_used") or "").strip().upper()[:16] or None,
                        "engineer_unit_price": _parse_num(str(r.get("state_estimate_unit_price") or "")),
                        "engineer_extended_amount": _parse_num(str(r.get("state_estimate_amount") or "")),
                        "ingested_at": now_iso,
                    }
                )
                hi_cnt += 1
            if len(batch) < 6_000:
                break
        except Exception as exc:  # noqa: BLE001
            print(f"[takeoff:hdot] warn: {type(exc).__name__}: {exc}", flush=True)
            break

    # B. TxDOT Live Pre-Bid Plan Holders (`data.texas.gov` `jd6h-b87p`)
    gov_tx = RateGovernor(host="data.texas.gov", max_rate=2.0, warmup_rate=1.2, warmup_requests=10, breaker_sleep_s=10.0)
    tx_ccsj_to_uid: dict[str, str] = {}
    for suid, srow in sol_by_uid.items():
        if suid.startswith("dot:txdot:") and srow.get("solicitation_number"):
            tx_ccsj_to_uid[str(srow["solicitation_number"]).strip()] = suid

    tx_ph_cnt = 0
    try:
        r_ph = governed_call(
            gov_tx,
            lambda: sess.get(
                "https://data.texas.gov/resource/jd6h-b87p.json",
                params={"$order": ":id DESC", "$limit": "10000"},
                timeout=(15, 60),
            ),
        )
        if r_ph.status_code == 200 and isinstance(r_ph.json(), list):
            for r in r_ph.json():
                ccsj = str(r.get("controlling_project_id_ccsj") or "").strip()
                vendor = strip_html(r.get("vendor_name"), max_len=240)
                if not ccsj or not vendor:
                    continue
                due_dt = parse_iso_date(r.get("bid_received_until_date_and_time"))
                sol_uid = tx_ccsj_to_uid.get(ccsj, f"dot:txdot:{ccsj}:{due_dt or 'na'}")
                if sol_uid in sol_by_uid:
                    sol_by_uid[sol_uid]["has_planholders"] = True
                bidders.append(
                    {
                        "record_uid": f"{sol_uid}:planholder:{py_name_norm(vendor) or 'V'}",
                        "solicitation_uid": sol_uid,
                        "source_uid": "dot:txdot",
                        "state": "TX",
                        "record_kind": "planholder",
                        "company_name": vendor,
                        "normalized_company_name": py_name_norm(vendor),
                        "native_vendor_id": None,
                        "dbe_or_cert_flag": None,
                        "company_city": strip_html(r.get("county"), max_len=80),
                        "company_state": "TX" if str(r.get("texas_presence") or "").lower() in ("true", "yes", "y", "1") else None,
                        "company_phone": None,
                        "contact_name": None,
                        "contact_email": None,
                        "bid_amount": None,
                        "engineer_estimate": None,
                        "pct_over_under_estimate": None,
                        "bid_rank": None,
                        "is_apparent_low_or_winner": False,
                        "event_date": due_dt,
                        "raw_json": safe_json_dumps(r, max_len=2000),
                        "ingested_at": now_iso,
                    }
                )
                tx_ph_cnt += 1
    except Exception as exc:  # noqa: BLE001
        print(f"[takeoff:txdot_planholders] warn: {type(exc).__name__}: {exc}", flush=True)

    # C. Cook County Dept. of Transportation & Countywide Ranked Bid Tabulations (`32au-zaqn`)
    gov_cook = RateGovernor(host="datacatalog.cookcountyil.gov", max_rate=2.0, warmup_rate=1.2, warmup_requests=10, breaker_sleep_s=10.0)
    cook_bt_cnt = 0
    try:
        r_ck = governed_call(
            gov_cook,
            lambda: sess.get(
                "https://datacatalog.cookcountyil.gov/resource/32au-zaqn.json",
                params={"$order": "bid_opening_date DESC", "$limit": "6000"},
                timeout=(15, 60),
            ),
        )
        if r_ck.status_code == 200 and isinstance(r_ck.json(), list):
            grouped: dict[str, list[dict[str, Any]]] = defaultdict(list)
            for r in r_ck.json():
                cnum = str(r.get("contract_number") or "").strip()
                cname = strip_html(r.get("company_name"), max_len=240)
                if not cnum or not cname or r.get("no_responses") is True:
                    continue
                grouped[cnum].append(r)

            for cnum, comp_rows in grouped.items():
                ranked = sorted(
                    comp_rows,
                    key=lambda x: (_parse_num(str(x.get("bid_amount") or "")) is None, _parse_num(str(x.get("bid_amount") or "")) or 0.0),
                )
                for rank_i, r in enumerate(ranked, start=1):
                    cname = strip_html(r.get("company_name"), max_len=240)
                    if not cname:
                        continue
                    bamt = _parse_num(str(r.get("bid_amount") or ""))
                    ev_dt = parse_iso_date(r.get("bid_opening_date"))
                    sol_uid = f"socrata:datacatalog.cookcountyil.gov:32au-zaqn:{cnum}"
                    bidders.append(
                        {
                            "record_uid": f"{sol_uid}:ranked:{rank_i}:{py_name_norm(cname) or 'V'}",
                            "solicitation_uid": sol_uid,
                            "source_uid": "socrata:datacatalog.cookcountyil.gov:32au-zaqn",
                            "state": "IL",
                            "record_kind": "bid_tab_bidder",
                            "company_name": cname,
                            "normalized_company_name": py_name_norm(cname),
                            "native_vendor_id": None,
                            "dbe_or_cert_flag": None,
                            "company_city": strip_html(r.get("city"), max_len=80),
                            "company_state": strip_html(r.get("state"), max_len=2),
                            "company_phone": None,
                            "contact_name": strip_html(r.get("procurement_contact"), max_len=120),
                            "contact_email": None,
                            "bid_amount": bamt,
                            "engineer_estimate": None,
                            "pct_over_under_estimate": None,
                            "bid_rank": rank_i if bamt is not None else None,
                            "is_apparent_low_or_winner": bool(rank_i == 1 and bamt is not None),
                            "event_date": ev_dt,
                            "raw_json": safe_json_dumps(r, max_len=2000),
                            "ingested_at": now_iso,
                        }
                    )
                    cook_bt_cnt += 1
    except Exception as exc:  # noqa: BLE001
        print(f"[takeoff:cook_bidtabs] warn: {type(exc).__name__}: {exc}", flush=True)

    print(
        f"[takeoff:socrata_dots] hdot_pay_items={hi_cnt:,} txdot_planholders={tx_ph_cnt:,} cook_ranked_bidders={cook_bt_cnt:,}",
        flush=True,
    )
    return pay_items, bidders


def expand_multi_dot_takeoffs_and_bidders(
    all_solicitations: list[dict[str, Any]],
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]]]:
    """Top-level Phase 6 Workstream 6.2 orchestrator returning `(extra_solicitations, extra_pay_items, extra_bidders)`."""
    now = _now_utc()
    today_iso = now.strftime("%Y-%m-%d")
    now_iso = now.isoformat()

    sol_by_uid: dict[str, dict[str, Any]] = {
        str(s["solicitation_uid"]): s for s in all_solicitations if s.get("solicitation_uid")
    }

    extra_sols: list[dict[str, Any]] = []
    extra_pay_items: list[dict[str, Any]] = []
    extra_bidders: list[dict[str, Any]] = []

    mdot_items, mdot_bidders = _ingest_mdot_takeoffs_and_bidders(now_iso=now_iso)
    extra_pay_items.extend(mdot_items)
    extra_bidders.extend(mdot_bidders)

    nc_items, nc_sols = _ingest_ncdot_proposal_pay_items(sol_by_uid=sol_by_uid, today_iso=today_iso, now_iso=now_iso)
    extra_pay_items.extend(nc_items)
    extra_sols.extend(nc_sols)

    vdot_bidders = _ingest_vdot_bid_results(sol_by_uid=sol_by_uid, now_iso=now_iso)
    extra_bidders.extend(vdot_bidders)

    soc_items, soc_bidders = _ingest_socrata_dot_takeoffs_and_planholders(sol_by_uid=sol_by_uid, now_iso=now_iso)
    extra_pay_items.extend(soc_items)
    extra_bidders.extend(soc_bidders)

    print(
        f"[takeoff:total] extra_sols={len(extra_sols):,} extra_pay_items={len(extra_pay_items):,} extra_bidders={len(extra_bidders):,}",
        flush=True,
    )
    return extra_sols, extra_pay_items, extra_bidders
