"""Phase 2 Secondary Multi-Tenant GovTech SaaS Engines:
  - `ionwave`        : `https://<slug>.ionwave.net/` signed session `SourcingEvents.aspx?e=...` open & awarded grids
  - `publicpurchase` : `https://www.publicpurchase.com/gems/<slug>/buyer/public/publicInfo` active bid boards
"""

from __future__ import annotations

import datetime as dt
import re
import time
from typing import Any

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


def ingest_ionwave_sources(
    sources: list[SourceSpec],
    *,
    include_awarded: bool = False,
) -> tuple[list[dict[str, Any]], list[SourceRunReceipt]]:
    """Ingest Current Bids (and optionally Awarded Bids) across verified *.ionwave.net public portals."""
    solicitations: list[dict[str, Any]] = []
    receipts: list[SourceRunReceipt] = []
    if not sources:
        return solicitations, receipts

    # IonWave enforces ~20 req/min across *.ionwave.net SourcingEvents.aspx; pace at ~3.2s per tenant
    now_iso = _now_utc().isoformat()
    consecutive_throttled = 0

    for src in sources:
        t0 = _now_utc()
        host = f"{src.tenant_slug}.ionwave.net"
        gov = RateGovernor(host=host, max_rate=0.33, warmup_rate=0.30, warmup_requests=10, breaker_sleep_s=3.0)
        time.sleep(3.2)
        sess = requests.Session()
        sess.headers.update({"User-Agent": BROWSER_UA})

        status = "ok"
        last_http: int | None = None
        err_msg: str | None = None
        rows_fetched = 0
        rows_open = 0

        try:
            r_login = governed_call(gov, lambda _h=host: sess.get(f"https://{_h}/", timeout=(8, 20)))
            last_http = r_login.status_code
            if r_login.status_code >= 400:
                status = "http_error"
                err_msg = f"HTTP {r_login.status_code} on Login.aspx"
            else:
                links = re.findall(
                    r'href=["\'](SourcingEvents\.aspx\?e=[^"\']+)["\'][^>]*>(.*?)</a>',
                    r_login.text,
                    re.I | re.S,
                )
                for rel_href, raw_lbl in links:
                    lbl = (strip_html(raw_lbl, max_len=80) or "").lower()
                    if "current" in lbl or "open" in lbl:
                        row_status = "open"
                    elif include_awarded and "awarded" in lbl and "non" not in lbl:
                        row_status = "awarded"
                    else:
                        continue

                    r_grid = governed_call(
                        gov,
                        lambda _h=host, _rh=rel_href: sess.get(f"https://{_h}/{_rh}", timeout=(10, 25)),
                    )
                    last_http = r_grid.status_code
                    if r_grid.status_code == 429:
                        status = "throttled"
                        err_msg = "HTTP 429 on SourcingEvents.aspx"
                        continue
                    if r_grid.status_code >= 400 or "Invalid Address Requested" in r_grid.text[:1500]:
                        status = "http_error"
                        err_msg = f"HTTP {r_grid.status_code} on SourcingEvents.aspx"
                        continue

                    trs = re.findall(
                        r'<tr[^>]*class=["\'][^"\']*(?:rgRow|rgAltRow)[^"\']*["\'][^>]*>(.*?)</tr>',
                        r_grid.text,
                        re.S | re.I,
                    )
                    for idx, tr in enumerate(trs):
                        cells = [
                            strip_html(c, max_len=400) or ""
                            for c in re.findall(r"<td[^>]*>(.*?)</td>", tr, re.S | re.I)
                        ]
                        # Typical IonWave columns: ['', Bid Number, Title, Type, Department, Issue Date, Close Date]
                        non_empty = [c for c in cells if c]
                        if len(cells) < 5 or len(non_empty) < 3:
                            continue
                        bid_no = (cells[1] or cells[0] or f"iw_{idx}").strip()
                        title = (cells[2] if len(cells) > 2 and cells[2] else non_empty[1]).strip()
                        if not title or "no records to display" in title.lower():
                            continue

                        ev_type = cells[3] if len(cells) > 3 else "RFB"
                        dept = cells[4] if len(cells) > 4 else None
                        issue_raw = cells[5] if len(cells) > 5 else None
                        close_raw = re.sub(r"\s*\([A-Z]{2,4}\)\s*$", "", cells[6] if len(cells) > 6 else "")

                        issue_dt = parse_iso_date(issue_raw)
                        close_dt = parse_iso_date(close_raw)
                        close_ts = parse_iso_timestamptz(close_raw)
                        buyer_clean = src.agency_name.replace(" (IonWave Portal)", "").strip()
                        sector = classify_broad_sector(
                            title=title,
                            description=dept,
                            native_category=ev_type,
                            authority_type=src.authority_type,
                        )

                        rows_fetched += 1
                        if row_status == "open":
                            rows_open += 1

                        solicitations.append(
                            {
                                "solicitation_uid": f"{src.source_uid}:{re.sub(r'[^A-Za-z0-9_.-]', '_', bid_no)}",
                                "dedup_cluster_key": compute_dedup_cluster_key(
                                    state=src.state,
                                    buyer_name=buyer_clean,
                                    solicitation_number=bid_no,
                                    title=title,
                                    due_or_letting_date=close_dt or issue_dt,
                                ),
                                "source_uid": src.source_uid,
                                "adapter_family": "ionwave",
                                "solicitation_number": bid_no,
                                "project_or_contract_id": bid_no,
                                "source_url": f"https://{host}/Login.aspx",
                                "buyer_name": buyer_clean,
                                "normalized_buyer_name": py_name_norm(buyer_clean),
                                "buyer_department": dept or None,
                                "jurisdiction_level": src.jurisdiction_level,
                                "authority_type": src.authority_type,
                                "state": src.state,
                                "county": None,
                                "county_fips": src.county_fips,
                                "city": src.city,
                                "zip_code": None,
                                "dot_district": None,
                                "route_or_location": None,
                                "status": row_status,
                                "notice_type": ev_type or "solicitation",
                                "posted_date": issue_dt,
                                "response_deadline": close_ts,
                                "letting_date": close_dt if sector == "construction_civil" else None,
                                "pre_bid_at": None,
                                "pre_bid_mandatory": None,
                                "naics_code": None,
                                "nigp_codes": None,
                                "unspsc_codes": None,
                                "native_category_raw": ev_type or None,
                                "prequalification_classes": None,
                                "broad_sector": sector,
                                "title": title[:500],
                                "description_excerpt": f"{title} | {ev_type or ''} | {dept or ''}".strip(" |"),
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
        except ThrottleHalt:
            consecutive_throttled += 1
            receipts.append(
                SourceRunReceipt(
                    source_uid=src.source_uid,
                    started_at=t0,
                    completed_at=_now_utc(),
                    status="throttled",
                    http_status=last_http,
                    error_detail=f"ThrottleHalt tripped on {host}",
                )
            )
            if consecutive_throttled >= 3:
                break
            time.sleep(10.0)
            continue
        except Exception as exc:  # noqa: BLE001
            status = "http_error"
            err_msg = f"{type(exc).__name__}: {exc}"

        consecutive_throttled = 0

        receipts.append(
            SourceRunReceipt(
                source_uid=src.source_uid,
                started_at=t0,
                completed_at=_now_utc(),
                status=status,
                http_status=last_http,
                rows_fetched=rows_fetched,
                rows_open=rows_open,
                rows_new_delta=rows_open,
                watermark_before=src.watermark_cursor,
                watermark_after=f"iw:{_now_utc().strftime('%Y-%m-%d')}:{rows_open}",
                error_detail=err_msg,
            )
        )

    print(
        f"[ionwave] polled {len(receipts)} portals -> {len(solicitations):,} rows "
        f"(open={sum(r.rows_open for r in receipts):,})",
        flush=True,
    )
    return solicitations, receipts


def ingest_publicpurchase_sources(
    sources: list[SourceSpec],
) -> tuple[list[dict[str, Any]], list[SourceRunReceipt]]:
    """Ingest active bid tables from verified PublicPurchase agency publicInfo boards."""
    solicitations: list[dict[str, Any]] = []
    receipts: list[SourceRunReceipt] = []
    if not sources:
        return solicitations, receipts

    gov = RateGovernor(
        host="www.publicpurchase.com",
        max_rate=1.0,
        warmup_rate=0.8,
        warmup_requests=15,
        breaker_sleep_s=15.0,
    )
    sess = requests.Session()
    sess.headers.update({"User-Agent": BROWSER_UA})
    now_iso = _now_utc().isoformat()

    for src in sources:
        t0 = _now_utc()
        status = "ok"
        last_http: int | None = None
        err_msg: str | None = None
        rows_open = 0

        try:
            resp = governed_call(gov, lambda _u=src.portal_url: sess.get(_u, timeout=(8, 20)))
            last_http = resp.status_code
            if resp.status_code >= 400:
                status = "http_error"
                err_msg = f"HTTP {resp.status_code}"
            else:
                m_tbl = re.search(r'<table[^>]*class=["\'][^"\']*tabHome[^"\']*["\'][^>]*>(.*?)</table>', resp.text, re.S | re.I)
                if m_tbl:
                    for idx, tr in enumerate(re.findall(r"<tr[^>]*>(.*?)</tr>", m_tbl.group(1), re.S | re.I)):
                        if "<th" in tr.lower() or "no bids about to end" in tr.lower():
                            continue
                        cells = [strip_html(c, max_len=350) or "" for c in re.findall(r"<td[^>]*>(.*?)</td>", tr, re.S | re.I)]
                        if len(cells) < 3 or not cells[0]:
                            continue
                        title = cells[0].strip()
                        start_dt = parse_iso_date(cells[1])
                        end_dt = parse_iso_date(cells[2])
                        end_ts = parse_iso_timestamptz(cells[2])
                        href_m = re.search(r"bidId=(\d+)", tr, re.I)
                        bid_id = href_m.group(1) if href_m else f"pp_{idx}_{re.sub(r'[^A-Za-z0-9]', '', title)[:20]}"
                        buyer_clean = src.agency_name.replace(" (PublicPurchase)", "").strip()
                        sector = classify_broad_sector(title=title, authority_type=src.authority_type)
                        rows_open += 1

                        solicitations.append(
                            {
                                "solicitation_uid": f"{src.source_uid}:{bid_id}",
                                "dedup_cluster_key": compute_dedup_cluster_key(
                                    state=src.state,
                                    buyer_name=buyer_clean,
                                    solicitation_number=bid_id,
                                    title=title,
                                    due_or_letting_date=end_dt,
                                ),
                                "source_uid": src.source_uid,
                                "adapter_family": "publicpurchase",
                                "solicitation_number": bid_id,
                                "project_or_contract_id": bid_id,
                                "source_url": src.portal_url,
                                "buyer_name": buyer_clean,
                                "normalized_buyer_name": py_name_norm(buyer_clean),
                                "buyer_department": None,
                                "jurisdiction_level": src.jurisdiction_level,
                                "authority_type": src.authority_type,
                                "state": src.state,
                                "county": None,
                                "county_fips": src.county_fips,
                                "city": src.city,
                                "zip_code": None,
                                "dot_district": None,
                                "route_or_location": None,
                                "status": "open",
                                "notice_type": "invitation_to_bid",
                                "posted_date": start_dt,
                                "response_deadline": end_ts,
                                "letting_date": end_dt if sector == "construction_civil" else None,
                                "pre_bid_at": None,
                                "pre_bid_mandatory": None,
                                "naics_code": None,
                                "nigp_codes": None,
                                "unspsc_codes": None,
                                "native_category_raw": None,
                                "prequalification_classes": None,
                                "broad_sector": sector,
                                "title": title[:500],
                                "description_excerpt": title,
                                "estimate_min": None,
                                "estimate_max": None,
                                "estimate_display": None,
                                "dbe_goal_pct": None,
                                "set_aside_or_goal_label": None,
                                "working_days_or_duration": cells[3] if len(cells) > 3 else None,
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
        except ThrottleHalt:
            receipts.append(
                SourceRunReceipt(
                    source_uid=src.source_uid,
                    started_at=t0,
                    completed_at=_now_utc(),
                    status="throttled",
                    http_status=last_http,
                    error_detail="ThrottleHalt tripped on publicpurchase.com",
                )
            )
            break
        except Exception as exc:  # noqa: BLE001
            status = "http_error"
            err_msg = f"{type(exc).__name__}: {exc}"

        receipts.append(
            SourceRunReceipt(
                source_uid=src.source_uid,
                started_at=t0,
                completed_at=_now_utc(),
                status=status,
                http_status=last_http,
                rows_fetched=rows_open,
                rows_open=rows_open,
                rows_new_delta=rows_open,
                watermark_before=src.watermark_cursor,
                watermark_after=f"pp:{_now_utc().strftime('%Y-%m-%d')}:{rows_open}",
                error_detail=err_msg,
            )
        )

    print(f"[publicpurchase] polled {len(receipts)} boards -> {len(solicitations):,} open rows", flush=True)
    return solicitations, receipts
