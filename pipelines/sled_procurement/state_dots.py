"""Phase 1 State DOT Letting, Pay-Item Schedule, Planholder & Bid-Tabulation adapters.

Covers 12 State DOT sources (`dot:*`), populating:
  - `sled_solicitations`      : Active & upcoming highway, bridge, earthwork, paving, and civil lettings
  - `state_dot_pay_items`     : Itemized construction quantities and units (`CY`, `TON`, `LF`, `SY`, `LS`, etc.)
  - `sled_bidders_and_awards` : Pre-bid planholders and post-opening ranked contractor bid tabulations
"""

from __future__ import annotations

import datetime as dt
import io
import json
import re
from typing import Any

import requests

from pipelines._lib.rate_governor import BROWSER_UA, RateGovernor
from pipelines.sled_procurement.http_client import governed_call
from pipelines.sled_procurement.ledger import SourceRunReceipt, SourceSpec
from pipelines.sled_procurement.normalize import (
    classify_broad_sector,
    compute_dedup_cluster_key,
    extract_dbe_pct,
    parse_iso_date,
    parse_iso_timestamptz,
    parse_money_range,
    py_name_norm,
    safe_json_dumps,
    strip_html,
)


def _now_utc() -> dt.datetime:
    return dt.datetime.now(dt.timezone.utc)


def _ingest_txdot(
    src: SourceSpec,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]], SourceRunReceipt]:
    """Ingest TxDOT active/upcoming letting projects, itemized pay-item schedules (qh8x-rm8r),
    and ranked contractor bid tabulations (de7b-7dna) via official data.texas.gov SODA feeds."""
    t0 = _now_utc()
    now_iso = t0.isoformat()
    today_iso = t0.strftime("%Y-%m-%d")

    solicitations_by_uid: dict[str, dict[str, Any]] = {}
    pay_items: list[dict[str, Any]] = []
    bidders: list[dict[str, Any]] = []

    gov = RateGovernor(host="data.texas.gov", max_rate=2.0, warmup_rate=1.5, warmup_requests=15, breaker_sleep_s=10.0)
    sess = requests.Session()
    hdrs = {"User-Agent": BROWSER_UA, "Accept": "application/json"}
    import os

    if os.environ.get("SOCRATA_APP_TOKEN"):
        hdrs["X-App-Token"] = os.environ["SOCRATA_APP_TOKEN"]
    sess.headers.update(hdrs)

    status = "ok"
    last_http: int | None = None
    err_msg: str | None = None

    try:
        # 1. Official & Unofficial Bid Items (qh8x-rm8r) for upcoming & recent 2026-2027 lettings
        item_offset = 0
        item_page = 10_000
        while item_offset < 60_000:
            resp = governed_call(
                gov,
                lambda _off=item_offset: sess.get(
                    "https://data.texas.gov/resource/qh8x-rm8r.json",
                    params={
                        "$where": "project_approved_let_date >= '2026-06-01T00:00:00'",
                        "$order": "project_approved_let_date DESC, controlling_project_id_ccsj ASC",
                        "$limit": str(item_page),
                        "$offset": str(_off),
                    },
                    timeout=(15, 120),
                ),
            )
            last_http = resp.status_code
            if resp.status_code >= 400:
                status = "http_error"
                err_msg = f"TxDOT qh8x-rm8r HTTP {resp.status_code}"
                break
            batch = resp.json()
            if not isinstance(batch, list) or not batch:
                break

            for row in batch:
                ccsj = str(row.get("controlling_project_id_ccsj") or row.get("control_section_job_csj") or "").strip()
                if not ccsj:
                    continue
                let_dt = parse_iso_date(row.get("project_approved_let_date") or row.get("bids_will_be_opened_date"))
                sol_uid = f"{src.source_uid}:{ccsj}:{let_dt or 'na'}"

                if sol_uid not in solicitations_by_uid:
                    hwy = strip_html(row.get("highway"), max_len=80) or ""
                    cnty = strip_html(row.get("county"), max_len=80) or ""
                    pclass = strip_html(row.get("project_classification") or row.get("design_standard") or "Highway Construction", max_len=200)
                    title = f"{hwy} - {pclass} ({cnty} County, CCSJ {ccsj})".strip(" -")
                    est_min, est_max, est_disp = parse_money_range(row.get("sealed_engineer_s_estimate"))
                    due_ts = parse_iso_timestamptz(row.get("bid_recieved_until_date_and") or row.get("bids_will_be_opened_date"))
                    is_open = bool(let_dt and let_dt >= today_iso)
                    w_days = row.get("maximum_number_of_working")
                    w_str = f"{int(float(w_days))} Working Days" if w_days and str(w_days).replace(".", "").isdigit() else None

                    solicitations_by_uid[sol_uid] = {
                        "solicitation_uid": sol_uid,
                        "dedup_cluster_key": compute_dedup_cluster_key(
                            state="TX",
                            buyer_name=src.agency_name,
                            solicitation_number=ccsj,
                            title=title,
                            due_or_letting_date=let_dt,
                        ),
                        "source_uid": src.source_uid,
                        "adapter_family": "state_dot",
                        "solicitation_number": ccsj,
                        "project_or_contract_id": str(row.get("project_number") or row.get("project_id") or ccsj),
                        "source_url": "https://www.txdot.gov/business/letting-bids/letting-schedule.html",
                        "buyer_name": src.agency_name,
                        "normalized_buyer_name": src.normalized_agency_name,
                        "buyer_department": strip_html(row.get("district_division"), max_len=120),
                        "jurisdiction_level": "state_dot",
                        "authority_type": "highway_dot",
                        "state": "TX",
                        "county": cnty or None,
                        "county_fips": None,
                        "city": strip_html(row.get("proposal_city"), max_len=100),
                        "zip_code": str(row.get("proposal_zip_code") or "")[:10] or None,
                        "dot_district": strip_html(row.get("district_division"), max_len=80),
                        "route_or_location": hwy or None,
                        "status": "open" if is_open else "closed",
                        "notice_type": "highway_letting",
                        "posted_date": parse_iso_date(row.get("proposal_published_date")),
                        "response_deadline": due_ts,
                        "letting_date": let_dt,
                        "pre_bid_at": None,
                        "pre_bid_mandatory": bool(row.get("mandatory_pre_bidders")) if row.get("mandatory_pre_bidders") is not None else None,
                        "naics_code": "237310",
                        "nigp_codes": None,
                        "unspsc_codes": None,
                        "native_category_raw": pclass,
                        "prequalification_classes": strip_html(row.get("let_type"), max_len=120),
                        "broad_sector": "construction_civil",
                        "title": title[:500],
                        "description_excerpt": f"{title} | {row.get('specification_description') or ''}".strip(" |"),
                        "estimate_min": est_min,
                        "estimate_max": est_max,
                        "estimate_display": est_disp,
                        "dbe_goal_pct": None,
                        "set_aside_or_goal_label": None,
                        "working_days_or_duration": w_str,
                        "contact_name": strip_html(row.get("contact_full_name"), max_len=160),
                        "contact_email": None,
                        "contact_phone": strip_html(row.get("contact_phone_number") or row.get("proposal_phone_number"), max_len=60),
                        "has_pay_items": True,
                        "has_planholders": False,
                        "attachment_urls_json": None,
                        "raw_json": safe_json_dumps(row),
                        "first_seen_at": now_iso,
                        "ingested_at": now_iso,
                    }

                seq = str(row.get("bid_item_sequence_number") or len(pay_items))
                bcode = str(row.get("bid_code") or row.get("bid_item_code") or "").strip()
                bdesc = strip_html(row.get("bid_item_description") or row.get("specification_description"), max_len=400)
                if bcode or bdesc:
                    try:
                        qty = float(row.get("bid_item_quantity")) if row.get("bid_item_quantity") is not None else None
                    except (TypeError, ValueError):
                        qty = None
                    pay_items.append(
                        {
                            "pay_item_uid": f"{sol_uid}:item:{row.get('control_section_job_csj') or ccsj}:{seq}:{bcode}",
                            "solicitation_uid": sol_uid,
                            "source_uid": src.source_uid,
                            "state": "TX",
                            "letting_date": let_dt,
                            "line_number": seq,
                            "item_code": bcode or None,
                            "item_description": bdesc,
                            "quantity": qty,
                            "unit_of_measure": str(row.get("measurement_unit") or "").strip().upper() or None,
                            "engineer_unit_price": None,
                            "engineer_extended_amount": None,
                            "ingested_at": now_iso,
                        }
                    )

            if len(batch) < item_page:
                break
            item_offset += item_page

        # 2. Ranked Bid Tabulations (de7b-7dna) — project-vendor rollup via SoQL GROUP BY!
        soql_bidders = (
            "SELECT controlling_project_id_ccsj, project_actual_let_date, project_name, short_description, "
            "county, district_division, highway, project_number, vendor_name, bid_rank_sequence_number, "
            "low_bidder_flag, max(bid_total_amount) AS bid_total, max(sealed_engineer_s_estimate) AS eng_est, "
            "max(dbe_goal_percent) AS dbe_pct, max(maximum_number_of_working) AS work_days "
            "WHERE project_actual_let_date >= '2025-06-01T00:00:00' AND vendor_name IS NOT NULL "
            "GROUP BY controlling_project_id_ccsj, project_actual_let_date, project_name, short_description, "
            "county, district_division, highway, project_number, vendor_name, bid_rank_sequence_number, low_bidder_flag "
            "ORDER BY project_actual_let_date DESC LIMIT 15000"
        )
        r_bt = governed_call(
            gov,
            lambda: sess.get(
                "https://data.texas.gov/resource/de7b-7dna.json",
                params={"$query": soql_bidders},
                timeout=(15, 120),
            ),
        )
        if r_bt.status_code == 200:
            bt_rows = r_bt.json()
            if isinstance(bt_rows, list):
                for row in bt_rows:
                    ccsj = str(row.get("controlling_project_id_ccsj") or "").strip()
                    vendor = strip_html(row.get("vendor_name"), max_len=250)
                    if not ccsj or not vendor:
                        continue
                    let_dt = parse_iso_date(row.get("project_actual_let_date"))
                    sol_uid = f"{src.source_uid}:{ccsj}:{let_dt or 'na'}"

                    est_min, est_max, est_disp = parse_money_range(row.get("eng_est"))
                    _, bid_amt, _ = parse_money_range(row.get("bid_total"))
                    dbe_val = extract_dbe_pct(row.get("dbe_pct"))
                    is_low = str(row.get("low_bidder_flag")).lower() == "true" or str(row.get("bid_rank_sequence_number")) == "1"
                    try:
                        rank_int = int(float(row.get("bid_rank_sequence_number")))
                    except (TypeError, ValueError):
                        rank_int = 1 if is_low else None

                    pct_diff = None
                    if bid_amt and est_max and est_max > 0:
                        pct_diff = round(((bid_amt - est_max) / est_max) * 100.0, 2)

                    if sol_uid not in solicitations_by_uid:
                        pname = strip_html(row.get("project_name") or row.get("short_description"), max_len=350) or ccsj
                        cnty = strip_html(row.get("county"), max_len=80)
                        solicitations_by_uid[sol_uid] = {
                            "solicitation_uid": sol_uid,
                            "dedup_cluster_key": compute_dedup_cluster_key(
                                state="TX",
                                buyer_name=src.agency_name,
                                solicitation_number=ccsj,
                                title=pname,
                                due_or_letting_date=let_dt,
                            ),
                            "source_uid": src.source_uid,
                            "adapter_family": "state_dot",
                            "solicitation_number": ccsj,
                            "project_or_contract_id": str(row.get("project_number") or ccsj),
                            "source_url": "https://www.txdot.gov/business/letting-bids.html",
                            "buyer_name": src.agency_name,
                            "normalized_buyer_name": src.normalized_agency_name,
                            "buyer_department": strip_html(row.get("district_division"), max_len=120),
                            "jurisdiction_level": "state_dot",
                            "authority_type": "highway_dot",
                            "state": "TX",
                            "county": cnty,
                            "county_fips": None,
                            "city": None,
                            "zip_code": None,
                            "dot_district": strip_html(row.get("district_division"), max_len=80),
                            "route_or_location": strip_html(row.get("highway"), max_len=100),
                            "status": "awarded" if is_low else "closed",
                            "notice_type": "highway_letting",
                            "posted_date": let_dt,
                            "response_deadline": parse_iso_timestamptz(let_dt),
                            "letting_date": let_dt,
                            "pre_bid_at": None,
                            "pre_bid_mandatory": None,
                            "naics_code": "237310",
                            "nigp_codes": None,
                            "unspsc_codes": None,
                            "native_category_raw": strip_html(row.get("short_description"), max_len=200),
                            "prequalification_classes": None,
                            "broad_sector": "construction_civil",
                            "title": f"{pname} ({cnty or 'TX'})"[:500],
                            "description_excerpt": f"{pname} | {row.get('short_description') or ''}".strip(" |"),
                            "estimate_min": est_min,
                            "estimate_max": est_max,
                            "estimate_display": est_disp,
                            "dbe_goal_pct": dbe_val,
                            "set_aside_or_goal_label": f"DBE {dbe_val}%" if dbe_val else None,
                            "working_days_or_duration": f"{int(float(row['work_days']))} Working Days" if row.get("work_days") else None,
                            "contact_name": None,
                            "contact_email": None,
                            "contact_phone": None,
                            "has_pay_items": True,
                            "has_planholders": True,
                            "attachment_urls_json": None,
                            "raw_json": safe_json_dumps(row),
                            "first_seen_at": now_iso,
                            "ingested_at": now_iso,
                        }
                    else:
                        solicitations_by_uid[sol_uid]["has_planholders"] = True
                        if dbe_val is not None:
                            solicitations_by_uid[sol_uid]["dbe_goal_pct"] = dbe_val

                    bidders.append(
                        {
                            "record_uid": f"{sol_uid}:bidtab:{py_name_norm(vendor) or 'V'}:{rank_int or 0}",
                            "solicitation_uid": sol_uid,
                            "source_uid": src.source_uid,
                            "state": "TX",
                            "record_kind": "bid_tab_bidder",
                            "company_name": vendor,
                            "normalized_company_name": py_name_norm(vendor),
                            "native_vendor_id": None,
                            "dbe_or_cert_flag": None,
                            "company_city": None,
                            "company_state": None,
                            "company_phone": None,
                            "contact_name": None,
                            "contact_email": None,
                            "bid_amount": bid_amt,
                            "engineer_estimate": est_max,
                            "pct_over_under_estimate": pct_diff,
                            "bid_rank": rank_int,
                            "is_apparent_low_or_winner": is_low,
                            "event_date": let_dt,
                            "raw_json": safe_json_dumps(row, max_len=4000),
                            "ingested_at": now_iso,
                        }
                    )
    except Exception as exc:  # noqa: BLE001
        status = "http_error"
        err_msg = f"{type(exc).__name__}: {exc}"

    sol_list = list(solicitations_by_uid.values())
    open_cnt = sum(1 for s in sol_list if s["status"] == "open")
    receipt = SourceRunReceipt(
        source_uid=src.source_uid,
        started_at=t0,
        completed_at=_now_utc(),
        status=status,
        http_status=last_http,
        rows_fetched=len(sol_list),
        rows_open=open_cnt,
        rows_new_delta=open_cnt,
        pay_items_rows=len(pay_items),
        bidders_rows=len(bidders),
        watermark_before=src.watermark_cursor,
        watermark_after=f"txdot:{today_iso}:open={open_cnt}:items={len(pay_items)}",
        error_detail=err_msg,
    )
    print(
        f"[dot:txdot] status={status} projects={len(sol_list):,} open={open_cnt:,} "
        f"pay_items={len(pay_items):,} bid_tabs={len(bidders):,}",
        flush=True,
    )
    return sol_list, pay_items, bidders, receipt


def _ingest_arcgis_dot_features(
    src: SourceSpec,
    *,
    layer_urls: list[str],
    where: str = "1=1",
    max_records: int = 8_000,
    mapper_fn,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], SourceRunReceipt]:
    """Generic polite ArcGIS FeatureServer/MapServer pagination helper for State DOT construction feeds."""
    t0 = _now_utc()
    solicitations: list[dict[str, Any]] = []
    bidders: list[dict[str, Any]] = []
    sess = requests.Session()
    sess.headers.update({"User-Agent": BROWSER_UA, "Accept": "application/json"})

    status = "ok"
    last_http: int | None = None
    err_msg: str | None = None

    for layer_url in layer_urls:
        host = layer_url.split("/")[2]
        gov = RateGovernor(host=host, max_rate=2.0, warmup_rate=1.0, warmup_requests=15, breaker_sleep_s=10.0)
        try:
            r_ids = governed_call(
                gov,
                lambda _lu=layer_url: sess.get(
                    f"{_lu.rstrip('/')}/query",
                    params={"where": where, "returnIdsOnly": "true", "f": "json"},
                    timeout=(15, 60),
                ),
            )
            last_http = r_ids.status_code
            if r_ids.status_code >= 400:
                status = "http_error"
                err_msg = f"HTTP {r_ids.status_code} on {layer_url}"
                continue
            payload = r_ids.json()
            oids = sorted(payload.get("objectIds") or [])[:max_records]
            for i in range(0, len(oids), 500):
                batch_ids = oids[i : i + 500]
                rb = governed_call(
                    gov,
                    lambda _lu=layer_url, _bids=batch_ids: sess.post(
                        f"{_lu.rstrip('/')}/query",
                        data={
                            "objectIds": ",".join(map(str, _bids)),
                            "outFields": "*",
                            "returnGeometry": "false",
                            "f": "json",
                        },
                        timeout=(15, 90),
                    ),
                )
                last_http = rb.status_code
                if rb.status_code >= 400:
                    break
                feats = (rb.json().get("features") or [])
                for feat in feats:
                    attrs = feat.get("attributes")
                    if not isinstance(attrs, dict):
                        continue
                    sol_row, bidder_row = mapper_fn(src, attrs)
                    if sol_row:
                        solicitations.append(sol_row)
                    if bidder_row:
                        bidders.append(bidder_row)
        except Exception as exc:  # noqa: BLE001
            status = "http_error"
            err_msg = f"{type(exc).__name__}: {exc}"

    open_cnt = sum(1 for s in solicitations if s["status"] == "open")
    receipt = SourceRunReceipt(
        source_uid=src.source_uid,
        started_at=t0,
        completed_at=_now_utc(),
        status=status,
        http_status=last_http,
        rows_fetched=len(solicitations),
        rows_open=open_cnt,
        rows_new_delta=open_cnt,
        bidders_rows=len(bidders),
        watermark_before=src.watermark_cursor,
        watermark_after=f"{src.tenant_slug}:{_now_utc().strftime('%Y-%m-%d')}:{open_cnt}",
        error_detail=err_msg,
    )
    print(f"[{src.source_uid}] status={status} total={len(solicitations):,} open={open_cnt:,} bidders={len(bidders):,}", flush=True)
    return solicitations, bidders, receipt


def _map_odot_oh(src: SourceSpec, a: dict[str, Any]) -> tuple[dict[str, Any] | None, dict[str, Any] | None]:
    now_iso = _now_utc().isoformat()
    today_iso = _now_utc().strftime("%Y-%m-%d")
    pid = str(a.get("PID_NBR") or a.get("GIS_ID") or "").strip()
    pname = strip_html(a.get("PROJECT_NME"), max_len=400)
    if not pid or not pname:
        return None, None
    cnty = strip_html(a.get("COUNTY_NME"), max_len=80)
    wcat = strip_html(a.get("PRIMARY_WORK_CATEGORY") or a.get("CONTRACT_TYPE"), max_len=160)
    let_dt = parse_iso_date(a.get("ODOT_LETTING"))
    est_min, est_max, est_disp = parse_money_range(a.get("EST_TOTAL_CONSTR_COST") or a.get("CURRENT_STIP_CO_AMT"))
    vendor = strip_html(a.get("CONSTR_VENDOR_NME"), max_len=240)
    pstatus = str(a.get("PROJECT_STATUS") or "").lower()

    if vendor or "award" in pstatus or "complete" in pstatus:
        st_val = "awarded" if vendor else "closed"
    elif let_dt and let_dt < today_iso:
        st_val = "closed"
    else:
        st_val = "open"

    title = f"{pname} - {wcat or 'Highway Construction'} ({cnty or 'OH'} County, PID {pid})"[:500]
    plans_url = str(a.get("PROJECT_PLANS_URL") or "").strip() or src.portal_url
    sol_uid = f"{src.source_uid}:{pid}"

    sol = {
        "solicitation_uid": sol_uid,
        "dedup_cluster_key": compute_dedup_cluster_key(
            state="OH",
            buyer_name=src.agency_name,
            solicitation_number=pid,
            title=title,
            due_or_letting_date=let_dt,
        ),
        "source_uid": src.source_uid,
        "adapter_family": "state_dot",
        "solicitation_number": pid,
        "project_or_contract_id": str(a.get("STATE_PROJECT_NBR") or pid),
        "source_url": plans_url,
        "buyer_name": src.agency_name,
        "normalized_buyer_name": src.normalized_agency_name,
        "buyer_department": f"District {a.get('DISTRICT_NBR')}" if a.get("DISTRICT_NBR") else None,
        "jurisdiction_level": "state_dot",
        "authority_type": "highway_dot",
        "state": "OH",
        "county": cnty,
        "county_fips": None,
        "city": strip_html(a.get("LOCALE_SHORT_NME"), max_len=100),
        "zip_code": None,
        "dot_district": str(a.get("DISTRICT_NBR") or "") or None,
        "route_or_location": pname,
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
        "native_category_raw": wcat,
        "prequalification_classes": strip_html(a.get("CONTRACT_TYPE"), max_len=120),
        "broad_sector": "construction_civil",
        "title": title,
        "description_excerpt": f"{title} | Sponsor: {a.get('SPONSORING_AGENCY') or 'ODOT'}",
        "estimate_min": est_min,
        "estimate_max": est_max,
        "estimate_display": est_disp,
        "dbe_goal_pct": None,
        "set_aside_or_goal_label": None,
        "working_days_or_duration": None,
        "contact_name": strip_html(a.get("PROJECT_ENGINEER_NME") or a.get("PROJECT_MANAGER_NME"), max_len=160),
        "contact_email": None,
        "contact_phone": None,
        "has_pay_items": False,
        "has_planholders": bool(vendor),
        "attachment_urls_json": json.dumps([plans_url]) if plans_url.startswith("http") else None,
        "raw_json": safe_json_dumps(a),
        "first_seen_at": now_iso,
        "ingested_at": now_iso,
    }
    bidder = None
    if vendor:
        bidder = {
            "record_uid": f"{sol_uid}:awardee:{py_name_norm(vendor) or 'V'}",
            "solicitation_uid": sol_uid,
            "source_uid": src.source_uid,
            "state": "OH",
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


def _map_fdot(src: SourceSpec, a: dict[str, Any]) -> tuple[dict[str, Any] | None, dict[str, Any] | None]:
    now_iso = _now_utc().isoformat()
    finproj = str(a.get("FINPROJ") or a.get("ITMSEG") or "").strip()
    loc = strip_html(a.get("LOCALFULL"), max_len=350)
    wmix = strip_html(a.get("WPWKMIXN"), max_len=160)
    if not finproj or not (loc or wmix):
        return None, None
    cnty = strip_html(a.get("CONTYNAM"), max_len=80)
    fy = a.get("FISCALYR")
    st_nm = strip_html(a.get("WPITSTNM"), max_len=120) or ""
    title = f"{loc or finproj} - {wmix or 'Construction'} ({cnty or 'FL'} County, FPID {finproj})"[:500]
    is_open = "UNDERWAY" in st_nm.upper() or (isinstance(fy, (int, float)) and int(fy) >= 2026)

    sol = {
        "solicitation_uid": f"{src.source_uid}:{finproj}",
        "dedup_cluster_key": compute_dedup_cluster_key(
            state="FL",
            buyer_name=src.agency_name,
            solicitation_number=finproj,
            title=title,
            due_or_letting_date=f"{fy}-07-01" if fy else None,
        ),
        "source_uid": src.source_uid,
        "adapter_family": "state_dot",
        "solicitation_number": finproj,
        "project_or_contract_id": str(a.get("ITMSEG") or finproj),
        "source_url": "https://bidletting.fdot.gov/LettingMain",
        "buyer_name": src.agency_name,
        "normalized_buyer_name": src.normalized_agency_name,
        "buyer_department": f"District {str(a.get('MANDISDV')).strip()}" if a.get("MANDISDV") else None,
        "jurisdiction_level": "state_dot",
        "authority_type": "highway_dot",
        "state": "FL",
        "county": cnty,
        "county_fips": None,
        "city": None,
        "zip_code": None,
        "dot_district": str(a.get("MANDISDV") or "").strip() or None,
        "route_or_location": loc,
        "status": "open" if is_open else "closed",
        "notice_type": "highway_letting",
        "posted_date": None,
        "response_deadline": None,
        "letting_date": None,
        "pre_bid_at": None,
        "pre_bid_mandatory": None,
        "naics_code": "237310",
        "nigp_codes": None,
        "unspsc_codes": None,
        "native_category_raw": wmix,
        "prequalification_classes": wmix,
        "broad_sector": "construction_civil",
        "title": title,
        "description_excerpt": f"{title} | Phase Status: {st_nm} | FY {fy}",
        "estimate_min": None,
        "estimate_max": None,
        "estimate_display": None,
        "dbe_goal_pct": None,
        "set_aside_or_goal_label": None,
        "working_days_or_duration": None,
        "contact_name": strip_html(a.get("ITSEGMAN"), max_len=120),
        "contact_email": None,
        "contact_phone": None,
        "has_pay_items": False,
        "has_planholders": False,
        "attachment_urls_json": None,
        "raw_json": safe_json_dumps(a),
        "first_seen_at": now_iso,
        "ingested_at": now_iso,
    }
    return sol, None


def _map_idot(src: SourceSpec, a: dict[str, Any]) -> tuple[dict[str, Any] | None, dict[str, Any] | None]:
    now_iso = _now_utc().isoformat()
    pps = str(a.get("PPSProject") or a.get("OBJECTID") or "").strip()
    rt = " / ".join(filter(None, [strip_html(a.get("Route1"), 60), strip_html(a.get("Route2"), 80)]))
    loc = strip_html(a.get("Location"), max_len=250)
    imp = " / ".join(filter(None, [strip_html(a.get("Improvem_1"), 120), strip_html(a.get("Improvem_3"), 120)]))
    if not pps or not (rt or loc or imp):
        return None, None
    est_min, est_max, est_disp = parse_money_range(a.get("EstimatedC"))
    title = f"{rt or 'Highway'} at {loc or 'IL'} - {imp or a.get('ProjectTam') or 'Construction'} (PPS {pps})"[:500]
    sol = {
        "solicitation_uid": f"{src.source_uid}:{pps}",
        "dedup_cluster_key": compute_dedup_cluster_key(
            state="IL",
            buyer_name=src.agency_name,
            solicitation_number=pps,
            title=title,
            due_or_letting_date=None,
        ),
        "source_uid": src.source_uid,
        "adapter_family": "state_dot",
        "solicitation_number": pps,
        "project_or_contract_id": pps,
        "source_url": "https://idot.illinois.gov/doing-business/procurements/construction-work/transportation-bulletin/index.html",
        "buyer_name": src.agency_name,
        "normalized_buyer_name": src.normalized_agency_name,
        "buyer_department": None,
        "jurisdiction_level": "state_dot",
        "authority_type": "highway_dot",
        "state": "IL",
        "county": strip_html(a.get("County"), max_len=80),
        "county_fips": None,
        "city": None,
        "zip_code": None,
        "dot_district": str(a.get("District") or "") or None,
        "route_or_location": f"{rt} {loc}".strip() or None,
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
        "native_category_raw": imp or strip_html(a.get("ProjectTam"), max_len=160),
        "prequalification_classes": None,
        "broad_sector": "construction_civil",
        "title": title,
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
        "raw_json": safe_json_dumps(a),
        "first_seen_at": now_iso,
        "ingested_at": now_iso,
    }
    return sol, None


def _map_okdot(src: SourceSpec, a: dict[str, Any]) -> tuple[dict[str, Any] | None, dict[str, Any] | None]:
    now_iso = _now_utc().isoformat()
    today_iso = _now_utc().strftime("%Y-%m-%d")
    jp = str(a.get("C_JOB_PIECE") or a.get("OID") or "").strip()
    hwy = strip_html(a.get("C_HIGHWAY_NO") or a.get("WP_ROUTEID"), max_len=80)
    desc = strip_html(a.get("WORK_DESC") or a.get("PROJ_DESC") or a.get("C_PROJ_SUFFIX") or "Highway Improvement", max_len=300)
    if not jp:
        return None, None
    yr = str(a.get("T_LET_DATE_YEAR") or a.get("PROGRAM_FED_YR") or "").strip()
    mo = str(a.get("T_LET_DATE_MONTH") or "01").strip().zfill(2)
    let_dt = f"{yr}-{mo}-01" if re.match(r"^20\d{2}$", yr) and re.match(r"^(0[1-9]|1[0-2])$", mo) else None
    est_min, est_max, est_disp = parse_money_range(a.get("TOTAL_COST") or a.get("CONSTR_COST"))
    title = f"{hwy or 'OK Highway'} - {desc} (Job Piece {jp})"[:500]
    is_open = not let_dt or let_dt >= today_iso

    sol = {
        "solicitation_uid": f"{src.source_uid}:{jp}",
        "dedup_cluster_key": compute_dedup_cluster_key(
            state="OK",
            buyer_name=src.agency_name,
            solicitation_number=jp,
            title=title,
            due_or_letting_date=let_dt,
        ),
        "source_uid": src.source_uid,
        "adapter_family": "state_dot",
        "solicitation_number": jp,
        "project_or_contract_id": jp,
        "source_url": "https://oklahoma.gov/odot/business-center/contracts-and-proposals.html",
        "buyer_name": src.agency_name,
        "normalized_buyer_name": src.normalized_agency_name,
        "buyer_department": f"Division {a.get('MAINTENANCE_DIV')}" if a.get("MAINTENANCE_DIV") else None,
        "jurisdiction_level": "state_dot",
        "authority_type": "highway_dot",
        "state": "OK",
        "county": str(a.get("COUNTY_NAME") or a.get("COUNTY_NO") or "") or None,
        "county_fips": None,
        "city": None,
        "zip_code": None,
        "dot_district": str(a.get("HWY_COMM_DIST") or "") or None,
        "route_or_location": hwy,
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
        "native_category_raw": desc,
        "prequalification_classes": None,
        "broad_sector": "construction_civil",
        "title": title,
        "description_excerpt": f"{title} | Length: {a.get('A_LENGTH') or ''} mi".strip(" |"),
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
        "raw_json": safe_json_dumps(a),
        "first_seen_at": now_iso,
        "ingested_at": now_iso,
    }
    return sol, None


def _ingest_vdot_cabb(src: SourceSpec) -> tuple[list[dict[str, Any]], SourceRunReceipt]:
    """Parse Virginia DOT Construction Advertisement and Bid Box (https://cabb.virginiadot.org/)."""
    t0 = _now_utc()
    now_iso = t0.isoformat()
    solicitations: list[dict[str, Any]] = []
    gov = RateGovernor(host="cabb.virginiadot.org", max_rate=1.5, warmup_rate=1.0, warmup_requests=10, breaker_sleep_s=10.0)
    sess = requests.Session()
    sess.headers.update({"User-Agent": BROWSER_UA})

    status = "ok"
    last_http: int | None = None
    err_msg: str | None = None
    rows_open = 0

    try:
        for page_kind, url in (("open", "https://cabb.virginiadot.org/"), ("closed", "https://cabb.virginiadot.org/AdProjectInfoList.aspx?ADVAWD=1")):
            resp = governed_call(gov, lambda _u=url: sess.get(_u, timeout=20))
            last_http = resp.status_code
            if resp.status_code >= 400:
                if page_kind == "open":
                    status = "http_error"
                    err_msg = f"HTTP {resp.status_code}"
                continue

            trs = re.findall(r"<tr[^>]*>(.*?)</tr>", resp.text, re.S | re.I)
            header_idx: dict[str, int] = {}
            for tr in trs:
                cells = [strip_html(c, max_len=250) or "" for c in re.findall(r"<t[dh][^>]*>(.*?)</t[dh]>", tr, re.S | re.I)]
                if "Order #" in cells and "Description" in cells:
                    header_idx = {name: i for i, name in enumerate(cells) if name}
                    continue
                if not header_idx or len(cells) < max(header_idx.values(), default=10):
                    continue

                order_no = cells[header_idx.get("Order #", 2)].strip()
                desc = cells[header_idx.get("Description", 11)].strip()
                if not order_no or not desc or order_no == "Order #":
                    continue

                let_raw = cells[header_idx.get("Let Date", 6)] if "Let Date" in header_idx else None
                let_dt = parse_iso_date(let_raw)
                st_proj = cells[header_idx.get("State Project #", 7)] if "State Project #" in header_idx else order_no
                route = cells[header_idx.get("Route #", 8)] if "Route #" in header_idx else None
                county = cells[header_idx.get("County/City", 9)] if "County/City" in header_idx else None
                val_raw = cells[header_idx.get("Value", 10)] if "Value" in header_idx else None
                begin_site = cells[header_idx.get("Begin Site", 12)] if "Begin Site" in header_idx else None
                showing = cells[header_idx.get("Showing", 13)] if "Showing" in header_idx else ""
                time_lim = cells[header_idx.get("Time Limit", 14)] if "Time Limit" in header_idx else None
                dbe_raw = cells[header_idx.get("DBE %", 15)] if "DBE %" in header_idx else None

                est_min, est_max, est_disp = parse_money_range(val_raw)
                dbe_pct = extract_dbe_pct(dbe_raw)
                mandatory = True if "required" in showing.lower() else (False if showing else None)
                title = f"Order {order_no}: {desc} ({county or 'VA'}, Rte {route or 'N/A'})"[:500]
                if page_kind == "open":
                    rows_open += 1

                solicitations.append(
                    {
                        "solicitation_uid": f"{src.source_uid}:{order_no}:{let_dt or page_kind}",
                        "dedup_cluster_key": compute_dedup_cluster_key(
                            state="VA",
                            buyer_name=src.agency_name,
                            solicitation_number=order_no,
                            title=title,
                            due_or_letting_date=let_dt,
                        ),
                        "source_uid": src.source_uid,
                        "adapter_family": "state_dot",
                        "solicitation_number": order_no,
                        "project_or_contract_id": st_proj or order_no,
                        "source_url": url,
                        "buyer_name": src.agency_name,
                        "normalized_buyer_name": src.normalized_agency_name,
                        "buyer_department": None,
                        "jurisdiction_level": "state_dot",
                        "authority_type": "highway_dot",
                        "state": "VA",
                        "county": county or None,
                        "county_fips": None,
                        "city": None,
                        "zip_code": None,
                        "dot_district": None,
                        "route_or_location": f"Rte {route} {begin_site or ''}".strip() or None,
                        "status": page_kind,
                        "notice_type": "highway_letting",
                        "posted_date": None,
                        "response_deadline": parse_iso_timestamptz(let_dt),
                        "letting_date": let_dt,
                        "pre_bid_at": None,
                        "pre_bid_mandatory": mandatory,
                        "naics_code": "237310",
                        "nigp_codes": None,
                        "unspsc_codes": None,
                        "native_category_raw": desc,
                        "prequalification_classes": None,
                        "broad_sector": "construction_civil",
                        "title": title,
                        "description_excerpt": f"{title} | State Project: {st_proj} | Completion: {time_lim or 'N/A'}",
                        "estimate_min": est_min,
                        "estimate_max": est_max,
                        "estimate_display": est_disp,
                        "dbe_goal_pct": dbe_pct,
                        "set_aside_or_goal_label": f"DBE {dbe_pct}%" if dbe_pct else None,
                        "working_days_or_duration": f"Completion by {time_lim}" if time_lim else None,
                        "contact_name": None,
                        "contact_email": None,
                        "contact_phone": None,
                        "has_pay_items": False,
                        "has_planholders": bool(cells[header_idx.get("Plan Holders", 5)] if "Plan Holders" in header_idx else False),
                        "attachment_urls_json": None,
                        "raw_json": safe_json_dumps({"cells": cells}),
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
        watermark_after=f"vdot:{_now_utc().strftime('%Y-%m-%d')}:{rows_open}",
        error_detail=err_msg,
    )
    print(f"[dot:vdot] status={status} total={len(solicitations):,} open={rows_open:,}", flush=True)
    return solicitations, receipt


def _ingest_wsdot(src: SourceSpec) -> tuple[list[dict[str, Any]], SourceRunReceipt]:
    """Paginate Washington State DOT Search Contracting Opportunities pages."""
    t0 = _now_utc()
    now_iso = t0.isoformat()
    today_iso = t0.strftime("%Y-%m-%d")
    solicitations: list[dict[str, Any]] = []
    seen_slugs: set[str] = set()
    gov = RateGovernor(host="wsdot.wa.gov", max_rate=1.5, warmup_rate=1.0, warmup_requests=10, breaker_sleep_s=10.0)
    sess = requests.Session()
    sess.headers.update({"User-Agent": BROWSER_UA})

    status = "ok"
    last_http: int | None = None
    err_msg: str | None = None
    rows_open = 0

    try:
        for page_num in range(4):
            url = f"https://wsdot.wa.gov/business-wsdot/contracts/search-contracting-opportunities?page={page_num}"
            resp = governed_call(gov, lambda _u=url: sess.get(_u, timeout=20))
            last_http = resp.status_code
            if resp.status_code >= 400:
                if page_num == 0:
                    status = "http_error"
                    err_msg = f"HTTP {resp.status_code}"
                break

            # Extract opportunity blocks / links
            links = re.findall(
                r'href="(/business-wsdot/contracting-opportunities/([a-z0-9_-]+))"[^>]*>(.*?)</a>',
                resp.text,
                re.S | re.I,
            )
            new_on_page = 0
            for rel_href, slug, raw_title in links:
                if slug in seen_slugs:
                    continue
                title = strip_html(raw_title, max_len=450)
                if not title or len(title) < 5:
                    continue
                seen_slugs.add(slug)
                new_on_page += 1

                # Extract surrounding card metadata (~1200 chars around link)
                pos = resp.text.find(rel_href)
                card_txt = strip_html(resp.text[max(0, pos - 200) : pos + 1400], max_len=1500) or title
                m_due = re.search(r"(?:Bid Opening|Submittal Due|Due Date|Closing)[:\s]*([A-Za-z]+ \d{1,2}, 20\d{2}|\d{1,2}/\d{1,2}/20\d{2})", card_txt, re.I)
                m_est = re.search(r"(\$[0-9,.]+\s*(?:[KMB]|Million)?(?:\s*(?:to|-)\s*\$[0-9,.]+\s*(?:[KMB]|Million)?)?)", card_txt, re.I)
                m_cnty = re.search(r"Count(?:y|ies)[:\s]*([A-Za-z ,]+?)(?:\||Contract|Bid|Region|$)", card_txt, re.I)
                m_cno = re.search(r"Contract\s*(?:No\.?|Number|#)?[:\s]*([A-Z0-9-]{4,15})", card_txt, re.I)

                due_dt = parse_iso_date(m_due.group(1)) if m_due else None
                est_min, est_max, est_disp = parse_money_range(m_est.group(1)) if m_est else (None, None, None)
                cno = m_cno.group(1) if m_cno else slug[:32]
                is_open = not due_dt or due_dt >= today_iso
                if is_open:
                    rows_open += 1

                solicitations.append(
                    {
                        "solicitation_uid": f"{src.source_uid}:{slug}",
                        "dedup_cluster_key": compute_dedup_cluster_key(
                            state="WA",
                            buyer_name=src.agency_name,
                            solicitation_number=cno,
                            title=title,
                            due_or_letting_date=due_dt,
                        ),
                        "source_uid": src.source_uid,
                        "adapter_family": "state_dot",
                        "solicitation_number": cno,
                        "project_or_contract_id": slug,
                        "source_url": f"https://wsdot.wa.gov{rel_href}",
                        "buyer_name": src.agency_name,
                        "normalized_buyer_name": src.normalized_agency_name,
                        "buyer_department": None,
                        "jurisdiction_level": "state_dot",
                        "authority_type": "highway_dot",
                        "state": "WA",
                        "county": strip_html(m_cnty.group(1), max_len=100) if m_cnty else None,
                        "county_fips": None,
                        "city": None,
                        "zip_code": None,
                        "dot_district": None,
                        "route_or_location": title.split("-")[0].strip()[:120] if "-" in title else None,
                        "status": "open" if is_open else "closed",
                        "notice_type": "highway_letting",
                        "posted_date": None,
                        "response_deadline": parse_iso_timestamptz(due_dt),
                        "letting_date": due_dt,
                        "pre_bid_at": None,
                        "pre_bid_mandatory": None,
                        "naics_code": "237310",
                        "nigp_codes": None,
                        "unspsc_codes": None,
                        "native_category_raw": "Highway / Marine / Civil Construction",
                        "prequalification_classes": None,
                        "broad_sector": classify_broad_sector(title=title, description=card_txt, authority_type="highway_dot"),
                        "title": title,
                        "description_excerpt": card_txt,
                        "estimate_min": est_min,
                        "estimate_max": est_max,
                        "estimate_display": est_disp,
                        "dbe_goal_pct": extract_dbe_pct(card_txt),
                        "set_aside_or_goal_label": None,
                        "working_days_or_duration": None,
                        "contact_name": None,
                        "contact_email": None,
                        "contact_phone": None,
                        "has_pay_items": False,
                        "has_planholders": False,
                        "attachment_urls_json": None,
                        "raw_json": safe_json_dumps({"slug": slug, "excerpt": card_txt}),
                        "first_seen_at": now_iso,
                        "ingested_at": now_iso,
                    }
                )
            if new_on_page == 0:
                break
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
        watermark_after=f"wsdot:{today_iso}:{rows_open}",
        error_detail=err_msg,
    )
    print(f"[dot:wsdot] status={status} total={len(solicitations):,} open={rows_open:,}", flush=True)
    return solicitations, receipt


def _ingest_caltrans(src: SourceSpec) -> tuple[list[dict[str, Any]], SourceRunReceipt]:
    """Ingest Caltrans Contracting & A&E/Construction Lookahead XLSX + Contractor's Corner listings."""
    t0 = _now_utc()
    now_iso = t0.isoformat()
    solicitations: list[dict[str, Any]] = []
    gov = RateGovernor(host="dot.ca.gov", max_rate=1.5, warmup_rate=1.0, warmup_requests=10, breaker_sleep_s=10.0)
    sess = requests.Session()
    sess.headers.update({"User-Agent": BROWSER_UA})

    status = "ok"
    last_http: int | None = None
    err_msg: str | None = None
    rows_open = 0

    try:
        import openpyxl

        xlsx_url = "https://dot.ca.gov/-/media/dot-media/programs/procurement-contracts/documents/ae-lar/lookahead.xlsx"
        resp = governed_call(gov, lambda: sess.get(xlsx_url, timeout=25))
        last_http = resp.status_code
        resp.raise_for_status()

        wb = openpyxl.load_workbook(io.BytesIO(resp.content), read_only=True, data_only=True)
        ws = wb.active
        headers: list[str] = []
        for row_vals in ws.iter_rows(values_only=True):
            cells = [str(v).strip() if v is not None else "" for v in row_vals]
            if not any(cells):
                continue
            if not headers:
                if "District" in cells and ("Type of Work" in cells or "Description & Changes" in cells):
                    headers = [c.lower() for c in cells]
                continue
            rec = {headers[i]: cells[i] for i in range(min(len(headers), len(cells))) if headers[i]}
            rfq_no = rec.get("rfq number") or rec.get("temp id") or ""
            desc = strip_html(rec.get("description & changes") or rec.get("type of work"), max_len=1500)
            wtype = strip_html(rec.get("type of work"), max_len=200)
            if not rfq_no or not (desc or wtype) or "end of sheet" in rfq_no.lower():
                continue

            dist = rec.get("district") or ""
            amt_min, amt_max, amt_disp = parse_money_range(rec.get("amount"))
            ad_dt = parse_iso_date(rec.get("rfq ad date") or rec.get("cal eprocure est ad begins"))
            st_raw = (rec.get("status") or "Open").lower()
            is_open = "award" not in st_raw and "cancel" not in st_raw
            if is_open:
                rows_open += 1

            title = f"Caltrans District {dist} - {wtype or 'Contract'}: {(desc or rfq_no)[:180]}"[:500]
            dbe_pct = extract_dbe_pct(rec.get("goals"))
            sector = classify_broad_sector(
                title=title,
                description=desc,
                naics_code=(rec.get("naics codes") or "").split(",")[0].strip() or None,
                authority_type="highway_dot",
            )
            solicitations.append(
                {
                    "solicitation_uid": f"{src.source_uid}:{rfq_no}",
                    "dedup_cluster_key": compute_dedup_cluster_key(
                        state="CA",
                        buyer_name=src.agency_name,
                        solicitation_number=rfq_no,
                        title=title,
                        due_or_letting_date=ad_dt,
                    ),
                    "source_uid": src.source_uid,
                    "adapter_family": "state_dot",
                    "solicitation_number": rfq_no,
                    "project_or_contract_id": rfq_no,
                    "source_url": "https://ccop.dot.ca.gov/",
                    "buyer_name": src.agency_name,
                    "normalized_buyer_name": src.normalized_agency_name,
                    "buyer_department": f"District {dist}" if dist else None,
                    "jurisdiction_level": "state_dot",
                    "authority_type": "highway_dot",
                    "state": "CA",
                    "county": None,
                    "county_fips": None,
                    "city": None,
                    "zip_code": None,
                    "dot_district": dist or None,
                    "route_or_location": None,
                    "status": "open" if is_open else "awarded",
                    "notice_type": "highway_letting",
                    "posted_date": parse_iso_date(rec.get("date created")) or ad_dt,
                    "response_deadline": parse_iso_timestamptz(ad_dt),
                    "letting_date": ad_dt,
                    "pre_bid_at": parse_iso_timestamptz(rec.get("outreach date")),
                    "pre_bid_mandatory": None,
                    "naics_code": (rec.get("naics codes") or "").split(",")[0].strip() or None,
                    "nigp_codes": None,
                    "unspsc_codes": None,
                    "native_category_raw": wtype,
                    "prequalification_classes": None,
                    "broad_sector": sector,
                    "title": title,
                    "description_excerpt": desc or title,
                    "estimate_min": amt_min,
                    "estimate_max": amt_max,
                    "estimate_display": amt_disp,
                    "dbe_goal_pct": dbe_pct,
                    "set_aside_or_goal_label": rec.get("goals") or None,
                    "working_days_or_duration": rec.get("term") or None,
                    "contact_name": None,
                    "contact_email": "AE.Look.Ahead.Report@dot.ca.gov",
                    "contact_phone": None,
                    "has_pay_items": False,
                    "has_planholders": False,
                    "attachment_urls_json": json.dumps([xlsx_url]),
                    "raw_json": safe_json_dumps(rec),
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
        watermark_after=f"caltrans:{_now_utc().strftime('%Y-%m-%d')}:{rows_open}",
        error_detail=err_msg,
    )
    print(f"[dot:caltrans] status={status} total={len(solicitations):,} open={rows_open:,}", flush=True)
    return solicitations, receipt


def _ingest_ncdot(src: SourceSpec) -> tuple[list[dict[str, Any]], SourceRunReceipt]:
    """Extract NCDOT Advertised & Awarded Central/Division Lettings via SharePoint WPQListData JSON."""
    t0 = _now_utc()
    now_iso = t0.isoformat()
    today_iso = t0.strftime("%Y-%m-%d")
    solicitations: list[dict[str, Any]] = []
    gov = RateGovernor(host="connect.ncdot.gov", max_rate=1.5, warmup_rate=1.0, warmup_requests=10, breaker_sleep_s=10.0)
    sess = requests.Session()
    sess.headers.update({"User-Agent": BROWSER_UA})

    status = "ok"
    last_http: int | None = None
    err_msg: str | None = None
    rows_open = 0

    urls = [
        ("open", "https://connect.ncdot.gov/letting/Pages/Letting-List.aspx?let_type=Central&let_status=Advertised"),
        ("awarded", "https://connect.ncdot.gov/letting/Pages/Letting-List.aspx?let_type=Central&let_status=Awarded"),
        ("open", "https://connect.ncdot.gov/letting/Pages/12month.aspx"),
    ]
    try:
        seen_ids: set[str] = set()
        detail_urls_to_follow: list[tuple[str, str, str | None]] = []

        for st_label, u in urls:
            r = governed_call(gov, lambda _u=u: sess.get(_u, timeout=20))
            last_http = r.status_code
            if r.status_code >= 400:
                continue

            for m in re.finditer(r"WPQ\d+ListData\s*=\s*(\{.*?\})\s*;", r.text, re.S):
                try:
                    data = json.loads(m.group(1))
                except ValueError:
                    continue
                for row in data.get("Row") or []:
                    rid = str(row.get("ID") or row.get("Title") or "").strip()
                    ttl = strip_html(row.get("Title") or row.get("Let"), max_len=400)
                    if not rid or not ttl or rid in seen_ids:
                        continue
                    seen_ids.add(rid)
                    let_dt = parse_iso_date(row.get("Let_x0020_Date.") or row.get("Let_x0020_Date"))
                    href_m = re.search(r"href=['\"]([^'\"]+)['\"]", str(row.get("Let") or ""))
                    det_url = (
                        f"https://connect.ncdot.gov/letting/Pages/{href_m.group(1)}"
                        if href_m and not href_m.group(1).startswith("http")
                        else (href_m.group(1) if href_m else u)
                    )
                    if href_m and len(detail_urls_to_follow) < 6:
                        detail_urls_to_follow.append((st_label, det_url, let_dt))

                    is_open = st_label == "open" and (not let_dt or let_dt >= today_iso)
                    if is_open:
                        rows_open += 1
                    solicitations.append(
                        {
                            "solicitation_uid": f"{src.source_uid}:cohort:{rid}",
                            "dedup_cluster_key": compute_dedup_cluster_key(
                                state="NC",
                                buyer_name=src.agency_name,
                                solicitation_number=f"NCDOT-{rid}",
                                title=ttl,
                                due_or_letting_date=let_dt,
                            ),
                            "source_uid": src.source_uid,
                            "adapter_family": "state_dot",
                            "solicitation_number": f"NCDOT-{rid}",
                            "project_or_contract_id": rid,
                            "source_url": det_url,
                            "buyer_name": src.agency_name,
                            "normalized_buyer_name": src.normalized_agency_name,
                            "buyer_department": strip_html(row.get("LetDivision") or row.get("Division"), max_len=80),
                            "jurisdiction_level": "state_dot",
                            "authority_type": "highway_dot",
                            "state": "NC",
                            "county": None,
                            "county_fips": None,
                            "city": None,
                            "zip_code": None,
                            "dot_district": strip_html(row.get("Division"), max_len=60),
                            "route_or_location": None,
                            "status": "open" if is_open else st_label,
                            "notice_type": "highway_letting",
                            "posted_date": None,
                            "response_deadline": parse_iso_timestamptz(let_dt),
                            "letting_date": let_dt,
                            "pre_bid_at": None,
                            "pre_bid_mandatory": None,
                            "naics_code": "237310",
                            "nigp_codes": None,
                            "unspsc_codes": None,
                            "native_category_raw": "Central Highway Letting",
                            "prequalification_classes": None,
                            "broad_sector": "construction_civil",
                            "title": f"NCDOT {ttl}",
                            "description_excerpt": f"NCDOT {ttl} ({row.get('Let_x0020_Status') or st_label})",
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

        # Follow detail letting pages to extract individual contract proposals (C20XXXX)
        for st_label, det_url, cohort_dt in detail_urls_to_follow:
            rd = governed_call(gov, lambda _du=det_url: sess.get(_du, timeout=20))
            if rd.status_code >= 400:
                continue
            for c_match in re.finditer(r"\b(C20\d{4,5})\b", rd.text):
                c_id = c_match.group(1)
                if c_id in seen_ids:
                    continue
                seen_ids.add(c_id)
                snip = strip_html(rd.text[max(0, c_match.start() - 100) : c_match.end() + 500], max_len=600) or c_id
                is_open = st_label == "open" and (not cohort_dt or cohort_dt >= today_iso)
                if is_open:
                    rows_open += 1
                solicitations.append(
                    {
                        "solicitation_uid": f"{src.source_uid}:{c_id}",
                        "dedup_cluster_key": compute_dedup_cluster_key(
                            state="NC",
                            buyer_name=src.agency_name,
                            solicitation_number=c_id,
                            title=snip[:180],
                            due_or_letting_date=cohort_dt,
                        ),
                        "source_uid": src.source_uid,
                        "adapter_family": "state_dot",
                        "solicitation_number": c_id,
                        "project_or_contract_id": c_id,
                        "source_url": det_url,
                        "buyer_name": src.agency_name,
                        "normalized_buyer_name": src.normalized_agency_name,
                        "buyer_department": "Central Letting",
                        "jurisdiction_level": "state_dot",
                        "authority_type": "highway_dot",
                        "state": "NC",
                        "county": None,
                        "county_fips": None,
                        "city": None,
                        "zip_code": None,
                        "dot_district": None,
                        "route_or_location": None,
                        "status": "open" if is_open else st_label,
                        "notice_type": "highway_letting",
                        "posted_date": None,
                        "response_deadline": parse_iso_timestamptz(cohort_dt),
                        "letting_date": cohort_dt,
                        "pre_bid_at": None,
                        "pre_bid_mandatory": None,
                        "naics_code": "237310",
                        "nigp_codes": None,
                        "unspsc_codes": None,
                        "native_category_raw": "Highway Construction Proposal",
                        "prequalification_classes": None,
                        "broad_sector": "construction_civil",
                        "title": f"NCDOT Contract {c_id} (Letting {cohort_dt or 'Scheduled'})",
                        "description_excerpt": snip,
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
                        "raw_json": safe_json_dumps({"contract_id": c_id, "letting_date": cohort_dt, "snippet": snip}),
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
        watermark_after=f"ncdot:{today_iso}:{rows_open}",
        error_detail=err_msg,
    )
    print(f"[dot:ncdot] status={status} total={len(solicitations):,} open={rows_open:,}", flush=True)
    return solicitations, receipt


def _ingest_mdot_mi(src: SourceSpec) -> tuple[list[dict[str, Any]], SourceRunReceipt]:
    """Extract Michigan DOT upcoming & recent Bid Lettings + PDF packet links from mdotjboss.state.mi.us."""
    t0 = _now_utc()
    now_iso = t0.isoformat()
    today_iso = t0.strftime("%Y-%m-%d")
    solicitations: list[dict[str, Any]] = []
    gov = RateGovernor(host="mdotjboss.state.mi.us", max_rate=1.5, warmup_rate=1.0, warmup_requests=10, breaker_sleep_s=10.0)
    sess = requests.Session()
    sess.headers.update({"User-Agent": BROWSER_UA})

    status = "ok"
    last_http: int | None = None
    err_msg: str | None = None
    rows_open = 0

    try:
        r = governed_call(gov, lambda: sess.get("https://mdotjboss.state.mi.us/BidLetting/BidLettingHome.htm", timeout=20))
        last_http = r.status_code
        r.raise_for_status()

        lettings = re.findall(r"getLettingInfo\.htm\?letting=(\d{4}-\d{2}-\d{2})&index=(\d+)", r.text)
        seen_dates: set[str] = set()
        for let_dt, idx_str in lettings[:10]:
            if let_dt in seen_dates:
                continue
            seen_dates.add(let_dt)
            det_url = f"https://mdotjboss.state.mi.us/BidLetting/getLettingInfo.htm?letting={let_dt}&index={idx_str}"
            rd = governed_call(gov, lambda _du=det_url: sess.get(_du, timeout=20))
            if rd.status_code >= 400:
                continue

            # Extract attached PDF packet links (Advertisements, Schedule of Pay Items, Plan Holders, Bid Tabs)
            doc_links = [
                (f"https://mdotjboss.state.mi.us/BidLetting/{h}" if not h.startswith("http") else h)
                for h in re.findall(r'href=["\']([^"\']*(?:download|Doc|pdf|zip)[^"\']*)["\']', rd.text, re.I)
            ]
            is_open = let_dt >= today_iso
            if is_open:
                rows_open += 1

            solicitations.append(
                {
                    "solicitation_uid": f"{src.source_uid}:letting:{let_dt}",
                    "dedup_cluster_key": compute_dedup_cluster_key(
                        state="MI",
                        buyer_name=src.agency_name,
                        solicitation_number=f"MDOT-LET-{let_dt}",
                        title=f"MDOT Highway Construction Bid Letting ({let_dt})",
                        due_or_letting_date=let_dt,
                    ),
                    "source_uid": src.source_uid,
                    "adapter_family": "state_dot",
                    "solicitation_number": f"MDOT-LET-{let_dt}",
                    "project_or_contract_id": f"MDOT-{let_dt}",
                    "source_url": det_url,
                    "buyer_name": src.agency_name,
                    "normalized_buyer_name": src.normalized_agency_name,
                    "buyer_department": "Contract Services Division",
                    "jurisdiction_level": "state_dot",
                    "authority_type": "highway_dot",
                    "state": "MI",
                    "county": None,
                    "county_fips": None,
                    "city": "Lansing",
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
                    "native_category_raw": "Statewide Highway & Bridge Letting Cohort",
                    "prequalification_classes": None,
                    "broad_sector": "construction_civil",
                    "title": f"MDOT Statewide Highway & Bridge Construction Letting ({let_dt})",
                    "description_excerpt": f"Michigan DOT Bid Letting {let_dt} including Advertisements, Schedule of Pay Items, and Plan Holders packets.",
                    "estimate_min": None,
                    "estimate_max": None,
                    "estimate_display": None,
                    "dbe_goal_pct": None,
                    "set_aside_or_goal_label": None,
                    "working_days_or_duration": None,
                    "contact_name": None,
                    "contact_email": None,
                    "contact_phone": None,
                    "has_pay_items": any("item" in u.lower() for u in doc_links),
                    "has_planholders": any("holder" in u.lower() or "bidder" in u.lower() for u in doc_links),
                    "attachment_urls_json": json.dumps(doc_links[:12]) if doc_links else None,
                    "raw_json": safe_json_dumps({"letting_date": let_dt, "attachments": doc_links[:12]}),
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
        watermark_after=f"mdot:{today_iso}:{rows_open}",
        error_detail=err_msg,
    )
    print(f"[dot:mdot_mi] status={status} total={len(solicitations):,} open={rows_open:,}", flush=True)
    return solicitations, receipt


def _ingest_gdot(src: SourceSpec) -> tuple[list[dict[str, Any]], SourceRunReceipt]:
    """Extract Georgia DOT (Agency 48400) construction & highway lettings from Georgia GPR JSON API."""
    t0 = _now_utc()
    now_iso = t0.isoformat()
    solicitations: list[dict[str, Any]] = []
    gov = RateGovernor(host="ssl.doas.state.ga.us", max_rate=1.5, warmup_rate=1.0, warmup_requests=10, breaker_sleep_s=10.0)
    sess = requests.Session()
    sess.headers.update(
        {
            "User-Agent": BROWSER_UA,
            "Accept": "application/json, text/javascript, */*; q=0.01",
            "X-Requested-With": "XMLHttpRequest",
            "Referer": "https://ssl.doas.state.ga.us/gpr/index",
        }
    )

    status = "ok"
    last_http: int | None = None
    err_msg: str | None = None
    rows_open = 0

    try:
        governed_call(gov, lambda: sess.get("https://ssl.doas.state.ga.us/gpr/index", timeout=15))
        for ev_st, norm_st in (("OPEN", "open"), ("UNDER EVALUATION", "closed"), ("AWARDED", "awarded")):
            payload = {
                "draw": "1",
                "start": "0",
                "length": "200",
                "columns[0][data]": "0",
                "columns[1][data]": "1",
                "columns[2][data]": "2",
                "columns[3][data]": "3",
                "columns[4][data]": "4",
                "columns[5][data]": "5",
                "order[0][column]": "5",
                "order[0][dir]": "desc",
                "responseType": "ALL",
                "eventStatus": ev_st,
                "eventIdTitle": "",
                "govType": "STATE",
                "govEntity": "48400",
                "catType": "",
                "eventProcessType": "ALL",
                "dateRangeType": "",
                "rangeStartDate": "",
                "rangeEndDate": "",
                "isReset": "false",
                "persisted": "false",
                "refreshSearchData": "true",
            }
            resp = governed_call(
                gov,
                lambda _p=payload: sess.post("https://ssl.doas.state.ga.us/gpr/eventSearch", data=_p, timeout=25),
            )
            last_http = resp.status_code
            if resp.status_code >= 400:
                continue
            for row in (resp.json().get("data") or []):
                ag_name = str(row.get("agencyName") or "")
                if "transportation" not in ag_name.lower() and str(row.get("agencyCode")) != "48400":
                    continue
                es_num = str(row.get("esourceNumber") or "").strip()
                ttl = strip_html(row.get("title"), max_len=500)
                if not es_num or not ttl:
                    continue
                close_dt = parse_iso_date(row.get("closingDate"))
                if norm_st == "open":
                    rows_open += 1
                es_key = row.get("esourceNumberKey") or es_num
                sys_id = row.get("sourceId") or "gpr20"
                solicitations.append(
                    {
                        "solicitation_uid": f"{src.source_uid}:{es_num}",
                        "dedup_cluster_key": compute_dedup_cluster_key(
                            state="GA",
                            buyer_name=src.agency_name,
                            solicitation_number=es_num,
                            title=ttl,
                            due_or_letting_date=close_dt,
                        ),
                        "source_uid": src.source_uid,
                        "adapter_family": "state_dot",
                        "solicitation_number": es_num,
                        "project_or_contract_id": es_num,
                        "source_url": f"https://ssl.doas.state.ga.us/gpr/eventDetails?eSourceNumber={es_key}&sourceSystemType={sys_id}",
                        "buyer_name": src.agency_name,
                        "normalized_buyer_name": src.normalized_agency_name,
                        "buyer_department": "48400",
                        "jurisdiction_level": "state_dot",
                        "authority_type": "highway_dot",
                        "state": "GA",
                        "county": None,
                        "county_fips": None,
                        "city": None,
                        "zip_code": None,
                        "dot_district": None,
                        "route_or_location": None,
                        "status": norm_st,
                        "notice_type": "highway_letting",
                        "posted_date": parse_iso_date(row.get("postingDate")),
                        "response_deadline": parse_iso_timestamptz(row.get("closingDate")),
                        "letting_date": close_dt,
                        "pre_bid_at": None,
                        "pre_bid_mandatory": None,
                        "naics_code": "237310",
                        "nigp_codes": None,
                        "unspsc_codes": None,
                        "native_category_raw": "GDOT Letting / Solicitation",
                        "prequalification_classes": None,
                        "broad_sector": classify_broad_sector(title=ttl, authority_type="highway_dot"),
                        "title": ttl,
                        "description_excerpt": strip_html(row.get("esourceDescription") or ttl, max_len=4000),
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
        watermark_after=f"gdot:{_now_utc().strftime('%Y-%m-%d')}:{rows_open}",
        error_detail=err_msg,
    )
    print(f"[dot:gdot] status={status} total={len(solicitations):,} open={rows_open:,}", flush=True)
    return solicitations, receipt


def _ingest_nysdot(src: SourceSpec) -> tuple[list[dict[str, Any]], SourceRunReceipt]:
    """Check NYSDOT web notices fail-closed (never bypassing Cloudflare Turnstile) and pull public
    MTA/NYSDOT capital contract records via data.ny.gov SODA."""
    t0 = _now_utc()
    sess = requests.Session()
    sess.headers.update({"User-Agent": BROWSER_UA})
    solicitations: list[dict[str, Any]] = []
    now_iso = t0.isoformat()

    # Check direct www.dot.ny.gov fail-closed first
    web_blocked = False
    http_code: int | None = None
    try:
        r_web = sess.get(src.portal_url, timeout=15)
        http_code = r_web.status_code
        if r_web.status_code == 403 or "Just a moment..." in r_web.text[:800]:
            web_blocked = True
    except Exception:  # noqa: BLE001
        web_blocked = True

    # Pull NY Transportation / Authority contract records via data.ny.gov (8w5p-k45m filtered to Thruway/Bridge/Port/Transit)
    try:
        r_ny = sess.get(
            "https://data.ny.gov/resource/8w5p-k45m.json",
            params={
                "$where": "upper(authority_name) like '%TRANSPORTATION%' OR upper(authority_name) like '%THRUWAY%' OR upper(authority_name) like '%BRIDGE%'",
                "$order": ":id DESC",
                "$limit": "1500",
            },
            timeout=25,
        )
        if r_ny.status_code == 200:
            http_code = 200
            for idx, row in enumerate(r_ny.json()):
                auth = strip_html(row.get("authority_name"), max_len=200) or src.agency_name
                desc = strip_html(row.get("project_description") or row.get("contract_description") or row.get("type_of_procurement"), max_len=1000)
                if not desc:
                    continue
                awd_dt = parse_iso_date(row.get("award_date"))
                end_dt = parse_iso_date(row.get("end_date"))
                amt_min, amt_max, amt_disp = parse_money_range(row.get("contract_amount"))
                cid = f"NYTRANS-{idx}-{awd_dt or 'na'}"
                solicitations.append(
                    {
                        "solicitation_uid": f"{src.source_uid}:{cid}",
                        "dedup_cluster_key": compute_dedup_cluster_key(
                            state="NY",
                            buyer_name=auth,
                            solicitation_number=cid,
                            title=desc[:180],
                            due_or_letting_date=awd_dt,
                        ),
                        "source_uid": src.source_uid,
                        "adapter_family": "state_dot",
                        "solicitation_number": cid,
                        "project_or_contract_id": cid,
                        "source_url": "https://data.ny.gov/d/8w5p-k45m",
                        "buyer_name": auth,
                        "normalized_buyer_name": py_name_norm(auth),
                        "buyer_department": None,
                        "jurisdiction_level": "state_dot",
                        "authority_type": "highway_dot",
                        "state": "NY",
                        "county": None,
                        "county_fips": None,
                        "city": strip_html(row.get("vendor_city"), max_len=100),
                        "zip_code": None,
                        "dot_district": None,
                        "route_or_location": None,
                        "status": "awarded",
                        "notice_type": strip_html(row.get("type_of_procurement") or "highway_contract", max_len=120) or "highway_contract",
                        "posted_date": awd_dt,
                        "response_deadline": parse_iso_timestamptz(end_dt),
                        "letting_date": awd_dt,
                        "pre_bid_at": None,
                        "pre_bid_mandatory": None,
                        "naics_code": None,
                        "nigp_codes": None,
                        "unspsc_codes": None,
                        "native_category_raw": strip_html(row.get("type_of_procurement"), max_len=160),
                        "prequalification_classes": strip_html(row.get("award_process"), max_len=120),
                        "broad_sector": classify_broad_sector(title=desc, authority_type="highway_dot"),
                        "title": f"{auth}: {desc[:240]}",
                        "description_excerpt": desc,
                        "estimate_min": amt_min,
                        "estimate_max": amt_max,
                        "estimate_display": amt_disp,
                        "dbe_goal_pct": None,
                        "set_aside_or_goal_label": None,
                        "working_days_or_duration": None,
                        "contact_name": None,
                        "contact_email": None,
                        "contact_phone": None,
                        "has_pay_items": False,
                        "has_planholders": False,
                        "attachment_urls_json": None,
                        "raw_json": safe_json_dumps(row, max_len=4000),
                        "first_seen_at": now_iso,
                        "ingested_at": now_iso,
                    }
                )
    except Exception:  # noqa: BLE001
        pass

    # Enrich with live open NYSDOT / Thruway / Bridge Authority advertisements from NYS Contract Reporter
    try:
        from pipelines.sled_procurement.phase2_state_dots import fetch_nyscr_dot_enrichment

        nyscr_open_rows = fetch_nyscr_dot_enrichment(src)
        if nyscr_open_rows:
            http_code = 200
            solicitations.extend(nyscr_open_rows)
    except Exception:  # noqa: BLE001
        pass

    open_cnt = sum(1 for r in solicitations if r.get("status") == "open")
    eff_status = "ok" if solicitations else ("blocked_waf" if web_blocked else "empty_valid")
    err_note = "www.dot.ny.gov protected by Cloudflare challenge; used nyscr.ny.gov + data.ny.gov transportation feeds" if web_blocked else None
    receipt = SourceRunReceipt(
        source_uid=src.source_uid,
        started_at=t0,
        completed_at=_now_utc(),
        status=eff_status,
        http_status=http_code,
        rows_fetched=len(solicitations),
        rows_open=open_cnt,
        rows_new_delta=open_cnt,
        watermark_before=src.watermark_cursor,
        watermark_after=f"nysdot:{_now_utc().strftime('%Y-%m-%d')}:open={open_cnt}:total={len(solicitations)}",
        error_detail=err_note,
    )
    print(f"[dot:nysdot] status={eff_status} rows={len(solicitations):,} open={open_cnt:,} ({err_note or 'clean'})", flush=True)
    return solicitations, receipt


def ingest_state_dot_sources(
    sources: list[SourceSpec],
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]], list[SourceRunReceipt]]:
    """Execute all configured Phase 1 State DOT letting, pay-item, and bid-tabulation adapters."""
    solicitations: list[dict[str, Any]] = []
    pay_items: list[dict[str, Any]] = []
    bidders: list[dict[str, Any]] = []
    receipts: list[SourceRunReceipt] = []

    by_uid = {s.source_uid: s for s in sources}

    if "dot:txdot" in by_uid:
        s_rows, p_rows, b_rows, rec = _ingest_txdot(by_uid["dot:txdot"])
        solicitations.extend(s_rows)
        pay_items.extend(p_rows)
        bidders.extend(b_rows)
        receipts.append(rec)

    if "dot:caltrans" in by_uid:
        s_rows, rec = _ingest_caltrans(by_uid["dot:caltrans"])
        solicitations.extend(s_rows)
        receipts.append(rec)

    if "dot:fdot" in by_uid:
        s_rows, b_rows, rec = _ingest_arcgis_dot_features(
            by_uid["dot:fdot"],
            layer_urls=[
                "https://gis.fdot.gov/arcgis/rest/services/Work_Program_Current/FeatureServer/2",
                "https://gis.fdot.gov/arcgis/rest/services/Work_Program_Current/FeatureServer/5",
            ],
            where="FISCALYR >= 2026",
            max_records=6_000,
            mapper_fn=_map_fdot,
        )
        solicitations.extend(s_rows)
        bidders.extend(b_rows)
        receipts.append(rec)

    if "dot:odot_oh" in by_uid:
        s_rows, b_rows, rec = _ingest_arcgis_dot_features(
            by_uid["dot:odot_oh"],
            layer_urls=[
                "https://tims.dot.state.oh.us/ags/rest/services/Projects/Next_4_Fiscal_Years_Points/MapServer/0",
                "https://tims.dot.state.oh.us/ags/rest/services/Projects/Current_Projects_Points/MapServer/0",
            ],
            where="1=1",
            max_records=6_000,
            mapper_fn=_map_odot_oh,
        )
        solicitations.extend(s_rows)
        bidders.extend(b_rows)
        receipts.append(rec)

    if "dot:idot" in by_uid:
        s_rows, b_rows, rec = _ingest_arcgis_dot_features(
            by_uid["dot:idot"],
            layer_urls=["https://gis1.dot.illinois.gov/arcgis/rest/services/GAI/ANN/MapServer/2"],
            where="1=1",
            max_records=5_000,
            mapper_fn=_map_idot,
        )
        solicitations.extend(s_rows)
        bidders.extend(b_rows)
        receipts.append(rec)

    if "dot:okdot" in by_uid:
        s_rows, b_rows, rec = _ingest_arcgis_dot_features(
            by_uid["dot:okdot"],
            layer_urls=[
                "https://services6.arcgis.com/RBtoEUQ2lmN0K3GY/arcgis/rest/services/ODOT_Workplan_Roads_2020to2027_NoOffset/FeatureServer/0",
                "https://services6.arcgis.com/RBtoEUQ2lmN0K3GY/arcgis/rest/services/ODOT_Workplan_Bridges_2020to2027_All/FeatureServer/0",
            ],
            where="PROGRAM_FED_YR >= 2025",
            max_records=5_000,
            mapper_fn=_map_okdot,
        )
        solicitations.extend(s_rows)
        bidders.extend(b_rows)
        receipts.append(rec)

    if "dot:vdot" in by_uid:
        s_rows, rec = _ingest_vdot_cabb(by_uid["dot:vdot"])
        solicitations.extend(s_rows)
        receipts.append(rec)

    if "dot:wsdot" in by_uid:
        s_rows, rec = _ingest_wsdot(by_uid["dot:wsdot"])
        solicitations.extend(s_rows)
        receipts.append(rec)

    if "dot:ncdot" in by_uid:
        s_rows, rec = _ingest_ncdot(by_uid["dot:ncdot"])
        solicitations.extend(s_rows)
        receipts.append(rec)

    if "dot:mdot_mi" in by_uid:
        s_rows, rec = _ingest_mdot_mi(by_uid["dot:mdot_mi"])
        solicitations.extend(s_rows)
        receipts.append(rec)

    if "dot:gdot" in by_uid:
        s_rows, rec = _ingest_gdot(by_uid["dot:gdot"])
        solicitations.extend(s_rows)
        receipts.append(rec)

    if "dot:nysdot" in by_uid:
        s_rows, rec = _ingest_nysdot(by_uid["dot:nysdot"])
        solicitations.extend(s_rows)
        receipts.append(rec)

    from pipelines.sled_procurement.phase2_state_dots import ingest_phase2_state_dots

    p2_sols, p2_bidders, p2_recs = ingest_phase2_state_dots(
        by_uid,
        arcgis_helper_fn=_ingest_arcgis_dot_features,
    )
    solicitations.extend(p2_sols)
    bidders.extend(p2_bidders)
    receipts.extend(p2_recs)

    return solicitations, pay_items, bidders, receipts
