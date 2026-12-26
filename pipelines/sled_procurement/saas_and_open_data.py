"""Multi-tenant GovTech SaaS & Socrata Open-Data ingestion adapters (brand-neutral, all commodities).

Covers:
  - `socrata`    : Municipal, county, and state open-data solicitation & bid-tabulation views via SODA REST
  - `bonfire`    : Multi-tenant `*.bonfirehub.com` public opportunity JSON endpoints
  - `planetbids` : Multi-tenant `pbsystem.planetbids.com` public vendor portals (with maintenance detection)
  - `opengov`    : Multi-tenant `procurement.opengov.com` portals (with strict fail-closed WAF/Turnstile detection)
"""

from __future__ import annotations

import datetime as dt
from typing import Any

import requests

from pipelines._lib.rate_governor import BROWSER_UA, RateGovernor, ThrottleHalt
from pipelines.sled_procurement.http_client import governed_call
from pipelines.sled_procurement.ledger import SourceRunReceipt, SourceSpec
from pipelines.sled_procurement.normalize import (
    classify_broad_sector,
    compute_dedup_cluster_key,
    extract_dbe_pct,
    normalize_state,
    parse_iso_date,
    parse_iso_timestamptz,
    parse_money_range,
    py_name_norm,
    safe_json_dumps,
    strip_html,
)


def _now_utc() -> dt.datetime:
    return dt.datetime.now(dt.timezone.utc)


def _pick_dict_val(row: dict[str, Any], *candidates: str) -> Any:
    lower_map = {k.lower(): k for k in row}
    for cand in candidates:
        actual = lower_map.get(cand.lower())
        if actual is not None and row.get(actual) not in (None, ""):
            return row.get(actual)
    for cand in candidates:
        cl = cand.lower()
        for lk, orig_k in lower_map.items():
            if cl in lk and row.get(orig_k) not in (None, ""):
                return row.get(orig_k)
    return None


def ingest_socrata_sources(
    sources: list[SourceSpec],
    *,
    max_rows_per_view: int = 25_000,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[SourceRunReceipt]]:
    """Fetch all-commodity rows from registered Socrata procurement views via SODA JSON API."""
    solicitations: list[dict[str, Any]] = []
    bidders: list[dict[str, Any]] = []
    receipts: list[SourceRunReceipt] = []

    sess = requests.Session()
    hdrs = {"User-Agent": BROWSER_UA, "Accept": "application/json"}
    import os

    if os.environ.get("SOCRATA_APP_TOKEN"):
        hdrs["X-App-Token"] = os.environ["SOCRATA_APP_TOKEN"]
    sess.headers.update(hdrs)

    govs: dict[str, RateGovernor] = {}
    today_iso = _now_utc().strftime("%Y-%m-%d")
    now_iso = _now_utc().isoformat()

    for src in sources:
        t0 = _now_utc()
        parts = src.tenant_slug.split(":")
        if len(parts) < 2:
            receipts.append(
                SourceRunReceipt(
                    source_uid=src.source_uid,
                    started_at=t0,
                    completed_at=_now_utc(),
                    status="parse_error",
                    error_detail=f"Invalid socrata tenant_slug: {src.tenant_slug}",
                )
            )
            continue

        domain, view_id = parts[0], parts[1]
        gov = govs.setdefault(
            domain,
            RateGovernor(host=domain, max_rate=2.0, warmup_rate=1.0, warmup_requests=20, breaker_sleep_s=10.0),
        )

        url = f"https://{domain}/resource/{view_id}.json"
        page_size = min(10_000, max_rows_per_view)
        offset = 0
        raw_rows: list[dict[str, Any]] = []
        last_http: int | None = None
        err_msg: str | None = None
        status = "ok"

        while offset < max_rows_per_view:
            try:
                resp = governed_call(
                    gov,
                    lambda _u=url, _ps=page_size, _off=offset: sess.get(
                        _u,
                        params={"$order": ":id DESC", "$limit": str(_ps), "$offset": str(_off)},
                        timeout=(15, 120),
                    ),
                )
                last_http = resp.status_code
                if resp.status_code == 400 and offset == 0:
                    resp = governed_call(
                        gov,
                        lambda _u=url, _ps=page_size: sess.get(
                            _u,
                            params={"$limit": str(_ps), "$offset": "0"},
                            timeout=(15, 120),
                        ),
                    )
                    last_http = resp.status_code

                if resp.status_code in (403, 429):
                    status = "blocked_waf" if resp.status_code == 403 else "throttled"
                    err_msg = f"HTTP {resp.status_code} on {url}"
                    break

                if resp.status_code >= 400:
                    status = "http_error"
                    err_msg = f"HTTP {resp.status_code}: {resp.text[:250]}"
                    break

                batch = resp.json()
                if not isinstance(batch, list) or not batch:
                    break
                raw_rows.extend(batch)
                if len(batch) < page_size:
                    break
                offset += page_size
            except ThrottleHalt:
                receipts.append(
                    SourceRunReceipt(
                        source_uid=src.source_uid,
                        started_at=t0,
                        completed_at=_now_utc(),
                        status="throttled",
                        http_status=last_http,
                        error_detail="ThrottleHalt tripped on bonfirehub.com",
                    )
                )
                return solicitations, receipts
            except Exception as exc:  # noqa: BLE001
                status = "http_error"
                err_msg = f"{type(exc).__name__}: {exc}"
                break

        rows_open = 0
        bidders_added = 0
        top_wm = src.watermark_cursor

        if status == "ok":
            for idx, r in enumerate(raw_rows):
                if not isinstance(r, dict):
                    continue
                native_id = str(
                    _pick_dict_val(
                        r,
                        "request_id",
                        "rampid",
                        "unique_id",
                        "bid_record_id",
                        "pin",
                        "contractnumber",
                        "contract_number",
                        "contract_no",
                        "purchase_order_contract_number",
                        "buying_plan_number",
                        "project_number",
                        "solicitation_number",
                        "bid_number",
                        "number",
                        "id",
                    )
                    or f"row_{idx}"
                ).strip()

                sol_num = _pick_dict_val(
                    r,
                    "pin",
                    "solicitation_number",
                    "solicitation",
                    "contractnumber",
                    "contract_number",
                    "contract_no",
                    "bid_number",
                    "specification_number",
                    "project_number",
                    "buying_plan_number",
                    "number",
                    "rampid",
                )
                title = strip_html(
                    _pick_dict_val(
                        r,
                        "short_title",
                        "contracttitle",
                        "contract_title",
                        "bid_title",
                        "title",
                        "procurement_name",
                        "project_name",
                        "contract_description",
                        "purchase_order_description",
                        "project_description",
                        "bid_description",
                        "description",
                    ),
                    max_len=500,
                )
                if not title:
                    continue

                desc = strip_html(
                    _pick_dict_val(
                        r,
                        "additional_description_1",
                        "project_description",
                        "contract_description",
                        "purchase_order_description",
                        "bid_description",
                        "description",
                        "notes",
                    )
                    or title,
                    max_len=4000,
                )
                buyer = strip_html(
                    _pick_dict_val(
                        r,
                        "agency_name",
                        "department_name",
                        "lead_department",
                        "procurement_agency",
                        "department",
                        "agency",
                        "authority_name",
                        "organization",
                    )
                    or src.agency_name,
                    max_len=250,
                )
                posted = parse_iso_date(
                    _pick_dict_val(
                        r,
                        "start_date",
                        "opendate",
                        "open_date",
                        "release_date",
                        "issuancedate",
                        "posted_date",
                        "bidpost",
                        "anticipated_ad_date",
                        "anticipated_advertise_date",
                        "estimated_bid_date",
                        "fiscal_year_date",
                    )
                )
                due_raw = _pick_dict_val(
                    r,
                    "due_date",
                    "deadlinedate",
                    "closedate",
                    "closingdate",
                    "bid_date",
                    "bid_opening_date",
                    "end_date",
                    "estimated_bid_date",
                )
                due_ts = parse_iso_timestamptz(due_raw)
                due_date = parse_iso_date(due_raw)

                est_raw = _pick_dict_val(
                    r,
                    "estimated_value",
                    "estimated_amount",
                    "estimated_total_contract",
                    "approximate_cost",
                    "contract_amount",
                    "award_amount",
                    "bid_price",
                )
                est_min, est_max, est_disp = parse_money_range(est_raw)

                nigp = _pick_dict_val(r, "nigp_codes", "nigp_class", "nigp")
                unspsc = _pick_dict_val(r, "unspsc")
                nat_cat = strip_html(
                    _pick_dict_val(
                        r,
                        "category",
                        "procurement_industry",
                        "contract_category",
                        "contract_commodity_category",
                        "commodity_type",
                        "contract_type",
                        "type_of_notice_description",
                        "type_of_procurement",
                        "stagename",
                        "type",
                    ),
                    max_len=200,
                )
                if str(r.get("construction", "")).strip().lower() in ("true", "yes", "1", "y"):
                    nat_cat = f"Construction | {nat_cat or ''}".strip(" |")

                vendor_name = strip_html(
                    _pick_dict_val(r, "vendor_name", "recommended_vendor", "awardee", "bidder_name"),
                    max_len=250,
                )

                # Determine open vs closed/awarded status
                st_raw = str(_pick_dict_val(r, "status", "stagename", "section_name", "type_of_notice_description") or "").lower()
                if vendor_name or "award" in st_raw:
                    row_status = "awarded"
                elif "cancel" in st_raw:
                    row_status = "cancelled"
                elif "closed" in src.tenant_slug or (due_date and due_date < today_iso):
                    row_status = "closed"
                else:
                    row_status = "open"
                    rows_open += 1

                link_val = _pick_dict_val(r, "url", "bidurl", "link", "bidtab")
                if isinstance(link_val, dict):
                    link_val = link_val.get("url")
                src_url = str(link_val).strip() if link_val else src.portal_url

                st_code = normalize_state(_pick_dict_val(r, "state", "vendor_state")) or src.state
                city_val = strip_html(_pick_dict_val(r, "city", "location_1_city", "location_name"), max_len=120) or src.city

                sector = classify_broad_sector(
                    title=title,
                    description=desc,
                    native_category=nat_cat,
                    nigp_codes=str(nigp) if nigp else None,
                    unspsc_codes=str(unspsc) if unspsc else None,
                    authority_type=src.authority_type,
                )
                sol_uid = f"{src.source_uid}:{native_id}"
                dck = compute_dedup_cluster_key(
                    state=st_code,
                    buyer_name=buyer,
                    solicitation_number=str(sol_num) if sol_num else native_id,
                    title=title,
                    due_or_letting_date=due_date or posted,
                )

                solicitations.append(
                    {
                        "solicitation_uid": sol_uid,
                        "dedup_cluster_key": dck,
                        "source_uid": src.source_uid,
                        "adapter_family": "socrata",
                        "solicitation_number": str(sol_num) if sol_num else native_id,
                        "project_or_contract_id": str(native_id),
                        "source_url": src_url,
                        "buyer_name": buyer,
                        "normalized_buyer_name": py_name_norm(buyer),
                        "buyer_department": strip_html(_pick_dict_val(r, "department", "department_name"), max_len=200),
                        "jurisdiction_level": src.jurisdiction_level,
                        "authority_type": src.authority_type,
                        "state": st_code,
                        "county": None,
                        "county_fips": src.county_fips,
                        "city": city_val,
                        "zip_code": str(_pick_dict_val(r, "location_1_zip", "zip", "zip_code") or "")[:10] or None,
                        "dot_district": None,
                        "route_or_location": strip_html(_pick_dict_val(r, "location_name", "highway"), max_len=200),
                        "status": row_status,
                        "notice_type": nat_cat or "solicitation",
                        "posted_date": posted,
                        "response_deadline": due_ts,
                        "letting_date": due_date if sector == "construction_civil" else None,
                        "pre_bid_at": parse_iso_timestamptz(_pick_dict_val(r, "pre_bid_date")),
                        "pre_bid_mandatory": None,
                        "naics_code": None,
                        "nigp_codes": str(nigp) if nigp else None,
                        "unspsc_codes": str(unspsc) if unspsc else None,
                        "native_category_raw": nat_cat,
                        "prequalification_classes": None,
                        "broad_sector": sector,
                        "title": title,
                        "description_excerpt": desc,
                        "estimate_min": est_min,
                        "estimate_max": est_max,
                        "estimate_display": est_disp,
                        "dbe_goal_pct": extract_dbe_pct(_pick_dict_val(r, "mbe_wbe_dbe_participation")),
                        "set_aside_or_goal_label": strip_html(_pick_dict_val(r, "mbe_wbe_dbe_type", "mwbe_small_purchase_method"), max_len=120),
                        "working_days_or_duration": strip_html(_pick_dict_val(r, "estimated_contract_term", "initial_term_length"), max_len=120),
                        "contact_name": strip_html(_pick_dict_val(r, "contact_name", "contactname", "buyer_name", "buyer", "project_manager"), max_len=160),
                        "contact_email": strip_html(_pick_dict_val(r, "buyer_email", "email", "contact_email"), max_len=160),
                        "contact_phone": strip_html(_pick_dict_val(r, "phone", "deptcontact"), max_len=60),
                        "has_pay_items": False,
                        "has_planholders": bool(vendor_name),
                        "attachment_urls_json": None,
                        "raw_json": safe_json_dumps(r),
                        "first_seen_at": now_iso,
                        "ingested_at": now_iso,
                    }
                )

                if vendor_name:
                    bidders_added += 1
                    rec_uid = f"{sol_uid}:awardee:{py_name_norm(vendor_name) or idx}"
                    bidders.append(
                        {
                            "record_uid": rec_uid,
                            "solicitation_uid": sol_uid,
                            "source_uid": src.source_uid,
                            "state": st_code,
                            "record_kind": "awardee",
                            "company_name": vendor_name,
                            "normalized_company_name": py_name_norm(vendor_name),
                            "native_vendor_id": str(_pick_dict_val(r, "vendor_number") or "") or None,
                            "dbe_or_cert_flag": strip_html(_pick_dict_val(r, "mbe_wbe_dbe_type"), max_len=80),
                            "company_city": strip_html(_pick_dict_val(r, "vendor_city"), max_len=120),
                            "company_state": normalize_state(_pick_dict_val(r, "vendor_state")),
                            "company_phone": None,
                            "contact_name": None,
                            "contact_email": None,
                            "bid_amount": est_max,
                            "engineer_estimate": None,
                            "pct_over_under_estimate": None,
                            "bid_rank": 1,
                            "is_apparent_low_or_winner": True,
                            "event_date": due_date or posted,
                            "raw_json": safe_json_dumps(r, max_len=4000),
                            "ingested_at": now_iso,
                        }
                    )

                if idx == 0:
                    top_wm = f"{today_iso}:{native_id}"

        receipts.append(
            SourceRunReceipt(
                source_uid=src.source_uid,
                started_at=t0,
                completed_at=_now_utc(),
                status=status,
                http_status=last_http,
                rows_fetched=len(raw_rows),
                rows_open=rows_open,
                rows_new_delta=len(raw_rows) if top_wm != src.watermark_cursor else 0,
                pay_items_rows=0,
                bidders_rows=bidders_added,
                watermark_before=src.watermark_cursor,
                watermark_after=top_wm,
                error_detail=err_msg,
            )
        )
        print(
            f"[socrata] {src.source_uid}: status={status} fetched={len(raw_rows):,} open={rows_open:,} bidders={bidders_added:,}",
            flush=True,
        )

    return solicitations, bidders, receipts


def ingest_bonfire_sources(
    sources: list[SourceSpec],
    *,
    include_past: bool = True,
) -> tuple[list[dict[str, Any]], list[SourceRunReceipt]]:
    """Fetch open (and recent closed) opportunities across verified *.bonfirehub.com tenants."""
    solicitations: list[dict[str, Any]] = []
    receipts: list[SourceRunReceipt] = []
    if not sources:
        return solicitations, receipts

    gov = RateGovernor(
        host="bonfirehub.com",
        max_rate=0.5,
        warmup_rate=0.5,
        warmup_requests=30,
        breaker_sleep_s=15.0,
    )
    sess = requests.Session()
    sess.headers.update({"User-Agent": BROWSER_UA, "Accept": "application/json"})
    now_iso = _now_utc().isoformat()

    for src in sources:
        t0 = _now_utc()
        slug = src.tenant_slug.strip().lower()
        open_url = f"https://{slug}.bonfirehub.com/PublicPortal/getOpenPublicOpportunitiesSectionData"
        past_url = f"https://{slug}.bonfirehub.com/PublicPortal/getPastPublicOpportunitiesSectionData"

        status = "ok"
        last_http: int | None = None
        err_msg: str | None = None
        rows_fetched = 0
        rows_open = 0
        max_proj_id = ""

        endpoints = [("open", open_url)]
        if include_past:
            endpoints.append(("closed", past_url))

        for bucket_status, ep_url in endpoints:
            try:
                resp = governed_call(gov, lambda _ep=ep_url: sess.get(_ep, timeout=(10, 25)))
                last_http = resp.status_code
                if resp.status_code in (403, 429):
                    status = "blocked_waf" if resp.status_code == 403 else "throttled"
                    err_msg = f"HTTP {resp.status_code} on {ep_url}"
                    break

                if resp.status_code >= 400:
                    if bucket_status == "open":
                        status = "http_error"
                        err_msg = f"HTTP {resp.status_code}"
                    break

                payload = resp.json()
                if payload.get("success") != 1:
                    continue
                inner = payload.get("payload") or {}
                projects_dict = inner.get("projects") or {}
                depts_dict = inner.get("departments") or {}
                if isinstance(projects_dict, list):
                    proj_iter = projects_dict
                elif isinstance(projects_dict, dict):
                    proj_iter = list(projects_dict.values())
                else:
                    proj_iter = []

                # Cap historical closed projects to most recent 150 per portal to keep daily runs fast
                if bucket_status == "closed" and len(proj_iter) > 150:
                    proj_iter = sorted(
                        proj_iter,
                        key=lambda p: str(p.get("DateClose") or p.get("ProjectID") or ""),
                        reverse=True,
                    )[:150]

                for p in proj_iter:
                    if not isinstance(p, dict):
                        continue
                    pid = str(p.get("ProjectID") or "").strip()
                    title = strip_html(p.get("ProjectName"), max_len=500)
                    if not pid or not title:
                        continue

                    rows_fetched += 1
                    if bucket_status == "open":
                        rows_open += 1
                    if pid > max_proj_id:
                        max_proj_id = pid

                    ref_id = strip_html(p.get("ReferenceID"), max_len=120) or pid
                    dept_id = str(p.get("DepartmentID") or "")
                    dept_obj = depts_dict.get(dept_id) if isinstance(depts_dict, dict) else None
                    dept_name = (
                        strip_html(dept_obj.get("DepartmentName"), max_len=200)
                        if isinstance(dept_obj, dict)
                        else None
                    )
                    buyer_clean = src.agency_name.replace(" (Bonfire Portal)", "")
                    due_ts = parse_iso_timestamptz(p.get("DateClose"))
                    due_dt = parse_iso_date(p.get("DateClose"))
                    open_dt = parse_iso_date(p.get("DateOpen"))
                    opp_url = f"https://{slug}.bonfirehub.com/portal/?tab=openOpportunities"
                    if pid.isdigit():
                        opp_url = f"https://{slug}.bonfirehub.com/opportunities/{pid}"

                    sector = classify_broad_sector(
                        title=title,
                        description=dept_name,
                        authority_type=src.authority_type,
                    )
                    dck = compute_dedup_cluster_key(
                        state=src.state,
                        buyer_name=buyer_clean,
                        solicitation_number=ref_id,
                        title=title,
                        due_or_letting_date=due_dt,
                    )
                    solicitations.append(
                        {
                            "solicitation_uid": f"{src.source_uid}:{pid}",
                            "dedup_cluster_key": dck,
                            "source_uid": src.source_uid,
                            "adapter_family": src.adapter_family,
                            "solicitation_number": ref_id,
                            "project_or_contract_id": pid,
                            "source_url": opp_url,
                            "buyer_name": buyer_clean,
                            "normalized_buyer_name": py_name_norm(buyer_clean),
                            "buyer_department": dept_name,
                            "jurisdiction_level": src.jurisdiction_level,
                            "authority_type": src.authority_type,
                            "state": src.state,
                            "county": None,
                            "county_fips": src.county_fips,
                            "city": src.city,
                            "zip_code": None,
                            "dot_district": None,
                            "route_or_location": None,
                            "status": bucket_status,
                            "notice_type": "rfp" if "rfp" in title.lower() else ("rfq" if "rfq" in title.lower() else "invitation_to_bid"),
                            "posted_date": open_dt,
                            "response_deadline": due_ts,
                            "letting_date": due_dt if sector == "construction_civil" else None,
                            "pre_bid_at": None,
                            "pre_bid_mandatory": None,
                            "naics_code": None,
                            "nigp_codes": None,
                            "unspsc_codes": None,
                            "native_category_raw": dept_name,
                            "prequalification_classes": None,
                            "broad_sector": sector,
                            "title": title,
                            "description_excerpt": f"{title} ({dept_name})" if dept_name else title,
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
                            "raw_json": safe_json_dumps(p),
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
                        error_detail="ThrottleHalt tripped on bonfirehub.com",
                    )
                )
                return solicitations, receipts
            except Exception as exc:  # noqa: BLE001
                if bucket_status == "open":
                    status = "http_error"
                    err_msg = f"{type(exc).__name__}: {exc}"
                break

        wm_after = f"max_pid:{max_proj_id}" if max_proj_id else src.watermark_cursor
        receipts.append(
            SourceRunReceipt(
                source_uid=src.source_uid,
                started_at=t0,
                completed_at=_now_utc(),
                status=status,
                http_status=last_http,
                rows_fetched=rows_fetched,
                rows_open=rows_open,
                rows_new_delta=rows_open if wm_after != src.watermark_cursor else 0,
                watermark_before=src.watermark_cursor,
                watermark_after=wm_after,
                error_detail=err_msg,
            )
        )

    print(
        f"[bonfire] polled {len(sources)} portals -> {len(solicitations):,} total rows "
        f"(open={sum(r.rows_open for r in receipts):,})",
        flush=True,
    )
    return solicitations, receipts


def probe_planetbids_and_opengov_portals(
    planetbids_sources: list[SourceSpec],
    opengov_sources: list[SourceSpec],
    *,
    max_planetbids_poll: int = 80,
) -> tuple[list[dict[str, Any]], list[SourceRunReceipt]]:
    """Polite canary-gated check for PlanetBids (detecting scheduled maintenance windows)
    and OpenGov (detecting Cloudflare Turnstile challenges without attempting bypass)."""
    solicitations: list[dict[str, Any]] = []
    receipts: list[SourceRunReceipt] = []
    sess = requests.Session()
    sess.headers.update({"User-Agent": BROWSER_UA, "Accept": "application/json, text/html, */*"})

    # 1. PlanetBids canary check (handles holiday/weekend maintenance banner cleanly)
    if planetbids_sources:
        canary = planetbids_sources[0]
        t_pb = _now_utc()
        pb_gov = RateGovernor(
            host="pbsystem.planetbids.com",
            max_rate=1.5,
            warmup_rate=1.0,
            warmup_requests=20,
            breaker_sleep_s=2.0,
        )
        try:
            r_api = governed_call(
                pb_gov,
                lambda: sess.get(
                    f"https://pbsystem.planetbids.com/papi/v1/portals/{canary.tenant_slug}/bids",
                    timeout=(10, 20),
                ),
            )
            body_head = r_api.text[:1500]
            if "Undergoing scheduled maintenance" in body_head or "<title>PlanetBids: Maintenance</title>" in body_head:
                print("[planetbids] upstream undergoing scheduled maintenance window; marking canary receipt cleanly.", flush=True)
                receipts.append(
                    SourceRunReceipt(
                        source_uid=canary.source_uid,
                        started_at=t_pb,
                        completed_at=_now_utc(),
                        status="maintenance",
                        http_status=r_api.status_code,
                        error_detail="PlanetBids scheduled maintenance window active",
                    )
                )
            elif r_api.status_code in (403, 429):
                receipts.append(
                    SourceRunReceipt(
                        source_uid=canary.source_uid,
                        started_at=t_pb,
                        completed_at=_now_utc(),
                        status="blocked_waf" if r_api.status_code == 403 else "throttled",
                        http_status=r_api.status_code,
                        error_detail=f"HTTP {r_api.status_code} on PlanetBids canary",
                    )
                )
            elif r_api.status_code == 200 and r_api.text.lstrip().startswith(("{", "[")):
                now_iso = _now_utc().isoformat()
                for src in planetbids_sources[:max_planetbids_poll]:
                    ts = _now_utc()
                    rr = governed_call(
                        pb_gov,
                        lambda _slug=src.tenant_slug: sess.get(
                            f"https://pbsystem.planetbids.com/papi/v1/portals/{_slug}/bids",
                            timeout=(10, 20),
                        ),
                    )
                    if rr.status_code != 200 or not rr.text.lstrip().startswith(("{", "[")):
                        receipts.append(
                            SourceRunReceipt(
                                source_uid=src.source_uid,
                                started_at=ts,
                                completed_at=_now_utc(),
                                status="maintenance" if "maintenance" in rr.text[:800].lower() else "http_error",
                                http_status=rr.status_code,
                            )
                        )
                        continue
                    data = rr.json()
                    items = data.get("data") if isinstance(data, dict) else data
                    open_n = 0
                    if isinstance(items, list):
                        for it in items:
                            attrs = it.get("attributes") if isinstance(it, dict) and "attributes" in it else it
                            if not isinstance(attrs, dict):
                                continue
                            bid_id = str(it.get("id") or attrs.get("id") or attrs.get("bidId") or "")
                            ttl = strip_html(attrs.get("title") or attrs.get("projectTitle"), max_len=500)
                            if not bid_id or not ttl:
                                continue
                            st_txt = str(attrs.get("status") or attrs.get("stageStr") or "open").lower()
                            is_open = "bidding" in st_txt or "open" in st_txt or "posted" in st_txt
                            if is_open:
                                open_n += 1
                            due_dt = parse_iso_date(attrs.get("dueDate") or attrs.get("responseDueDate"))
                            solicitations.append(
                                {
                                    "solicitation_uid": f"{src.source_uid}:{bid_id}",
                                    "dedup_cluster_key": compute_dedup_cluster_key(
                                        state=src.state,
                                        buyer_name=src.agency_name,
                                        solicitation_number=str(attrs.get("invitationNum") or bid_id),
                                        title=ttl,
                                        due_or_letting_date=due_dt,
                                    ),
                                    "source_uid": src.source_uid,
                                    "adapter_family": "planetbids",
                                    "solicitation_number": str(attrs.get("invitationNum") or bid_id),
                                    "project_or_contract_id": bid_id,
                                    "source_url": f"https://pbsystem.planetbids.com/portal/{src.tenant_slug}/bo/bo-detail/{bid_id}",
                                    "buyer_name": strip_html(attrs.get("agencyName") or src.agency_name, max_len=250),
                                    "normalized_buyer_name": py_name_norm(attrs.get("agencyName") or src.agency_name),
                                    "buyer_department": strip_html(attrs.get("department"), max_len=200),
                                    "jurisdiction_level": src.jurisdiction_level,
                                    "authority_type": src.authority_type,
                                    "state": normalize_state(attrs.get("state")) or src.state,
                                    "county": strip_html(attrs.get("county"), max_len=120),
                                    "county_fips": src.county_fips,
                                    "city": strip_html(attrs.get("city"), max_len=120),
                                    "zip_code": None,
                                    "dot_district": None,
                                    "route_or_location": None,
                                    "status": "open" if is_open else "closed",
                                    "notice_type": "invitation_to_bid",
                                    "posted_date": parse_iso_date(attrs.get("issueDate") or attrs.get("postDate")),
                                    "response_deadline": parse_iso_timestamptz(attrs.get("dueDate") or attrs.get("responseDueDate")),
                                    "letting_date": due_dt,
                                    "pre_bid_at": None,
                                    "pre_bid_mandatory": None,
                                    "naics_code": None,
                                    "nigp_codes": None,
                                    "unspsc_codes": None,
                                    "native_category_raw": strip_html(attrs.get("categories"), max_len=200),
                                    "prequalification_classes": None,
                                    "broad_sector": classify_broad_sector(title=ttl, authority_type=src.authority_type),
                                    "title": ttl,
                                    "description_excerpt": strip_html(attrs.get("description") or ttl, max_len=4000),
                                    "estimate_min": None,
                                    "estimate_max": None,
                                    "estimate_display": strip_html(attrs.get("estimatedValue"), max_len=120),
                                    "dbe_goal_pct": None,
                                    "set_aside_or_goal_label": None,
                                    "working_days_or_duration": strip_html(attrs.get("projectDuration"), max_len=120),
                                    "contact_name": strip_html(attrs.get("contactName"), max_len=160),
                                    "contact_email": strip_html(attrs.get("contactEmail"), max_len=160),
                                    "contact_phone": None,
                                    "has_pay_items": False,
                                    "has_planholders": False,
                                    "attachment_urls_json": None,
                                    "raw_json": safe_json_dumps(attrs),
                                    "first_seen_at": now_iso,
                                    "ingested_at": now_iso,
                                }
                            )
                    receipts.append(
                        SourceRunReceipt(
                            source_uid=src.source_uid,
                            started_at=ts,
                            completed_at=_now_utc(),
                            status="ok",
                            http_status=200,
                            rows_fetched=len(items) if isinstance(items, list) else 0,
                            rows_open=open_n,
                        )
                    )
        except Exception as exc:  # noqa: BLE001
            receipts.append(
                SourceRunReceipt(
                    source_uid=canary.source_uid,
                    started_at=t_pb,
                    completed_at=_now_utc(),
                    status="http_error",
                    error_detail=f"{type(exc).__name__}: {exc}",
                )
            )

    # 2. OpenGov canary check (strict fail-closed on Cloudflare Turnstile HTTP 403)
    if opengov_sources:
        og_canary = opengov_sources[0]
        t_og = _now_utc()
        og_gov = RateGovernor(
            host="procurement.opengov.com",
            max_rate=1.0,
            warmup_rate=0.5,
            warmup_requests=10,
            breaker_sleep_s=1.0,
        )
        try:
            r_og = governed_call(og_gov, lambda: sess.get(og_canary.portal_url, timeout=(10, 15)))
            if r_og.status_code == 403 or "Just a moment..." in r_og.text[:600]:
                print("[opengov] Cloudflare challenge detected on canary; halting OpenGov poll fail-closed.", flush=True)
                receipts.append(
                    SourceRunReceipt(
                        source_uid=og_canary.source_uid,
                        started_at=t_og,
                        completed_at=_now_utc(),
                        status="blocked_waf",
                        http_status=r_og.status_code,
                        error_detail="Cloudflare challenge active on procurement.opengov.com; fail-closed per governance",
                    )
                )
        except Exception as exc:  # noqa: BLE001
            receipts.append(
                SourceRunReceipt(
                    source_uid=og_canary.source_uid,
                    started_at=t_og,
                    completed_at=_now_utc(),
                    status="http_error",
                    error_detail=f"{type(exc).__name__}: {exc}",
                )
            )

    return solicitations, receipts
