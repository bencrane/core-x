"""Phase 6 Workstream 6.1 — Statewide & Metro Active Term Contracts & Recompete Expiration Radar.

Materializes the 6th canonical brand-neutral R2 Lance v2.1 dataset:
  `s3://data-sink/active/sled_active_and_expiring_contracts/`

Retains 100% of commodity industries across all 9 canonical sectors (`it_telecom`,
`professional_services`, `healthcare_medical`, `facilities_trades`, `environmental_waste`,
`general_supplies`, `fleet_equipment`, `construction_civil`, and `other`) to surface
60-to-180-day and 181-to-365-day recompete windows, incumbent vendors, contract ceilings,
and spend-to-date benchmarks ahead of public RFP advertisement.

Sources covered:
  1. Periscope BuySpeed Public Statewide Contract Blankets (6 states in 1 shared engine):
     - `MA COMMBUYS` (`www.commbuys.com`)
     - `NJ NJSTART` (`www.njstart.gov`)
     - `IL BidBuy` (`www.bidbuy.illinois.gov`)
     - `NV NevadaEPro` (`nevadaepro.com`)
     - `OR OregonBuys` (`oregonbuys.gov`)
     - `AR ARBuy` (`arbuy.arkansas.gov`)
  2. Statewide Open-Data & Transparency Active Contract Feeds:
     - `Texas DIR Active Cooperative Contracts` (`data.texas.gov` `vipt-h4ye`) + `TCEQ` (`svjm-sdfz`)
     - `New York State & Local Authorities, IDAs, LDCs & MTA` (`data.ny.gov` `ehig-g5x3`, `8w5p-k45m`, `d84c-dk28`, `p3p6-xqr5`, `twsw-2mqa`)
     - `Virginia eVA Active Statewide & Agency Term Contracts` (`data.virginia.gov` current FY CSV rollup)
     - `Delaware Statewide Central Contracts` (`data.delaware.gov` `75y3-eci7`)
     - `Washington State Multi-Year Agency Contracts` (`data.wa.gov` `6fx9-ncas`, `s8d5-pj78`)
     - `Oregon Statewide OregonBuys Blankets, Treasury & Judicial Contracts` (`data.oregon.gov` `qyug-f2km`, `4iz8-xm93`, `3wxk-gaen`)
     - `Vermont Statewide Active Contract List` (`data.vermont.gov` `errv-rz95`)
     - `Florida DOT Active Construction Term Contracts` (`gis.fdot.gov` `Active_Construction_Projects/FeatureServer/1`)
  3. Major Metro & County Active Term Contract Feeds:
     - `City of Chicago` (`data.cityofchicago.org` `rsxa-ify5`)
     - `Cook County, IL` (`datacatalog.cookcountyil.gov` `qh8j-6k63`)
     - `City of Los Angeles RAMP` (`data.lacity.org` `h8mw-iegk`)
     - `City of New York` (`data.cityofnewyork.us` `graj-69em`, `5w2t-dbac`)
     - `City of Austin` (`datahub.austintexas.gov` `84ih-p28j`)
     - `Montgomery County, MD` (`data.montgomerycountymd.gov` `vmu2-pnrc`)
     - `City & County of San Francisco` (`data.sfgov.org` `cqi5-hm2d`)
     - `King County / Seattle Metro` (`data.kingcounty.gov` `dqit-zt74`)
     - `City of West Hollywood` (`data.weho.org` `atdr-sk64`)
"""

from __future__ import annotations

import csv
import datetime as dt
import hashlib
import os
import re
from typing import Any

import requests

from pipelines._lib.rate_governor import BROWSER_UA, RateGovernor, ThrottleHalt
from pipelines.sled_procurement.http_client import governed_call
from pipelines.sled_procurement.normalize import (
    classify_broad_sector,
    parse_iso_date,
    parse_money_range,
    py_name_norm,
    safe_json_dumps,
    strip_html,
)
from pipelines.sled_procurement.phase2_state_rollups import (
    _infer_buyer_jurisdiction,
    _is_bot_challenge_html,
)


def _now_utc() -> dt.datetime:
    return dt.datetime.now(dt.timezone.utc)


def compute_recompete_window(
    expiration_iso: str | None,
    today: dt.date,
) -> tuple[int | None, str | None]:
    """Compute `(days_until_expiration, recompete_window_bucket)`.
    Returns `(None, None)` for stale historical contracts expired more than 180 days ago.
    """
    if not expiration_iso:
        return None, "multi_year_active"
    try:
        exp_dt = dt.date.fromisoformat(expiration_iso[:10])
    except ValueError:
        return None, "multi_year_active"

    days = (exp_dt - today).days
    if days < -180:
        return None, None
    if days < 0:
        return days, "recently_expired"
    if days <= 90:
        return days, "expiring_0_90d"
    if days <= 180:
        return days, "expiring_91_180d"
    if days <= 365:
        return days, "expiring_181_365d"
    return days, "multi_year_active"


def _parse_float_money(raw: Any) -> float | None:
    if raw is None:
        return None
    if isinstance(raw, (int, float)):
        val = float(raw)
        return val if val >= 0 else None
    s = str(raw).strip()
    if not s or s.lower() in ("null", "none", "n/a", "nan"):
        return None
    cleaned = re.sub(r"[^0-9.-]", "", s)
    if not cleaned or cleaned in ("-", ".", "-."):
        return None
    try:
        val = float(cleaned)
        return val if val >= 0 else None
    except ValueError:
        _, hi, _ = parse_money_range(s)
        return hi


def _build_contract_row(
    *,
    source_uid: str,
    adapter_family: str,
    contract_number: str,
    buyer_name: str,
    jurisdiction_level: str,
    authority_type: str = "general_government",
    state: str,
    title: str,
    incumbent_vendor_name: str,
    effective_date: str | None,
    expiration_date: str | None,
    today: dt.date,
    now_iso: str,
    source_url: str | None = None,
    commodity_code: str | None = None,
    commodity_description: str | None = None,
    award_or_ceiling_amount: float | None = None,
    spend_to_date_amount: float | None = None,
    renewal_options_text: str | None = None,
    raw_obj: Any = None,
    allow_unbounded_active: bool = False,
) -> dict[str, Any] | None:
    vendor = (strip_html(incumbent_vendor_name, max_len=260) or "").strip()
    if not vendor or vendor.lower() in (
        "null",
        "none",
        "n/a",
        "tbd",
        "unknown",
        "no award",
        "multiple",
        "various",
        "solicitation enabled",
    ):
        return None

    cnum = (strip_html(contract_number, max_len=120) or "").strip()
    if not cnum:
        return None

    eff_iso = parse_iso_date(effective_date)
    exp_iso = parse_iso_date(expiration_date)
    if not exp_iso and not allow_unbounded_active:
        return None

    days_left, bucket = compute_recompete_window(exp_iso, today)
    if bucket is None:
        return None

    buyer_clean = (strip_html(buyer_name, max_len=250) or buyer_name).strip()
    title_clean = (strip_html(title, max_len=500) or cnum).strip()
    comm_desc = strip_html(commodity_description, max_len=400)
    comm_code = strip_html(commodity_code, max_len=80)

    sector = classify_broad_sector(
        title=title_clean,
        description=f"{comm_desc or ''} {buyer_clean}",
        native_category=comm_desc,
        nigp_codes=comm_code,
        authority_type=authority_type,
    )

    uid_seed = f"{source_uid}|{cnum}|{py_name_norm(vendor) or vendor}|{exp_iso or 'open'}"
    uid_hash = hashlib.sha1(uid_seed.encode("utf-8")).hexdigest()[:14]
    safe_cnum = re.sub(r"[^A-Za-z0-9_.-]", "_", cnum)[:60]
    contract_uid = f"{source_uid}:contract:{safe_cnum}:{uid_hash}"

    return {
        "contract_uid": contract_uid,
        "source_uid": source_uid,
        "adapter_family": adapter_family,
        "contract_number": cnum,
        "source_url": source_url,
        "buyer_name": buyer_clean,
        "normalized_buyer_name": py_name_norm(buyer_clean),
        "jurisdiction_level": jurisdiction_level,
        "state": state.upper().strip()[:2],
        "broad_sector": sector,
        "commodity_code": comm_code,
        "commodity_description": comm_desc,
        "title": title_clean,
        "incumbent_vendor_name": vendor,
        "normalized_incumbent_name": py_name_norm(vendor),
        "award_or_ceiling_amount": award_or_ceiling_amount,
        "spend_to_date_amount": spend_to_date_amount,
        "effective_date": eff_iso,
        "expiration_date": exp_iso,
        "days_until_expiration": days_left,
        "recompete_window_bucket": bucket,
        "renewal_options_text": strip_html(renewal_options_text, max_len=400),
        "raw_json": safe_json_dumps(raw_obj, max_len=4000) if raw_obj is not None else None,
        "ingested_at": now_iso,
    }


# ---------------------------------------------------------------------------
# 1. Periscope BuySpeed Statewide Public Contract Blankets (MA, NJ, IL, NV, OR, AR)
# ---------------------------------------------------------------------------
_BUYSPEED_BLANKET_PORTALS: tuple[tuple[str, str, str, str], ...] = (
    ("state:ma_commbuys", "MA", "Massachusetts Operational Services Division (COMMBUYS)", "https://www.commbuys.com"),
    ("state:nj_njstart", "NJ", "New Jersey Division of Purchase and Property (NJSTART)", "https://www.njstart.gov"),
    ("state:il_bidbuy", "IL", "Illinois Chief Procurement Office (BidBuy)", "https://www.bidbuy.illinois.gov"),
    ("state:nv_nevp", "NV", "Nevada Purchasing Division (NevadaEPro)", "https://nevadaepro.com"),
    ("state:or_oregonbuys", "OR", "Oregon Department of Administrative Services (OregonBuys)", "https://oregonbuys.gov"),
    ("state:ar_arbuy", "AR", "Arkansas Office of State Procurement (ARBuy)", "https://arbuy.arkansas.gov"),
)


def _extract_buyspeed_blanket_form_defaults(form_html: str) -> dict[str, str]:
    payload: dict[str, str] = {}
    for m in re.finditer(r"<input([^>]*)>", form_html, re.I):
        attrs = m.group(1)
        nm = re.search(r'name=["\']([^"\']+)["\']', attrs, re.I)
        tp = re.search(r'type=["\']([^"\']+)["\']', attrs, re.I)
        vl = re.search(r'value=["\']([^"\']*)["\']', attrs, re.I)
        if not nm:
            continue
        t_val = (tp.group(1) if tp else "text").lower()
        if t_val not in ("checkbox", "submit", "button", "reset"):
            payload[nm.group(1)] = vl.group(1) if vl else ""
    for m in re.finditer(r'<select[^>]*name=["\']([^"\']+)["\'][^>]*>(.*?)</select>', form_html, re.S | re.I):
        nm, opts = m.group(1), m.group(2)
        sel = (
            re.search(r'<option[^>]*selected[^>]*value=["\']([^"\']*)["\']', opts, re.I)
            or re.search(r'<option[^>]*value=["\']([^"\']*)["\']', opts, re.I)
        )
        payload[nm] = sel.group(1) if sel else ""
    return payload


def _parse_buyspeed_blanket_rows(
    html_chunk: str,
    *,
    source_uid: str,
    state: str,
    default_agency: str,
    base_origin: str,
    today: dt.date,
    now_iso: str,
    seen_keys: set[str],
) -> tuple[list[dict[str, Any]], int]:
    """Parse `<tr data-ri="...">` rows from `contractBlanketSearchResultsForm:contractResultId_data`."""
    rows_out: list[dict[str, Any]] = []
    trs = re.findall(r'<tr[^>]*data-ri=["\']\d+["\'][^>]*>(.*?)</tr>', html_chunk, re.S | re.I)
    for tr in trs:
        raw_tds = re.findall(r"<td[^>]*>(.*?)</td>", tr, re.S | re.I)
        if len(raw_tds) < 11:
            continue
        # Strip inner `<span class="ui-column-title">...</span>` mobile labels if present
        cleaned_tds: list[str] = []
        for td in raw_tds:
            no_lbl = re.sub(r'<span[^>]*class=["\'][^"\']*ui-column-title[^"\']*["\'][^>]*>.*?</span>', " ", td, flags=re.S | re.I)
            cleaned_tds.append((strip_html(no_lbl, max_len=450) or "").strip())

        cnum = (cleaned_tds[0] or cleaned_tds[1]).strip()
        if not cnum or "no records found" in cnum.lower():
            continue

        bid_no = (cleaned_tds[2] or cleaned_tds[3]).strip() or None
        desc = cleaned_tds[4] if len(cleaned_tds) > 4 else cnum
        vendor = cleaned_tds[5] if len(cleaned_tds) > 5 else ""
        type_code = cleaned_tds[6] if len(cleaned_tds) > 6 else ""
        spent_raw = cleaned_tds[7] if len(cleaned_tds) > 7 else ""
        org = (cleaned_tds[8] if len(cleaned_tds) > 8 else "") or default_agency
        status_txt = cleaned_tds[9] if len(cleaned_tds) > 9 else ""
        begin_raw = cleaned_tds[10] if len(cleaned_tds) > 10 else ""
        end_raw = cleaned_tds[11] if len(cleaned_tds) > 11 else ""

        dedup_k = f"{source_uid}:{cnum}:{vendor}"
        if dedup_k in seen_keys:
            continue
        seen_keys.add(dedup_k)

        m_href = re.search(r'href=["\']([^"\']*poSummary[^"\']+)["\']', tr, re.I)
        if m_href:
            rel = m_href.group(1).replace("&amp;", "&")
            detail_url = f"{base_origin}{rel}" if rel.startswith("/") else rel
        else:
            detail_url = f"{base_origin}/bso/view/search/external/advancedSearchContractBlanket.xhtml"

        jlevel, atype = _infer_buyer_jurisdiction(org, default_level="state_agency")
        spent_val = _parse_float_money(spent_raw)

        row = _build_contract_row(
            source_uid=source_uid,
            adapter_family="state_rollup",
            contract_number=cnum,
            buyer_name=org,
            jurisdiction_level=jlevel,
            authority_type=atype,
            state=state,
            title=desc or cnum,
            incumbent_vendor_name=vendor,
            effective_date=begin_raw,
            expiration_date=end_raw,
            today=today,
            now_iso=now_iso,
            source_url=detail_url,
            commodity_code=bid_no,
            commodity_description=type_code or None,
            award_or_ceiling_amount=spent_val if spent_val and spent_val > 0 else None,
            spend_to_date_amount=spent_val,
            renewal_options_text=f"Contract Type: {type_code} | Status: {status_txt}".strip(" |"),
            raw_obj={
                "contract_number": cnum,
                "bid_number": bid_no,
                "type_code": type_code,
                "status": status_txt,
                "spent_raw": spent_raw,
            },
        )
        if row:
            rows_out.append(row)

    return rows_out, len(trs)


def _ingest_buyspeed_statewide_blankets(
    today: dt.date,
    now_iso: str,
) -> list[dict[str, Any]]:
    """Harvest active & expiring statewide blanket/master contracts across all 6 BuySpeed states."""
    contracts: list[dict[str, Any]] = []

    # Pass 1: 0-365d imminent recompete window (up to 16 pages = 400 rows/state)
    # Pass 2: 1-4yr multi-year active term contracts (up to 8 pages = 200 rows/state)
    windows = (
        (
            (today - dt.timedelta(days=45)).strftime("%m/%d/%Y"),
            (today + dt.timedelta(days=365)).strftime("%m/%d/%Y"),
            16,
        ),
        (
            (today + dt.timedelta(days=366)).strftime("%m/%d/%Y"),
            (today + dt.timedelta(days=1460)).strftime("%m/%d/%Y"),
            8,
        ),
    )

    for source_uid, state, default_agency, base_origin in _BUYSPEED_BLANKET_PORTALS:
        host = base_origin.split("//", 1)[-1]
        gov = RateGovernor(host=host, max_rate=1.0, warmup_rate=0.8, warmup_requests=10, breaker_sleep_s=10.0)
        state_rows: list[dict[str, Any]] = []
        seen_keys: set[str] = set()
        search_url = f"{base_origin}/bso/view/search/external/advancedSearchContractBlanket.xhtml"

        for exp_from, exp_to, max_pages in windows:
            sess = requests.Session()
            sess.headers.update(
                {
                    "User-Agent": BROWSER_UA,
                    "Accept-Encoding": "identity",
                    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
                }
            )
            try:
                r_get = governed_call(gov, lambda _u=search_url: sess.get(_u, timeout=(12, 30)))
                if r_get.status_code >= 400 or _is_bot_challenge_html(r_get.text):
                    break

                m_rc = re.search(
                    r'searchNew\s*=\s*function\(\)\s*\{\s*return\s+PrimeFaces\.ab\(\{s:"([^"]+)",f:"([^"]+)"(?:,u:"([^"]+)")?',
                    r_get.text,
                )
                m_vs = re.search(r'name=["\']javax\.faces\.ViewState["\'][^>]*value=["\']([^"\']+)["\']', r_get.text, re.I)
                m_csrf = re.search(r'name=["\']_csrf["\'][^>]*value=["\']([^"\']+)["\']', r_get.text, re.I)
                if not m_rc or not m_vs:
                    break

                src_id, _, upd_ids = m_rc.group(1), m_rc.group(2), m_rc.group(3)
                view_state = m_vs.group(1)
                csrf_tok = m_csrf.group(1) if m_csrf else None

                m_form = re.search(r'(<form[^>]*id=["\']contractBlanketSearchForm["\'].*?</form>)', r_get.text, re.S | re.I)
                payload = _extract_buyspeed_blanket_form_defaults(m_form.group(1) if m_form else "")
                payload.update(
                    {
                        "javax.faces.partial.ajax": "true",
                        "javax.faces.source": src_id,
                        "javax.faces.partial.execute": "@all",
                        src_id: src_id,
                        "contractBlanketSearchForm": "contractBlanketSearchForm",
                        "contractBlanketSearchForm:expireFromDate_input": exp_from,
                        "contractBlanketSearchForm:expireToDate_input": exp_to,
                        "javax.faces.ViewState": view_state,
                    }
                )
                if upd_ids:
                    payload["javax.faces.partial.render"] = upd_ids
                if csrf_tok:
                    payload["_csrf"] = csrf_tok

                r_post = governed_call(
                    gov,
                    lambda _u=search_url, _p=payload: sess.post(
                        _u,
                        data=_p,
                        headers={
                            "Faces-Request": "partial/ajax",
                            "X-Requested-With": "XMLHttpRequest",
                            "Referer": _u,
                            "Accept-Encoding": "identity",
                        },
                        timeout=(12, 35),
                    ),
                )
                if r_post.status_code >= 400:
                    continue

                m_vs2 = re.search(
                    r'id="[^"]*javax\.faces\.ViewState[^"]*"><!\[CDATA\[([^\]]+)\]\]>',
                    r_post.text,
                )
                if m_vs2:
                    view_state = m_vs2.group(1)

                m_tb = re.search(r'<tbody[^>]*id=["\']([^"\']*contractResultId_data)["\'][^>]*>(.*?)</tbody>', r_post.text, re.S | re.I)
                if not m_tb:
                    continue
                tbody_id = m_tb.group(1)
                table_id = tbody_id[: -len("_data")]
                results_form_id = table_id.split(":")[0]

                parsed_p1, raw_tr_cnt = _parse_buyspeed_blanket_rows(
                    m_tb.group(2),
                    source_uid=source_uid,
                    state=state,
                    default_agency=default_agency,
                    base_origin=base_origin,
                    today=today,
                    now_iso=now_iso,
                    seen_keys=seen_keys,
                )
                state_rows.extend(parsed_p1)

                if raw_tr_cnt >= 25:
                    for page_idx in range(1, max_pages):
                        first_off = page_idx * 25
                        pg_data = {
                            "javax.faces.partial.ajax": "true",
                            "javax.faces.source": table_id,
                            "javax.faces.partial.execute": table_id,
                            "javax.faces.partial.render": table_id,
                            f"{table_id}_pagination": "true",
                            f"{table_id}_first": str(first_off),
                            f"{table_id}_rows": "25",
                            f"{table_id}_encodeFeature": "true",
                            results_form_id: results_form_id,
                            "javax.faces.ViewState": view_state,
                        }
                        if csrf_tok:
                            pg_data["_csrf"] = csrf_tok

                        r_pg = governed_call(
                            gov,
                            lambda _u=search_url, _fd=pg_data: sess.post(
                                _u,
                                data=_fd,
                                headers={
                                    "Faces-Request": "partial/ajax",
                                    "X-Requested-With": "XMLHttpRequest",
                                    "Referer": _u,
                                    "Accept-Encoding": "identity",
                                },
                                timeout=(10, 30),
                            ),
                        )
                        if r_pg.status_code >= 400:
                            break
                        parsed_pg, tr_cnt = _parse_buyspeed_blanket_rows(
                            r_pg.text,
                            source_uid=source_uid,
                            state=state,
                            default_agency=default_agency,
                            base_origin=base_origin,
                            today=today,
                            now_iso=now_iso,
                            seen_keys=seen_keys,
                        )
                        state_rows.extend(parsed_pg)
                        if tr_cnt < 25:
                            break
            except ThrottleHalt:
                break
            except Exception as exc:  # noqa: BLE001
                print(f"[contracts:buyspeed:{state}] warn: {type(exc).__name__}: {exc}", flush=True)
                break

        print(f"[contracts:buyspeed:{state}] active/expiring blankets={len(state_rows):,}", flush=True)
        contracts.extend(state_rows)

    return contracts


# ---------------------------------------------------------------------------
# 2. Socrata Statewide & Major Metro Active Term Contract Views
# ---------------------------------------------------------------------------
def _fetch_socrata_rows(
    sess: requests.Session,
    govs: dict[str, RateGovernor],
    *,
    domain: str,
    view_id: str,
    where: str | None = None,
    order: str | None = None,
    max_rows: int = 12_000,
) -> list[dict[str, Any]]:
    gov = govs.setdefault(
        domain,
        RateGovernor(host=domain, max_rate=2.0, warmup_rate=1.2, warmup_requests=15, breaker_sleep_s=10.0),
    )
    url = f"https://{domain}/resource/{view_id}.json"
    out: list[dict[str, Any]] = []
    page_size = min(5_000, max_rows)
    offset = 0

    while offset < max_rows:
        params: dict[str, str] = {"$limit": str(page_size), "$offset": str(offset)}
        if where:
            params["$where"] = where
        if order:
            params["$order"] = order
        try:
            resp = governed_call(
                gov,
                lambda _u=url, _p=params: sess.get(_u, params=_p, timeout=(15, 90)),
            )
            if resp.status_code == 400 and offset == 0 and (where or order):
                # Fallback without $where/$order when SODA column types are heterogeneous text
                resp = governed_call(
                    gov,
                    lambda _u=url, _ps=page_size: sess.get(
                        _u,
                        params={"$limit": str(_ps), "$offset": "0"},
                        timeout=(15, 90),
                    ),
                )
                where = None
                order = None
            if resp.status_code >= 400:
                break
            batch = resp.json()
            if not isinstance(batch, list) or not batch:
                break
            out.extend(r for r in batch if isinstance(r, dict))
            if len(batch) < page_size:
                break
            offset += page_size
        except Exception as exc:  # noqa: BLE001
            print(f"[contracts:socrata:{domain}:{view_id}] warn: {type(exc).__name__}: {exc}", flush=True)
            break
    return out


def _ingest_socrata_active_contracts(
    today: dt.date,
    now_iso: str,
) -> list[dict[str, Any]]:
    """Harvest active & expiring term contracts across state and major metro Socrata portals."""
    contracts: list[dict[str, Any]] = []
    sess = requests.Session()
    hdrs = {"User-Agent": BROWSER_UA, "Accept": "application/json"}
    if os.environ.get("SOCRATA_APP_TOKEN"):
        hdrs["X-App-Token"] = os.environ["SOCRATA_APP_TOKEN"]
    sess.headers.update(hdrs)
    govs: dict[str, RateGovernor] = {}

    cutoff_iso = (today - dt.timedelta(days=180)).strftime("%Y-%m-%dT00:00:00")

    # 1. Texas DIR Current Active Cooperative Contracts (`data.texas.gov` `vipt-h4ye`)
    tx_dir = _fetch_socrata_rows(
        sess,
        govs,
        domain="data.texas.gov",
        view_id="vipt-h4ye",
        order="contract_termination_date ASC",
        max_rows=10_000,
    )
    tx_cnt = 0
    for r in tx_dir:
        cnum = str(r.get("contract_number") or "").strip()
        vendor = str(r.get("primary_vendor_name") or r.get("reseller_name") or "").strip()
        desc = str(r.get("rfo_description") or r.get("contract_type") or cnum).strip()
        row = _build_contract_row(
            source_uid="socrata:data.texas.gov:vipt-h4ye",
            adapter_family="socrata",
            contract_number=cnum,
            buyer_name="Texas Department of Information Resources (DIR)",
            jurisdiction_level="state_agency",
            state="TX",
            title=f"TX DIR Cooperative Contract: {desc}",
            incumbent_vendor_name=vendor,
            effective_date=r.get("contract_start"),
            expiration_date=r.get("contract_termination_date"),
            today=today,
            now_iso=now_iso,
            source_url=f"https://dir.texas.gov/contracts/{cnum}" if cnum else "https://data.texas.gov/d/vipt-h4ye",
            commodity_code=r.get("rfo_number"),
            commodity_description=desc,
            renewal_options_text=f"Contract Manager: {r.get('contract_manager') or 'DIR'} | Vendor Email: {r.get('vendor_contact_email') or 'N/A'}",
            raw_obj=r,
        )
        if row:
            contracts.append(row)
            tx_cnt += 1

    # 1b. Texas TCEQ Active Contracts (`data.texas.gov` `svjm-sdfz`)
    tx_tceq = _fetch_socrata_rows(
        sess,
        govs,
        domain="data.texas.gov",
        view_id="svjm-sdfz",
        where=f"end_date >= '{cutoff_iso}'",
        order="end_date ASC",
        max_rows=5_000,
    )
    for r in tx_tceq:
        row = _build_contract_row(
            source_uid="socrata:data.texas.gov:svjm-sdfz",
            adapter_family="socrata",
            contract_number=str(r.get("po_contract_number") or ""),
            buyer_name="Texas Commission on Environmental Quality (TCEQ)",
            jurisdiction_level="state_agency",
            state="TX",
            title=str(r.get("project_name") or r.get("po_contract_number") or ""),
            incumbent_vendor_name=str(r.get("vendor_name_description") or ""),
            effective_date=r.get("start_date"),
            expiration_date=r.get("end_date"),
            today=today,
            now_iso=now_iso,
            source_url="https://data.texas.gov/d/svjm-sdfz",
            commodity_code=r.get("pcc_code"),
            commodity_description=r.get("contract_or_po_2"),
            award_or_ceiling_amount=_parse_float_money(r.get("total_amount")),
            raw_obj=r,
        )
        if row:
            contracts.append(row)
            tx_cnt += 1
    print(f"[contracts:tx_socrata] rows={tx_cnt:,}", flush=True)

    # 2. New York State & Local Authorities, LDCs, IDAs & MTA (`data.ny.gov`)
    ny_cnt = 0
    for view_id, exp_col, default_jlevel in (
        ("ehig-g5x3", "end_date", "state_agency"),
        ("8w5p-k45m", "end_date", "special_district"),
        ("d84c-dk28", "end_date", "special_district"),
        ("p3p6-xqr5", "end_date", "special_district"),
        ("twsw-2mqa", "renewal_date", "special_district"),
    ):
        ny_rows = _fetch_socrata_rows(
            sess,
            govs,
            domain="data.ny.gov",
            view_id=view_id,
            where=f"{exp_col} >= '{cutoff_iso}'",
            order=f"{exp_col} ASC",
            max_rows=8_000,
        )
        for idx, r in enumerate(ny_rows):
            auth = str(r.get("authority_name") or ("Metropolitan Transportation Authority (MTA)" if view_id == "twsw-2mqa" else "New York Public Authority")).strip()
            vendor = str(r.get("vendor_name") or "").strip()
            desc = str(
                r.get("procurement_description")
                or r.get("project_description")
                or r.get("description")
                or r.get("type_of_procurement")
                or ""
            ).strip()
            cnum = str(
                r.get("transaction_number")
                or r.get("contract_number")
                or f"NY-{view_id[:4].upper()}-{py_name_norm(auth)[:12] if py_name_norm(auth) else 'AUTH'}-{idx}"
            ).strip()
            jlevel, atype = _infer_buyer_jurisdiction(auth, default_level=default_jlevel)
            exp_val = r.get("end_date") or r.get("renewal_date")
            ren_txt = f"Renewal Date: {parse_iso_date(r.get('renewal_date'))}" if r.get("renewal_date") else None
            row = _build_contract_row(
                source_uid=f"socrata:data.ny.gov:{view_id}",
                adapter_family="socrata",
                contract_number=cnum,
                buyer_name=auth,
                jurisdiction_level=jlevel,
                authority_type=atype,
                state="NY",
                title=desc or cnum,
                incumbent_vendor_name=vendor,
                effective_date=r.get("begin_date") or r.get("award_date"),
                expiration_date=exp_val,
                today=today,
                now_iso=now_iso,
                source_url=f"https://data.ny.gov/d/{view_id}",
                commodity_description=r.get("type_of_procurement"),
                award_or_ceiling_amount=_parse_float_money(r.get("contract_amount") or r.get("current_or_outstanding_balance")),
                spend_to_date_amount=_parse_float_money(r.get("amount_expended_to_date") or r.get("amount_expended_for_fiscal_year")),
                renewal_options_text=ren_txt,
                raw_obj=r,
            )
            if row:
                contracts.append(row)
                ny_cnt += 1
    print(f"[contracts:ny_socrata] rows={ny_cnt:,}", flush=True)

    # 3. City of Chicago Active Term Contracts (`data.cityofchicago.org` `rsxa-ify5`)
    chi_rows = _fetch_socrata_rows(
        sess,
        govs,
        domain="data.cityofchicago.org",
        view_id="rsxa-ify5",
        where=f"end_date >= '{cutoff_iso}'",
        order="end_date ASC",
        max_rows=10_000,
    )
    chi_cnt = 0
    for r in chi_rows:
        pdf_obj = r.get("contract_pdf")
        pdf_url = pdf_obj.get("url") if isinstance(pdf_obj, dict) else (str(pdf_obj) if isinstance(pdf_obj, str) and pdf_obj.startswith("http") else "https://data.cityofchicago.org/d/rsxa-ify5")
        dept = str(r.get("department") or "").strip()
        buyer = f"City of Chicago - {dept}" if dept else "City of Chicago Department of Procurement Services"
        row = _build_contract_row(
            source_uid="socrata:data.cityofchicago.org:rsxa-ify5",
            adapter_family="socrata",
            contract_number=str(r.get("purchase_order_contract_number") or ""),
            buyer_name=buyer,
            jurisdiction_level="municipal",
            state="IL",
            title=str(r.get("purchase_order_description") or r.get("contract_type") or ""),
            incumbent_vendor_name=str(r.get("vendor_name") or ""),
            effective_date=r.get("start_date"),
            expiration_date=r.get("end_date"),
            today=today,
            now_iso=now_iso,
            source_url=pdf_url,
            commodity_code=r.get("specification_number"),
            commodity_description=r.get("contract_type") or r.get("procurement_type"),
            award_or_ceiling_amount=_parse_float_money(r.get("award_amount")),
            renewal_options_text=f"Revision: {r.get('revision_number')}" if r.get("revision_number") else None,
            raw_obj=r,
        )
        if row:
            contracts.append(row)
            chi_cnt += 1
    print(f"[contracts:chicago] rows={chi_cnt:,}", flush=True)

    # 4. Cook County, IL Active Contracts (`datacatalog.cookcountyil.gov` `qh8j-6k63`)
    cook_rows = _fetch_socrata_rows(
        sess,
        govs,
        domain="datacatalog.cookcountyil.gov",
        view_id="qh8j-6k63",
        where=f"end_date >= '{cutoff_iso}'",
        order="end_date ASC",
        max_rows=8_000,
    )
    cook_cnt = 0
    for r in cook_rows:
        cat_obj = r.get("category")
        doc_url = cat_obj.get("url") if isinstance(cat_obj, dict) and cat_obj.get("url") else "https://datacatalog.cookcountyil.gov/d/qh8j-6k63"
        dept = re.sub(r"^\d+\.", "", str(r.get("lead_department") or "")).strip()
        buyer = f"Cook County - {dept}" if dept else "Cook County Office of the Chief Procurement Officer"
        row = _build_contract_row(
            source_uid="socrata:datacatalog.cookcountyil.gov:qh8j-6k63",
            adapter_family="socrata",
            contract_number=str(r.get("contract_number") or ""),
            buyer_name=buyer,
            jurisdiction_level="county",
            state="IL",
            title=str(r.get("description") or ""),
            incumbent_vendor_name=str(r.get("vendor_name") or ""),
            effective_date=r.get("start_date"),
            expiration_date=r.get("end_date"),
            today=today,
            now_iso=now_iso,
            source_url=doc_url,
            commodity_description=r.get("commodity_type"),
            award_or_ceiling_amount=_parse_float_money(r.get("amount")),
            raw_obj=r,
        )
        if row:
            contracts.append(row)
            cook_cnt += 1
    print(f"[contracts:cook_county] rows={cook_cnt:,}", flush=True)

    # 5. City of Los Angeles RAMP Opportunity Awards & Active Contracts (`data.lacity.org` `h8mw-iegk`)
    la_rows = _fetch_socrata_rows(
        sess,
        govs,
        domain="data.lacity.org",
        view_id="h8mw-iegk",
        where=f"expdate >= '{cutoff_iso}'",
        order="expdate ASC",
        max_rows=8_000,
    )
    la_cnt = 0
    for r in la_rows:
        doc_obj = r.get("documenturl")
        doc_url = doc_obj.get("url") if isinstance(doc_obj, dict) and doc_obj.get("url") else "https://data.lacity.org/d/h8mw-iegk"
        dept = str(r.get("awarddept") or "").strip()
        buyer = f"City of Los Angeles - {dept}" if dept else "City of Los Angeles"
        row = _build_contract_row(
            source_uid="socrata:data.lacity.org:h8mw-iegk",
            adapter_family="socrata",
            contract_number=str(r.get("contractno") or r.get("name") or r.get("oppid") or ""),
            buyer_name=buyer,
            jurisdiction_level="municipal",
            state="CA",
            title=str(r.get("opptitle") or r.get("name") or ""),
            incumbent_vendor_name=str(r.get("vendorname") or ""),
            effective_date=r.get("effectivedate") or r.get("awarddate"),
            expiration_date=r.get("expdate"),
            today=today,
            now_iso=now_iso,
            source_url=doc_url,
            commodity_code=str(r.get("oppid") or "") or None,
            award_or_ceiling_amount=_parse_float_money(r.get("awardamt")),
            raw_obj=r,
        )
        if row:
            contracts.append(row)
            la_cnt += 1
    print(f"[contracts:los_angeles] rows={la_cnt:,}", flush=True)

    # 6. City of Austin Active Master Agreements & Contracts (`datahub.austintexas.gov` `84ih-p28j`)
    aus_rows = _fetch_socrata_rows(
        sess,
        govs,
        domain="datahub.austintexas.gov",
        view_id="84ih-p28j",
        where=f"efend_dt >= '{cutoff_iso}.000Z'",
        order="efend_dt ASC",
        max_rows=10_000,
    )
    aus_cnt = 0
    for r in aus_rows:
        row = _build_contract_row(
            source_uid="socrata:datahub.austintexas.gov:84ih-p28j",
            adapter_family="socrata",
            contract_number=str(r.get("doc_id") or ""),
            buyer_name="City of Austin Financial Services - Central Purchasing",
            jurisdiction_level="municipal",
            state="TX",
            title=str(r.get("doc_dscr") or r.get("contract_synopsis") or ""),
            incumbent_vendor_name=str(r.get("lgl_nm") or r.get("alias_nm") or ""),
            effective_date=r.get("efbgn_dt"),
            expiration_date=r.get("efend_dt"),
            today=today,
            now_iso=now_iso,
            source_url="https://datahub.austintexas.gov/d/84ih-p28j",
            commodity_code=r.get("so_doc_id"),
            commodity_description=r.get("cat_dscr") or r.get("rpt_dscr"),
            award_or_ceiling_amount=_parse_float_money(r.get("ma_prch_lmt_am")),
            spend_to_date_amount=_parse_float_money(r.get("ma_itd_ord_am")),
            raw_obj=r,
        )
        if row:
            contracts.append(row)
            aus_cnt += 1
    print(f"[contracts:austin] rows={aus_cnt:,}", flush=True)

    # 7. Montgomery County, MD Active Term Contracts (`data.montgomerycountymd.gov` `vmu2-pnrc`)
    mc_rows = _fetch_socrata_rows(
        sess,
        govs,
        domain="data.montgomerycountymd.gov",
        view_id="vmu2-pnrc",
        where=f"expiration >= '{cutoff_iso}'",
        order="expiration ASC",
        max_rows=8_000,
    )
    mc_cnt = 0
    for r in mc_rows:
        dept = str(r.get("deptname") or r.get("division") or "").strip()
        buyer = f"Montgomery County, MD - {dept}" if dept else "Montgomery County Office of Procurement"
        ext_txt = f"Extension Option: {r.get('extend')}" if r.get("extend") else None
        row = _build_contract_row(
            source_uid="socrata:data.montgomerycountymd.gov:vmu2-pnrc",
            adapter_family="socrata",
            contract_number=str(r.get("contractno") or r.get("solicitationnumber") or ""),
            buyer_name=buyer,
            jurisdiction_level="county",
            state="MD",
            title=str(r.get("contractdesc") or ""),
            incumbent_vendor_name=str(r.get("vendor") or ""),
            effective_date=r.get("execution"),
            expiration_date=r.get("expiration"),
            today=today,
            now_iso=now_iso,
            source_url="https://data.montgomerycountymd.gov/d/vmu2-pnrc",
            commodity_code=r.get("solicitationnumber"),
            commodity_description=r.get("contracttype"),
            renewal_options_text=ext_txt,
            raw_obj=r,
        )
        if row:
            contracts.append(row)
            mc_cnt += 1
    print(f"[contracts:montgomery_md] rows={mc_cnt:,}", flush=True)

    # 8. City & County of San Francisco Supplier Contracts (`data.sfgov.org` `cqi5-hm2d`)
    sf_rows = _fetch_socrata_rows(
        sess,
        govs,
        domain="data.sfgov.org",
        view_id="cqi5-hm2d",
        where=f"term_end_date >= '{cutoff_iso}'",
        order="term_end_date ASC",
        max_rows=8_000,
    )
    sf_cnt = 0
    for r in sf_rows:
        dept = str(r.get("department") or "").strip()
        buyer = f"City and County of San Francisco - {dept}" if dept else "City and County of San Francisco"
        row = _build_contract_row(
            source_uid="socrata:data.sfgov.org:cqi5-hm2d",
            adapter_family="socrata",
            contract_number=str(r.get("contract_no") or ""),
            buyer_name=buyer,
            jurisdiction_level="municipal",
            state="CA",
            title=str(r.get("contract_title") or r.get("scope_of_work") or r.get("contract_type") or ""),
            incumbent_vendor_name=str(r.get("prime_contractor") or r.get("project_team_supplier") or ""),
            effective_date=r.get("term_start_date"),
            expiration_date=r.get("term_end_date"),
            today=today,
            now_iso=now_iso,
            source_url="https://data.sfgov.org/d/cqi5-hm2d",
            commodity_description=r.get("contract_type") or r.get("purchasing_authority"),
            award_or_ceiling_amount=_parse_float_money(r.get("agreed_amt")),
            spend_to_date_amount=_parse_float_money(r.get("consumed_amt") or r.get("pmt_amt")),
            raw_obj=r,
        )
        if row:
            contracts.append(row)
            sf_cnt += 1
    print(f"[contracts:san_francisco] rows={sf_cnt:,}", flush=True)

    # 9. King County / Seattle Metro Active Procurement Contracts (`data.kingcounty.gov` `dqit-zt74`)
    kc_rows = _fetch_socrata_rows(
        sess,
        govs,
        domain="data.kingcounty.gov",
        view_id="dqit-zt74",
        where=f"expires >= '{cutoff_iso}'",
        order="expires ASC",
        max_rows=6_000,
    )
    kc_cnt = 0
    for r in kc_rows:
        ext_link = r.get("external_contract_link")
        doc_url = ext_link.get("url") if isinstance(ext_link, dict) and ext_link.get("url") else "https://data.kingcounty.gov/d/dqit-zt74"
        row = _build_contract_row(
            source_uid="socrata:data.kingcounty.gov:dqit-zt74",
            adapter_family="socrata",
            contract_number=str(r.get("contract") or ""),
            buyer_name="King County Procurement and Payables (Seattle Metro)",
            jurisdiction_level="county",
            state="WA",
            title=str(r.get("description") or ""),
            incumbent_vendor_name=str(r.get("vendor_supplier_name") or ""),
            effective_date=None,
            expiration_date=r.get("expires"),
            today=today,
            now_iso=now_iso,
            source_url=doc_url,
            commodity_description=r.get("type") or r.get("procurement_method"),
            spend_to_date_amount=_parse_float_money(r.get("spend_to_date")),
            raw_obj=r,
        )
        if row:
            contracts.append(row)
            kc_cnt += 1
    print(f"[contracts:king_county] rows={kc_cnt:,}", flush=True)

    # 10. City of New York Active Contracts (`data.cityofnewyork.us` `graj-69em` & `5w2t-dbac`) + West Hollywood (`atdr-sk64`)
    nyc_cnt = 0
    for r in _fetch_socrata_rows(
        sess,
        govs,
        domain="data.cityofnewyork.us",
        view_id="graj-69em",
        where=f"term_end_date >= '{cutoff_iso}'",
        order="term_end_date ASC",
        max_rows=5_000,
    ):
        row = _build_contract_row(
            source_uid="socrata:data.cityofnewyork.us:graj-69em",
            adapter_family="socrata",
            contract_number=str(r.get("registration_number") or ""),
            buyer_name="City of New York - Department of Youth and Community Development",
            jurisdiction_level="municipal",
            state="NY",
            title=str(r.get("major_program") or r.get("program_area") or r.get("solicitation_detail") or ""),
            incumbent_vendor_name=str(r.get("provider") or ""),
            effective_date=r.get("term_start_date") or r.get("registration_date"),
            expiration_date=r.get("term_end_date"),
            today=today,
            now_iso=now_iso,
            source_url="https://data.cityofnewyork.us/d/graj-69em",
            commodity_description=r.get("major_program"),
            award_or_ceiling_amount=_parse_float_money(r.get("fy_amount_funded")),
            raw_obj=r,
        )
        if row:
            contracts.append(row)
            nyc_cnt += 1

    for r in _fetch_socrata_rows(
        sess,
        govs,
        domain="data.cityofnewyork.us",
        view_id="5w2t-dbac",
        where=f"end_date >= '{cutoff_iso}'",
        order="end_date ASC",
        max_rows=3_000,
    ):
        ag = str(r.get("awarding_agency") or "").strip()
        row = _build_contract_row(
            source_uid="socrata:data.cityofnewyork.us:5w2t-dbac",
            adapter_family="socrata",
            contract_number=str(r.get("contract_identification_number") or ""),
            buyer_name=f"City of New York - {ag}" if ag else "City of New York",
            jurisdiction_level="municipal",
            state="NY",
            title=str(r.get("purpose") or ""),
            incumbent_vendor_name=str(r.get("vendor_name") or ""),
            effective_date=r.get("start_date"),
            expiration_date=r.get("end_date"),
            today=today,
            now_iso=now_iso,
            source_url="https://data.cityofnewyork.us/d/5w2t-dbac",
            award_or_ceiling_amount=_parse_float_money(r.get("original_contract_amount") or r.get("covid_encumbered_amount")),
            spend_to_date_amount=_parse_float_money(r.get("covid_spend_to_date")),
            raw_obj=r,
        )
        if row:
            contracts.append(row)
            nyc_cnt += 1

    for r in _fetch_socrata_rows(
        sess,
        govs,
        domain="data.weho.org",
        view_id="atdr-sk64",
        max_rows=2_500,
    ):
        div = str(r.get("managing_division") or "").strip()
        row = _build_contract_row(
            source_uid="socrata:data.weho.org:atdr-sk64",
            adapter_family="socrata",
            contract_number=str(r.get("contract_number") or ""),
            buyer_name=f"City of West Hollywood - {div}" if div else "City of West Hollywood",
            jurisdiction_level="municipal",
            state="CA",
            title=str(r.get("short_description") or r.get("full_description") or ""),
            incumbent_vendor_name=str(r.get("contractor_name") or ""),
            effective_date=r.get("contract_entered"),
            expiration_date=r.get("contract_expiration"),
            today=today,
            now_iso=now_iso,
            source_url="https://data.weho.org/d/atdr-sk64",
            commodity_description=r.get("contract_type"),
            award_or_ceiling_amount=_parse_float_money(r.get("contract_total") or r.get("original_amount")),
            raw_obj=r,
        )
        if row:
            contracts.append(row)
    print(f"[contracts:nyc_and_metros] nyc_rows={nyc_cnt:,}", flush=True)

    # 11. Vermont Statewide Active Contract List (`data.vermont.gov` `errv-rz95`)
    vt_cnt = 0
    for r in _fetch_socrata_rows(
        sess,
        govs,
        domain="data.vermont.gov",
        view_id="errv-rz95",
        where=f"expire_dt >= '{cutoff_iso}'",
        order="expire_dt ASC",
        max_rows=6_000,
    ):
        ag = str(r.get("agency_department") or "").strip()
        row = _build_contract_row(
            source_uid="socrata:data.vermont.gov:errv-rz95",
            adapter_family="socrata",
            contract_number=str(r.get("contract") or ""),
            buyer_name=f"State of Vermont - {ag}" if ag else "Vermont Office of Purchasing and Contracting",
            jurisdiction_level="state_agency",
            state="VT",
            title=str(r.get("description") or ""),
            incumbent_vendor_name=str(r.get("vendor_name") or ""),
            effective_date=r.get("begin_dt"),
            expiration_date=r.get("expire_dt"),
            today=today,
            now_iso=now_iso,
            source_url="https://data.vermont.gov/d/errv-rz95",
            commodity_description=r.get("cntrct_type") or r.get("process_type"),
            award_or_ceiling_amount=_parse_float_money(r.get("max_amount")),
            raw_obj=r,
        )
        if row:
            contracts.append(row)
            vt_cnt += 1

    # 12. Oregon Statewide OregonBuys Blankets, Treasury & Judicial Multi-Year Contracts (`data.oregon.gov`)
    or_cnt = 0
    for r in _fetch_socrata_rows(
        sess,
        govs,
        domain="data.oregon.gov",
        view_id="qyug-f2km",
        where=f"blanket_end_date >= '{cutoff_iso}'",
        order="blanket_end_date ASC",
        max_rows=6_000,
    ):
        org = str(r.get("org_name") or "").strip()
        jlevel, atype = _infer_buyer_jurisdiction(org, default_level="state_agency")
        row = _build_contract_row(
            source_uid="socrata:data.oregon.gov:qyug-f2km",
            adapter_family="socrata",
            contract_number=str(r.get("po_nbr") or ""),
            buyer_name=f"State of Oregon - {org}" if org else "State of Oregon",
            jurisdiction_level=jlevel,
            authority_type=atype,
            state="OR",
            title=str(r.get("blanket_description") or r.get("short_description") or r.get("discipline_type") or ""),
            incumbent_vendor_name=str(r.get("vendor_name") or ""),
            effective_date=r.get("blanket_begin_date") or r.get("sent_date"),
            expiration_date=r.get("blanket_end_date"),
            today=today,
            now_iso=now_iso,
            source_url="https://data.oregon.gov/d/qyug-f2km",
            commodity_description=r.get("discipline_type"),
            award_or_ceiling_amount=_parse_float_money(r.get("blanket_dollar_limit") or r.get("purchase_order_total_amount")),
            spend_to_date_amount=_parse_float_money(r.get("purchase_order_total_amount")),
            raw_obj=r,
        )
        if row:
            contracts.append(row)
            or_cnt += 1

    for r in _fetch_socrata_rows(
        sess,
        govs,
        domain="data.oregon.gov",
        view_id="4iz8-xm93",
        max_rows=2_500,
    ):
        exp = r.get("supplemental_expiration_date") or r.get("expiration_date")
        row = _build_contract_row(
            source_uid="socrata:data.oregon.gov:4iz8-xm93",
            adapter_family="socrata",
            contract_number=str(r.get("contract_id") or ""),
            buyer_name="Oregon State Treasury",
            jurisdiction_level="state_agency",
            state="OR",
            title=str(r.get("award_title") or ""),
            incumbent_vendor_name=str(r.get("contractor_name") or ""),
            effective_date=r.get("effective_date"),
            expiration_date=exp,
            today=today,
            now_iso=now_iso,
            source_url="https://data.oregon.gov/d/4iz8-xm93",
            commodity_description=r.get("contract_classification"),
            award_or_ceiling_amount=_parse_float_money(r.get("supplemental_contract_amount") or r.get("contract_nte_amount")),
            raw_obj=r,
        )
        if row:
            contracts.append(row)
            or_cnt += 1

    for r in _fetch_socrata_rows(
        sess,
        govs,
        domain="data.oregon.gov",
        view_id="3wxk-gaen",
        max_rows=2_500,
    ):
        row = _build_contract_row(
            source_uid="socrata:data.oregon.gov:3wxk-gaen",
            adapter_family="socrata",
            contract_number=str(r.get("award_number") or ""),
            buyer_name="Oregon Judicial Department",
            jurisdiction_level="state_agency",
            state="OR",
            title=str(r.get("award_title") or ""),
            incumbent_vendor_name=str(r.get("company_name") or ""),
            effective_date=r.get("contract_effective_date"),
            expiration_date=r.get("contract_expiration_date"),
            today=today,
            now_iso=now_iso,
            source_url="https://data.oregon.gov/d/3wxk-gaen",
            commodity_description=r.get("award_type"),
            award_or_ceiling_amount=_parse_float_money(r.get("total_contract_value") or r.get("original_contract_value")),
            raw_obj=r,
        )
        if row:
            contracts.append(row)
            or_cnt += 1

    # 13. Washington State Agency Multi-Year Contracts (`data.wa.gov` `6fx9-ncas` & `s8d5-pj78`)
    # Note: period_of_performance_end is text in WA SODA ('none' or 'YYYY-MM-DD...'), so filter safely in Python.
    wa_cnt = 0
    for view_id in ("6fx9-ncas", "s8d5-pj78"):
        for r in _fetch_socrata_rows(
            sess,
            govs,
            domain="data.wa.gov",
            view_id=view_id,
            order=":id DESC",
            max_rows=10_000,
        ):
            exp_raw = r.get("contract_effective_end_date")
            if not exp_raw or str(exp_raw).strip().lower() == "none":
                exp_raw = r.get("period_of_performance_end")
            exp_dt = parse_iso_date(exp_raw)
            if not exp_dt:
                continue
            ag = str(r.get("agency_number_agency_name") or r.get("agency_name") or "").strip()
            ag_clean = re.sub(r"^\d+\s*-\s*", "", ag).strip() or "State of Washington"
            jlevel, atype = _infer_buyer_jurisdiction(ag_clean, default_level="state_agency")
            purpose = " - ".join(
                filter(
                    None,
                    [
                        strip_html(r.get("purpose_of_the_contract"), 200),
                        strip_html(r.get("purpose_of_the_contract_1"), 250),
                    ],
                )
            )
            row = _build_contract_row(
                source_uid=f"socrata:data.wa.gov:{view_id}",
                adapter_family="socrata",
                contract_number=str(r.get("agency_contract_no") or ""),
                buyer_name=ag_clean,
                jurisdiction_level=jlevel,
                authority_type=atype,
                state="WA",
                title=purpose or str(r.get("agency_contract_no") or ""),
                incumbent_vendor_name=str(r.get("contractor_name_search_for") or r.get("contractor_name") or ""),
                effective_date=r.get("contract_effective_start") or r.get("period_of_performance_start"),
                expiration_date=exp_dt,
                today=today,
                now_iso=now_iso,
                source_url=f"https://data.wa.gov/d/{view_id}",
                commodity_description=r.get("procurement_type"),
                award_or_ceiling_amount=_parse_float_money(r.get("cost_of_contract") or r.get("state_amount")),
                raw_obj=r,
            )
            if row:
                contracts.append(row)
                wa_cnt += 1

    # 14. Delaware Active Central Contracts (`data.delaware.gov` `75y3-eci7` rolled up by contract + vendor)
    de_rollup: dict[tuple[str, str], dict[str, Any]] = {}
    for r in _fetch_socrata_rows(
        sess,
        govs,
        domain="data.delaware.gov",
        view_id="75y3-eci7",
        where=f"report_end_date >= '{cutoff_iso}'",
        order="report_end_date DESC",
        max_rows=8_000,
    ):
        cnum = str(r.get("short_contract_number") or "").strip()
        vend = str(r.get("vendor_name") or "").strip()
        if not cnum or not vend:
            continue
        key = (cnum, vend)
        spend = _parse_float_money(r.get("total_spend")) or 0.0
        if key not in de_rollup:
            de_rollup[key] = {
                "contract_number": f"DE-GSS-{cnum}",
                "vendor_name": vend,
                "desc": str(r.get("contract_description") or r.get("item_description") or cnum),
                "start": r.get("report_start_date"),
                "end": r.get("report_end_date"),
                "spend": spend,
                "sample": r,
            }
        else:
            de_rollup[key]["spend"] += spend
    de_cnt = 0
    for item in de_rollup.values():
        row = _build_contract_row(
            source_uid="socrata:data.delaware.gov:75y3-eci7",
            adapter_family="socrata",
            contract_number=item["contract_number"],
            buyer_name="Delaware Government Support Services (Central Contracts)",
            jurisdiction_level="state_agency",
            state="DE",
            title=item["desc"],
            incumbent_vendor_name=item["vendor_name"],
            effective_date=item["start"],
            expiration_date=item["end"],
            today=today,
            now_iso=now_iso,
            source_url="https://mymarketplace.delaware.gov/",
            commodity_description="Statewide Central Contract",
            spend_to_date_amount=round(item["spend"], 2),
            raw_obj=item["sample"],
        )
        if row:
            contracts.append(row)
            de_cnt += 1

    print(
        f"[contracts:states_vt_or_wa_de] vt={vt_cnt:,} or={or_cnt:,} wa={wa_cnt:,} de={de_cnt:,}",
        flush=True,
    )
    return contracts


# ---------------------------------------------------------------------------
# 3. Virginia eVA Current-FY Active Contract Orders Rollup & FDOT Active Contracts
# ---------------------------------------------------------------------------
def _ingest_virginia_eva_active_contracts(
    today: dt.date,
    now_iso: str,
    *,
    max_csv_lines: int = 35_000,
) -> list[dict[str, Any]]:
    """Stream official `data.virginia.gov` current-FY eVA procurement CSV and roll up active
    statewide/agency term contracts (`Contract_Number IS NOT NULL`) by `(Contract_Number, Vendor_Name, Entity)`."""
    contracts: list[dict[str, Any]] = []
    sess = requests.Session()
    sess.headers.update({"User-Agent": BROWSER_UA})

    try:
        r_pkg = sess.get(
            "https://data.virginia.gov/api/3/action/package_search",
            params={"q": "eva procurement data 2027", "rows": "3"},
            timeout=15,
        )
        csv_url: str | None = None
        if r_pkg.status_code == 200:
            for pkg in r_pkg.json().get("result", {}).get("results", []):
                for res in pkg.get("resources", []):
                    u = str(res.get("url") or "")
                    if u.lower().endswith(".csv") and "eva_procurement" in u.lower():
                        csv_url = u
                        break
                if csv_url:
                    break
        if not csv_url:
            return []

        agg: dict[tuple[str, str, str], dict[str, Any]] = {}
        with sess.get(csv_url, stream=True, timeout=(15, 60)) as resp:
            if resp.status_code >= 400:
                return []
            line_iter = (line for idx, line in enumerate(resp.iter_lines(decode_unicode=True)) if idx < max_csv_lines and line)
            reader = csv.DictReader(line_iter)
            for row in reader:
                cnum = (row.get("Contract_Number") or "").strip()
                vend = (row.get("Vendor_Name") or "").strip()
                if not cnum or not vend:
                    continue
                entity = (row.get("Entity_Description") or "Commonwealth of Virginia").strip()
                key = (cnum, vend, entity)
                amt = _parse_float_money(row.get("Line_Total")) or 0.0
                ord_dt = parse_iso_date(row.get("Ordered_Date"))
                if key not in agg:
                    agg[key] = {
                        "cnum": cnum,
                        "vendor": vend,
                        "entity": entity,
                        "nigp": (row.get("NIGP_#") or "").strip() or None,
                        "nigp_desc": (row.get("NIGP_Description") or row.get("PO_Category_Description") or "").strip() or None,
                        "item_desc": (row.get("Item_Description") or "").strip(),
                        "ctype": (row.get("Contract_Type") or "Statewide Term Contract").strip(),
                        "spend": amt,
                        "first_dt": ord_dt,
                        "last_dt": ord_dt,
                    }
                else:
                    agg[key]["spend"] += amt
                    if ord_dt and (not agg[key]["first_dt"] or ord_dt < agg[key]["first_dt"]):
                        agg[key]["first_dt"] = ord_dt
                    if ord_dt and (not agg[key]["last_dt"] or ord_dt > agg[key]["last_dt"]):
                        agg[key]["last_dt"] = ord_dt

        # Virginia FY2027 runs through 2027-06-30 (annual statewide/agency renewal boundary)
        va_fy_end = f"{today.year + (1 if today.month >= 7 else 0)}-06-30"
        for item in agg.values():
            jlevel, atype = _infer_buyer_jurisdiction(item["entity"], default_level="state_agency")
            title = item["nigp_desc"] or item["item_desc"] or f"Virginia eVA Contract {item['cnum']}"
            built = _build_contract_row(
                source_uid="state:va_eva",
                adapter_family="state_rollup",
                contract_number=item["cnum"],
                buyer_name=item["entity"],
                jurisdiction_level=jlevel,
                authority_type=atype,
                state="VA",
                title=f"{title} ({item['cnum']})",
                incumbent_vendor_name=item["vendor"],
                effective_date=item["first_dt"],
                expiration_date=va_fy_end,
                today=today,
                now_iso=now_iso,
                source_url="https://eva.virginia.gov/",
                commodity_code=item["nigp"],
                commodity_description=item["nigp_desc"],
                spend_to_date_amount=round(item["spend"], 2),
                renewal_options_text=f"Virginia eVA Active FY Term Contract ({item['ctype']})",
                raw_obj=item,
            )
            if built:
                contracts.append(built)
    except Exception as exc:  # noqa: BLE001
        print(f"[contracts:va_eva] warn: {type(exc).__name__}: {exc}", flush=True)

    print(f"[contracts:va_eva] active contract rollups={len(contracts):,}", flush=True)
    return contracts


def ingest_fdot_active_construction_contracts(
    today: dt.date,
    now_iso: str,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Query FDOT `Active_Construction_Projects/FeatureServer/1` to populate BOTH:
      1. `sled_active_and_expiring_contracts` (active FDOT construction contracts with `StartDate`, `EstEndDate`, `Vendor`, `Cost`)
      2. `sled_bidders_and_awards` (`record_kind='awardee'` rows linked to `dot:fdot:<FinProjNum>`)
    """
    contracts: list[dict[str, Any]] = []
    bidders: list[dict[str, Any]] = []
    seen_contracts: set[str] = set()

    layer_url = "https://gis.fdot.gov/arcgis/rest/services/Active_Construction_Projects/FeatureServer/1"
    gov = RateGovernor(host="gis.fdot.gov", max_rate=2.0, warmup_rate=1.2, warmup_requests=10, breaker_sleep_s=10.0)
    sess = requests.Session()
    sess.headers.update({"User-Agent": BROWSER_UA, "Accept": "application/json"})

    try:
        r_ids = governed_call(
            gov,
            lambda: sess.get(
                f"{layer_url}/query",
                params={"where": "1=1", "returnIdsOnly": "true", "f": "json"},
                timeout=(15, 45),
            ),
        )
        if r_ids.status_code == 200:
            oids = sorted(r_ids.json().get("objectIds") or [])[:4_000]
            for i in range(0, len(oids), 500):
                batch_ids = oids[i : i + 500]
                rb = governed_call(
                    gov,
                    lambda _bids=batch_ids: sess.post(
                        f"{layer_url}/query",
                        data={
                            "objectIds": ",".join(map(str, _bids)),
                            "outFields": "*",
                            "returnGeometry": "false",
                            "f": "json",
                        },
                        timeout=(15, 60),
                    ),
                )
                if rb.status_code >= 400:
                    break
                for feat in rb.json().get("features") or []:
                    a = feat.get("attributes")
                    if not isinstance(a, dict):
                        continue
                    cid = str(a.get("ContractId") or "").strip()
                    vendor = strip_html(a.get("Vendor"), max_len=240)
                    if not cid or not vendor or cid in seen_contracts:
                        continue
                    seen_contracts.add(cid)

                    finproj = str(a.get("FinProjNum") or a.get("Item") or cid).strip()
                    desc = strip_html(a.get("Description"), max_len=400) or f"FDOT Construction Contract {cid}"
                    cnty = strip_html(a.get("County"), max_len=80)
                    dist = str(a.get("District") or "").strip()
                    cost = _parse_float_money(a.get("Cost"))
                    start_dt = parse_iso_date(a.get("StartDate"))
                    end_dt = parse_iso_date(a.get("EstEndDate"))

                    c_row = _build_contract_row(
                        source_uid="dot:fdot",
                        adapter_family="state_dot",
                        contract_number=cid,
                        buyer_name=f"Florida Department of Transportation - District {dist}" if dist else "Florida Department of Transportation",
                        jurisdiction_level="state_dot",
                        authority_type="highway_dot",
                        state="FL",
                        title=f"{desc} ({cnty or 'FL'} County, Contract {cid})",
                        incumbent_vendor_name=vendor,
                        effective_date=start_dt,
                        expiration_date=end_dt,
                        today=today,
                        now_iso=now_iso,
                        source_url=str(a.get("Website") or "https://www.fdot.gov/contracts/"),
                        commodity_code="237310",
                        commodity_description="Active Highway & Bridge Construction",
                        award_or_ceiling_amount=cost,
                        raw_obj=a,
                        allow_unbounded_active=True,
                    )
                    if c_row:
                        contracts.append(c_row)

                    sol_uid = f"dot:fdot:{finproj}"
                    bidders.append(
                        {
                            "record_uid": f"{sol_uid}:awardee:{cid}:{py_name_norm(vendor) or 'V'}",
                            "solicitation_uid": sol_uid,
                            "source_uid": "dot:fdot",
                            "state": "FL",
                            "record_kind": "awardee",
                            "company_name": vendor,
                            "normalized_company_name": py_name_norm(vendor),
                            "native_vendor_id": cid,
                            "dbe_or_cert_flag": None,
                            "company_city": cnty,
                            "company_state": "FL",
                            "company_phone": None,
                            "contact_name": strip_html(a.get("ProjectMgr"), max_len=140),
                            "contact_email": None,
                            "bid_amount": cost,
                            "engineer_estimate": None,
                            "pct_over_under_estimate": None,
                            "bid_rank": 1,
                            "is_apparent_low_or_winner": True,
                            "event_date": start_dt,
                            "raw_json": safe_json_dumps(a, max_len=3000),
                            "ingested_at": now_iso,
                        }
                    )
    except Exception as exc:  # noqa: BLE001
        print(f"[contracts:fdot] warn: {type(exc).__name__}: {exc}", flush=True)

    print(f"[contracts:fdot] active_contracts={len(contracts):,} awardees={len(bidders):,}", flush=True)
    return contracts, bidders


def ingest_active_and_expiring_contracts() -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Top-level Phase 6 Workstream 6.1 orchestrator returning `(active_contract_rows, bonus_fdot_bidder_rows)`."""
    now = _now_utc()
    today = now.date()
    now_iso = now.isoformat()

    all_contracts: list[dict[str, Any]] = []

    bs_rows = _ingest_buyspeed_statewide_blankets(today=today, now_iso=now_iso)
    all_contracts.extend(bs_rows)

    soc_rows = _ingest_socrata_active_contracts(today=today, now_iso=now_iso)
    all_contracts.extend(soc_rows)

    va_rows = _ingest_virginia_eva_active_contracts(today=today, now_iso=now_iso)
    all_contracts.extend(va_rows)

    fdot_contracts, fdot_bidders = ingest_fdot_active_construction_contracts(today=today, now_iso=now_iso)
    all_contracts.extend(fdot_contracts)

    bucket_counts: dict[str, int] = {}
    sector_counts: dict[str, int] = {}
    for c in all_contracts:
        b = str(c.get("recompete_window_bucket") or "unknown")
        s = str(c.get("broad_sector") or "other")
        bucket_counts[b] = bucket_counts.get(b, 0) + 1
        sector_counts[s] = sector_counts.get(s, 0) + 1

    print(
        f"[contracts:total] total={len(all_contracts):,} buckets={bucket_counts} sectors={sector_counts}",
        flush=True,
    )
    return all_contracts, fdot_bidders
