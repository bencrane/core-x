"""Treasury MTS outlays & rates, EXIM authorizations, Treasury Circular 570 sureties, and GAO bid protests.

Modal app: ``govcon-credit-disputes-pipelines``
Ledger: ``ops.govcon_credit_disputes_runs``
Outputs (Gen-3 Lance v2.1 on Cloudflare R2):
  - ``s3://data-sink/active/treasury_mts_agency_outlays/``
  - ``s3://data-sink/active/treasury_avg_interest_rates/``
  - ``s3://data-sink/active/exim_authorizations/``
  - ``s3://data-sink/active/treasury_circular_570_sureties/``
  - ``s3://data-sink/active/gao_bid_protests/``
"""

from __future__ import annotations

import concurrent.futures
import csv
import html as htmllib
import json
import os
import re
import shutil
import tempfile

import modal

from pipelines._shared.public_ingest_common import (
    ACTIVE_BASE,
    MODAL_SECRETS,
    build_ingest_image,
    curl_download_to_file,
    ledger_finish,
    ledger_start,
    post_trigger_callback,
    publish_duckdb_query_to_lance,
    sql_ident,
    utc_watermark,
)

FEED = "govcon_credit_disputes"
LEDGER_TABLE = "govcon_credit_disputes_runs"

image = build_ingest_image(local_packages=("pipelines.govcon_credit_disputes",))
app = modal.App("govcon-credit-disputes-pipelines", image=image)


def _snake(name: str) -> str:
    s = re.sub(r"[^0-9a-z]+", "_", str(name).strip().lower())
    return re.sub(r"_+", "_", s).strip("_") or "col"


def _strip(s: str) -> str:
    return re.sub(r"\s+", " ", htmllib.unescape(re.sub(r"<[^>]+>", " ", s))).strip()


def _paginate_fiscaldata_to_jsonl(base_url: str, dest_jsonl: str) -> int:
    import requests

    page = 1
    total = 0
    with open(dest_jsonl, "w", encoding="utf-8") as fh:
        while True:
            sep = "&" if "?" in base_url else "?"
            url = f"{base_url}{sep}page[size]=10000&page[number]={page}"
            r = requests.get(url, headers={"Accept": "application/json"}, timeout=60)
            r.raise_for_status()
            body = r.json()
            rows = body.get("data") or []
            if not rows:
                break
            for row in rows:
                fh.write(json.dumps(row) + "\n")
                total += 1
            nxt = (body.get("links") or {}).get("next")
            if not nxt:
                break
            page += 1
    return total


def _fetch_gao_page(page: int) -> list[dict]:
    from curl_cffi import requests as creq

    url = f"https://www.gao.gov/legal/bid-protests/search?page={page}"
    html_text = ""
    for _ in range(3):
        try:
            r = creq.get(url, impersonate="chrome", timeout=25)
            if r.status_code == 200:
                html_text = r.text
                break
        except Exception:  # noqa: BLE001
            pass
    if not html_text:
        return []
    rows: list[dict] = []
    for art in re.findall(r'<article[^>]*node--type-bid-protest-docket[^>]*>(.*?)</article>', html_text, re.S | re.I):
        m_bm = re.search(r'class="teaser-search--bookmark"[^>]*>.*?<a[^>]*>(.*?)</a>', art, re.S | re.I)
        m_hd = re.search(r'<h3[^>]*class="heading"[^>]*>\s*<a[^>]+href="([^"]+)"[^>]*>(.*?)</a>', art, re.S | re.I)
        m_ag = re.search(r'class="teaser-search--agency"[^>]*>.*?<div[^>]*class="field__item"[^>]*>(.*?)</div>', art, re.S | re.I)
        m_fn = re.search(r'class="teaser-search--file-number"[^>]*>.*?<div[^>]*class="field__item"[^>]*>(.*?)</div>', art, re.S | re.I)
        m_st = re.search(r'class="teaser-search--status"[^>]*>.*?<div[^>]*class="field__item"[^>]*>(.*?)</div>', art, re.S | re.I)
        num_txt = _strip(m_fn.group(1)) if m_fn else ""
        dockets = re.findall(r"B-\d{6}(?:\.\d+)?", num_txt)
        primary = dockets[0] if dockets else num_txt
        title = _strip(m_hd.group(2)) if m_hd else ""
        m_sol = re.search(r"\(([^()]+)\)\s*$", title)
        sol_num = m_sol.group(1).strip() if m_sol else ""
        outcome = _strip(m_st.group(1)) if m_st else ""
        ol = outcome.lower()
        if "open" in ol:
            cat = "open"
        elif "sustain" in ol:
            cat = "sustained"
        elif "deny" in ol or "denied" in ol:
            cat = "denied"
        elif "dismiss" in ol:
            cat = "dismissed"
        else:
            cat = "other"
        href = htmllib.unescape(m_hd.group(1)) if m_hd else ""
        if href and href.startswith("/"):
            href = "https://www.gao.gov" + href
        docket_label = _strip(m_bm.group(1)) if m_bm else ""
        rows.append(
            {
                "primary_docket": primary,
                "all_dockets": "|".join(dockets) if dockets else num_txt,
                "protester_or_title": title,
                "solicitation_number": sol_num,
                "agency_name": _strip(m_ag.group(1)) if m_ag else "",
                "docket_state": docket_label,
                "outcome_text": outcome,
                "outcome_category": cat,
                "decision_date_raw": "",
                "decision_url": href,
            }
        )
    return rows


@app.function(
    secrets=MODAL_SECRETS,
    cpu=4,
    memory=16384,
    ephemeral_disk=524288,
    timeout=3600,
    retries=0,
)
def ingest_all(trigger_callback_url: str | None = None, only: str = "") -> dict:
    import duckdb
    from curl_cffi import requests as creq

    wanted = {x.strip() for x in only.split(",") if x.strip()}
    def _want(k: str) -> bool:
        return not wanted or k in wanted

    stage = tempfile.mkdtemp(prefix="govcon_cred_")
    wm = utc_watermark()
    con = duckdb.connect(":memory:")
    con.execute("PRAGMA threads=4;")
    con.execute(f"PRAGMA temp_directory='{stage}';")
    results: dict[str, int] = {}
    errors: dict[str, str] = {}

    try:
        # 6A: Treasury Monthly Treasury Statement Table 5 (agency outlays since 2018)
        if _want("treasury_mts"):
            ds = "treasury_mts_agency_outlays"
            uri = ACTIVE_BASE + ds + "/"
            rid = ledger_start(LEDGER_TABLE, FEED, ds, uri)
            try:
                jl = os.path.join(stage, "mts5.jsonl")
                n = _paginate_fiscaldata_to_jsonl(
                    "https://api.fiscaldata.treasury.gov/services/api/fiscal_service/v1/accounting/mts/mts_table_5?filter=record_date:gte:2018-01-01",
                    jl,
                )
                print(f"Downloaded {n:,} Treasury MTS Table 5 rows", flush=True)
                con.execute(f"CREATE OR REPLACE TEMP TABLE t_mts AS SELECT *, '{wm}' AS ingested_at_utc FROM read_json_auto('{jl}')")
                rows, idxs = publish_duckdb_query_to_lance(
                    con,
                    "SELECT * FROM t_mts",
                    uri,
                    btree_cols=["record_date", "classification_id", "classification_desc"],
                    bitmap_cols=["record_fiscal_year", "record_calendar_month"],
                    stage_root=stage,
                )
                ledger_finish(LEDGER_TABLE, rid, feed=FEED, dataset=ds, dataset_uri=uri, status="success", rows_written=rows, indices_built=idxs, watermark=wm)
                results[ds] = rows
            except Exception as exc:  # noqa: BLE001
                errors[ds] = str(exc)
                ledger_finish(LEDGER_TABLE, rid, feed=FEED, dataset=ds, dataset_uri=uri, status="error", rows_written=0, indices_built=[], watermark=wm, error=str(exc))

        # 6B: Treasury Average Interest Rates on U.S. Treasury Securities
        if _want("treasury_rates"):
            ds = "treasury_avg_interest_rates"
            uri = ACTIVE_BASE + ds + "/"
            rid = ledger_start(LEDGER_TABLE, FEED, ds, uri)
            try:
                jl = os.path.join(stage, "avg_rates.jsonl")
                n = _paginate_fiscaldata_to_jsonl(
                    "https://api.fiscaldata.treasury.gov/services/api/fiscal_service/v2/accounting/od/avg_interest_rates",
                    jl,
                )
                print(f"Downloaded {n:,} Treasury avg interest rate rows", flush=True)
                con.execute(f"CREATE OR REPLACE TEMP TABLE t_rates AS SELECT *, '{wm}' AS ingested_at_utc FROM read_json_auto('{jl}')")
                rows, idxs = publish_duckdb_query_to_lance(
                    con,
                    "SELECT * FROM t_rates",
                    uri,
                    btree_cols=["record_date", "security_desc"],
                    bitmap_cols=["security_type_desc", "record_fiscal_year"],
                    stage_root=stage,
                )
                ledger_finish(LEDGER_TABLE, rid, feed=FEED, dataset=ds, dataset_uri=uri, status="success", rows_written=rows, indices_built=idxs, watermark=wm)
                results[ds] = rows
            except Exception as exc:  # noqa: BLE001
                errors[ds] = str(exc)
                ledger_finish(LEDGER_TABLE, rid, feed=FEED, dataset=ds, dataset_uri=uri, status="error", rows_written=0, indices_built=[], watermark=wm, error=str(exc))

        # 6C: EXIM Bank Authorizations (working-capital guarantees & export credit)
        if _want("exim"):
            ds = "exim_authorizations"
            uri = ACTIVE_BASE + ds + "/"
            rid = ledger_start(LEDGER_TABLE, FEED, ds, uri)
            try:
                candidates = [
                    "https://img.exim.gov/s3fs-public/dataset/vbhv-d8am/data-gov_fy27-q1.csv",
                    "https://img.exim.gov/s3fs-public/dataset/vbhv-d8am/data-gov_fy26-q4.csv",
                    "https://img.exim.gov/s3fs-public/dataset/vbhv-d8am/data-gov_fy26-q3.csv",
                ]
                csv_p = os.path.join(stage, "exim.csv")
                chosen = ""
                for u in candidates:
                    try:
                        res = curl_download_to_file(u, csv_p, allow_404=True, retries=1, timeout=180)
                    except Exception as exc:  # noqa: BLE001
                        print(f"  EXIM candidate skipped ({u}): {exc}", flush=True)
                        continue
                    if res and res > 100_000:
                        chosen = u
                        print(f"Downloaded EXIM CSV {u} ({res:,} bytes)", flush=True)
                        break
                if not chosen:
                    raise RuntimeError("No EXIM authorization CSV available across candidate URLs")
                con.execute(
                    f"""
                    CREATE OR REPLACE TEMP TABLE t_exim_raw AS
                    SELECT * FROM read_csv('{csv_p}', header=true, all_varchar=true, parallel=false, null_padding=true, ignore_errors=true)
                    """
                )
                raw_cols = [r[0] for r in con.execute("DESCRIBE t_exim_raw").fetchall()]
                seen: dict[str, int] = {}
                selects: list[str] = []
                nmap: dict[str, str] = {}
                for c in raw_cols:
                    b = _snake(c)
                    n = seen.get(b, 0) + 1
                    seen[b] = n
                    out = b if n == 1 else f"{b}_{n}"
                    nmap[out] = c
                    selects.append(f"{sql_ident(c)} AS {sql_ident(out)}")
                for src, out in [
                    ("approved_declined_amount", "approved_declined_amount_num"),
                    ("disbursed_shipped_amount", "disbursed_shipped_amount_num"),
                    ("undisbursed_exposure_amount", "undisbursed_exposure_amount_num"),
                ]:
                    if src in nmap:
                        selects.append(f"TRY_CAST(REPLACE(REPLACE({sql_ident(nmap[src])}, '$', ''), ',', '') AS DOUBLE) AS {out}")
                selects.append(f"'{wm}' AS ingested_at_utc")
                sql = f"SELECT {', '.join(selects)} FROM t_exim_raw"
                rows, idxs = publish_duckdb_query_to_lance(
                    con,
                    sql,
                    uri,
                    btree_cols=["deal_number", "exporter_name", "applicant_name", "lender_name", "decision_date", "primary_export_product_naics"],
                    bitmap_cols=["program", "exporter_state", "small_business_flag", "fiscal_year"],
                    stage_root=stage,
                )
                ledger_finish(LEDGER_TABLE, rid, feed=FEED, dataset=ds, dataset_uri=uri, status="success", rows_written=rows, indices_built=idxs, watermark=os.path.basename(chosen))
                results[ds] = rows
            except Exception as exc:  # noqa: BLE001
                errors[ds] = str(exc)
                ledger_finish(LEDGER_TABLE, rid, feed=FEED, dataset=ds, dataset_uri=uri, status="error", rows_written=0, indices_built=[], watermark=wm, error=str(exc))

        # 6D: Treasury Circular 570 Certified Federal Surety Companies
        if _want("circular_570"):
            ds = "treasury_circular_570_sureties"
            uri = ACTIVE_BASE + ds + "/"
            rid = ledger_start(LEDGER_TABLE, FEED, ds, uri)
            try:
                r = creq.get(
                    "https://www.fiscal.treasury.gov/about-us/doing-business-with-fiscal-service/surety-bonds/list-certified-companies",
                    impersonate="chrome",
                    timeout=30,
                )
                if r.status_code >= 400:
                    raise RuntimeError(f"Circular 570 HTTP {r.status_code}")
                # Split each company starting from bold name + (NAIC #XXXXX)
                pattern = re.compile(
                    r'<p class="text-bold font-body-md">(.*?)</p>\s*<p>\s*\(NAIC\s*#?(\d+)\)\s*</p>\s*<p>(.*?)</p>',
                    re.S | re.I,
                )
                parsed: list[dict] = []
                for m in pattern.finditer(r.text):
                    cname = _strip(m.group(1))
                    naic = m.group(2).strip()
                    detail_html = m.group(3)
                    detail_txt = _strip(re.sub(r"<br\s*/?>", "\n", detail_html, flags=re.I))
                    def _grab(label_rx: str) -> str:
                        mm = re.search(label_rx + r"\s*:\s*(.*?)(?=(?:BUSINESS ADDRESS|PHONE|UNDERWRITING LIMITATION|SURETY LICENSES|INCORPORATED IN|$))", detail_txt, re.I | re.S)
                        return mm.group(1).strip() if mm else ""
                    addr = _grab(r"BUSINESS ADDRESS")
                    phone = _grab(r"PHONE")
                    limit_verb = _grab(r"UNDERWRITING LIMITATION[^:]*")
                    lic_states = _grab(r"SURETY LICENSES[^:]*")
                    inc_in = _grab(r"INCORPORATED IN")
                    m_amt = re.search(r"\$\s*([\d,]+(?:\.\d+)?)", limit_verb)
                    limit_usd = float(m_amt.group(1).replace(",", "")) if m_amt else None
                    parsed.append(
                        {
                            "company_name": cname,
                            "naic_code": naic,
                            "business_address": addr,
                            "phone": phone,
                            "underwriting_limitation_verbatim": limit_verb,
                            "underwriting_limitation_usd": limit_usd,
                            "surety_licensed_states": lic_states,
                            "incorporated_in": inc_in,
                            "footnotes_or_notes": detail_txt[:1000],
                        }
                    )
                if len(parsed) < 200:
                    raise RuntimeError(f"Circular 570 parsed only {len(parsed)} companies (expected >=200)")
                csv_p = os.path.join(stage, "circular570.csv")
                with open(csv_p, "w", encoding="utf-8", newline="") as fh:
                    w = csv.DictWriter(fh, fieldnames=list(parsed[0].keys()))
                    w.writeheader()
                    w.writerows(parsed)
                con.execute(
                    f"""
                    CREATE OR REPLACE TEMP TABLE t_c570 AS
                    SELECT
                        company_name,
                        naic_code,
                        business_address,
                        phone,
                        underwriting_limitation_verbatim,
                        TRY_CAST(underwriting_limitation_usd AS DOUBLE) AS underwriting_limitation_usd,
                        surety_licensed_states,
                        incorporated_in,
                        footnotes_or_notes,
                        '{wm}' AS ingested_at_utc
                    FROM read_csv('{csv_p}', header=true, all_varchar=true, parallel=false, null_padding=true, ignore_errors=true)
                    """
                )
                rows, idxs = publish_duckdb_query_to_lance(
                    con,
                    "SELECT * FROM t_c570",
                    uri,
                    btree_cols=["naic_code", "company_name"],
                    bitmap_cols=["incorporated_in"],
                    stage_root=stage,
                )
                ledger_finish(LEDGER_TABLE, rid, feed=FEED, dataset=ds, dataset_uri=uri, status="success", rows_written=rows, indices_built=idxs, watermark=wm)
                results[ds] = rows
            except Exception as exc:  # noqa: BLE001
                errors[ds] = str(exc)
                ledger_finish(LEDGER_TABLE, rid, feed=FEED, dataset=ds, dataset_uri=uri, status="error", rows_written=0, indices_built=[], watermark=wm, error=str(exc))

        # 6E: GAO Bid Protest Decisions
        if _want("gao_protests"):
            ds = "gao_bid_protests"
            uri = ACTIVE_BASE + ds + "/"
            rid = ledger_start(LEDGER_TABLE, FEED, ds, uri)
            try:
                r0 = creq.get("https://www.gao.gov/legal/bid-protests/search?page=0", impersonate="chrome", timeout=30)
                if r0.status_code >= 400:
                    raise RuntimeError(f"GAO search page=0 HTTP {r0.status_code}")
                pnums = [int(x) for x in re.findall(r"page=(\d+)", r0.text)]
                max_page = max(pnums) if pnums else 0
                print(f"Scraping GAO bid protests pages 0..{max_page}", flush=True)
                all_rows: list[dict] = []
                with concurrent.futures.ThreadPoolExecutor(max_workers=6) as ex:
                    for batch in ex.map(_fetch_gao_page, range(0, max_page + 1)):
                        all_rows.extend(batch)
                if len(all_rows) < 1500:
                    raise RuntimeError(f"GAO bid protests scraped only {len(all_rows)} rows (expected >=1500)")
                csv_p = os.path.join(stage, "gao_protests.csv")
                with open(csv_p, "w", encoding="utf-8", newline="") as fh:
                    w = csv.DictWriter(fh, fieldnames=list(all_rows[0].keys()))
                    w.writeheader()
                    w.writerows(all_rows)
                con.execute(
                    f"""
                    CREATE OR REPLACE TEMP TABLE t_gao AS
                    SELECT *, '{wm}' AS ingested_at_utc
                    FROM read_csv('{csv_p}', header=true, all_varchar=true, parallel=false, null_padding=true, ignore_errors=true)
                    """
                )
                rows, idxs = publish_duckdb_query_to_lance(
                    con,
                    "SELECT * FROM t_gao",
                    uri,
                    btree_cols=["primary_docket", "protester_or_title", "solicitation_number", "agency_name"],
                    bitmap_cols=["docket_state", "outcome_category"],
                    stage_root=stage,
                )
                ledger_finish(LEDGER_TABLE, rid, feed=FEED, dataset=ds, dataset_uri=uri, status="success", rows_written=rows, indices_built=idxs, watermark=wm)
                results[ds] = rows
            except Exception as exc:  # noqa: BLE001
                errors[ds] = str(exc)
                ledger_finish(LEDGER_TABLE, rid, feed=FEED, dataset=ds, dataset_uri=uri, status="error", rows_written=0, indices_built=[], watermark=wm, error=str(exc))

        status = "error" if errors else "success"
        payload = {"status": status, "feed": FEED, "rows": sum(results.values()), "datasets": results, "errors": errors}
        post_trigger_callback(trigger_callback_url, payload)
        if errors:
            raise RuntimeError(f"govcon_credit_disputes errors: {errors}")
        return payload
    finally:
        con.close()
        shutil.rmtree(stage, ignore_errors=True)
