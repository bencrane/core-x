"""DoD daily $7.5M+ contract announcements, Comptroller R-1/P-1/C-1 exhibits, and OTA/CSO awards.

Modal app: ``dod-budget-contracts-pipelines``
Ledger: ``ops.dod_budget_contracts_runs``
Outputs (Gen-3 Lance v2.1 on Cloudflare R2):
  - ``s3://data-sink/active/dod_daily_contract_announcements/``
  - ``s3://data-sink/active/dod_rdte_exhibits_r1/``
  - ``s3://data-sink/active/dod_procurement_exhibits_p1/``
  - ``s3://data-sink/active/dod_milcon_exhibits_c1/``
  - ``s3://data-sink/active/federal_ota_and_cso_awards/``
"""

from __future__ import annotations

import concurrent.futures
import csv
import html as htmllib
import os
import re
import shutil
import tempfile
import xml.etree.ElementTree as ET
from email.utils import parsedate_to_datetime

import modal

from pipelines._shared.public_ingest_common import (
    ACTIVE_BASE,
    BUCKET,
    MODAL_SECRETS,
    build_ingest_image,
    curl_download_to_file,
    download_to_file,
    ledger_finish,
    ledger_start,
    post_trigger_callback,
    publish_duckdb_query_to_lance,
    r2_storage_options,
    s3_client,
    sql_ident,
    utc_watermark,
)

FEED = "dod_budget_contracts"
LEDGER_TABLE = "dod_budget_contracts_runs"

RSS_URL = "https://www.defense.gov/DesktopModules/ArticleCS/RSS.ashx?ContentType=400&Site=945&max=1000"
SAM_OPPS_CSV_URL = (
    "https://sam.gov/api/prod/fileextractservices/v1/api/download/"
    "Contract%20Opportunities/datagov/ContractOpportunitiesFullCSV.csv?privacy=Public"
)

KNOWN_BRANCHES = (
    "DEFENSE INNOVATION UNIT",
    "DEFENSE ADVANCED RESEARCH PROJECTS AGENCY",
    "DARPA",
    "SPACE DEVELOPMENT AGENCY",
    "MISSILE DEFENSE AGENCY",
    "DEFENSE LOGISTICS AGENCY",
    "DEFENSE INFORMATION SYSTEMS AGENCY",
    "DEFENSE HEALTH AGENCY",
    "DEFENSE THREAT REDUCTION AGENCY",
    "DEFENSE CONTRACT MANAGEMENT AGENCY",
    "DEFENSE SECURITY COOPERATION AGENCY",
    "DEFENSE COMMISSARY AGENCY",
    "WASHINGTON HEADQUARTERS SERVICES",
    "U.S. SPECIAL OPERATIONS COMMAND",
    "SPECIAL OPERATIONS COMMAND",
    "U.S. TRANSPORTATION COMMAND",
    "TRANSPORTATION COMMAND",
    "U.S. CYBER COMMAND",
    "CYBER COMMAND",
    "SPACE FORCE",
    "AIR FORCE",
    "NAVY",
    "ARMY",
    "MARINE CORPS",
    "COAST GUARD",
    "DEFENSE",
)

PIID_RE = re.compile(r"\b([A-Z0-9]{6}-\d{2}-[A-Z0-9]-[A-Z0-9]{4})\b")
DOLLAR_RE = re.compile(r"\$\s*([\d,]+(?:\.\d+)?)\s*(billion|million|thousand)?", re.I)
STATE_NAMES = (
    "Alabama|Alaska|Arizona|Arkansas|California|Colorado|Connecticut|Delaware|Florida|Georgia|"
    "Hawaii|Idaho|Illinois|Indiana|Iowa|Kansas|Kentucky|Louisiana|Maine|Maryland|Massachusetts|"
    "Michigan|Minnesota|Mississippi|Missouri|Montana|Nebraska|Nevada|New Hampshire|New Jersey|"
    "New Mexico|New York|North Carolina|North Dakota|Ohio|Oklahoma|Oregon|Pennsylvania|Rhode Island|"
    "South Carolina|South Dakota|Tennessee|Texas|Utah|Vermont|Virginia|Washington|West Virginia|"
    "Wisconsin|Wyoming|District of Columbia|Puerto Rico|Guam|D\\.C\\."
)
LOC_RE = re.compile(rf"^([^,]+),\s*([^,]+),\s*({STATE_NAMES})\b")

PRICING_PATTERNS = [
    ("firm-fixed-price", re.compile(r"firm[- ]fixed[- ]price", re.I)),
    ("cost-plus-fixed-fee", re.compile(r"cost[- ]plus[- ]fixed[- ]fee", re.I)),
    ("cost-plus-incentive-fee", re.compile(r"cost[- ]plus[- ]incentive[- ]fee", re.I)),
    ("cost-plus-award-fee", re.compile(r"cost[- ]plus[- ]award[- ]fee", re.I)),
    ("fixed-price-incentive", re.compile(r"fixed[- ]price[- ]incentive", re.I)),
    ("time-and-materials", re.compile(r"time[- ]and[- ]materials", re.I)),
    ("indefinite-delivery/indefinite-quantity", re.compile(r"indefinite[- ]delivery/indefinite[- ]quantity|\bIDIQ\b", re.I)),
]

image = build_ingest_image(local_packages=("pipelines.dod_budget_contracts",))
app = modal.App("dod-budget-contracts-pipelines", image=image)


def _snake(name: str) -> str:
    s = re.sub(r"[^0-9a-z]+", "_", str(name).strip().lower())
    return re.sub(r"_+", "_", s).strip("_") or "col"


def _strip_tags(s: str) -> str:
    s = re.sub(r"<script[^>]*>.*?</script>", " ", s, flags=re.S | re.I)
    s = re.sub(r"<style[^>]*>.*?</style>", " ", s, flags=re.S | re.I)
    s = re.sub(r"<[^>]+>", " ", s)
    return re.sub(r"\s+", " ", htmllib.unescape(s)).strip()


def _parse_amount_usd(text: str) -> float | None:
    m = DOLLAR_RE.search(text)
    if not m:
        return None
    try:
        val = float(m.group(1).replace(",", ""))
    except ValueError:
        return None
    unit = (m.group(2) or "").lower()
    if unit == "billion":
        val *= 1e9
    elif unit == "million":
        val *= 1e6
    elif unit == "thousand":
        val *= 1e3
    return val


def _parse_article(item: tuple[str, str, str]) -> list[dict]:
    from curl_cffi import requests as creq

    article_id, release_date, url = item
    html_text = ""
    for attempt in range(3):
        try:
            r = creq.get(url, impersonate="chrome", allow_redirects=True, timeout=30)
            if r.status_code == 200 and len(r.text) > 500:
                html_text = r.text
                break
        except Exception:  # noqa: BLE001
            pass
    if not html_text:
        return []

    m_body = re.search(r'<div[^>]+class="[^"]*body[^"]*"[^>]*>(.*?)</div>\s*(?:<div[^>]+class="[^"]*(?:tags|article-nav|share)|</article>)', html_text, re.S | re.I)
    body = m_body.group(1) if m_body else html_text
    blocks = re.findall(r"<(p|h[234]|strong)[^>]*>(.*?)</\1>", body, re.S | re.I)

    branch = "UNKNOWN"
    rows: list[dict] = []
    seq = 0
    for tag, inner in blocks:
        txt = _strip_tags(inner)
        if not txt:
            continue
        low = txt.lower()
        if "official website of the united states government" in low or "secure .gov websites use https" in low or "share sensitive information only" in low:
            continue
        if tag.lower() in ("h2", "h3", "h4", "strong") or (len(txt) <= 65 and txt.isupper()):
            up = txt.upper().strip(" :.")
            for kb in KNOWN_BRANCHES:
                if up == kb or up.startswith(kb + " "):
                    branch = kb
                    break
            continue
        if len(txt) < 100:
            continue
        if not (DOLLAR_RE.search(txt) or PIID_RE.search(txt) or "awarded" in low or "contract" in low or "agreement" in low):
            continue
        seq += 1
        piids = list(dict.fromkeys(PIID_RE.findall(txt)))
        primary_piid = piids[0] if piids else ""
        piid_code = ""
        if primary_piid:
            compact = primary_piid.replace("-", "")
            if len(compact) >= 9:
                piid_code = compact[8]
        lm = LOC_RE.match(txt)
        awardee = lm.group(1).strip() if lm else txt.split(",")[0][:120].strip()
        city = lm.group(2).strip() if lm else ""
        state = lm.group(3).strip() if lm else ""
        pricing = ""
        for label, rx in PRICING_PATTERNS:
            if rx.search(txt):
                pricing = label
                break
        is_ota = (piid_code == "9") or bool(re.search(r"other transaction|10\s*u\.?s\.?c\.?\s*402[12]|prototype agreement", txt, re.I))
        is_sbir = bool(re.search(r"small business innovation research|\bsbir\b|\bsttr\b|\bstratfi\b|\btacfi\b", txt, re.I))
        is_uca = "undefinitized" in low
        is_fms = "foreign military sales" in low
        rows.append(
            {
                "announcement_id": f"{article_id}_{seq}",
                "article_id": article_id,
                "release_date": release_date,
                "article_url": url,
                "military_branch": branch,
                "awardee_name": awardee,
                "awardee_city": city,
                "awardee_state": state,
                "dollar_amount_usd": _parse_amount_usd(txt),
                "contract_numbers": "|".join(piids),
                "primary_piid": primary_piid,
                "piid_instrument_code": piid_code,
                "is_ota": is_ota,
                "is_sbir": is_sbir,
                "is_uca": is_uca,
                "is_fms": is_fms,
                "contract_pricing_type": pricing,
                "announcement_text": txt,
            }
        )
    return rows


def _excel_to_csv(xlsx_path: str, out_csv: str, budget_fy: int, exhibit: str, source_file: str) -> int:
    import fastexcel

    keywords = ("account", "organization", "state", "line", "pe", "program", "title", "appropriation", "budget")
    rows_written = 0
    wb = fastexcel.read_excel(xlsx_path)
    all_headers: list[str] = []
    parsed_rows: list[dict[str, str]] = []
    for sname in wb.sheet_names:
        try:
            raw_sh = wb.load_sheet(sname, header_row=None, n_rows=25)
            cols_dict = raw_sh.to_arrow().to_pydict()
            preview_rows = list(zip(*cols_dict.values())) if cols_dict else []
        except Exception:  # noqa: BLE001
            continue
        hdr_idx = None
        for idx, r in enumerate(preview_rows[:18]):
            strs = [str(x).strip().lower() for x in r if x is not None and str(x).strip()]
            if len(strs) >= 5 and any(any(k in s for k in keywords) for s in strs):
                hdr_idx = idx
                break
        if hdr_idx is None:
            continue
        try:
            sh = wb.load_sheet(sname, header_row=hdr_idx)
            tbl = sh.to_arrow().to_pydict()
        except Exception:  # noqa: BLE001
            continue
        if not tbl:
            continue
        col_names = list(tbl.keys())
        seen: dict[str, int] = {}
        norm_cols: list[str] = []
        for c in col_names:
            b = _snake(c)
            if not b or b.startswith("unnamed"):
                b = f"col_{len(norm_cols)}"
            cnt = seen.get(b, 0) + 1
            seen[b] = cnt
            nm = b if cnt == 1 else f"{b}_{cnt}"
            norm_cols.append(nm)
            if nm not in all_headers:
                all_headers.append(nm)
        n = len(tbl[col_names[0]])
        for i in range(n):
            vals = [tbl[c][i] for c in col_names]
            non_empty = [v for v in vals if v is not None and str(v).strip() != ""]
            if len(non_empty) < 2:
                continue
            d = {"budget_request_fy": str(budget_fy), "exhibit_type": exhibit, "sheet_name": sname, "source_file": source_file}
            for nm, v in zip(norm_cols, vals):
                d[nm] = "" if v is None else str(v).strip()
            parsed_rows.append(d)

    if not parsed_rows:
        return 0
    fieldnames = ["budget_request_fy", "exhibit_type", "sheet_name", "source_file"] + all_headers
    mode = "a" if os.path.exists(out_csv) and os.path.getsize(out_csv) > 0 else "w"
    if mode == "a":
        with open(out_csv, "r", encoding="utf-8", newline="") as fh:
            existing_hdr = next(csv.reader(fh))
        for f in existing_hdr:
            if f not in fieldnames:
                fieldnames.append(f)
        # Write sidecar per-file CSV so DuckDB union_by_name handles evolving FY columns cleanly!
        raise RuntimeError("internal: pass unique per-file out_csv")
    with open(out_csv, "w", encoding="utf-8", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=fieldnames)
        w.writeheader()
        for d in parsed_rows:
            w.writerow(d)
            rows_written += 1
    return rows_written


@app.function(
    secrets=MODAL_SECRETS,
    cpu=8,
    memory=32768,
    ephemeral_disk=524288,
    timeout=5400,
    retries=0,
)
def ingest_all(trigger_callback_url: str | None = None, only: str = "") -> dict:
    import duckdb
    from curl_cffi import requests as creq

    wanted = {x.strip() for x in only.split(",") if x.strip()}
    def _want(k: str) -> bool:
        return not wanted or k in wanted

    stage = tempfile.mkdtemp(prefix="dod_budget_")
    wm = utc_watermark()
    con = duckdb.connect(":memory:")
    con.execute("PRAGMA threads=8;")
    con.execute(f"PRAGMA temp_directory='{stage}';")
    results: dict[str, int] = {}
    errors: dict[str, str] = {}

    try:
        # 2A: DoD daily $7.5M+ contract announcements
        if _want("announcements"):
            ds = "dod_daily_contract_announcements"
            uri = ACTIVE_BASE + ds + "/"
            rid = ledger_start(LEDGER_TABLE, FEED, ds, uri)
            try:
                r = creq.get(RSS_URL, impersonate="chrome", timeout=30)
                if r.status_code >= 400:
                    raise RuntimeError(f"RSS HTTP {r.status_code}")
                root = ET.fromstring(r.content)
                items: list[tuple[str, str, str]] = []
                for it in root.findall(".//item"):
                    link = (it.findtext("link") or "").strip()
                    pub = (it.findtext("pubDate") or "").strip()
                    m_id = re.search(r"/Article/(\d+)/", link)
                    if not m_id:
                        continue
                    try:
                        rel_dt = parsedate_to_datetime(pub).strftime("%Y-%m-%d")
                    except Exception:  # noqa: BLE001
                        rel_dt = ""
                    items.append((m_id.group(1), rel_dt, link))
                print(f"Fetching {len(items)} DoD daily contract articles", flush=True)
                all_rows: list[dict] = []
                with concurrent.futures.ThreadPoolExecutor(max_workers=8) as ex:
                    for batch in ex.map(_parse_article, items):
                        all_rows.extend(batch)
                if not all_rows:
                    raise RuntimeError("Parsed 0 DoD daily contract announcement rows")
                csv_p = os.path.join(stage, "dod_announcements.csv")
                fnames = list(all_rows[0].keys())
                with open(csv_p, "w", encoding="utf-8", newline="") as fh:
                    w = csv.DictWriter(fh, fieldnames=fnames)
                    w.writeheader()
                    w.writerows(all_rows)
                con.execute(
                    f"""
                    CREATE OR REPLACE TEMP TABLE t_dod_ann AS
                    SELECT
                        announcement_id,
                        article_id,
                        release_date,
                        article_url,
                        military_branch,
                        awardee_name,
                        awardee_city,
                        awardee_state,
                        TRY_CAST(dollar_amount_usd AS DOUBLE) AS dollar_amount_usd,
                        contract_numbers,
                        primary_piid,
                        piid_instrument_code,
                        TRY_CAST(is_ota AS BOOLEAN) AS is_ota,
                        TRY_CAST(is_sbir AS BOOLEAN) AS is_sbir,
                        TRY_CAST(is_uca AS BOOLEAN) AS is_uca,
                        TRY_CAST(is_fms AS BOOLEAN) AS is_fms,
                        contract_pricing_type,
                        announcement_text,
                        '{wm}' AS ingested_at_utc
                    FROM read_csv('{csv_p}', header=true, all_varchar=true, parallel=false, null_padding=true, ignore_errors=true)
                    """
                )
                rows, idxs = publish_duckdb_query_to_lance(
                    con,
                    "SELECT * FROM t_dod_ann",
                    uri,
                    btree_cols=["announcement_id", "release_date", "primary_piid", "awardee_name"],
                    bitmap_cols=["military_branch", "is_ota", "is_sbir", "is_uca", "contract_pricing_type", "awardee_state"],
                    stage_root=stage,
                )
                ledger_finish(LEDGER_TABLE, rid, feed=FEED, dataset=ds, dataset_uri=uri, status="success", rows_written=rows, indices_built=idxs, watermark=wm)
                results[ds] = rows
            except Exception as exc:  # noqa: BLE001
                errors[ds] = str(exc)
                ledger_finish(LEDGER_TABLE, rid, feed=FEED, dataset=ds, dataset_uri=uri, status="error", rows_written=0, indices_built=[], watermark=wm, error=str(exc))

        # 2B, 2C, 2D: DoD Comptroller R-1, P-1, C-1 exhibits (FY2025-2027)
        exhibit_specs = [
            ("r1", "dod_rdte_exhibits_r1", r"/(r1(?:_display)?\.xlsx)$"),
            ("p1", "dod_procurement_exhibits_p1", r"/(p1r?(?:_display)?\.xlsx)$"),
            ("c1", "dod_milcon_exhibits_c1", r"/(c1(?:_display)?\.xlsx)$"),
        ]
        need_exhibits = [sp for sp in exhibit_specs if _want(sp[0])]
        fy_pages: dict[int, list[str]] = {}
        if need_exhibits:
            for fy in (2025, 2026, 2027):
                pu = f"https://comptroller.war.gov/Budget-Materials/Budget{fy}/"
                try:
                    rp = creq.get(pu, impersonate="chrome", timeout=30)
                    if rp.status_code == 200:
                        links = sorted(set(re.findall(r'(/Portals/[^"]+\.xlsx)', rp.text, re.I)))
                        fy_pages[fy] = links
                except Exception as exc:  # noqa: BLE001
                    print(f"WARN: Comptroller FY{fy} crawl failed: {exc}", flush=True)

        for key, ds, pat in need_exhibits:
            uri = ACTIVE_BASE + ds + "/"
            rid = ledger_start(LEDGER_TABLE, FEED, ds, uri)
            ex_dir = os.path.join(stage, f"ex_{key}")
            os.makedirs(ex_dir, exist_ok=True)
            try:
                rx = re.compile(pat, re.I)
                csv_files: list[str] = []
                s3 = s3_client()
                for fy in (2025, 2026, 2027):
                    loaded_fy = False
                    for href in fy_pages.get(fy, []):
                        if not rx.search(href):
                            continue
                        fname = os.path.basename(href)
                        full_url = "https://comptroller.war.gov" + href
                        xp = os.path.join(ex_dir, f"fy{fy}_{fname}")
                        try:
                            curl_download_to_file(full_url, xp, retries=1, timeout=120)
                            with open(xp, "rb") as fh:
                                if fh.read(2) != b"PK":
                                    raise RuntimeError(f"Non-ZIP response for {full_url}")
                        except Exception as dl_exc:  # noqa: BLE001
                            print(f"  WARN: direct download failed ({full_url}): {dl_exc}", flush=True)
                            if os.path.exists(xp):
                                os.unlink(xp)
                            continue
                        out_csv = os.path.join(ex_dir, f"fy{fy}_{fname}.csv")
                        nrows = _excel_to_csv(xp, out_csv, fy, key.upper(), fname)
                        os.unlink(xp)
                        if nrows > 0:
                            csv_files.append(out_csv)
                            loaded_fy = True
                            print(f"  [{ds}] FY{fy} {fname} (live): {nrows} rows", flush=True)
                    # Fallback to staged R2 archive when Akamai blocks datacenter egress
                    if not loaded_fy:
                        prefix = f"landing/dod_comptroller/FY{fy}/"
                        resp = s3.list_objects_v2(Bucket=BUCKET, Prefix=prefix)
                        for obj in resp.get("Contents", []):
                            okey = obj["Key"]
                            if not rx.search("/" + okey):
                                continue
                            fname = os.path.basename(okey)
                            xp = os.path.join(ex_dir, f"fy{fy}_{fname}")
                            s3.download_file(BUCKET, okey, xp)
                            out_csv = os.path.join(ex_dir, f"fy{fy}_{fname}.csv")
                            nrows = _excel_to_csv(xp, out_csv, fy, key.upper(), fname)
                            os.unlink(xp)
                            if nrows > 0:
                                csv_files.append(out_csv)
                                loaded_fy = True
                                print(f"  [{ds}] FY{fy} {fname} (r2-landing): {nrows} rows", flush=True)
                if not csv_files:
                    raise RuntimeError(f"No workbook rows parsed for {ds}")
                con.execute(
                    f"""
                    CREATE OR REPLACE TEMP TABLE t_ex AS
                    SELECT *, '{wm}' AS ingested_at_utc
                    FROM read_csv('{os.path.join(ex_dir, "*.csv")}', header=true, all_varchar=true, union_by_name=true, parallel=false, null_padding=true, ignore_errors=true)
                    """
                )
                rows, idxs = publish_duckdb_query_to_lance(
                    con,
                    "SELECT * FROM t_ex",
                    uri,
                    btree_cols=["account", "organization", "pe_number", "line_item", "program_element", "state"],
                    bitmap_cols=["budget_request_fy", "exhibit_type", "sheet_name"],
                    stage_root=stage,
                )
                ledger_finish(LEDGER_TABLE, rid, feed=FEED, dataset=ds, dataset_uri=uri, status="success", rows_written=rows, indices_built=idxs, watermark=wm)
                results[ds] = rows
                con.execute("DROP TABLE IF EXISTS t_ex")
                shutil.rmtree(ex_dir, ignore_errors=True)
            except Exception as exc:  # noqa: BLE001
                errors[ds] = str(exc)
                ledger_finish(LEDGER_TABLE, rid, feed=FEED, dataset=ds, dataset_uri=uri, status="error", rows_written=0, indices_built=[], watermark=wm, error=str(exc))

        # 2E: Harmonized federal OTA / CSO / non-traditional defense innovation awards
        if _want("ota"):
            ds = "federal_ota_and_cso_awards"
            uri = ACTIVE_BASE + ds + "/"
            rid = ledger_start(LEDGER_TABLE, FEED, ds, uri)
            try:
                import lance

                so = r2_storage_options()
                unions: list[str] = []

                # Stream 1: DoD daily announcements (OTA / SBIR / DARPA / DIU / SDA)
                try:
                    con.register("v_dod_ann", lance.dataset(ACTIVE_BASE + "dod_daily_contract_announcements/", storage_options=so).to_table())
                    unions.append(
                        """
                        SELECT
                            'dod_' || COALESCE(announcement_id, '') AS record_id,
                            'dod_daily_announcements' AS source_stream,
                            release_date AS action_or_posted_date,
                            military_branch AS agency_or_branch,
                            '' AS sub_agency_or_office,
                            primary_piid AS instrument_id,
                            '' AS solicitation_number,
                            awardee_name AS recipient_or_awardee_name,
                            '' AS recipient_uei,
                            awardee_city AS recipient_city,
                            awardee_state AS recipient_state,
                            dollar_amount_usd AS amount_usd,
                            CASE
                                WHEN is_ota THEN 'OTA'
                                WHEN is_sbir THEN 'SBIR_STRATFI'
                                ELSE 'DEFENSE_INNOVATION_ORG'
                            END AS authority_or_program_tag,
                            LEFT(announcement_text, 600) AS title_or_summary,
                            article_url AS source_url
                        FROM v_dod_ann
                        WHERE is_ota = TRUE
                           OR is_sbir = TRUE
                           OR military_branch IN ('DARPA', 'DEFENSE INNOVATION UNIT', 'SPACE DEVELOPMENT AGENCY', 'DEFENSE ADVANCED RESEARCH PROJECTS AGENCY')
                        """
                    )
                except Exception as exc:  # noqa: BLE001
                    print(f"WARN: OTA stream 1 skipped: {exc}", flush=True)

                # Stream 2: Live SAM.gov Contract Opportunities (OTA/CSO/DIU/AFWERX/DARPA/ARPA-E/ARPA-H)
                sam_csv = os.path.join(stage, "sam_opps.csv")
                try:
                    download_to_file(SAM_OPPS_CSV_URL, sam_csv, timeout=(30, 600))
                    con.execute(
                        f"""
                        CREATE OR REPLACE TEMP TABLE t_sam_ota AS
                        SELECT * FROM read_csv('{sam_csv}', header=true, all_varchar=true, parallel=false, null_padding=true, ignore_errors=true)
                        """
                    )
                    cols = { _snake(r[0]): r[0] for r in con.execute("DESCRIBE t_sam_ota").fetchall() }
                    def _c(k: str) -> str:
                        return sql_ident(cols[k]) if k in cols else "''"
                    unions.append(
                        f"""
                        SELECT
                            'sam_' || COALESCE({_c('noticeid')}, '') AS record_id,
                            'sam_contract_opportunities' AS source_stream,
                            COALESCE({_c('posteddate')}, '') AS action_or_posted_date,
                            COALESCE({_c('department_ind_agency')}, '') AS agency_or_branch,
                            COALESCE({_c('office')}, {_c('sub_tier')}, '') AS sub_agency_or_office,
                            COALESCE({_c('awardnumber')}, '') AS instrument_id,
                            COALESCE({_c('sol_')}, '') AS solicitation_number,
                            COALESCE({_c('awardee')}, '') AS recipient_or_awardee_name,
                            '' AS recipient_uei,
                            COALESCE({_c('popcity')}, '') AS recipient_city,
                            COALESCE({_c('popstate')}, '') AS recipient_state,
                            TRY_CAST(REPLACE(REPLACE(COALESCE({_c('award_')}, ''), '$', ''), ',', '') AS DOUBLE) AS amount_usd,
                            CASE
                                WHEN regexp_matches(COALESCE({_c('title')}, '') || ' ' || COALESCE({_c('description')}, ''), '(?i)other transaction|\\bOTA\\b|10\\s*u\\.?s\\.?c\\.?\\s*402[12]') THEN 'OTA'
                                WHEN regexp_matches(COALESCE({_c('title')}, '') || ' ' || COALESCE({_c('description')}, ''), '(?i)commercial solutions opening|\\bCSO\\b') THEN 'CSO'
                                WHEN regexp_matches(COALESCE({_c('title')}, '') || ' ' || COALESCE({_c('description')}, ''), '(?i)stratfi|tacfi|afwerx|spacewerx|sofwerx') THEN 'WERX_STRATFI_TACFI'
                                ELSE 'INNOVATION_AGENCY_NOTICE'
                            END AS authority_or_program_tag,
                            LEFT(COALESCE({_c('title')}, ''), 600) AS title_or_summary,
                            COALESCE({_c('link')}, '') AS source_url
                        FROM t_sam_ota
                        WHERE regexp_matches(
                            COALESCE({_c('title')}, '') || ' ' || COALESCE({_c('description')}, '') || ' ' || COALESCE({_c('sol_')}, '') || ' ' || COALESCE({_c('office')}, ''),
                            '(?i)(other transaction|\\bOTA\\b|10\\s*u\\.?s\\.?c\\.?\\s*402[12]|commercial solutions opening|\\bCSO\\b|\\bSTRATFI\\b|\\bTACFI\\b|\\bAFWERX\\b|\\bSPACEWERX\\b|\\bSOFWERX\\b|\\bDIU\\b|defense innovation unit|\\bDARPA\\b|\\bARPA-E\\b|\\bARPA-H\\b)'
                        )
                        """
                    )
                except Exception as exc:  # noqa: BLE001
                    print(f"WARN: OTA stream 2 skipped: {exc}", flush=True)

                # Stream 3: SBIR Phase II/III (2022+) from existing R2 Lance dataset
                try:
                    sbir_ds = lance.dataset(ACTIVE_BASE + "sbir_awards/", storage_options=so)
                    con.register("v_sbir", sbir_ds.to_table())
                    scols = {c.lower(): c for c in sbir_ds.schema.names}
                    def _sc(k: str) -> str:
                        return sql_ident(scols[k]) if k in scols else "''"
                    yr_col = _sc("award_year")
                    amt_col = _sc("award_amount")
                    unions.append(
                        f"""
                        SELECT
                            'sbir_' || COALESCE(CAST({_sc('contract')} AS VARCHAR), '') || '_' || COALESCE(CAST({_sc('award_year')} AS VARCHAR), '') || '_' || COALESCE(CAST({_sc('uei')} AS VARCHAR), '') AS record_id,
                            'sbir_phase2_3' AS source_stream,
                            COALESCE(CAST({_sc('proposal_award_date')} AS VARCHAR), CAST({yr_col} AS VARCHAR), '') AS action_or_posted_date,
                            COALESCE(CAST({_sc('agency')} AS VARCHAR), '') AS agency_or_branch,
                            COALESCE(CAST({_sc('branch')} AS VARCHAR), '') AS sub_agency_or_office,
                            COALESCE(CAST({_sc('contract')} AS VARCHAR), '') AS instrument_id,
                            COALESCE(CAST({_sc('solicitation_number')} AS VARCHAR), '') AS solicitation_number,
                            COALESCE(CAST({_sc('company')} AS VARCHAR), '') AS recipient_or_awardee_name,
                            COALESCE(CAST({_sc('uei')} AS VARCHAR), '') AS recipient_uei,
                            COALESCE(CAST({_sc('city')} AS VARCHAR), '') AS recipient_city,
                            COALESCE(CAST({_sc('state')} AS VARCHAR), '') AS recipient_state,
                            TRY_CAST(REPLACE(REPLACE(CAST({amt_col} AS VARCHAR), '$', ''), ',', '') AS DOUBLE) AS amount_usd,
                            UPPER(REPLACE(COALESCE(CAST({_sc('phase')} AS VARCHAR), ''), ' ', '_')) AS authority_or_program_tag,
                            LEFT(COALESCE(CAST({_sc('award_title')} AS VARCHAR), ''), 600) AS title_or_summary,
                            COALESCE(CAST({_sc('company_website')} AS VARCHAR), '') AS source_url
                        FROM v_sbir
                        WHERE CAST({_sc('phase')} AS VARCHAR) IN ('Phase II', 'Phase III')
                          AND TRY_CAST(CAST({yr_col} AS VARCHAR) AS INTEGER) >= 2022
                        """
                    )
                except Exception as exc:  # noqa: BLE001
                    print(f"WARN: OTA stream 3 (sbir) skipped: {exc}", flush=True)

                if not unions:
                    raise RuntimeError("All OTA source streams failed")
                union_sql = f"SELECT *, '{wm}' AS ingested_at_utc FROM (" + " UNION ALL ".join(unions) + ")"
                rows, idxs = publish_duckdb_query_to_lance(
                    con,
                    union_sql,
                    uri,
                    btree_cols=["record_id", "instrument_id", "recipient_uei", "recipient_or_awardee_name", "action_or_posted_date"],
                    bitmap_cols=["source_stream", "authority_or_program_tag", "recipient_state"],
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
            raise RuntimeError(f"dod_budget_contracts errors: {errors}")
        return payload
    finally:
        con.close()
        shutil.rmtree(stage, ignore_errors=True)
