"""Administrative tribunals, federal enforcement & data-breach registries (Gen-3 Lance v2.1).

Modal app: ``admin-tribunals-pipelines`` (ledger: ``ops.admin_tribunals_runs``).
Outputs (Gen-3 Lance v2.1 on Cloudflare R2):
  - ``s3://data-sink/active/nlrb_cases/``
  - ``s3://data-sink/active/nlrb_participants/``
  - ``s3://data-sink/active/dol_whd_enforcement/``
  - ``s3://data-sink/active/cfpb_consumer_complaints/``
  - ``s3://data-sink/active/hhs_hipaa_breaches/``
  - ``s3://data-sink/active/state_data_breach_notices/``
"""

from __future__ import annotations

import csv
import json
import os
import re
import shutil
import tempfile
import zipfile

import modal

from pipelines._shared.public_ingest_common import (
    ACTIVE_BASE,
    BROWSER_UA,
    MODAL_SECRETS,
    build_ingest_image,
    download_socrata_soda_parallel_csv,
    download_to_file,
    ledger_finish,
    ledger_start,
    post_trigger_callback,
    publish_duckdb_query_to_lance,
    sql_ident,
    utc_watermark,
)

FEED = "admin_tribunals_breaches"
LEDGER_TABLE = "admin_tribunals_runs"

image = build_ingest_image(local_packages=("pipelines.admin_tribunals_breaches",))
app = modal.App("admin-tribunals-pipelines", image=image)


def _snake(name: str) -> str:
    s = re.sub(r"[^0-9a-z]+", "_", str(name).strip().lower())
    return re.sub(r"_+", "_", s).strip("_") or "col"


def _fetch_hhs_hipaa_rows() -> list[dict[str, str | None]]:
    """Fetch active + archive HHS OCR HIPAA breach reports via JSF/PrimeFaces session."""
    import xml.etree.ElementTree as ET

    import requests

    s = requests.Session()
    s.headers.update({"User-Agent": BROWSER_UA})
    r1 = s.get("https://ocrportal.hhs.gov/ocr/breach/breach_report.jsf", timeout=(15, 45))
    r1.raise_for_status()
    m_act = re.search(r'<form[^>]*id="ocrForm"[^>]*action="([^"]+)"', r1.text)
    act_url = "https://ocrportal.hhs.gov" + m_act.group(1) if m_act else "https://ocrportal.hhs.gov/ocr/breach/breach_frontpage.jsf"
    m_vs = re.search(r'name="javax\.faces\.ViewState"[^>]*value="([^"]+)"', r1.text)
    if not m_vs:
        raise RuntimeError("HHS ViewState missing on landing page")

    r2 = s.post(
        act_url,
        data={"ocrForm": "ocrForm", "javax.faces.ViewState": m_vs.group(1), "ocrForm:j_idt39": "ocrForm:j_idt39"},
        headers={"Referer": r1.url},
        timeout=(15, 60),
    )
    r2.raise_for_status()
    m_act2 = re.search(r'<form[^>]*id="ocrForm"[^>]*action="([^"]+)"', r2.text)
    act_url2 = "https://ocrportal.hhs.gov" + m_act2.group(1) if m_act2 else "https://ocrportal.hhs.gov/ocr/breach/breach_report.jsf"
    m_vs2 = re.search(r'name="javax\.faces\.ViewState"[^>]*value="([^"]+)"', r2.text)
    if not m_vs2:
        raise RuntimeError("HHS ViewState missing on breach report page")
    vs2 = m_vs2.group(1)

    # Locate parent clickable <a> / <button> id wrapping the CSV (or XML) export icon
    csv_id = None
    m_csv = re.search(r'id="(ocrForm:[^"]+)"[^>]*>\s*<img[^>]+title="Export as CSV"', r2.text, re.I)
    if m_csv:
        csv_id = m_csv.group(1)
    if not csv_id:
        m_img = re.search(r'onclick="[^"]*\'(ocrForm:[^\']+)\'[^"]*"[^>]*>\s*<img[^>]+alt="CSV"', r2.text, re.I)
        if m_img:
            csv_id = m_img.group(1)
    if not csv_id:
        m_img2 = re.search(r'id="(ocrForm:[^"]+)"[^>]+title="Export as CSV"', r2.text, re.I)
        if m_img2:
            csv_id = m_img2.group(1)

    all_rows: list[dict[str, str | None]] = []

    def _parse_csv_bytes(b: bytes, report_status: str) -> int:
        txt = b.decode("utf-8-sig", errors="replace")
        if "<html" in txt[:200].lower():
            return 0
        added = 0
        for row in csv.DictReader(txt.splitlines()):
            norm = {_snake(k): (v.strip() if isinstance(v, str) and v.strip() else None) for k, v in row.items() if k}
            if norm:
                norm["report_bucket"] = report_status
                all_rows.append(norm)
                added += 1
        return added

    def _parse_xml_bytes(b: bytes, report_status: str) -> int:
        try:
            root = ET.fromstring(b)
        except ET.ParseError:
            return 0
        added = 0
        for rec in list(root):
            norm = {_snake(c.tag): (c.text.strip() if c.text and c.text.strip() else None) for c in list(rec)}
            if norm:
                norm["report_bucket"] = report_status
                all_rows.append(norm)
                added += 1
        return added

    if csv_id:
        rc = s.post(act_url2, data={"ocrForm": "ocrForm", "javax.faces.ViewState": vs2, csv_id: csv_id}, headers={"Referer": r2.url}, timeout=(15, 120))
        cnt = _parse_csv_bytes(rc.content, "under_investigation")
        if cnt == 0:
            # Try XML icon id fallback
            m_xml = re.search(r'id="(ocrForm:[^"]+)"[^>]*>\s*<img[^>]+title="Export as XML"', r2.text, re.I)
            if m_xml:
                rx = s.post(act_url2, data={"ocrForm": "ocrForm", "javax.faces.ViewState": vs2, m_xml.group(1): m_xml.group(1)}, headers={"Referer": r2.url}, timeout=(15, 120))
                cnt = _parse_xml_bytes(rx.content, "under_investigation")
        print(f"[hhs_hipaa] active export id={csv_id} rows={cnt:,}", flush=True)

    # Also attempt archive tab toggle if PrimeFaces tabView is present
    m_tv = re.search(r'id="(ocrForm:[^"]+)"[^>]*class="[^"]*ui-tabs', r2.text)
    if m_tv:
        tv_id = m_tv.group(1)
        r_arch = s.post(
            act_url2,
            data={
                "javax.faces.partial.ajax": "true",
                "javax.faces.source": tv_id,
                "javax.faces.partial.execute": tv_id,
                "javax.faces.partial.render": tv_id,
                "javax.faces.behavior.event": "tabChange",
                "javax.faces.partial.event": "tabChange",
                f"{tv_id}_newTab": f"{tv_id}:archiveTab",
                f"{tv_id}_tabindex": "1",
                "ocrForm": "ocrForm",
                "javax.faces.ViewState": vs2,
            },
            headers={"Referer": r2.url, "Faces-Request": "partial/ajax"},
            timeout=(15, 60),
        )
        m_arch_csv = re.search(r'id="(ocrForm:[^"]+)"[^>]*>\s*<img[^>]+title="Export as CSV"', r_arch.text, re.I)
        if m_arch_csv:
            m_vs3 = re.search(r'<update id="[^"]*ViewState[^"]*"><!\[CDATA\[([^\]]+)\]\]>', r_arch.text)
            vs3 = m_vs3.group(1) if m_vs3 else vs2
            ra = s.post(act_url2, data={"ocrForm": "ocrForm", "javax.faces.ViewState": vs3, m_arch_csv.group(1): m_arch_csv.group(1)}, headers={"Referer": r2.url}, timeout=(15, 120))
            cnt_a = _parse_csv_bytes(ra.content, "archive")
            print(f"[hhs_hipaa] archive export id={m_arch_csv.group(1)} rows={cnt_a:,}", flush=True)

    # Final HTML table fallback if JSF export ID changed
    if not all_rows:
        headers = [re.sub(r"<[^>]+>", "", h).strip() for h in re.findall(r"<th[^>]*>(.*?)</th>", r2.text, re.S)]
        headers = [_snake(h) for h in headers if h]
        for tr in re.findall(r"<tr[^>]*data-ri=\"\d+\"[^>]*>(.*?)</tr>", r2.text, re.S):
            cells = [re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", td)).strip() for td in re.findall(r"<td[^>]*>(.*?)</td>", tr, re.S)]
            if len(cells) >= 5 and len(headers) >= 5:
                rec = {headers[i]: (cells[i] or None) for i in range(min(len(headers), len(cells)))}
                rec["report_bucket"] = "page1_html"
                all_rows.append(rec)
    if not all_rows:
        raise RuntimeError("No HHS HIPAA breach records parsed")
    return all_rows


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

    wanted = {x.strip() for x in only.split(",") if x.strip()}

    def _want(name: str) -> bool:
        return not wanted or name in wanted

    stage = tempfile.mkdtemp(prefix="admin_tribunals_")
    wm = utc_watermark()
    con = duckdb.connect(":memory:")
    con.execute("PRAGMA threads=8;")
    con.execute(f"PRAGMA temp_directory='{stage}';")
    results: dict[str, int] = {}
    errors: dict[str, str] = {}

    try:
        # 1. NLRB SQLite bulk release (cases + participants w/ counsel names)
        if not _want("nlrb"):
            pass
        else:
          zp = os.path.join(stage, "nlrb.db.zip")
          db_path = os.path.join(stage, "nlrb.db")
          try:
            print("[nlrb] downloading nightly nlrb.db.zip ...", flush=True)
            download_to_file("https://github.com/labordata/nlrb-data/releases/download/nightly/nlrb.db.zip", zp, timeout=(20, 600))
            with zipfile.ZipFile(zp) as zf:
                target = next(n for n in zf.namelist() if n.endswith(".db"))
                with zf.open(target) as src, open(db_path, "wb") as dst:
                    shutil.copyfileobj(src, dst)
            os.unlink(zp)
            con.execute("INSTALL sqlite; LOAD sqlite;")
            con.execute(f"ATTACH '{db_path}' AS nlrb (TYPE SQLITE, READ_ONLY);")
            tbls = {r[0].lower(): r[0] for r in con.execute("SHOW TABLES FROM nlrb").fetchall()}
            print(f"[nlrb] tables in sqlite: {sorted(tbls.keys())}", flush=True)

            nlrb_map = [
                ("filing", "nlrb_cases", ["case_number", "date_filed"], ["case_type", "status", "region_assigned"]),
                ("participant", "nlrb_participants", ["case_number", "participant", "city"], ["type", "subtype", "state"]),
            ]
            for src_low, ds_name, btree, bitmap in nlrb_map:
                if src_low not in tbls:
                    cand = next((v for k, v in tbls.items() if src_low in k), None)
                else:
                    cand = tbls[src_low]
                if not cand:
                    errors[ds_name] = f"missing table matching {src_low} in nlrb.db ({sorted(tbls.keys())})"
                    continue
                uri = ACTIVE_BASE + ds_name + "/"
                rid = ledger_start(LEDGER_TABLE, FEED, ds_name, uri)
                try:
                    cols = [r[0] for r in con.execute(f"DESCRIBE nlrb.{sql_ident(cand)}").fetchall()]
                    proj = ", ".join(f"NULLIF(TRIM(CAST({sql_ident(c)} AS VARCHAR)), '') AS {sql_ident(_snake(c))}" for c in cols)
                    rows, idxs = publish_duckdb_query_to_lance(
                        con,
                        f"SELECT {proj}, '{wm}' AS snapshot_date, now() AS ingested_at FROM nlrb.{sql_ident(cand)}",
                        uri,
                        btree_cols=btree,
                        bitmap_cols=bitmap,
                        stage_root=stage,
                    )
                    results[ds_name] = rows
                    ledger_finish(LEDGER_TABLE, rid, feed=FEED, dataset=ds_name, dataset_uri=uri, status="success", rows_written=rows, indices_built=idxs, watermark=wm)
                except Exception as exc:  # noqa: BLE001
                    err = f"{type(exc).__name__}: {exc}"
                    errors[ds_name] = err
                    ledger_finish(LEDGER_TABLE, rid, feed=FEED, dataset=ds_name, dataset_uri=uri, status="error", rows_written=0, indices_built=[], watermark=wm, error=err)
            con.execute("DETACH nlrb;")
          except Exception as exc:  # noqa: BLE001
            errors["nlrb_bulk"] = f"{type(exc).__name__}: {exc}"
            print(f"ERROR [nlrb_bulk]: {errors['nlrb_bulk']}", flush=True)
          finally:
            for p in (zp, db_path):
                if os.path.exists(p):
                    os.unlink(p)

        # 2. DOL Wage & Hour Division Enforcement (WHD_enforcement.zip)
        if not _want("whd"):
            pass
        else:
          ds = "dol_whd_enforcement"
          uri = ACTIVE_BASE + ds + "/"
          rid = ledger_start(LEDGER_TABLE, FEED, ds, uri)
          zp = os.path.join(stage, "whd.zip")
          w_dir = os.path.join(stage, "whd_csvs")
          try:
            download_to_file("https://data.dol.gov/data-catalog/WHD/enforcement/WHD_enforcement.zip", zp, timeout=(20, 600))
            os.makedirs(w_dir, exist_ok=True)
            with zipfile.ZipFile(zp) as zf:
                for n in zf.namelist():
                    if n.lower().endswith(".csv"):
                        with zf.open(n) as src, open(os.path.join(w_dir, os.path.basename(n)), "wb") as dst:
                            shutil.copyfileobj(src, dst)
            os.unlink(zp)
            glob_p = os.path.join(w_dir, "*.csv")
            con.execute(
                f"CREATE OR REPLACE TEMP TABLE t_whd AS SELECT * FROM read_csv('{glob_p}', header=true, all_varchar=true, union_by_name=true, quote='\"', escape='\"', strict_mode=false, null_padding=true, ignore_errors=true, normalize_names=true)"
            )
            cols = [r[0] for r in con.execute("DESCRIBE t_whd").fetchall()]
            proj = ", ".join(f"NULLIF(TRIM(CAST({sql_ident(c)} AS VARCHAR)), '') AS {sql_ident(_snake(c))}" for c in cols)
            rows, idxs = publish_duckdb_query_to_lance(
                con,
                f"SELECT {proj}, '{wm}' AS snapshot_date, now() AS ingested_at FROM t_whd",
                uri,
                btree_cols=["case_id", "legal_name", "trade_nm", "naic_cd", "zip_cd"],
                bitmap_cols=["st_cd"],
                stage_root=stage,
            )
            results[ds] = rows
            ledger_finish(LEDGER_TABLE, rid, feed=FEED, dataset=ds, dataset_uri=uri, status="success", rows_written=rows, indices_built=idxs, watermark=wm)
          except Exception as exc:  # noqa: BLE001
            err = f"{type(exc).__name__}: {exc}"
            errors[ds] = err
            ledger_finish(LEDGER_TABLE, rid, feed=FEED, dataset=ds, dataset_uri=uri, status="error", rows_written=0, indices_built=[], watermark=wm, error=err)
            print(f"ERROR [{ds}]: {err}", flush=True)
          finally:
            if os.path.exists(zp):
                os.unlink(zp)
            shutil.rmtree(w_dir, ignore_errors=True)

        # 3. CFPB Consumer Complaints (complaints.csv.zip)
        if not _want("cfpb"):
            pass
        else:
          ds = "cfpb_consumer_complaints"
          uri = ACTIVE_BASE + ds + "/"
          rid = ledger_start(LEDGER_TABLE, FEED, ds, uri)
          zp = os.path.join(stage, "cfpb.zip")
          cp = os.path.join(stage, "complaints.csv")
          try:
            download_to_file("https://files.consumerfinance.gov/ccdb/complaints.csv.zip", zp, timeout=(20, 600))
            with zipfile.ZipFile(zp) as zf:
                target = next(n for n in zf.namelist() if n.lower().endswith(".csv"))
                with zf.open(target) as src, open(cp, "wb") as dst:
                    shutil.copyfileobj(src, dst)
            os.unlink(zp)
            con.execute(
                f"CREATE OR REPLACE TEMP TABLE t_cfpb AS SELECT * FROM read_csv('{cp}', header=true, all_varchar=true, quote='\"', escape='\"', strict_mode=false, null_padding=true, ignore_errors=true, normalize_names=true, sample_size=-1)"
            )
            cols = [r[0] for r in con.execute("DESCRIBE t_cfpb").fetchall()]
            proj = ", ".join(f"NULLIF(TRIM(CAST({sql_ident(c)} AS VARCHAR)), '') AS {sql_ident(_snake(c))}" for c in cols)
            rows, idxs = publish_duckdb_query_to_lance(
                con,
                f"SELECT {proj}, '{wm}' AS snapshot_date, now() AS ingested_at FROM t_cfpb",
                uri,
                btree_cols=["complaint_id", "company", "date_received", "zip_code"],
                bitmap_cols=["product", "state", "company_response_to_consumer"],
                stage_root=stage,
            )
            results[ds] = rows
            ledger_finish(LEDGER_TABLE, rid, feed=FEED, dataset=ds, dataset_uri=uri, status="success", rows_written=rows, indices_built=idxs, watermark=wm)
          except Exception as exc:  # noqa: BLE001
            err = f"{type(exc).__name__}: {exc}"
            errors[ds] = err
            ledger_finish(LEDGER_TABLE, rid, feed=FEED, dataset=ds, dataset_uri=uri, status="error", rows_written=0, indices_built=[], watermark=wm, error=err)
            print(f"ERROR [{ds}]: {err}", flush=True)
          finally:
            for p in (zp, cp):
                if os.path.exists(p):
                    os.unlink(p)

        # 4. HHS OCR HIPAA Breach Portal
        if not _want("hipaa"):
            pass
        else:
          ds = "hhs_hipaa_breaches"
          uri = ACTIVE_BASE + ds + "/"
          rid = ledger_start(LEDGER_TABLE, FEED, ds, uri)
          hp = os.path.join(stage, "hipaa.jsonl")
          try:
            hrows = _fetch_hhs_hipaa_rows()
            with open(hp, "w", encoding="utf-8") as fh:
                for r in hrows:
                    fh.write(json.dumps(r, separators=(",", ":")) + "\n")
            rows, idxs = publish_duckdb_query_to_lance(
                con,
                f"SELECT *, '{wm}' AS snapshot_date, now() AS ingested_at FROM read_json_auto('{hp}', sample_size=-1)",
                uri,
                btree_cols=["name_of_covered_entity", "breach_submission_date"],
                bitmap_cols=["state", "type_of_breach", "covered_entity_type"],
                stage_root=stage,
            )
            results[ds] = rows
            ledger_finish(LEDGER_TABLE, rid, feed=FEED, dataset=ds, dataset_uri=uri, status="success", rows_written=rows, indices_built=idxs, watermark=wm)
          except Exception as exc:  # noqa: BLE001
            err = f"{type(exc).__name__}: {exc}"
            errors[ds] = err
            ledger_finish(LEDGER_TABLE, rid, feed=FEED, dataset=ds, dataset_uri=uri, status="error", rows_written=0, indices_built=[], watermark=wm, error=err)
            print(f"ERROR [{ds}]: {err}", flush=True)
          finally:
            if os.path.exists(hp):
                os.unlink(hp)

        # 5. State AG Data Breach Notifications (CA + WA)
        if not _want("state_breaches"):
            pass
        else:
          ds = "state_data_breach_notices"
          uri = ACTIVE_BASE + ds + "/"
          rid = ledger_start(LEDGER_TABLE, FEED, ds, uri)
          bp = os.path.join(stage, "state_breaches.jsonl")
          ca_csv = os.path.join(stage, "ca_breaches.csv")
          wa_csv = os.path.join(stage, "wa_breaches.csv")
          try:
            download_to_file("https://oag.ca.gov/privacy/databreach/list-export", ca_csv, timeout=(15, 120))
            download_socrata_soda_parallel_csv("data.wa.gov", "sb4j-ca4h", wa_csv, page_size=50_000, workers=2)
            with open(bp, "w", encoding="utf-8") as out:
                with open(ca_csv, encoding="utf-8-sig", errors="replace", newline="") as inf:
                    for row in csv.DictReader(inf):
                        low = {_snake(k): (v.strip() if isinstance(v, str) and v.strip() else None) for k, v in row.items() if k}
                        out.write(json.dumps({
                            "source_state": "CA",
                            "organization_name": low.get("organization_name"),
                            "date_of_breach": low.get("date_s_of_breach_if_known") or low.get("date_of_breach"),
                            "reported_date": low.get("reported_date"),
                            "residents_affected": None,
                            "breach_type": None,
                            "raw_record_json": json.dumps(low, separators=(",", ":")),
                        }, separators=(",", ":")) + "\n")
                with open(wa_csv, encoding="utf-8-sig", errors="replace", newline="") as inf:
                    for row in csv.DictReader(inf):
                        low = {_snake(k): (v.strip() if isinstance(v, str) and v.strip() else None) for k, v in row.items() if k}
                        out.write(json.dumps({
                            "source_state": "WA",
                            "organization_name": low.get("name"),
                            "date_of_breach": low.get("date_start") or low.get("date_aware"),
                            "reported_date": low.get("date_reported"),
                            "residents_affected": low.get("washingtonians_affected"),
                            "breach_type": low.get("cyberattack_type") or low.get("type"),
                            "raw_record_json": json.dumps(low, separators=(",", ":")),
                        }, separators=(",", ":")) + "\n")
            rows, idxs = publish_duckdb_query_to_lance(
                con,
                f"SELECT *, '{wm}' AS snapshot_date, now() AS ingested_at FROM read_json_auto('{bp}', sample_size=-1)",
                uri,
                btree_cols=["organization_name", "reported_date"],
                bitmap_cols=["source_state"],
                stage_root=stage,
            )
            results[ds] = rows
            ledger_finish(LEDGER_TABLE, rid, feed=FEED, dataset=ds, dataset_uri=uri, status="success", rows_written=rows, indices_built=idxs, watermark=wm)
          except Exception as exc:  # noqa: BLE001
            err = f"{type(exc).__name__}: {exc}"
            errors[ds] = err
            ledger_finish(LEDGER_TABLE, rid, feed=FEED, dataset=ds, dataset_uri=uri, status="error", rows_written=0, indices_built=[], watermark=wm, error=err)
            print(f"ERROR [{ds}]: {err}", flush=True)
          finally:
            for p in (bp, ca_csv, wa_csv):
                if os.path.exists(p):
                    os.unlink(p)

        payload = {"status": "success" if not errors else "error", "feed": FEED, "rows": sum(results.values()), "datasets": results, "errors": errors}
        post_trigger_callback(trigger_callback_url, payload)
        if errors:
            raise RuntimeError(f"admin_tribunals errors: {errors}")
        return payload
    finally:
        con.close()
        shutil.rmtree(stage, ignore_errors=True)
