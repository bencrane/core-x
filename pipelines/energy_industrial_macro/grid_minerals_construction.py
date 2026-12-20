"""EIA-860M generators, LBNL ISO interconnection queues, USGS MRDS minerals, Census C30 VIP, and FRB G.17.

Modal app: ``energy-industrial-macro-pipelines``
Ledger: ``ops.energy_industrial_macro_runs``
Outputs (Gen-3 Lance v2.1 on Cloudflare R2):
  - ``s3://data-sink/active/eia_860m_power_generators/``
  - ``s3://data-sink/active/grid_interconnection_queues/``
  - ``s3://data-sink/active/usgs_mineral_facilities/``
  - ``s3://data-sink/active/census_construction_vip/``
  - ``s3://data-sink/active/frb_g17_industrial_production/``
"""

from __future__ import annotations

import csv
import os
import re
import shutil
import tempfile
import xml.etree.ElementTree as ET
import zipfile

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

FEED = "energy_industrial_macro"
LEDGER_TABLE = "energy_industrial_macro_runs"

CRITICAL_MINERALS_REGEX = (
    r"(?i)(lithium|cobalt|nickel|copper|rare earth|\bREE\b|antimony|tungsten|uranium|"
    r"gallium|germanium|graphite|titanium|manganese|platinum|palladium|vanadium|"
    r"beryllium|chromium|\btin\b|\bzinc\b|tantalum|niobium|cesium|rubidium|scandium|"
    r"tellurium|zirconium|fluorspar|barite|magnesium|aluminum|bauxite)"
)

image = build_ingest_image(local_packages=("pipelines.energy_industrial_macro",))
app = modal.App("energy-industrial-macro-pipelines", image=image)


def _snake(name: str) -> str:
    s = re.sub(r"[^0-9a-z]+", "_", str(name).strip().lower())
    return re.sub(r"_+", "_", s).strip("_") or "col"


def _strip_ns(tag: str) -> str:
    return tag.split("}", 1)[1] if "}" in tag else tag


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
    import fastexcel
    from curl_cffi import requests as creq

    wanted = {x.strip() for x in only.split(",") if x.strip()}
    def _want(k: str) -> bool:
        return not wanted or k in wanted

    stage = tempfile.mkdtemp(prefix="energy_ind_")
    wm = utc_watermark()
    con = duckdb.connect(":memory:")
    con.execute("PRAGMA threads=8;")
    con.execute(f"PRAGMA temp_directory='{stage}';")
    results: dict[str, int] = {}
    errors: dict[str, str] = {}

    try:
        # 5A: EIA-860M Monthly Generator Inventory (guard against HTTP 200 soft-404 HTML!)
        if _want("eia860m"):
            ds = "eia_860m_power_generators"
            uri = ACTIVE_BASE + ds + "/"
            rid = ledger_start(LEDGER_TABLE, FEED, ds, uri)
            eia_dir = os.path.join(stage, "eia")
            os.makedirs(eia_dir, exist_ok=True)
            try:
                rl = creq.get("https://www.eia.gov/electricity/data/eia860m/", impersonate="chrome", timeout=30)
                if rl.status_code >= 400:
                    raise RuntimeError(f"EIA-860M landing HTTP {rl.status_code}")
                hrefs = re.findall(r'href=["\']([^"\']*generator[^"\']*\.xlsx)["\']', rl.text, re.I)
                chosen_xp = ""
                chosen_vintage = ""
                for h in hrefs[:12]:
                    u = f"https://www.eia.gov{h}" if h.startswith("/") else f"https://www.eia.gov/electricity/data/eia860m/{h.lstrip('/')}"
                    xp = os.path.join(eia_dir, os.path.basename(u))
                    curl_download_to_file(u, xp, timeout=180)
                    with open(xp, "rb") as fh:
                        magic = fh.read(2)
                    if magic == b"PK":
                        chosen_xp = xp
                        chosen_vintage = os.path.basename(u).replace(".xlsx", "")
                        print(f"Selected valid EIA-860M workbook: {chosen_vintage} ({os.path.getsize(xp):,} bytes)", flush=True)
                        break
                    os.unlink(xp)
                if not chosen_xp:
                    raise RuntimeError("No valid PK/XLSX EIA-860M workbook found (all returned HTML soft-404)")

                wb = fastexcel.read_excel(chosen_xp)
                csv_paths: list[str] = []
                for sname in wb.sheet_names:
                    try:
                        sh = wb.load_sheet(sname, header_row=2)
                        tbl = sh.to_arrow().to_pydict()
                    except Exception as exc:  # noqa: BLE001
                        print(f"  WARN: EIA sheet {sname} skipped: {exc}", flush=True)
                        continue
                    if not tbl:
                        continue
                    raw_cols = list(tbl.keys())
                    seen: dict[str, int] = {}
                    norm_cols: list[str] = []
                    for c in raw_cols:
                        b = _snake(c)
                        n = seen.get(b, 0) + 1
                        seen[b] = n
                        norm_cols.append(b if n == 1 else f"{b}_{n}")
                    out_c = os.path.join(eia_dir, f"{_snake(sname)}.csv")
                    n_rows = len(tbl[raw_cols[0]])
                    with open(out_c, "w", encoding="utf-8", newline="") as fh:
                        w = csv.writer(fh)
                        w.writerow(["generator_tab_status", "report_vintage"] + norm_cols)
                        for i in range(n_rows):
                            vals = [tbl[c][i] for c in raw_cols]
                            if vals[0] is None and (len(vals) < 3 or vals[2] is None):
                                continue
                            w.writerow([sname, chosen_vintage] + ["" if v is None else str(v).strip() for v in vals])
                    csv_paths.append(out_c)
                if not csv_paths:
                    raise RuntimeError("No sheets parsed from EIA-860M workbook")
                con.execute(
                    f"""
                    CREATE OR REPLACE TEMP TABLE t_eia AS
                    SELECT *, '{wm}' AS ingested_at_utc
                    FROM read_csv('{os.path.join(eia_dir, "*.csv")}', header=true, all_varchar=true, union_by_name=true, parallel=false, null_padding=true, ignore_errors=true)
                    WHERE TRY_CAST(plant_id AS INTEGER) IS NOT NULL
                    """
                )
                rows, idxs = publish_duckdb_query_to_lance(
                    con,
                    "SELECT * FROM t_eia",
                    uri,
                    btree_cols=["plant_id", "entity_id", "entity_name", "plant_name", "county"],
                    bitmap_cols=["generator_tab_status", "plant_state", "technology", "prime_mover_code", "balancing_authority_code"],
                    stage_root=stage,
                )
                ledger_finish(LEDGER_TABLE, rid, feed=FEED, dataset=ds, dataset_uri=uri, status="success", rows_written=rows, indices_built=idxs, watermark=chosen_vintage)
                results[ds] = rows
                shutil.rmtree(eia_dir, ignore_errors=True)
            except Exception as exc:  # noqa: BLE001
                errors[ds] = str(exc)
                ledger_finish(LEDGER_TABLE, rid, feed=FEED, dataset=ds, dataset_uri=uri, status="error", rows_written=0, indices_built=[], watermark=wm, error=str(exc))

        # 5B: LBNL ISO Grid Interconnection Queues
        if _want("queues"):
            ds = "grid_interconnection_queues"
            uri = ACTIVE_BASE + ds + "/"
            rid = ledger_start(LEDGER_TABLE, FEED, ds, uri)
            q_dir = os.path.join(stage, "queues")
            os.makedirs(q_dir, exist_ok=True)
            try:
                rp = creq.get("https://emp.lbl.gov/queues", impersonate="chrome", timeout=30)
                q_url = "https://emp.lbl.gov/sites/default/files/2026-05/LBNL_Ix_Queue_Data_File_thru2025.xlsx"
                if rp.status_code == 200:
                    m = re.search(r'href=["\']([^"\']*Ix_Queue_Data_File[^"\']*\.xlsx)["\']', rp.text, re.I)
                    if m:
                        href = m.group(1)
                        q_url = f"https://emp.lbl.gov{href}" if href.startswith("/") else href
                xp = os.path.join(q_dir, "lbnl_queues.xlsx")
                print(f"Downloading LBNL queue workbook: {q_url}", flush=True)
                curl_download_to_file(q_url, xp, timeout=240)
                wb = fastexcel.read_excel(xp)
                target_sheet = None
                for sn in wb.sheet_names:
                    low = sn.lower()
                    if "complete queue" in low or low.strip() == "data":
                        target_sheet = sn
                        break
                if not target_sheet:
                    best_n = -1
                    for sn in wb.sheet_names:
                        try:
                            sh_p = wb.load_sheet(sn, header_row=None)
                            n = sh_p.height
                            if n > best_n:
                                best_n = n
                                target_sheet = sn
                        except Exception:  # noqa: BLE001
                            pass
                if not target_sheet:
                    raise RuntimeError(f"Could not find queue data sheet in {wb.sheet_names}")
                prev = wb.load_sheet(target_sheet, header_row=None, n_rows=10).to_arrow().to_pydict()
                prev_rows = list(zip(*prev.values())) if prev else []
                hdr_row = 0
                for idx, row in enumerate(prev_rows):
                    lows = [str(x).strip().lower() for x in row if x is not None]
                    if any(k in lows for k in ("q_id", "queue id", "region", "state")):
                        hdr_row = idx
                        break
                print(f"  LBNL sheet={target_sheet} header_row={hdr_row}", flush=True)
                sh = wb.load_sheet(target_sheet, header_row=hdr_row)
                tbl = sh.to_arrow().to_pydict()
                raw_cols = list(tbl.keys())
                seen = {}
                norm_cols = []
                for c in raw_cols:
                    b = _snake(c)
                    n = seen.get(b, 0) + 1
                    seen[b] = n
                    norm_cols.append(b if n == 1 else f"{b}_{n}")
                csv_p = os.path.join(q_dir, "queues.csv")
                nrows = len(tbl[raw_cols[0]])
                with open(csv_p, "w", encoding="utf-8", newline="") as fh:
                    w = csv.writer(fh)
                    w.writerow(norm_cols)
                    for i in range(nrows):
                        w.writerow(["" if tbl[c][i] is None else str(tbl[c][i]).strip() for c in raw_cols])
                con.execute(
                    f"""
                    CREATE OR REPLACE TEMP TABLE t_q AS
                    SELECT * FROM read_csv('{csv_p}', header=true, all_varchar=true, parallel=false, null_padding=true, ignore_errors=true)
                    """
                )
                qcols = {r[0] for r in con.execute("DESCRIBE t_q").fetchall()}
                extras = [f"TRY_CAST({sql_ident(mc)} AS DOUBLE) AS {mc}_num" for mc in ("mw1", "mw2", "mw3") if mc in qcols]
                extra_sql = (", " + ", ".join(extras)) if extras else ""
                sql = f"SELECT *{extra_sql}, '{wm}' AS ingested_at_utc FROM t_q"
                rows, idxs = publish_duckdb_query_to_lance(
                    con,
                    sql,
                    uri,
                    btree_cols=["q_id", "developer", "entity", "project_name", "county", "poi_name"],
                    bitmap_cols=["region", "state", "q_status", "type_clean"],
                    stage_root=stage,
                )
                ledger_finish(LEDGER_TABLE, rid, feed=FEED, dataset=ds, dataset_uri=uri, status="success", rows_written=rows, indices_built=idxs, watermark=wm)
                results[ds] = rows
                shutil.rmtree(q_dir, ignore_errors=True)
            except Exception as exc:  # noqa: BLE001
                errors[ds] = str(exc)
                ledger_finish(LEDGER_TABLE, rid, feed=FEED, dataset=ds, dataset_uri=uri, status="error", rows_written=0, indices_built=[], watermark=wm, error=str(exc))

        # 5C: USGS Mineral Resources Data System (MRDS) + critical minerals flag
        if _want("usgs"):
            ds = "usgs_mineral_facilities"
            uri = ACTIVE_BASE + ds + "/"
            rid = ledger_start(LEDGER_TABLE, FEED, ds, uri)
            u_dir = os.path.join(stage, "usgs")
            os.makedirs(u_dir, exist_ok=True)
            try:
                zp = os.path.join(u_dir, "mrds-csv.zip")
                curl_download_to_file("https://mrdata.usgs.gov/mrds/mrds-csv.zip", zp, timeout=240)
                csv_p = os.path.join(u_dir, "mrds.csv")
                with zipfile.ZipFile(zp) as zf:
                    members = [m for m in zf.namelist() if m.lower().endswith(".csv")]
                    if not members:
                        raise RuntimeError("No CSV in mrds-csv.zip")
                    with zf.open(members[0]) as src, open(csv_p, "wb") as dst:
                        shutil.copyfileobj(src, dst)
                os.unlink(zp)
                con.execute(
                    f"""
                    CREATE OR REPLACE TEMP TABLE t_mrds AS
                    SELECT * FROM read_csv('{csv_p}', header=true, all_varchar=true, parallel=false, null_padding=true, ignore_errors=true)
                    """
                )
                mcols = {r[0].lower(): r[0] for r in con.execute("DESCRIBE t_mrds").fetchall()}
                def _mc(k: str) -> str:
                    return sql_ident(mcols[k]) if k in mcols else "''"
                sql = f"""
                SELECT
                    *,
                    TRY_CAST({_mc('latitude')} AS DOUBLE) AS latitude_num,
                    TRY_CAST({_mc('longitude')} AS DOUBLE) AS longitude_num,
                    regexp_matches(
                        COALESCE({_mc('commod1')}, '') || ' ' || COALESCE({_mc('commod2')}, '') || ' ' || COALESCE({_mc('commod3')}, ''),
                        '{CRITICAL_MINERALS_REGEX}'
                    ) AS is_critical_mineral,
                    '{wm}' AS ingested_at_utc
                FROM t_mrds
                """
                rows, idxs = publish_duckdb_query_to_lance(
                    con,
                    sql,
                    uri,
                    btree_cols=["dep_id", "site_name", "state", "county", "commod1"],
                    bitmap_cols=["country", "dev_stat", "is_critical_mineral"],
                    stage_root=stage,
                )
                ledger_finish(LEDGER_TABLE, rid, feed=FEED, dataset=ds, dataset_uri=uri, status="success", rows_written=rows, indices_built=idxs, watermark=wm)
                results[ds] = rows
                shutil.rmtree(u_dir, ignore_errors=True)
            except Exception as exc:  # noqa: BLE001
                errors[ds] = str(exc)
                ledger_finish(LEDGER_TABLE, rid, feed=FEED, dataset=ds, dataset_uri=uri, status="error", rows_written=0, indices_built=[], watermark=wm, error=str(exc))

        # 5D: Census C30 Value of Construction Put in Place (VIP)
        if _want("census_vip"):
            ds = "census_construction_vip"
            uri = ACTIVE_BASE + ds + "/"
            rid = ledger_start(LEDGER_TABLE, FEED, ds, uri)
            c_dir = os.path.join(stage, "census_vip")
            os.makedirs(c_dir, exist_ok=True)
            try:
                specs = [
                    ("totsatime", "SAAR", "total"),
                    ("tottime", "NSA", "total"),
                    ("privsatime", "SAAR", "private"),
                    ("pubsatime", "SAAR", "public"),
                ]
                out_csv = os.path.join(c_dir, "vip_long.csv")
                total_melted = 0
                with open(out_csv, "w", encoding="utf-8", newline="") as fh:
                    w = csv.writer(fh)
                    w.writerow(["workbook_code", "seasonal_adjustment", "sector_scope", "period_label", "category_name", "value_millions_usd"])
                    for code, sa, scope in specs:
                        xp = os.path.join(c_dir, f"{code}.xlsx")
                        curl_download_to_file(f"https://www.census.gov/construction/c30/xlsx/{code}.xlsx", xp, timeout=120)
                        wb = fastexcel.read_excel(xp)
                        sh = wb.load_sheet(wb.sheet_names[0], header_row=None)
                        tbl = sh.to_arrow().to_pydict()
                        grid = list(zip(*tbl.values())) if tbl else []
                        # Find header row containing "Date" or "Period"
                        hdr_idx = None
                        for idx, r in enumerate(grid[:15]):
                            first = str(r[0] or "").strip().lower()
                            if first in ("date", "period", "month", "year") or sum(1 for x in r if x is not None and str(x).strip()) >= 5:
                                if any(k in " ".join(str(x or "").lower() for x in r) for k in ("total", "residential", "manufacturing", "power", "highway")):
                                    hdr_idx = idx
                                    break
                        if hdr_idx is None:
                            os.unlink(xp)
                            continue
                        cat_names = [str(x or "").strip() for x in grid[hdr_idx]]
                        # Check if next row continues multi-line header text (all non-numeric)
                        start_row = hdr_idx + 1
                        if start_row < len(grid):
                            r_next = grid[start_row]
                            if not re.match(r"^(?:19|20)\d{2}|(?:jan|feb|mar|apr|may|jun|jul|aug|sep|oct|nov|dec)", str(r_next[0] or "").strip(), re.I):
                                cat_names = [f"{a} {str(b or '').strip()}".strip() for a, b in zip(cat_names, r_next)]
                                start_row += 1
                        for row in grid[start_row:]:
                            period = str(row[0] or "").strip()
                            if not period or "note" in period.lower() or "source" in period.lower():
                                continue
                            for ci in range(1, len(cat_names)):
                                cname = cat_names[ci]
                                if not cname:
                                    continue
                                raw_v = row[ci]
                                if raw_v is None:
                                    continue
                                s_v = str(raw_v).replace(",", "").strip()
                                if not s_v or s_v in ("-", "NA", "(NA)", "(Z)"):
                                    continue
                                w.writerow([code, sa, scope, period, cname, s_v])
                                total_melted += 1
                        os.unlink(xp)
                if total_melted == 0:
                    raise RuntimeError("Melted 0 rows from Census C30 VIP workbooks")
                con.execute(
                    f"""
                    CREATE OR REPLACE TEMP TABLE t_vip AS
                    SELECT
                        workbook_code,
                        seasonal_adjustment,
                        sector_scope,
                        period_label,
                        category_name,
                        TRY_CAST(value_millions_usd AS DOUBLE) AS value_millions_usd,
                        '{wm}' AS ingested_at_utc
                    FROM read_csv('{out_csv}', header=true, all_varchar=true, parallel=false, null_padding=true, ignore_errors=true)
                    WHERE TRY_CAST(value_millions_usd AS DOUBLE) IS NOT NULL
                    """
                )
                rows, idxs = publish_duckdb_query_to_lance(
                    con,
                    "SELECT * FROM t_vip",
                    uri,
                    btree_cols=["period_label", "category_name"],
                    bitmap_cols=["workbook_code", "seasonal_adjustment", "sector_scope"],
                    stage_root=stage,
                )
                ledger_finish(LEDGER_TABLE, rid, feed=FEED, dataset=ds, dataset_uri=uri, status="success", rows_written=rows, indices_built=idxs, watermark=wm)
                results[ds] = rows
                shutil.rmtree(c_dir, ignore_errors=True)
            except Exception as exc:  # noqa: BLE001
                errors[ds] = str(exc)
                ledger_finish(LEDGER_TABLE, rid, feed=FEED, dataset=ds, dataset_uri=uri, status="error", rows_written=0, indices_built=[], watermark=wm, error=str(exc))

        # 5E: Federal Reserve G.17 Industrial Production & Capacity Utilization (streaming iterparse)
        if _want("frb_g17"):
            ds = "frb_g17_industrial_production"
            uri = ACTIVE_BASE + ds + "/"
            rid = ledger_start(LEDGER_TABLE, FEED, ds, uri)
            g_dir = os.path.join(stage, "frb_g17")
            os.makedirs(g_dir, exist_ok=True)
            try:
                zp = os.path.join(g_dir, "g17.zip")
                curl_download_to_file("https://www.federalreserve.gov/datadownload/Output.aspx?rel=G17&filetype=zip", zp, timeout=240)
                data_xml = os.path.join(g_dir, "G17_data.xml")
                struct_xml = os.path.join(g_dir, "G17_struct.xml")
                with zipfile.ZipFile(zp) as zf:
                    for name in zf.namelist():
                        base = os.path.basename(name)
                        if base == "G17_data.xml":
                            with zf.open(name) as src, open(data_xml, "wb") as dst:
                                shutil.copyfileobj(src, dst)
                        elif base == "G17_struct.xml":
                            with zf.open(name) as src, open(struct_xml, "wb") as dst:
                                shutil.copyfileobj(src, dst)
                os.unlink(zp)

                # Build optional code description map from G17_struct.xml
                code_desc: dict[str, str] = {}
                if os.path.exists(struct_xml):
                    for event, elem in ET.iterparse(struct_xml, events=("end",)):
                        if _strip_ns(elem.tag) == "Code":
                            val = elem.attrib.get("value", "")
                            desc = ""
                            for ch in elem:
                                if _strip_ns(ch.tag) == "Description" and ch.text:
                                    desc = ch.text.strip()
                                    break
                            if val and desc:
                                code_desc[val] = desc
                        elem.clear()

                out_csv = os.path.join(g_dir, "g17_obs.csv")
                obs_count = 0
                with open(out_csv, "w", encoding="utf-8", newline="") as fh:
                    w = csv.writer(fh)
                    w.writerow(["series_name", "series_description", "unit", "seasonal_adjustment", "freq", "time_period", "obs_value_num", "obs_status"])
                    cur_series: dict[str, str] = {}
                    for event, elem in ET.iterparse(data_xml, events=("start", "end")):
                        tag = _strip_ns(elem.tag)
                        if event == "start" and tag == "Series":
                            sname = elem.attrib.get("SERIES_NAME", "")
                            sa = elem.attrib.get("SA", "")
                            unit = elem.attrib.get("UNIT", "")
                            freq = elem.attrib.get("FREQ", "")
                            desc = elem.attrib.get("SERIES_DESC") or code_desc.get(elem.attrib.get("IP_SECTOR", ""), "") or code_desc.get(elem.attrib.get("MARKET_GROUP", ""), "")
                            cur_series = {"name": sname, "sa": sa, "unit": unit, "freq": freq, "desc": desc}
                        elif event == "end" and tag == "Obs":
                            tp = elem.attrib.get("TIME_PERIOD", "")
                            ov = elem.attrib.get("OBS_VALUE", "")
                            os_st = elem.attrib.get("OBS_STATUS", "")
                            if cur_series.get("name") and tp and ov not in ("", "NA", "."):
                                w.writerow([cur_series["name"], cur_series["desc"], cur_series["unit"], cur_series["sa"], cur_series["freq"], tp, ov, os_st])
                                obs_count += 1
                            elem.clear()
                        elif event == "end" and tag == "Series":
                            cur_series = {}
                            elem.clear()
                if obs_count == 0:
                    raise RuntimeError("Parsed 0 observations from G17_data.xml")
                con.execute(
                    f"""
                    CREATE OR REPLACE TEMP TABLE t_g17 AS
                    SELECT
                        series_name,
                        series_description,
                        unit,
                        seasonal_adjustment,
                        freq,
                        time_period,
                        TRY_CAST(obs_value_num AS DOUBLE) AS obs_value_num,
                        obs_status,
                        '{wm}' AS ingested_at_utc
                    FROM read_csv('{out_csv}', header=true, all_varchar=true, parallel=false, null_padding=true, ignore_errors=true)
                    WHERE TRY_CAST(obs_value_num AS DOUBLE) IS NOT NULL
                    """
                )
                rows, idxs = publish_duckdb_query_to_lance(
                    con,
                    "SELECT * FROM t_g17",
                    uri,
                    btree_cols=["series_name", "time_period"],
                    bitmap_cols=["seasonal_adjustment", "unit"],
                    stage_root=stage,
                )
                ledger_finish(LEDGER_TABLE, rid, feed=FEED, dataset=ds, dataset_uri=uri, status="success", rows_written=rows, indices_built=idxs, watermark=wm)
                results[ds] = rows
                shutil.rmtree(g_dir, ignore_errors=True)
            except Exception as exc:  # noqa: BLE001
                errors[ds] = str(exc)
                ledger_finish(LEDGER_TABLE, rid, feed=FEED, dataset=ds, dataset_uri=uri, status="error", rows_written=0, indices_built=[], watermark=wm, error=str(exc))

        status = "error" if errors else "success"
        payload = {"status": status, "feed": FEED, "rows": sum(results.values()), "datasets": results, "errors": errors}
        post_trigger_callback(trigger_callback_url, payload)
        if errors:
            raise RuntimeError(f"energy_industrial_macro errors: {errors}")
        return payload
    finally:
        con.close()
        shutil.rmtree(stage, ignore_errors=True)
