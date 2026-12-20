"""FCC OET Experimental Licenses (ELS), FCC ULS aviation/microwave archives, FAA aircraft & Part 107 UAS waivers.

Modal app: ``fcc-faa-hardware-pipelines``
Ledger: ``ops.fcc_faa_hardware_runs``
Outputs (Gen-3 Lance v2.1 on Cloudflare R2):
  - ``s3://data-sink/active/fcc_experimental_licenses/``
  - ``s3://data-sink/active/fcc_uls_aviation_microwave_licenses/``
  - ``s3://data-sink/active/faa_aircraft_registrations/``
  - ``s3://data-sink/active/faa_part107_uas_waivers/``
"""

from __future__ import annotations

import concurrent.futures
import csv
import html as htmllib
import os
import re
import shutil
import tempfile
import zipfile

import modal

from pipelines._shared.public_ingest_common import (
    ACTIVE_BASE,
    MODAL_SECRETS,
    build_ingest_image,
    curl_download_to_file,
    download_to_file,
    ledger_finish,
    ledger_start,
    post_trigger_callback,
    publish_duckdb_query_to_lance,
    utc_watermark,
)

FEED = "fcc_faa_hardware"
LEDGER_TABLE = "fcc_faa_hardware_runs"

image = build_ingest_image(local_packages=("pipelines.fcc_faa_hardware",))
app = modal.App("fcc-faa-hardware-pipelines", image=image)


def _strip(s: str) -> str:
    return re.sub(r"\s+", " ", htmllib.unescape(re.sub(r"<[^>]+>", " ", s))).strip()


def _fetch_els_page(page: int) -> list[dict]:
    from curl_cffi import requests as creq

    url = f"https://fcc.report/ELS/?page={page}"
    html_text = ""
    for attempt in range(3):
        try:
            r = creq.get(url, impersonate="chrome", timeout=25)
            if r.status_code == 200:
                html_text = r.text
                break
            if r.status_code == 404:
                return []
        except Exception:  # noqa: BLE001
            pass
    if not html_text:
        return []
    m_tb = re.search(r"<tbody[^>]*>(.*?)</tbody>", html_text, re.S | re.I)
    if not m_tb:
        return []
    out: list[dict] = []
    for tr in re.findall(r"<tr[^>]*>(.*?)</tr>", m_tb.group(1), re.S | re.I):
        tds = re.findall(r"<td[^>]*>(.*?)</td>", tr, re.S | re.I)
        if len(tds) < 4:
            continue
        filed = _strip(tds[0])
        m_link = re.search(r'href="(/ELS/([^/"]+)/([^"]+))"', tds[1])
        file_num = _strip(tds[1])
        slug = m_link.group(2) if m_link else ""
        detail_url = f"https://fcc.report{m_link.group(1)}" if m_link else ""
        applicant = _strip(tds[2])
        status = _strip(tds[3])
        m_type = re.search(r"\d{4}-(EX-[A-Z]{2})-(\d{4})", file_num)
        app_type = m_type.group(1) if m_type else ""
        fy = m_type.group(2) if m_type else (filed[:4] if len(filed) >= 4 else "")
        out.append(
            {
                "filed_date": filed,
                "file_number": file_num,
                "application_type_code": app_type,
                "filing_year": fy,
                "applicant_name": applicant,
                "applicant_slug": slug,
                "status": status,
                "detail_url": detail_url,
            }
        )
    return out


def _fetch_faa_waiver_page(page: int) -> list[dict]:
    from curl_cffi import requests as creq

    url = f"https://www.faa.gov/uas/commercial_operators/part_107_waivers/waivers_issued?page={page}"
    html_text = ""
    for attempt in range(3):
        try:
            r = creq.get(url, impersonate="chrome", timeout=25)
            if r.status_code == 200:
                html_text = r.text
                break
        except Exception:  # noqa: BLE001
            pass
    if not html_text:
        return []
    m_tb = re.search(r"<tbody[^>]*>(.*?)</tbody>", html_text, re.S | re.I)
    if not m_tb:
        return []
    out: list[dict] = []
    for tr in re.findall(r"<tr[^>]*>(.*?)</tr>", m_tb.group(1), re.S | re.I):
        tds = re.findall(r"<td[^>]*>(.*?)</td>", tr, re.S | re.I)
        if len(tds) < 5:
            continue
        m_pdf = re.search(r'href="([^"]+\.pdf)"', tr, re.I)
        pdf_url = ""
        if m_pdf:
            pu = m_pdf.group(1)
            pdf_url = f"https://www.faa.gov{pu}" if pu.startswith("/") else pu
        regs = _strip(tds[4])
        out.append(
            {
                "issue_date": _strip(tds[0]),
                "expiration_date": _strip(tds[1]),
                "company_name": _strip(tds[2]),
                "responsible_person": _strip(tds[3]),
                "waived_regulations": regs,
                "waiver_pdf_url": pdf_url,
                "is_bvlos": "107.31" in regs,
                "is_multi_uas_swarm": "107.35" in regs,
                "is_over_people": "107.39" in regs,
                "is_altitude_or_speed": "107.51" in regs,
            }
        )
    return out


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

    stage = tempfile.mkdtemp(prefix="fcc_faa_")
    wm = utc_watermark()
    con = duckdb.connect(":memory:")
    con.execute("PRAGMA threads=8;")
    con.execute(f"PRAGMA temp_directory='{stage}';")
    results: dict[str, int] = {}
    errors: dict[str, str] = {}

    try:
        # 4A: FCC OET Experimental Licenses (ELS) index via fcc.report/ELS
        if _want("els"):
            ds = "fcc_experimental_licenses"
            uri = ACTIVE_BASE + ds + "/"
            rid = ledger_start(LEDGER_TABLE, FEED, ds, uri)
            try:
                all_rows: list[dict] = []
                seen_fn: set[str] = set()
                # Fetch in batches of 50 pages so we stop promptly once pages run dry
                max_pages = 500
                for start in range(1, max_pages + 1, 50):
                    pages = list(range(start, min(start + 50, max_pages + 1)))
                    empty_in_batch = 0
                    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as ex:
                        for batch in ex.map(_fetch_els_page, pages):
                            if not batch:
                                empty_in_batch += 1
                                continue
                            for row in batch:
                                key = f"{row['file_number']}|{row['filed_date']}"
                                if key not in seen_fn:
                                    seen_fn.add(key)
                                    all_rows.append(row)
                    print(f"  [fcc_els] pages {pages[0]}-{pages[-1]} -> total={len(all_rows)} empty={empty_in_batch}", flush=True)
                    if empty_in_batch >= 45:
                        break
                if not all_rows:
                    raise RuntimeError("No FCC ELS filings scraped")
                csv_p = os.path.join(stage, "fcc_els.csv")
                with open(csv_p, "w", encoding="utf-8", newline="") as fh:
                    w = csv.DictWriter(fh, fieldnames=list(all_rows[0].keys()))
                    w.writeheader()
                    w.writerows(all_rows)
                con.execute(
                    f"""
                    CREATE OR REPLACE TEMP TABLE t_els AS
                    SELECT *, '{wm}' AS ingested_at_utc
                    FROM read_csv('{csv_p}', header=true, all_varchar=true, parallel=false, null_padding=true, ignore_errors=true)
                    """
                )
                rows, idxs = publish_duckdb_query_to_lance(
                    con,
                    "SELECT * FROM t_els",
                    uri,
                    btree_cols=["file_number", "filed_date", "applicant_name", "applicant_slug"],
                    bitmap_cols=["application_type_code", "status", "filing_year"],
                    stage_root=stage,
                )
                ledger_finish(LEDGER_TABLE, rid, feed=FEED, dataset=ds, dataset_uri=uri, status="success", rows_written=rows, indices_built=idxs, watermark=wm)
                results[ds] = rows
            except Exception as exc:  # noqa: BLE001
                errors[ds] = str(exc)
                ledger_finish(LEDGER_TABLE, rid, feed=FEED, dataset=ds, dataset_uri=uri, status="error", rows_written=0, indices_built=[], watermark=wm, error=str(exc))

        # 4B: FCC ULS complete weekly archives (l_aircr, l_micro, l_market)
        if _want("uls"):
            ds = "fcc_uls_aviation_microwave_licenses"
            uri = ACTIVE_BASE + ds + "/"
            rid = ledger_start(LEDGER_TABLE, FEED, ds, uri)
            uls_dir = os.path.join(stage, "uls")
            os.makedirs(uls_dir, exist_ok=True)
            try:
                union_tables: list[str] = []
                for pool, zname in [("aircraft", "l_aircr.zip"), ("microwave", "l_micro.zip"), ("market", "l_market.zip")]:
                    zp = os.path.join(uls_dir, zname)
                    print(f"Downloading FCC ULS {zname}", flush=True)
                    download_to_file(f"https://data.fcc.gov/download/pub/uls/complete/{zname}", zp, timeout=(30, 600))
                    pdir = os.path.join(uls_dir, pool)
                    os.makedirs(pdir, exist_ok=True)
                    with zipfile.ZipFile(zp) as zf:
                        for member in zf.namelist():
                            base = os.path.basename(member).upper()
                            if base in ("HD.DAT", "EN.DAT"):
                                with zf.open(member) as src, open(os.path.join(pdir, base), "wb") as dst:
                                    shutil.copyfileobj(src, dst)
                    os.unlink(zp)
                    hd_p = os.path.join(pdir, "HD.DAT")
                    en_p = os.path.join(pdir, "EN.DAT")
                    if not (os.path.exists(hd_p) and os.path.exists(en_p)):
                        print(f"  WARN: {pool} missing HD.DAT or EN.DAT", flush=True)
                        continue
                    tname = f"t_uls_{pool}"
                    hd_cols = ", ".join(f"'column{i:02d}':'VARCHAR'" for i in range(59))
                    en_cols = ", ".join(f"'column{i:02d}':'VARCHAR'" for i in range(30))
                    con.execute(
                        f"""
                        CREATE OR REPLACE TEMP TABLE {tname} AS
                        SELECT
                            '{pool}' AS uls_pool,
                            hd.column01 AS unique_system_identifier,
                            hd.column02 AS uls_file_number,
                            hd.column04 AS call_sign,
                            hd.column05 AS license_status,
                            hd.column06 AS radio_service_code,
                            hd.column07 AS grant_date,
                            hd.column08 AS expired_date,
                            hd.column09 AS cancellation_date,
                            en.column05 AS entity_type,
                            en.column07 AS entity_name,
                            en.column08 AS first_name,
                            en.column10 AS last_name,
                            en.column15 AS street_address,
                            en.column16 AS city,
                            en.column17 AS state,
                            en.column18 AS zip_code,
                            en.column22 AS frn,
                            en.column23 AS applicant_type_code
                        FROM read_csv('{hd_p}', delim='|', header=false, quote='', all_varchar=true, parallel=false, null_padding=true, ignore_errors=true, auto_detect=false, columns={{{hd_cols}}}) hd
                        LEFT JOIN (
                            SELECT * FROM read_csv('{en_p}', delim='|', header=false, quote='', all_varchar=true, parallel=false, null_padding=true, ignore_errors=true, auto_detect=false, columns={{{en_cols}}})
                        ) en ON hd.column01 = en.column01
                        WHERE hd.column00 = 'HD'
                        """
                    )
                    union_tables.append(f"SELECT * FROM {tname}")
                if not union_tables:
                    raise RuntimeError("No FCC ULS pools loaded")
                sql = f"SELECT *, '{wm}' AS ingested_at_utc FROM (" + " UNION ALL ".join(union_tables) + ")"
                rows, idxs = publish_duckdb_query_to_lance(
                    con,
                    sql,
                    uri,
                    btree_cols=["unique_system_identifier", "call_sign", "frn", "entity_name", "grant_date"],
                    bitmap_cols=["uls_pool", "license_status", "radio_service_code", "state"],
                    stage_root=stage,
                )
                ledger_finish(LEDGER_TABLE, rid, feed=FEED, dataset=ds, dataset_uri=uri, status="success", rows_written=rows, indices_built=idxs, watermark=wm)
                results[ds] = rows
                shutil.rmtree(uls_dir, ignore_errors=True)
            except Exception as exc:  # noqa: BLE001
                errors[ds] = str(exc)
                ledger_finish(LEDGER_TABLE, rid, feed=FEED, dataset=ds, dataset_uri=uri, status="error", rows_written=0, indices_built=[], watermark=wm, error=str(exc))

        # 4C: FAA Civil Aircraft & UAS Registrations
        if _want("faa_aircraft"):
            ds = "faa_aircraft_registrations"
            uri = ACTIVE_BASE + ds + "/"
            rid = ledger_start(LEDGER_TABLE, FEED, ds, uri)
            faa_dir = os.path.join(stage, "faa")
            os.makedirs(faa_dir, exist_ok=True)
            try:
                zp = os.path.join(faa_dir, "ReleasableAircraft.zip")
                curl_download_to_file("https://registry.faa.gov/database/ReleasableAircraft.zip", zp, timeout=300)
                with zipfile.ZipFile(zp) as zf:
                    for member in zf.namelist():
                        base = os.path.basename(member).upper()
                        if base in ("MASTER.TXT", "ACFTREF.TXT", "ENGINE.TXT"):
                            with zf.open(member) as src, open(os.path.join(faa_dir, base), "wb") as dst:
                                shutil.copyfileobj(src, dst)
                os.unlink(zp)
                con.execute(
                    f"""
                    CREATE OR REPLACE TEMP TABLE faa_m AS
                    SELECT * FROM read_csv('{os.path.join(faa_dir, "MASTER.TXT")}', header=true, all_varchar=true, parallel=false, null_padding=true, ignore_errors=true)
                    """
                )
                con.execute(
                    f"""
                    CREATE OR REPLACE TEMP TABLE faa_a AS
                    SELECT * FROM read_csv('{os.path.join(faa_dir, "ACFTREF.TXT")}', header=true, all_varchar=true, parallel=false, null_padding=true, ignore_errors=true)
                    """
                )
                con.execute(
                    f"""
                    CREATE OR REPLACE TEMP TABLE faa_e AS
                    SELECT * FROM read_csv('{os.path.join(faa_dir, "ENGINE.TXT")}', header=true, all_varchar=true, parallel=false, null_padding=true, ignore_errors=true)
                    """
                )
                sql = f"""
                SELECT
                    TRIM(m."N-NUMBER") AS n_number,
                    TRIM(m."SERIAL NUMBER") AS serial_number,
                    TRIM(m."MFR MDL CODE") AS mfr_mdl_code,
                    TRIM(m."ENG MFR MDL") AS eng_mfr_mdl,
                    TRIM(m."YEAR MFR") AS year_mfr,
                    TRIM(m."TYPE REGISTRANT") AS type_registrant,
                    TRIM(m."NAME") AS registrant_name,
                    TRIM(m."STREET") AS street,
                    TRIM(m."CITY") AS city,
                    TRIM(m."STATE") AS state,
                    TRIM(m."ZIP CODE") AS zip_code,
                    TRIM(m."COUNTY") AS county,
                    TRIM(m."COUNTRY") AS country,
                    TRIM(m."CERT ISSUE DATE") AS cert_issue_date,
                    TRIM(m."CERTIFICATION") AS certification,
                    TRIM(m."TYPE AIRCRAFT") AS type_aircraft,
                    CASE TRIM(m."TYPE AIRCRAFT")
                        WHEN '1' THEN 'Glider'
                        WHEN '2' THEN 'Balloon'
                        WHEN '3' THEN 'Blimp/Dirigible'
                        WHEN '4' THEN 'Fixed Wing Single-Engine'
                        WHEN '5' THEN 'Fixed Wing Multi-Engine'
                        WHEN '6' THEN 'Rotorcraft'
                        WHEN '7' THEN 'Weight-Shift-Control'
                        WHEN '8' THEN 'Powered Parachute'
                        WHEN '9' THEN 'Gyroplane'
                        WHEN 'H' THEN 'Hybrid Lift'
                        WHEN 'O' THEN 'Other/UAS'
                        ELSE 'Unknown'
                    END AS aircraft_type_label,
                    (TRIM(m."CERTIFICATION") LIKE '%4%') AS is_experimental_cert,
                    TRIM(m."TYPE ENGINE") AS type_engine,
                    TRIM(m."STATUS CODE") AS status_code,
                    TRIM(m."MODE S CODE HEX") AS mode_s_code_hex,
                    TRIM(m."EXPIRATION DATE") AS expiration_date,
                    TRIM(m."UNIQUE ID") AS unique_id,
                    TRIM(a."MFR") AS aircraft_mfr,
                    TRIM(a."MODEL") AS aircraft_model,
                    TRIM(e."MFR") AS engine_mfr,
                    TRIM(e."MODEL") AS engine_model,
                    '{wm}' AS ingested_at_utc
                FROM faa_m m
                LEFT JOIN faa_a a ON TRIM(m."MFR MDL CODE") = TRIM(a."CODE")
                LEFT JOIN faa_e e ON TRIM(m."ENG MFR MDL") = TRIM(e."CODE")
                """
                rows, idxs = publish_duckdb_query_to_lance(
                    con,
                    sql,
                    uri,
                    btree_cols=["n_number", "serial_number", "registrant_name", "mfr_mdl_code", "cert_issue_date"],
                    bitmap_cols=["type_registrant", "type_aircraft", "status_code", "state", "is_experimental_cert"],
                    stage_root=stage,
                )
                ledger_finish(LEDGER_TABLE, rid, feed=FEED, dataset=ds, dataset_uri=uri, status="success", rows_written=rows, indices_built=idxs, watermark=wm)
                results[ds] = rows
                shutil.rmtree(faa_dir, ignore_errors=True)
            except Exception as exc:  # noqa: BLE001
                errors[ds] = str(exc)
                ledger_finish(LEDGER_TABLE, rid, feed=FEED, dataset=ds, dataset_uri=uri, status="error", rows_written=0, indices_built=[], watermark=wm, error=str(exc))

        # 4D: FAA Part 107 UAS Waivers Issued
        if _want("faa_waivers"):
            ds = "faa_part107_uas_waivers"
            uri = ACTIVE_BASE + ds + "/"
            rid = ledger_start(LEDGER_TABLE, FEED, ds, uri)
            try:
                r0 = creq.get("https://www.faa.gov/uas/commercial_operators/part_107_waivers/waivers_issued?page=0", impersonate="chrome", timeout=30)
                if r0.status_code >= 400:
                    raise RuntimeError(f"FAA waivers page=0 HTTP {r0.status_code}")
                pnums = [int(x) for x in re.findall(r"page=(\d+)", r0.text)]
                max_page = max(pnums) if pnums else 0
                print(f"Scraping FAA Part 107 waivers pages 0..{max_page}", flush=True)
                all_rows = []
                with concurrent.futures.ThreadPoolExecutor(max_workers=8) as ex:
                    for batch in ex.map(_fetch_faa_waiver_page, range(0, max_page + 1)):
                        all_rows.extend(batch)
                if not all_rows:
                    raise RuntimeError("Scraped 0 FAA Part 107 waiver rows")
                csv_p = os.path.join(stage, "faa_waivers.csv")
                with open(csv_p, "w", encoding="utf-8", newline="") as fh:
                    w = csv.DictWriter(fh, fieldnames=list(all_rows[0].keys()))
                    w.writeheader()
                    w.writerows(all_rows)
                con.execute(
                    f"""
                    CREATE OR REPLACE TEMP TABLE t_waivers AS
                    SELECT
                        issue_date,
                        expiration_date,
                        company_name,
                        responsible_person,
                        waived_regulations,
                        waiver_pdf_url,
                        TRY_CAST(is_bvlos AS BOOLEAN) AS is_bvlos,
                        TRY_CAST(is_multi_uas_swarm AS BOOLEAN) AS is_multi_uas_swarm,
                        TRY_CAST(is_over_people AS BOOLEAN) AS is_over_people,
                        TRY_CAST(is_altitude_or_speed AS BOOLEAN) AS is_altitude_or_speed,
                        '{wm}' AS ingested_at_utc
                    FROM read_csv('{csv_p}', header=true, all_varchar=true, parallel=false, null_padding=true, ignore_errors=true)
                    """
                )
                rows, idxs = publish_duckdb_query_to_lance(
                    con,
                    "SELECT * FROM t_waivers",
                    uri,
                    btree_cols=["company_name", "issue_date", "expiration_date"],
                    bitmap_cols=["is_bvlos", "is_multi_uas_swarm", "is_over_people"],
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
            raise RuntimeError(f"fcc_faa_hardware errors: {errors}")
        return payload
    finally:
        con.close()
        shutil.rmtree(stage, ignore_errors=True)
