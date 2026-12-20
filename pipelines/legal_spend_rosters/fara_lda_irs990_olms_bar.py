"""DOJ FARA, IRS EO BMF + Form 990, DOL OLMS LM-2, NYS Attorney Registry & Senate LDA pipelines.

Modal app: ``legal-spend-rosters-pipelines`` (ledger: ``ops.legal_spend_runs``).
Outputs (Gen-3 Lance v2.1 on Cloudflare R2):
  - ``s3://data-sink/active/doj_fara_registrants/``
  - ``s3://data-sink/active/doj_fara_foreign_principals/``
  - ``s3://data-sink/active/doj_fara_short_forms/``
  - ``s3://data-sink/active/irs_eo_bmf_organizations/``
  - ``s3://data-sink/active/irs_form990_extracts/``
  - ``s3://data-sink/active/dol_olms_lm_filings/``
  - ``s3://data-sink/active/dol_olms_lm2_disbursements/``
  - ``s3://data-sink/active/ny_attorney_registrations/``
  - ``s3://data-sink/active/senate_lda_high_value_filings/``
"""

from __future__ import annotations

import json
import os
import re
import shutil
import tempfile
import time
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

FEED = "legal_spend_rosters"
LEDGER_TABLE = "legal_spend_runs"

image = build_ingest_image(local_packages=("pipelines.legal_spend_rosters",))
app = modal.App("legal-spend-rosters-pipelines", image=image)


def _snake(name: str) -> str:
    s = re.sub(r"[^0-9a-z]+", "_", str(name).strip().lower())
    return re.sub(r"_+", "_", s).strip("_") or "col"


def _publish_csv_tbl(con, ds_name: str, tbl: str, btree: list[str], bitmap: list[str], stage: str, wm: str) -> int:
    uri = ACTIVE_BASE + ds_name + "/"
    rid = ledger_start(LEDGER_TABLE, FEED, ds_name, uri)
    try:
        cols = [r[0] for r in con.execute(f"DESCRIBE {tbl}").fetchall()]
        proj = ", ".join(f"NULLIF(TRIM(CAST({sql_ident(c)} AS VARCHAR)), '') AS {sql_ident(_snake(c))}" for c in cols)
        rows, idxs = publish_duckdb_query_to_lance(
            con,
            f"SELECT {proj}, '{wm}' AS snapshot_date, now() AS ingested_at FROM {tbl}",
            uri,
            btree_cols=[_snake(c) for c in btree],
            bitmap_cols=[_snake(c) for c in bitmap],
            stage_root=stage,
        )
        ledger_finish(LEDGER_TABLE, rid, feed=FEED, dataset=ds_name, dataset_uri=uri, status="success", rows_written=rows, indices_built=idxs, watermark=wm)
        return rows
    except Exception as exc:
        ledger_finish(LEDGER_TABLE, rid, feed=FEED, dataset=ds_name, dataset_uri=uri, status="error", rows_written=0, indices_built=[], watermark=wm, error=f"{type(exc).__name__}: {exc}")
        raise


@app.function(
    secrets=MODAL_SECRETS,
    cpu=8,
    memory=32768,
    ephemeral_disk=524288,
    timeout=5400,
    retries=0,
)
def ingest_fara_irs_olms_bar(trigger_callback_url: str | None = None, only: str = "") -> dict:
    import duckdb
    import requests
    import urllib3

    wanted = {x.strip() for x in only.split(",") if x.strip()}

    def _want(name: str) -> bool:
        return not wanted or name in wanted

    urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)
    stage = tempfile.mkdtemp(prefix="legal_spend_")
    wm = utc_watermark()
    con = duckdb.connect(":memory:")
    con.execute("PRAGMA threads=8;")
    con.execute(f"PRAGMA temp_directory='{stage}';")
    results: dict[str, int] = {}
    errors: dict[str, str] = {}

    try:
        # 1. DOJ FARA Bulk ZIPs (Registrants, Foreign Principals, Short Forms)
        fara_jobs = [
            ("doj_fara_registrants", "FARA_All_Registrants.csv.zip", ["registration_number", "name"], []),
            ("doj_fara_foreign_principals", "FARA_All_ForeignPrincipals.csv.zip", ["registration_number", "foreign_principal"], ["country_location_represented"]),
            ("doj_fara_short_forms", "FARA_All_ShortForms.csv.zip", ["registration_number", "short_form_last_name"], []),
        ]
        for ds_name, zname, btree, bitmap in (fara_jobs if _want("fara") else ()):
            zp = os.path.join(stage, zname)
            cp = os.path.join(stage, f"{ds_name}.csv")
            try:
                download_to_file(f"https://efile.fara.gov/bulk/zip/{zname}", zp, timeout=(15, 180))
                with zipfile.ZipFile(zp) as zf:
                    target = next(n for n in zf.namelist() if n.lower().endswith(".csv"))
                    raw = zf.read(target)
                os.unlink(zp)
                with open(cp, "w", encoding="utf-8") as fh:
                    fh.write(raw.decode("latin-1", errors="replace"))
                con.execute(
                    f"CREATE OR REPLACE TEMP TABLE t_{ds_name} AS SELECT * FROM read_csv('{cp}', header=true, all_varchar=true, quote='\"', escape='\"', strict_mode=false, null_padding=true, parallel=false, ignore_errors=true, normalize_names=true, sample_size=-1)"
                )
                results[ds_name] = _publish_csv_tbl(con, ds_name, f"t_{ds_name}", btree, bitmap, stage, wm)
            except Exception as exc:  # noqa: BLE001
                errors[ds_name] = f"{type(exc).__name__}: {exc}"
                print(f"ERROR [{ds_name}]: {errors[ds_name]}", flush=True)
            finally:
                for p in (zp, cp):
                    if os.path.exists(p):
                        os.unlink(p)

        # 2. IRS EO BMF (eo1..eo4) + Multi-Year Form 990 Extracts joined on EIN
        if _want("irs990"):
            bmf_dir = os.path.join(stage, "irs_bmf")
            os.makedirs(bmf_dir, exist_ok=True)
            has_bmf = False
            try:
                for idx in (1, 2, 3, 4):
                    download_to_file(f"https://www.irs.gov/pub/irs-soi/eo{idx}.csv", os.path.join(bmf_dir, f"eo{idx}.csv"), timeout=(15, 180))
                con.execute(
                    f"CREATE OR REPLACE TEMP TABLE t_irs_bmf AS SELECT *, lpad(regexp_replace(COALESCE(ein, ''), '[^0-9]', '', 'g'), 9, '0') AS ein9 FROM read_csv('{bmf_dir}/*.csv', header=true, all_varchar=true, union_by_name=true, strict_mode=false, null_padding=true, ignore_errors=true, normalize_names=true)"
                )
                results["irs_eo_bmf_organizations"] = _publish_csv_tbl(
                    con,
                    "irs_eo_bmf_organizations",
                    "t_irs_bmf",
                    ["ein", "ein9", "name", "zip"],
                    ["state", "subsection", "ntee_cd"],
                    stage,
                    wm,
                )
                has_bmf = True
            except Exception as exc:  # noqa: BLE001
                errors["irs_eo_bmf_organizations"] = f"{type(exc).__name__}: {exc}"
                print(f"ERROR [irs_eo_bmf_organizations]: {errors['irs_eo_bmf_organizations']}", flush=True)

            f990_dir = os.path.join(stage, "irs_990")
            os.makedirs(f990_dir, exist_ok=True)
            try:
                r_page = requests.get(
                    "https://www.irs.gov/statistics/soi-tax-stats-annual-extract-of-tax-exempt-organization-financial-data",
                    headers={"User-Agent": BROWSER_UA},
                    timeout=(15, 45),
                )
                z_all = sorted(set(re.findall(r"/pub/irs-soi/(\d{2})eoextract(990|990pf)\.zip", r_page.text, re.I)), key=lambda t: (int(t[0]), t[1].lower()))
                years = sorted({int(t[0]) for t in z_all})[-2:] if z_all else [24, 25]
                picks = [f"https://www.irs.gov/pub/irs-soi/{yr}eoextract{ft}.zip" for yr, ft in z_all if int(yr) in years]
                if not picks:
                    picks = [
                        "https://www.irs.gov/pub/irs-soi/24eoextract990.zip",
                        "https://www.irs.gov/pub/irs-soi/25eoextract990.zip",
                        "https://www.irs.gov/pub/irs-soi/25eoextract990pf.zip",
                    ]
                parts: list[str] = []
                for p_idx, url in enumerate(picks):
                    bn = os.path.basename(url)
                    zp = os.path.join(f990_dir, bn)
                    download_to_file(url, zp, timeout=(15, 300), allow_404=True)
                    if not os.path.exists(zp):
                        continue
                    with zipfile.ZipFile(zp) as zf:
                        data_mem = next((n for n in zf.namelist() if n.lower().endswith((".dat", ".csv"))), None)
                        if not data_mem:
                            os.unlink(zp)
                            continue
                        out_p = os.path.join(f990_dir, f"extract_{p_idx}.dat")
                        with zf.open(data_mem) as src, open(out_p, "wb") as dst:
                            shutil.copyfileobj(src, dst)
                    os.unlink(zp)
                    yr_tag = "20" + bn[:2]
                    ft_tag = "990pf" if "990pf" in bn.lower() else "990"
                    sep = "," if data_mem.lower().endswith(".csv") else " "
                    tname = f"_f990_{p_idx}"
                    con.execute(
                        f"CREATE OR REPLACE TEMP TABLE {tname} AS SELECT *, '{yr_tag}' AS extract_year, '{ft_tag}' AS form_type FROM read_csv('{out_p}', delim='{sep}', header=true, all_varchar=true, strict_mode=false, null_padding=true, parallel=false, ignore_errors=true, normalize_names=true)"
                    )
                    parts.append(f"SELECT * FROM {tname}")
                if not parts:
                    raise RuntimeError("No IRS Form 990 extracts downloaded")
                con.execute("CREATE OR REPLACE TEMP TABLE t_f990_raw AS " + " UNION ALL BY NAME ".join(parts))
                if has_bmf:
                    bmf_cols = {r[0] for r in con.execute("DESCRIBE t_irs_bmf").fetchall()}
                    nm_col = "_name" if "_name" in bmf_cols else "name"
                    st_col = "state" if "state" in bmf_cols else "_state"
                    ct_col = "city" if "city" in bmf_cols else "_city"
                    zp_col = "zip" if "zip" in bmf_cols else "_zip"
                    nt_col = "ntee_cd" if "ntee_cd" in bmf_cols else "NULL::VARCHAR"
                    con.execute(
                        f"""
                        CREATE OR REPLACE TEMP TABLE t_f990_joined AS
                        SELECT r.*, b.name AS org_name, b.city AS org_city, b.state AS org_state,
                               b.zip AS org_zip, b.ntee_cd AS org_ntee_cd
                        FROM t_f990_raw r
                        LEFT JOIN (SELECT ein9, ANY_VALUE({sql_ident(nm_col)}) AS name, ANY_VALUE({sql_ident(ct_col)}) AS city, ANY_VALUE({sql_ident(st_col)}) AS state, ANY_VALUE({sql_ident(zp_col)}) AS zip, ANY_VALUE({nt_col}) AS ntee_cd FROM t_irs_bmf GROUP BY ein9) b
                          ON lpad(regexp_replace(COALESCE(r.ein, ''), '[^0-9]', '', 'g'), 9, '0') = b.ein9
                        """
                    )
                    tbl_990 = "t_f990_joined"
                else:
                    tbl_990 = "t_f990_raw"
                results["irs_form990_extracts"] = _publish_csv_tbl(
                    con,
                    "irs_form990_extracts",
                    tbl_990,
                    ["ein", "tax_pd", "extract_year"],
                    ["org_state", "form_type"],
                    stage,
                    wm,
                )
            except Exception as exc:  # noqa: BLE001
                errors["irs_form990_extracts"] = f"{type(exc).__name__}: {exc}"
                print(f"ERROR [irs_form990_extracts]: {errors['irs_form990_extracts']}", flush=True)
            finally:
                shutil.rmtree(bmf_dir, ignore_errors=True)
                shutil.rmtree(f990_dir, ignore_errors=True)

        # 3. DOL OLMS LM-2 Annual Filings & General Disbursements (latest 3 years via session + Referer)
        if _want("olms"):
            olms_dir = os.path.join(stage, "olms")
            os.makedirs(olms_dir, exist_ok=True)
            try:
                sess = requests.Session()
                sess.headers.update({"User-Agent": BROWSER_UA, "Referer": "https://olmsapps.dol.gov/olpdr/"})
                ro = sess.post("https://olmsapps.dol.gov/olpdr/GetYearlyDownlaodFilenamesServlet", verify=False, timeout=(15, 45))
                ro.raise_for_status()
                meta = ro.json()
                pairs = sorted(zip(meta.get("filenames", []), meta.get("encriptedFilenames", [])), key=lambda t: str(t[0]))[-3:]
                print(f"[olms] fetching years: {pairs}", flush=True)
                lm_files: list[str] = []
                disb_files: list[str] = []
                for yr, tok in pairs:
                    zp = os.path.join(olms_dir, f"olms_{yr}.zip")
                    with sess.get(f"https://olmsapps.dol.gov/olpdr/GetYearlyFileServlet?report={tok}", verify=False, stream=True, timeout=(20, 300)) as r:
                        r.raise_for_status()
                        with open(zp, "wb") as fh:
                            for chunk in r.iter_content(chunk_size=1 << 20):
                                if chunk:
                                    fh.write(chunk)
                    if not zipfile.is_zipfile(zp):
                        with open(zp, "rb") as fh:
                            head = fh.read(200)
                        raise RuntimeError(f"OLMS year={yr} tok={tok} not a zip: {head!r}")
                    with zipfile.ZipFile(zp) as zf:
                        for n in zf.namelist():
                            nl = n.lower()
                            if nl.startswith("lm_data_data_") and nl.endswith(".txt"):
                                out_p = os.path.join(olms_dir, f"lm_{yr}_{os.path.basename(n)}")
                                with zf.open(n) as src, open(out_p, "wb") as dst:
                                    shutil.copyfileobj(src, dst)
                                lm_files.append(out_p)
                            elif "ar_disbursements_genrl" in nl and nl.endswith(".txt"):
                                out_p = os.path.join(olms_dir, f"disb_{yr}_{os.path.basename(n)}")
                                with zf.open(n) as src, open(out_p, "wb") as dst:
                                    shutil.copyfileobj(src, dst)
                                disb_files.append(out_p)
                    os.unlink(zp)

                if lm_files:
                    con.execute(
                        f"CREATE OR REPLACE TEMP TABLE t_olms_lm AS SELECT * FROM read_csv('{olms_dir}/lm_*.txt', delim='|', header=true, all_varchar=true, quote='', escape='', union_by_name=true, strict_mode=false, null_padding=true, parallel=false, ignore_errors=true, normalize_names=true)"
                    )
                    results["dol_olms_lm_filings"] = _publish_csv_tbl(
                        con,
                        "dol_olms_lm_filings",
                        "t_olms_lm",
                        ["rpt_id", "f_num", "un_name"],
                        ["yr_covered", "form_type", "state"],
                        stage,
                        wm,
                    )
                if disb_files:
                    con.execute(
                        f"CREATE OR REPLACE TEMP TABLE t_olms_disb AS SELECT * FROM read_csv('{olms_dir}/disb_*.txt', delim='|', header=true, all_varchar=true, quote='', escape='', union_by_name=true, strict_mode=false, null_padding=true, parallel=false, ignore_errors=true, normalize_names=true)"
                    )
                    results["dol_olms_lm2_disbursements"] = _publish_csv_tbl(
                        con,
                        "dol_olms_lm2_disbursements",
                        "t_olms_disb",
                        ["rpt_id", "payee_name"],
                        ["disb_type", "state"],
                        stage,
                        wm,
                    )
            except Exception as exc:  # noqa: BLE001
                errors["dol_olms"] = f"{type(exc).__name__}: {exc}"
                print(f"ERROR [dol_olms]: {errors['dol_olms']}", flush=True)
            finally:
                shutil.rmtree(olms_dir, ignore_errors=True)

        # 4. NYS Unified Court System Attorney Registry (data.ny.gov eqw2-r5nb)
        if _want("ny_bar"):
            ny_cp = os.path.join(stage, "ny_attorneys.csv")
            try:
                download_socrata_soda_parallel_csv("data.ny.gov", "eqw2-r5nb", ny_cp, page_size=100_000, workers=6)
                con.execute(
                    f"CREATE OR REPLACE TEMP TABLE t_ny_atty AS SELECT * FROM read_csv('{ny_cp}', header=true, all_varchar=true, quote='\"', escape='\"', strict_mode=false, null_padding=true, ignore_errors=true, normalize_names=true, sample_size=-1)"
                )
                results["ny_attorney_registrations"] = _publish_csv_tbl(
                    con,
                    "ny_attorney_registrations",
                    "t_ny_atty",
                    ["registration_number", "last_name", "company_name"],
                    ["status", "state", "year_admitted"],
                    stage,
                    wm,
                )
            except Exception as exc:  # noqa: BLE001
                errors["ny_attorney_registrations"] = f"{type(exc).__name__}: {exc}"
                print(f"ERROR [ny_attorney_registrations]: {errors['ny_attorney_registrations']}", flush=True)
            finally:
                if os.path.exists(ny_cp):
                    os.unlink(ny_cp)

        payload = {"status": "success" if not errors else "error", "feed": FEED, "rows": sum(results.values()), "datasets": results, "errors": errors}
        post_trigger_callback(trigger_callback_url, payload)
        if errors:
            raise RuntimeError(f"legal_spend_rosters errors: {errors}")
        return payload
    finally:
        con.close()
        shutil.rmtree(stage, ignore_errors=True)


@app.function(
    secrets=MODAL_SECRETS,
    cpu=4,
    memory=16384,
    ephemeral_disk=524288,
    timeout=3600,
    retries=0,
)
def ingest_senate_lda(trigger_callback_url: str | None = None) -> dict:
    import duckdb
    import requests

    stage = tempfile.mkdtemp(prefix="senate_lda_")
    wm = utc_watermark()
    uri = ACTIVE_BASE + "senate_lda_high_value_filings/"
    rid = ledger_start(LEDGER_TABLE, FEED, "senate_lda_high_value_filings", uri)
    jp = os.path.join(stage, "lda.jsonl")
    deadline = time.monotonic() + 25 * 60
    emitted = 0

    try:
        hdrs = {"User-Agent": BROWSER_UA}
        with open(jp, "w", encoding="utf-8") as out:
            for yr in (2026, 2025):
                url: str | None = f"https://lda.gov/api/v1/filings/?filing_year={yr}&filing_amount_reported_min=100000&page_size=25"
                page = 0
                while url and time.monotonic() < deadline:
                    data = None
                    for attempt in range(5):
                        try:
                            r = requests.get(url, headers=hdrs, timeout=(15, 60))
                            if r.status_code == 429:
                                ra = int(r.headers.get("Retry-After", "10"))
                                if time.monotonic() + ra >= deadline:
                                    url = None
                                    break
                                time.sleep(min(ra, 60))
                                continue
                            r.raise_for_status()
                            data = r.json()
                            break
                        except Exception as exc:  # noqa: BLE001
                            print(f"  WARN LDA yr={yr} page={page} attempt={attempt + 1}: {exc}", flush=True)
                            time.sleep(3 * (attempt + 1))
                    if not data:
                        break
                    for f in data.get("results") or []:
                        reg = f.get("registrant") or {}
                        cli = f.get("client") or {}
                        acts = f.get("lobbying_activities") or []
                        issues = sorted({str(a.get("general_issue_code")) for a in acts if a.get("general_issue_code")})
                        lobs = sorted({
                            f"{lb.get('lobbyist', {}).get('first_name', '')} {lb.get('lobbyist', {}).get('last_name', '')}".strip()
                            for a in acts
                            for lb in (a.get("lobbyists") or [])
                            if lb.get("lobbyist")
                        })
                        descs = [str(a.get("description") or "").strip()[:300] for a in acts if a.get("description")]
                        rec = {
                            "filing_uuid": f.get("filing_uuid"),
                            "filing_year": str(f.get("filing_year") or yr),
                            "filing_type": f.get("filing_type"),
                            "filing_period": f.get("filing_period"),
                            "dt_posted": f.get("dt_posted"),
                            "income": str(f.get("income")) if f.get("income") is not None else None,
                            "expenses": str(f.get("expenses")) if f.get("expenses") is not None else None,
                            "registrant_id": str(reg.get("id")) if reg.get("id") is not None else None,
                            "registrant_name": reg.get("name"),
                            "client_id": str(cli.get("id")) if cli.get("id") is not None else None,
                            "client_name": cli.get("name"),
                            "client_state": cli.get("state"),
                            "lobbyist_names_csv": "; ".join(lobs)[:2000] or None,
                            "issue_codes_csv": ",".join(issues) or None,
                            "specific_issues_summary": " | ".join(descs)[:2000] or None,
                        }
                        out.write(json.dumps(rec, separators=(",", ":")) + "\n")
                        emitted += 1
                    page += 1
                    if page % 25 == 0:
                        print(f"[lda] yr={yr} page={page} emitted={emitted:,}", flush=True)
                    url = data.get("next")
                    time.sleep(0.5)

        if emitted == 0:
            raise RuntimeError("Zero Senate LDA filings fetched")
        con = duckdb.connect(":memory:")
        con.execute("PRAGMA threads=4;")
        try:
            rows, idxs = publish_duckdb_query_to_lance(
                con,
                f"SELECT *, '{wm}' AS snapshot_date, now() AS ingested_at FROM read_json_auto('{jp}', sample_size=-1)",
                uri,
                btree_cols=["filing_uuid", "registrant_name", "client_name"],
                bitmap_cols=["filing_year", "filing_period"],
                stage_root=stage,
            )
        finally:
            con.close()
        ledger_finish(LEDGER_TABLE, rid, feed=FEED, dataset="senate_lda_high_value_filings", dataset_uri=uri, status="success", rows_written=rows, indices_built=idxs, watermark=wm)
        payload = {"status": "success", "feed": "senate_lda", "rows": rows, "dataset": "senate_lda_high_value_filings"}
        post_trigger_callback(trigger_callback_url, payload)
        return payload
    except Exception as exc:
        err = f"{type(exc).__name__}: {exc}"
        ledger_finish(LEDGER_TABLE, rid, feed=FEED, dataset="senate_lda_high_value_filings", dataset_uri=uri, status="error", rows_written=0, indices_built=[], watermark=wm, error=err)
        post_trigger_callback(trigger_callback_url, {"status": "error", "feed": "senate_lda", "rows": 0, "error": err[:400]})
        raise
    finally:
        shutil.rmtree(stage, ignore_errors=True)
