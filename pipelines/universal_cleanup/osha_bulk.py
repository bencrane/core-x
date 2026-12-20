"""Modal pipeline — Full DOL/OSHA enforcement bulk archive, Severe Injury Reports (SIR),
and Establishment-Specific Injury & Illness Data (ITA 300A + Case Details) for Universal Cleanup
risk underwriting & hazmat exposure signals.
"""

from __future__ import annotations

import os
import re
import shutil
import tempfile
import zipfile

import modal

from core.name_norm import name_norm
from pipelines.universal_cleanup._common import (
    ACTIVE_BASE,
    BROWSER_UA,
    MODAL_SECRETS,
    build_cleanup_image,
    download_to_file,
    ledger_finish,
    ledger_start,
    post_trigger_callback,
    publish_duckdb_query_to_lance,
    utc_watermark,
)

FEED = "osha_bulk"
LEDGER_TABLE = "osha_bulk_runs"
DOL_OSHA_BASE = "https://data.dol.gov/data-catalog/OSHA"

HAZMAT_STD_REGEX = (
    r"^(19100120|19100134|19100146|19101[0-4][0-9]{2}|19260062|19260065|19261101|19151001)"
)

app = modal.App("osha-bulk-pipelines", image=build_cleanup_image())


def _extract_all_csvs(zip_path: str, out_dir: str) -> list[str]:
    os.makedirs(out_dir, exist_ok=True)
    extracted: list[str] = []
    with zipfile.ZipFile(zip_path) as zf:
        for member in zf.namelist():
            if not member.lower().endswith(".csv"):
                continue
            target = os.path.join(out_dir, os.path.basename(member))
            with zf.open(member) as src, open(target, "wb") as dst:
                shutil.copyfileobj(src, dst, length=1024 * 1024)
            extracted.append(target)
    if not extracted:
        raise RuntimeError(f"No CSV members found in {zip_path}")
    return extracted


def _new_con(stage: str):
    import duckdb

    spill = os.path.join(stage, "spill")
    os.makedirs(spill, exist_ok=True)
    con = duckdb.connect(":memory:")
    con.execute("PRAGMA threads=8;")
    con.execute(f"PRAGMA temp_directory='{spill}';")
    return con


@app.function(
    secrets=MODAL_SECRETS,
    cpu=8,
    memory=32768,
    ephemeral_disk=524288,
    timeout=2700,
    retries=0,
)
def ingest_osha_inspections(trigger_callback_url: str | None = None) -> dict:
    ds_name = "osha_inspections"
    uri = ACTIVE_BASE + ds_name + "/"
    rid = ledger_start(LEDGER_TABLE, FEED, ds_name, uri)
    stage = tempfile.mkdtemp(prefix="osha_insp_")
    wm = utc_watermark()
    status = "error"
    err_msg: str | None = None
    rows = 0
    try:
        zp = os.path.join(stage, "OSHA_inspection.zip")
        nbytes = download_to_file(f"{DOL_OSHA_BASE}/inspection/OSHA_inspection.zip", zp, timeout=(20, 600))
        print(f"[osha] OSHA_inspection.zip ({(nbytes or 0) / 1e6:.1f} MB)", flush=True)
        csv_dir = os.path.join(stage, "csvs")
        csvs = _extract_all_csvs(zp, csv_dir)
        os.unlink(zp)
        print(f"[osha] extracted {len(csvs)} inspection CSV chunk(s)", flush=True)
        con = _new_con(stage)
        norm_expr = name_norm("ESTAB_NAME")
        sql = f"""
            SELECT *, {norm_expr} AS normalized_estab_name
            FROM read_csv('{csv_dir}/*.csv', all_varchar=true, header=true,
                          union_by_name=true, quote='"', escape='"',
                          strict_mode=false, ignore_errors=true)
        """
        rows, idxs = publish_duckdb_query_to_lance(
            con,
            sql,
            uri,
            btree_cols=["ACTIVITY_NR", "normalized_estab_name", "NAICS_CODE", "OPEN_DATE", "SITE_ZIP"],
            bitmap_cols=["SITE_STATE", "INSP_TYPE"],
            stage_root=stage,
        )
        ledger_finish(LEDGER_TABLE, rid, feed=FEED, dataset=ds_name, dataset_uri=uri, status="success", rows_written=rows, indices_built=idxs, watermark=wm)
        status = "success"
        return {"status": "success", "dataset": ds_name, "rows": rows}
    except Exception as exc:
        err_msg = f"{type(exc).__name__}: {exc}"
        ledger_finish(LEDGER_TABLE, rid, feed=FEED, dataset=ds_name, dataset_uri=uri, status="error", rows_written=0, indices_built=[], watermark=wm, error=err_msg)
        raise
    finally:
        shutil.rmtree(stage, ignore_errors=True)
        post_trigger_callback(trigger_callback_url, {"status": status, "feed": ds_name, "rows": rows, "error": err_msg})


@app.function(
    secrets=MODAL_SECRETS,
    cpu=8,
    memory=32768,
    ephemeral_disk=524288,
    timeout=2700,
    retries=0,
)
def ingest_osha_violations(trigger_callback_url: str | None = None) -> dict:
    ds_name = "osha_violations"
    uri = ACTIVE_BASE + ds_name + "/"
    rid = ledger_start(LEDGER_TABLE, FEED, ds_name, uri)
    stage = tempfile.mkdtemp(prefix="osha_viol_")
    wm = utc_watermark()
    status = "error"
    err_msg: str | None = None
    rows = 0
    try:
        zp = os.path.join(stage, "OSHA_violation.zip")
        nbytes = download_to_file(f"{DOL_OSHA_BASE}/violation/OSHA_violation.zip", zp, timeout=(20, 900))
        print(f"[osha] OSHA_violation.zip ({(nbytes or 0) / 1e6:.1f} MB)", flush=True)
        csv_dir = os.path.join(stage, "csvs")
        csvs = _extract_all_csvs(zp, csv_dir)
        os.unlink(zp)
        print(f"[osha] extracted {len(csvs)} violation CSV chunk(s)", flush=True)
        con = _new_con(stage)
        con.execute(
            f"""
            CREATE OR REPLACE TEMP VIEW _viol_raw AS
            SELECT * FROM read_csv('{csv_dir}/*.csv', all_varchar=true, header=true,
                                   union_by_name=true, quote='"', escape='"',
                                   strict_mode=false, ignore_errors=true)
            """
        )
        cols = {r[0].upper() for r in con.execute("DESCRIBE _viol_raw").fetchall()}
        hz_checks = [f"NULLIF(TRIM({c}), '') IS NOT NULL" for c in ("HAZSUB1", "HAZSUB2", "HAZSUB3") if c in cols]
        hz_sql = " OR ".join(hz_checks) if hz_checks else "FALSE"
        sql = f"""
            SELECT *,
                   CASE
                       WHEN regexp_matches(COALESCE(TRIM(STANDARD), ''), '{HAZMAT_STD_REGEX}')
                            OR {hz_sql}
                       THEN 'Y' ELSE 'N'
                   END AS is_hazmat_or_abatement_standard
            FROM _viol_raw
        """
        rows, idxs = publish_duckdb_query_to_lance(
            con,
            sql,
            uri,
            btree_cols=["ACTIVITY_NR", "STANDARD", "ISSUANCE_DATE"],
            bitmap_cols=["VIOL_TYPE", "is_hazmat_or_abatement_standard"],
            stage_root=stage,
        )
        ledger_finish(LEDGER_TABLE, rid, feed=FEED, dataset=ds_name, dataset_uri=uri, status="success", rows_written=rows, indices_built=idxs, watermark=wm)
        status = "success"
        return {"status": "success", "dataset": ds_name, "rows": rows}
    except Exception as exc:
        err_msg = f"{type(exc).__name__}: {exc}"
        ledger_finish(LEDGER_TABLE, rid, feed=FEED, dataset=ds_name, dataset_uri=uri, status="error", rows_written=0, indices_built=[], watermark=wm, error=err_msg)
        raise
    finally:
        shutil.rmtree(stage, ignore_errors=True)
        post_trigger_callback(trigger_callback_url, {"status": status, "feed": ds_name, "rows": rows, "error": err_msg})


@app.function(
    secrets=MODAL_SECRETS,
    cpu=8,
    memory=32768,
    ephemeral_disk=524288,
    timeout=2700,
    retries=0,
)
def ingest_osha_accidents(trigger_callback_url: str | None = None) -> dict:
    stage = tempfile.mkdtemp(prefix="osha_acc_")
    wm = utc_watermark()
    results: dict[str, int] = {}
    status = "error"
    err_msg: str | None = None
    try:
        con = _new_con(stage)

        # 1. Accidents + full abstract text join
        ds_name = "osha_accidents"
        uri = ACTIVE_BASE + ds_name + "/"
        rid = ledger_start(LEDGER_TABLE, FEED, ds_name, uri)
        try:
            z_acc = os.path.join(stage, "OSHA_accident.zip")
            z_abs = os.path.join(stage, "OSHA_accident_abstract.zip")
            download_to_file(f"{DOL_OSHA_BASE}/accident/OSHA_accident.zip", z_acc, timeout=(20, 300))
            download_to_file(f"{DOL_OSHA_BASE}/accident_abstract/OSHA_accident_abstract.zip", z_abs, timeout=(20, 300))
            acc_dir = os.path.join(stage, "acc_csvs")
            abs_dir = os.path.join(stage, "abs_csvs")
            _extract_all_csvs(z_acc, acc_dir)
            _extract_all_csvs(z_abs, abs_dir)
            sql = f"""
                WITH abs_agg AS (
                    SELECT SUMMARY_NR,
                           string_agg(COALESCE(ABSTRACT_TEXT, ''), ' ' ORDER BY TRY_CAST(LINE_NR AS INT)) AS full_abstract_text
                    FROM read_csv('{abs_dir}/*.csv', all_varchar=true, header=true,
                                  union_by_name=true, quote='"', escape='"',
                                  strict_mode=false, ignore_errors=true)
                    GROUP BY SUMMARY_NR
                )
                SELECT a.*,
                       COALESCE(NULLIF(TRIM(ab.full_abstract_text), ''), a.ABSTRACT_TEXT) AS narrative_text
                FROM read_csv('{acc_dir}/*.csv', all_varchar=true, header=true,
                              union_by_name=true, quote='"', escape='"',
                              strict_mode=false, ignore_errors=true) a
                LEFT JOIN abs_agg ab ON a.SUMMARY_NR = ab.SUMMARY_NR
            """
            rows, idxs = publish_duckdb_query_to_lance(
                con,
                sql,
                uri,
                btree_cols=["SUMMARY_NR", "EVENT_DATE"],
                bitmap_cols=["FATALITY", "STATE_FLAG"],
                stage_root=stage,
            )
            results[ds_name] = rows
            ledger_finish(LEDGER_TABLE, rid, feed=FEED, dataset=ds_name, dataset_uri=uri, status="success", rows_written=rows, indices_built=idxs, watermark=wm)
        except Exception as exc:
            ledger_finish(LEDGER_TABLE, rid, feed=FEED, dataset=ds_name, dataset_uri=uri, status="error", rows_written=0, indices_built=[], watermark=wm, error=f"{type(exc).__name__}: {exc}")
            raise

        # 2. Accident injuries
        ds_name = "osha_accident_injuries"
        uri = ACTIVE_BASE + ds_name + "/"
        rid = ledger_start(LEDGER_TABLE, FEED, ds_name, uri)
        try:
            z_inj = os.path.join(stage, "OSHA_accident_injury.zip")
            download_to_file(f"{DOL_OSHA_BASE}/accident_injury/OSHA_accident_injury.zip", z_inj, timeout=(20, 300))
            inj_dir = os.path.join(stage, "inj_csvs")
            _extract_all_csvs(z_inj, inj_dir)
            sql = f"""
                SELECT * FROM read_csv('{inj_dir}/*.csv', all_varchar=true, header=true,
                                       union_by_name=true, quote='"', escape='"',
                                       strict_mode=false, ignore_errors=true)
            """
            rows, idxs = publish_duckdb_query_to_lance(
                con,
                sql,
                uri,
                btree_cols=["SUMMARY_NR", "REL_INSP_NR", "HAZSUB"],
                stage_root=stage,
            )
            results[ds_name] = rows
            ledger_finish(LEDGER_TABLE, rid, feed=FEED, dataset=ds_name, dataset_uri=uri, status="success", rows_written=rows, indices_built=idxs, watermark=wm)
        except Exception as exc:
            ledger_finish(LEDGER_TABLE, rid, feed=FEED, dataset=ds_name, dataset_uri=uri, status="error", rows_written=0, indices_built=[], watermark=wm, error=f"{type(exc).__name__}: {exc}")
            raise

        status = "success"
        return {"status": "success", "datasets": results}
    except Exception as exc:
        err_msg = f"{type(exc).__name__}: {exc}"
        raise
    finally:
        shutil.rmtree(stage, ignore_errors=True)
        post_trigger_callback(trigger_callback_url, {"status": status, "feed": "osha_accidents", "rows": sum(results.values()), "error": err_msg})


@app.function(
    secrets=MODAL_SECRETS,
    cpu=4,
    memory=16384,
    ephemeral_disk=524288,
    timeout=1800,
    retries=0,
)
def ingest_osha_sir(trigger_callback_url: str | None = None) -> dict:
    import requests

    ds_name = "osha_severe_injury_reports"
    uri = ACTIVE_BASE + ds_name + "/"
    rid = ledger_start(LEDGER_TABLE, FEED, ds_name, uri)
    stage = tempfile.mkdtemp(prefix="osha_sir_")
    wm = utc_watermark()
    status = "error"
    err_msg: str | None = None
    rows = 0
    try:
        page_url = "https://www.osha.gov/severe-injury-reports"
        resp = requests.get(page_url, headers={"User-Agent": BROWSER_UA}, timeout=(15, 60))
        resp.raise_for_status()
        html = resp.text
        m_jq = re.search(r"jQuery\(['\"]#downloadDataset['\"]\)\.attr\(['\"]href['\"]\s*,\s*['\"]([^'\"]+\.zip)['\"]\)", html)
        m_href = re.search(r'href=["\']([^"\']+\.zip)["\'][^>]*id=["\']downloadDataset["\']', html)
        rel_url = (m_jq or m_href).group(1) if (m_jq or m_href) else "/sites/default/files/January2015toDecember2025.zip"
        zip_url = rel_url if rel_url.startswith("http") else f"https://www.osha.gov{rel_url}"
        wm = os.path.basename(zip_url).replace(".zip", "")
        print(f"[osha_sir] discovered {zip_url}", flush=True)

        zp = os.path.join(stage, "sir.zip")
        download_to_file(zip_url, zp, headers={"Referer": page_url}, timeout=(15, 300))
        csv_dir = os.path.join(stage, "csvs")
        _extract_all_csvs(zp, csv_dir)
        con = _new_con(stage)
        norm_expr = name_norm('"Employer"')
        sql = f"""
            SELECT *, {norm_expr} AS normalized_employer_name
            FROM read_csv('{csv_dir}/*.csv', all_varchar=true, header=true,
                          union_by_name=true, quote='"', escape='"',
                          strict_mode=false, ignore_errors=true)
        """
        rows, idxs = publish_duckdb_query_to_lance(
            con,
            sql,
            uri,
            btree_cols=["ID", "normalized_employer_name", "EventDate", "Zip"],
            bitmap_cols=["State"],
            stage_root=stage,
        )
        ledger_finish(LEDGER_TABLE, rid, feed=FEED, dataset=ds_name, dataset_uri=uri, status="success", rows_written=rows, indices_built=idxs, watermark=wm)
        status = "success"
        return {"status": "success", "dataset": ds_name, "rows": rows, "source_zip": zip_url}
    except Exception as exc:
        err_msg = f"{type(exc).__name__}: {exc}"
        ledger_finish(LEDGER_TABLE, rid, feed=FEED, dataset=ds_name, dataset_uri=uri, status="error", rows_written=0, indices_built=[], watermark=wm, error=err_msg)
        raise
    finally:
        shutil.rmtree(stage, ignore_errors=True)
        post_trigger_callback(trigger_callback_url, {"status": status, "feed": ds_name, "rows": rows, "error": err_msg})


@app.function(
    secrets=MODAL_SECRETS,
    cpu=8,
    memory=32768,
    ephemeral_disk=524288,
    timeout=2700,
    retries=0,
)
def ingest_osha_ita(trigger_callback_url: str | None = None) -> dict:
    stage = tempfile.mkdtemp(prefix="osha_ita_")
    wm = utc_watermark()
    referer = {"Referer": "https://www.osha.gov/Establishment-Specific-Injury-and-Illness-Data"}
    results: dict[str, int] = {}
    status = "error"
    err_msg: str | None = None
    try:
        con = _new_con(stage)

        # 1. ITA 300A Summary (2024 + 2025/2026) with computed TRIR & DART rates for underwriting
        ds_name = "osha_ita_300a_summaries"
        uri = ACTIVE_BASE + ds_name + "/"
        rid = ledger_start(LEDGER_TABLE, FEED, ds_name, uri)
        try:
            z24 = os.path.join(stage, "ita_300a_2024.zip")
            c25 = os.path.join(stage, "ita_300a_2025.csv")
            download_to_file(
                "https://www.osha.gov/sites/default/files/ITA_300A_Summary_Data_2024_through_12-31-2025.zip",
                z24,
                headers=referer,
                timeout=(15, 300),
            )
            download_to_file(
                "https://www.osha.gov/sites/default/largefiles/ITA_300A_Summary_Data_2025_through_08-31-2026.csv",
                c25,
                headers=referer,
                timeout=(15, 300),
            )
            dir_300a = os.path.join(stage, "s300a")
            _extract_all_csvs(z24, dir_300a)
            shutil.move(c25, os.path.join(dir_300a, "ita_300a_2025.csv"))

            norm_co = name_norm("COALESCE(NULLIF(TRIM(company_name), ''), establishment_name)")
            sql = f"""
                SELECT *,
                       {norm_co} AS normalized_company_name,
                       CAST(ROUND(
                           (COALESCE(TRY_CAST(total_dafw_cases AS DOUBLE), 0)
                            + COALESCE(TRY_CAST(total_djtr_cases AS DOUBLE), 0)
                            + COALESCE(TRY_CAST(total_other_cases AS DOUBLE), 0))
                           * 200000.0 / NULLIF(TRY_CAST(total_hours_worked AS DOUBLE), 0),
                           2
                       ) AS VARCHAR) AS trir,
                       CAST(ROUND(
                           (COALESCE(TRY_CAST(total_dafw_cases AS DOUBLE), 0)
                            + COALESCE(TRY_CAST(total_djtr_cases AS DOUBLE), 0))
                           * 200000.0 / NULLIF(TRY_CAST(total_hours_worked AS DOUBLE), 0),
                           2
                       ) AS VARCHAR) AS dart_rate
                FROM read_csv('{dir_300a}/*.csv', all_varchar=true, header=true,
                              union_by_name=true, quote='"', escape='"',
                              strict_mode=false, ignore_errors=true)
            """
            rows, idxs = publish_duckdb_query_to_lance(
                con,
                sql,
                uri,
                btree_cols=["ein", "normalized_company_name", "establishment_ID", "naics_code", "zip_code"],
                bitmap_cols=["state", "year_filing_for"],
                stage_root=stage,
            )
            results[ds_name] = rows
            ledger_finish(LEDGER_TABLE, rid, feed=FEED, dataset=ds_name, dataset_uri=uri, status="success", rows_written=rows, indices_built=idxs, watermark="2024-2026-08-31")
        except Exception as exc:
            ledger_finish(LEDGER_TABLE, rid, feed=FEED, dataset=ds_name, dataset_uri=uri, status="error", rows_written=0, indices_built=[], watermark=wm, error=f"{type(exc).__name__}: {exc}")
            raise

        # 2. ITA Case Detail (2025 through 2026-08-31)
        ds_name = "osha_ita_case_details"
        uri = ACTIVE_BASE + ds_name + "/"
        rid = ledger_start(LEDGER_TABLE, FEED, ds_name, uri)
        try:
            cd_csv = os.path.join(stage, "ita_case_2025.csv")
            download_to_file(
                "https://www.osha.gov/sites/default/largefiles/ITA_Case_Detail_Data_2025_through_08-31-2026.csv",
                cd_csv,
                headers=referer,
                timeout=(15, 600),
            )
            norm_co = name_norm("COALESCE(NULLIF(TRIM(company_name), ''), establishment_name)")
            sql = f"""
                SELECT *, {norm_co} AS normalized_company_name
                FROM read_csv('{cd_csv}', all_varchar=true, header=true,
                              quote='"', escape='"', strict_mode=false, ignore_errors=true)
            """
            rows, idxs = publish_duckdb_query_to_lance(
                con,
                sql,
                uri,
                btree_cols=["ein", "normalized_company_name", "establishment_ID", "naics_code"],
                bitmap_cols=["state"],
                stage_root=stage,
            )
            results[ds_name] = rows
            ledger_finish(LEDGER_TABLE, rid, feed=FEED, dataset=ds_name, dataset_uri=uri, status="success", rows_written=rows, indices_built=idxs, watermark="2025-2026-08-31")
        except Exception as exc:
            ledger_finish(LEDGER_TABLE, rid, feed=FEED, dataset=ds_name, dataset_uri=uri, status="error", rows_written=0, indices_built=[], watermark=wm, error=f"{type(exc).__name__}: {exc}")
            raise

        status = "success"
        return {"status": "success", "datasets": results}
    except Exception as exc:
        err_msg = f"{type(exc).__name__}: {exc}"
        raise
    finally:
        shutil.rmtree(stage, ignore_errors=True)
        post_trigger_callback(trigger_callback_url, {"status": status, "feed": "osha_ita", "rows": sum(results.values()), "error": err_msg})


@app.function(secrets=MODAL_SECRETS, timeout=2700, retries=0)
def refresh_all(trigger_callback_url: str | None = None) -> dict:
    handles = [
        ("inspections", ingest_osha_inspections.spawn()),
        ("violations", ingest_osha_violations.spawn()),
        ("accidents", ingest_osha_accidents.spawn()),
        ("sir", ingest_osha_sir.spawn()),
        ("ita", ingest_osha_ita.spawn()),
    ]
    out = {}
    for name, h in handles:
        out[name] = h.get()
    post_trigger_callback(trigger_callback_url, {"status": "success", "feed": FEED, "rows": 0})
    return out
