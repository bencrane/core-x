"""Modal pipeline — EPA Superfund (SEMS), Brownfields (ACRES), 50-state LUST/UST,
and fresh Dec 2026 ECHO RCRA / ICIS-Air / Sewer Overflow refreshes.
"""

from __future__ import annotations

import os
import shutil
import tempfile
import zipfile

import modal

from core.name_norm import name_norm
from pipelines._shared.public_ingest_common import (
    ACTIVE_BASE,
    BUCKET,
    MODAL_SECRETS,
    build_ingest_image,
    download_to_file,
    fetch_arcgis_layer_jsonl,
    ledger_finish,
    ledger_start,
    post_trigger_callback,
    publish_duckdb_query_to_lance,
    s3_client,
    sql_ident,
    utc_watermark,
)

FEED = "epa_sites"
LEDGER_TABLE = "epa_site_runs"

EPA_ARCGIS = "https://services.arcgis.com/cJ9YHowT8TU7DUyn/arcgis/rest/services"
ECHO_DL_BASE = "https://echo.epa.gov/files/echodownloads"

app = modal.App("epa-sites-pipelines", image=build_ingest_image(local_packages=("pipelines.epa_sites",)))


def _load_jsonl_varchar(con, path: str, tbl: str) -> list[str]:
    con.execute(
        f"CREATE OR REPLACE TEMP TABLE _jtmp AS "
        f"SELECT * FROM read_json_auto('{path}', sample_size=-1, maximum_object_size=67108864)"
    )
    cols = [r[0] for r in con.execute("DESCRIBE _jtmp").fetchall()]
    casts = ", ".join(f"CAST({sql_ident(c)} AS VARCHAR) AS {sql_ident(c)}" for c in cols)
    con.execute(f"CREATE OR REPLACE TEMP TABLE {tbl} AS SELECT {casts} FROM _jtmp")
    con.execute("DROP TABLE IF EXISTS _jtmp")
    return cols


def _find_col(cols: list[str], *candidates: str) -> str | None:
    lower_map = {c.lower(): c for c in cols}
    for cand in candidates:
        if cand.lower() in lower_map:
            return lower_map[cand.lower()]
    return None


@app.function(
    secrets=MODAL_SECRETS,
    cpu=4,
    memory=16384,
    ephemeral_disk=524288,
    timeout=2700,
    retries=0,
)
def ingest_epa_superfund_and_brownfields(trigger_callback_url: str | None = None) -> dict:
    import duckdb

    stage = tempfile.mkdtemp(prefix="epa_sf_bf_")
    results: dict[str, int] = {}
    wm = utc_watermark()
    status = "error"
    err_msg: str | None = None

    try:
        con = duckdb.connect(":memory:")
        con.execute("PRAGMA threads=4;")

        # 1. Superfund (SEMS + NPL flag)
        ds_name = "epa_superfund_sites"
        uri = ACTIVE_BASE + ds_name + "/"
        rid = ledger_start(LEDGER_TABLE, FEED, ds_name, uri)
        try:
            sems_jsonl = os.path.join(stage, "sems.jsonl")
            npl_jsonl = os.path.join(stage, "sems_npl.jsonl")
            fetch_arcgis_layer_jsonl(f"{EPA_ARCGIS}/FRS_INTERESTS_SEMS/FeatureServer/0", sems_jsonl, workers=12)
            fetch_arcgis_layer_jsonl(f"{EPA_ARCGIS}/FRS_INTERESTS_SEMS_NPL/FeatureServer/0", npl_jsonl, workers=8)
            sems_cols = _load_jsonl_varchar(con, sems_jsonl, "sems_raw")
            npl_cols = _load_jsonl_varchar(con, npl_jsonl, "npl_raw")

            reg_col = _find_col(sems_cols, "REGISTRY_ID")
            pgm_col = _find_col(sems_cols, "PGM_SYS_ID")
            name_col = _find_col(sems_cols, "PRIMARY_NAME", "FACILITY_NAME", "SITE_NAME")
            npl_reg = _find_col(npl_cols, "REGISTRY_ID")
            npl_pgm = _find_col(npl_cols, "PGM_SYS_ID")

            if npl_pgm and pgm_col:
                npl_join = f"LEFT JOIN (SELECT DISTINCT {sql_ident(npl_pgm)} AS _k FROM npl_raw WHERE {sql_ident(npl_pgm)} IS NOT NULL) n ON s.{sql_ident(pgm_col)} = n._k"
            elif npl_reg and reg_col:
                npl_join = f"LEFT JOIN (SELECT DISTINCT {sql_ident(npl_reg)} AS _k FROM npl_raw WHERE {sql_ident(npl_reg)} IS NOT NULL) n ON s.{sql_ident(reg_col)} = n._k"
            else:
                npl_join = "LEFT JOIN (SELECT NULL::VARCHAR AS _k WHERE FALSE) n ON FALSE"

            norm_expr = name_norm(f"s.{sql_ident(name_col)}") if name_col else "NULL::VARCHAR"
            sql = f"""
                SELECT s.*,
                       CASE WHEN n._k IS NOT NULL THEN 'Y' ELSE 'N' END AS is_npl,
                       {norm_expr} AS normalized_facility_name
                FROM sems_raw s
                {npl_join}
            """
            n_rows, idxs = publish_duckdb_query_to_lance(
                con,
                sql,
                uri,
                btree_cols=["REGISTRY_ID", "PGM_SYS_ID", "normalized_facility_name", "POSTAL_CODE"],
                bitmap_cols=["STATE_CODE", "is_npl"],
                stage_root=stage,
            )
            results[ds_name] = n_rows
            ledger_finish(LEDGER_TABLE, rid, feed=FEED, dataset=ds_name, dataset_uri=uri, status="success", rows_written=n_rows, indices_built=idxs, watermark=wm)
        except Exception as exc:
            ledger_finish(LEDGER_TABLE, rid, feed=FEED, dataset=ds_name, dataset_uri=uri, status="error", rows_written=0, indices_built=[], watermark=wm, error=f"{type(exc).__name__}: {exc}")
            raise

        # 2. Brownfields (ACRES)
        ds_name = "epa_brownfield_sites"
        uri = ACTIVE_BASE + ds_name + "/"
        rid = ledger_start(LEDGER_TABLE, FEED, ds_name, uri)
        try:
            bf_jsonl = os.path.join(stage, "acres.jsonl")
            fetch_arcgis_layer_jsonl(f"{EPA_ARCGIS}/FRS_INTERESTS_ACRES/FeatureServer/0", bf_jsonl, workers=12)
            bf_cols = _load_jsonl_varchar(con, bf_jsonl, "bf_raw")
            name_col = _find_col(bf_cols, "PRIMARY_NAME", "FACILITY_NAME", "SITE_NAME")
            norm_expr = name_norm(name_col) if name_col else "NULL::VARCHAR"
            sql = f"SELECT *, {norm_expr} AS normalized_facility_name FROM bf_raw"
            n_rows, idxs = publish_duckdb_query_to_lance(
                con,
                sql,
                uri,
                btree_cols=["REGISTRY_ID", "PGM_SYS_ID", "normalized_facility_name", "POSTAL_CODE"],
                bitmap_cols=["STATE_CODE"],
                stage_root=stage,
            )
            results[ds_name] = n_rows
            ledger_finish(LEDGER_TABLE, rid, feed=FEED, dataset=ds_name, dataset_uri=uri, status="success", rows_written=n_rows, indices_built=idxs, watermark=wm)
        except Exception as exc:
            ledger_finish(LEDGER_TABLE, rid, feed=FEED, dataset=ds_name, dataset_uri=uri, status="error", rows_written=0, indices_built=[], watermark=wm, error=f"{type(exc).__name__}: {exc}")
            raise

        status = "success"
        return {"status": "success", "feed": FEED, "datasets": results}
    except Exception as exc:
        err_msg = f"{type(exc).__name__}: {exc}"
        raise
    finally:
        shutil.rmtree(stage, ignore_errors=True)
        post_trigger_callback(trigger_callback_url, {"status": status, "feed": FEED, "rows": sum(results.values()), "error": err_msg})


@app.function(
    secrets=MODAL_SECRETS,
    cpu=8,
    memory=32768,
    ephemeral_disk=524288,
    timeout=2700,
    retries=0,
)
def ingest_epa_lust_and_ust(trigger_callback_url: str | None = None) -> dict:
    import duckdb

    stage = tempfile.mkdtemp(prefix="epa_ust_")
    results: dict[str, int] = {}
    wm = utc_watermark()
    status = "error"
    err_msg: str | None = None

    specs = [
        ("epa_lust_releases", f"{EPA_ARCGIS}/UST_Finder_Feature_Layer_2/FeatureServer/1", ["LUST_ID", "Facility_ID", "normalized_facility_name", "Zip_Code"], ["State", "Status"]),
        ("epa_ust_facilities", f"{EPA_ARCGIS}/UST_Finder_Feature_Layer_2/FeatureServer/0", ["Facility_ID", "normalized_facility_name", "Zip_Code"], ["State", "Facility_Status"]),
    ]

    try:
        con = duckdb.connect(":memory:")
        con.execute("PRAGMA threads=8;")
        os.makedirs(os.path.join(stage, "spill"), exist_ok=True)
        con.execute(f"PRAGMA temp_directory='{os.path.join(stage, 'spill')}';")

        for ds_name, layer_url, btree_cols, bitmap_cols in specs:
            uri = ACTIVE_BASE + ds_name + "/"
            rid = ledger_start(LEDGER_TABLE, FEED, ds_name, uri)
            jsonl_path = os.path.join(stage, f"{ds_name}.jsonl")
            try:
                fetch_arcgis_layer_jsonl(layer_url, jsonl_path, workers=16, batch_size=1000)
                cols = _load_jsonl_varchar(con, jsonl_path, "_raw")
                name_col = _find_col(cols, "Name", "Facility_Name", "FACILITY_NAME", "Site_Name")
                norm_expr = name_norm(sql_ident(name_col)) if name_col else "NULL::VARCHAR"
                sql = f"SELECT *, {norm_expr} AS normalized_facility_name FROM _raw"
                n_rows, idxs = publish_duckdb_query_to_lance(
                    con,
                    sql,
                    uri,
                    btree_cols=btree_cols,
                    bitmap_cols=bitmap_cols,
                    stage_root=stage,
                )
                results[ds_name] = n_rows
                ledger_finish(LEDGER_TABLE, rid, feed=FEED, dataset=ds_name, dataset_uri=uri, status="success", rows_written=n_rows, indices_built=idxs, watermark=wm)
            except Exception as exc:
                ledger_finish(LEDGER_TABLE, rid, feed=FEED, dataset=ds_name, dataset_uri=uri, status="error", rows_written=0, indices_built=[], watermark=wm, error=f"{type(exc).__name__}: {exc}")
                raise
            finally:
                if os.path.exists(jsonl_path):
                    os.unlink(jsonl_path)

        status = "success"
        return {"status": "success", "feed": FEED, "datasets": results}
    except Exception as exc:
        err_msg = f"{type(exc).__name__}: {exc}"
        raise
    finally:
        shutil.rmtree(stage, ignore_errors=True)
        post_trigger_callback(trigger_callback_url, {"status": status, "feed": FEED, "rows": sum(results.values()), "error": err_msg})


def _extract_member_case_insensitive(zip_path: str, target_basename: str, out_csv: str) -> str:
    want = target_basename.lower()
    with zipfile.ZipFile(zip_path) as zf:
        match = next(
            (m for m in zf.namelist() if os.path.basename(m).lower() == want),
            None,
        )
        if not match:
            raise FileNotFoundError(f"{target_basename} not found in {zip_path}; members={zf.namelist()[:20]}")
        with zf.open(match) as src, open(out_csv, "wb") as dst:
            shutil.copyfileobj(src, dst, length=1024 * 1024)
    return match


@app.function(
    secrets=MODAL_SECRETS,
    cpu=8,
    memory=32768,
    ephemeral_disk=524288,
    timeout=2700,
    retries=0,
)
def refresh_echo_rcra_air_sewer(trigger_callback_url: str | None = None) -> dict:
    import duckdb

    stage = tempfile.mkdtemp(prefix="echo_refresh_")
    results: dict[str, int] = {}
    wm = utc_watermark()
    status = "error"
    err_msg: str | None = None

    zips = [
        "rcra_downloads.zip",
        "ICIS-AIR_downloads.zip",
        "pipeline_caa_downloads.zip",
        "pipeline_rcra_downloads.zip",
        "all_sewer_overflow_and_collection_systems_tables.zip",
    ]
    tables = [
        ("epa_rcra_violations", "rcra_downloads.zip", "RCRA_VIOLATIONS.csv", ["ID_NUMBER"], []),
        ("epa_rcra_evaluations", "rcra_downloads.zip", "RCRA_EVALUATIONS.csv", ["ID_NUMBER"], []),
        ("epa_rcra_enforcements", "rcra_downloads.zip", "RCRA_ENFORCEMENTS.csv", ["ID_NUMBER"], []),
        ("epa_icis_air_violation_history", "ICIS-AIR_downloads.zip", "ICIS-AIR_VIOLATION_HISTORY.csv", ["ACTIVITY_ID", "PGM_SYS_ID"], []),
        ("epa_sewer_overflow_bypass_event", "all_sewer_overflow_and_collection_systems_tables.zip", "sewer_overflow_bypass_event.csv", ["permit_identifier"], []),
    ]

    try:
        s3 = s3_client()
        local_zips: dict[str, str] = {}
        for zname in zips:
            zp = os.path.join(stage, zname)
            nbytes = download_to_file(f"{ECHO_DL_BASE}/{zname}", zp, timeout=(20, 600), retries=3)
            print(f"[echo] downloaded {zname} ({(nbytes or 0) / 1e6:.1f} MB) -> uploading landing/epa/{zname}", flush=True)
            s3.upload_file(zp, BUCKET, f"landing/epa/{zname}")
            local_zips[zname] = zp

        con = duckdb.connect(":memory:")
        con.execute("PRAGMA threads=8;")
        os.makedirs(os.path.join(stage, "spill"), exist_ok=True)
        con.execute(f"PRAGMA temp_directory='{os.path.join(stage, 'spill')}';")

        for ds_name, zname, member_name, btree, bitmap in tables:
            uri = ACTIVE_BASE + ds_name + "/"
            rid = ledger_start(LEDGER_TABLE, FEED, ds_name, uri)
            csv_path = os.path.join(stage, f"{ds_name}.csv")
            try:
                matched = _extract_member_case_insensitive(local_zips[zname], member_name, csv_path)
                print(f"[echo] extracted {zname}::{matched}", flush=True)
                sql = (
                    f"SELECT * FROM read_csv('{csv_path}', all_varchar=true, header=true, "
                    f"quote='\"', escape='\"', strict_mode=false, ignore_errors=true)"
                )
                n_rows, idxs = publish_duckdb_query_to_lance(
                    con,
                    sql,
                    uri,
                    btree_cols=btree,
                    bitmap_cols=bitmap,
                    stage_root=stage,
                )
                results[ds_name] = n_rows
                ledger_finish(LEDGER_TABLE, rid, feed=FEED, dataset=ds_name, dataset_uri=uri, status="success", rows_written=n_rows, indices_built=idxs, watermark=wm)
            except Exception as exc:
                ledger_finish(LEDGER_TABLE, rid, feed=FEED, dataset=ds_name, dataset_uri=uri, status="error", rows_written=0, indices_built=[], watermark=wm, error=f"{type(exc).__name__}: {exc}")
                raise
            finally:
                if os.path.exists(csv_path):
                    os.unlink(csv_path)

        status = "success"
        return {"status": "success", "feed": FEED, "zips_staged": zips, "datasets": results}
    except Exception as exc:
        err_msg = f"{type(exc).__name__}: {exc}"
        raise
    finally:
        shutil.rmtree(stage, ignore_errors=True)
        post_trigger_callback(trigger_callback_url, {"status": status, "feed": FEED, "rows": sum(results.values()), "error": err_msg})
