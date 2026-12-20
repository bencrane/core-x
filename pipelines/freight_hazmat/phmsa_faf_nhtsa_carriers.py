"""PHMSA hazmat incidents, CFS hazmat shipments, FHWA FAF5 flows, NHTSA recalls & TX fuel transporters.

Modal app: ``freight-hazmat-pipelines`` (ledger: ``ops.freight_hazmat_runs``).
Outputs (Gen-3 Lance v2.1 on Cloudflare R2):
  - ``s3://data-sink/active/phmsa_hazmat_incidents/``
  - ``s3://data-sink/active/cfs_hazmat_shipments/``
  - ``s3://data-sink/active/fhwa_faf5_freight_flows/``
  - ``s3://data-sink/active/nhtsa_safety_recalls/``
  - ``s3://data-sink/active/tx_motor_fuel_transporters/``
"""

from __future__ import annotations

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
    download_socrata_soda_parallel_csv,
    download_to_file,
    ledger_finish,
    ledger_start,
    post_trigger_callback,
    publish_duckdb_query_to_lance,
    sql_ident,
    utc_watermark,
)

FEED = "freight_hazmat"
LEDGER_TABLE = "freight_hazmat_runs"

NHTSA_RCL_COLS = [
    "record_id", "campno", "maketxt", "modeltxt", "yeartxt", "mfgcampno",
    "compname", "mfgname", "bgman", "endman", "rcltypecd", "potaff", "odate",
    "influenced_by", "mfgtxt", "rcdate", "datea", "rpno", "fmvss",
    "desc_defect", "conequence_defect", "corrective_action", "notes",
    "rcl_cmpt_id", "mfr_comp_desc", "mfr_comp_ptno", "do_not_drive",
]

image = build_ingest_image(local_packages=("pipelines.freight_hazmat",))
app = modal.App("freight-hazmat-pipelines", image=image)


def _snake(name: str) -> str:
    s = re.sub(r"[^0-9a-z]+", "_", str(name).strip().lower())
    return re.sub(r"_+", "_", s).strip("_") or "col"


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

    stage = tempfile.mkdtemp(prefix="freight_hazmat_")
    wm = utc_watermark()
    con = duckdb.connect(":memory:")
    con.execute("PRAGMA threads=8;")
    con.execute(f"PRAGMA temp_directory='{stage}';")
    results: dict[str, int] = {}
    errors: dict[str, str] = {}

    try:
        # 1. PHMSA Form 5800.1 Hazmat Incident Reports (Data Liberation Project GitHub mirror)
        if not _want("phmsa"):
            pass
        else:
          ds = "phmsa_hazmat_incidents"
          uri = ACTIVE_BASE + ds + "/"
          rid = ledger_start(LEDGER_TABLE, FEED, ds, uri)
          zp = os.path.join(stage, "phmsa.zip")
          ph_dir = os.path.join(stage, "phmsa_csvs")
          try:
            download_to_file(
                "https://codeload.github.com/data-liberation-project/phmsa-hazmat-incident-reports/zip/refs/heads/main",
                zp,
                timeout=(20, 600),
            )
            os.makedirs(ph_dir, exist_ok=True)
            csv_paths: list[str] = []
            with zipfile.ZipFile(zp) as zf:
                for name in zf.namelist():
                    if "/data/fetched/" in name and name.lower().endswith(".csv"):
                        out_p = os.path.join(ph_dir, os.path.basename(name))
                        with zf.open(name) as src, open(out_p, "wb") as dst:
                            shutil.copyfileobj(src, dst)
                        csv_paths.append(out_p)
            os.unlink(zp)
            if not csv_paths:
                raise RuntimeError("No CSVs found under data/fetched/ in PHMSA mirror ZIP")
            glob_p = os.path.join(ph_dir, "*.csv")
            con.execute(
                f"""
                CREATE OR REPLACE TEMP TABLE t_phmsa AS
                SELECT * FROM read_csv(
                    '{glob_p}',
                    header=true,
                    all_varchar=true,
                    union_by_name=true,
                    strict_mode=false,
                    null_padding=true,
                    parallel=false,
                    ignore_errors=true,
                    normalize_names=true,
                    filename=true
                )
                """
            )
            cols = [r[0] for r in con.execute("DESCRIBE t_phmsa").fetchall()]
            dot_candidates = [c for c in cols if "dot" in c.lower() and ("num" in c.lower() or "carrier" in c.lower() or "id" in c.lower())]
            dot_src = dot_candidates[0] if dot_candidates else ("carrier_id" if "carrier_id" in cols else None)
            dot_expr = (
                f"CASE WHEN TRY_CAST({sql_ident(dot_src)} AS BIGINT) > 0 THEN CAST(TRY_CAST({sql_ident(dot_src)} AS BIGINT) AS VARCHAR) END AS carrier_dot, "
                if dot_src else "NULL::VARCHAR AS carrier_dot, "
            )
            proj = ", ".join(f"NULLIF(TRIM(CAST({sql_ident(c)} AS VARCHAR)), '') AS {sql_ident(_snake(c))}" for c in cols)
            rows, idxs = publish_duckdb_query_to_lance(
                con,
                f"SELECT {dot_expr}{proj}, '{wm}' AS snapshot_date, now() AS ingested_at FROM t_phmsa",
                uri,
                btree_cols=["report_number", "carrier_dot", "date_of_incident"],
                bitmap_cols=["mode_of_transportation", "incident_state"],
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
            shutil.rmtree(ph_dir, ignore_errors=True)

        # 2. DOT CFS Hazmat Shipments (data.transportation.gov dkgi-gbeh)
        if not _want("cfs"):
            pass
        else:
          ds = "cfs_hazmat_shipments"
          uri = ACTIVE_BASE + ds + "/"
          rid = ledger_start(LEDGER_TABLE, FEED, ds, uri)
          cp = os.path.join(stage, f"{ds}.csv")
          try:
            download_socrata_soda_parallel_csv("data.transportation.gov", "dkgi-gbeh", cp, page_size=50_000, workers=4)
            con.execute(f"CREATE OR REPLACE TEMP TABLE t_cfs AS SELECT * FROM read_csv('{cp}', header=true, all_varchar=true, normalize_names=true, strict_mode=false, null_padding=true, ignore_errors=true)")
            cols = [r[0] for r in con.execute("DESCRIBE t_cfs").fetchall()]
            proj = ", ".join(f"NULLIF(TRIM(CAST({sql_ident(c)} AS VARCHAR)), '') AS {sql_ident(_snake(c))}" for c in cols)
            rows, idxs = publish_duckdb_query_to_lance(
                con,
                f"SELECT {proj}, '{wm}' AS snapshot_date, now() AS ingested_at FROM t_cfs",
                uri,
                btree_cols=["geo_id", "ddestgeo", "naics"],
                bitmap_cols=["st", "geotype"],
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
            if os.path.exists(cp):
                os.unlink(cp)

        # 3. FHWA FAF5 Freight Flows (2018-2024 OD flows)
        if not _want("faf5"):
            pass
        else:
          ds = "fhwa_faf5_freight_flows"
          uri = ACTIVE_BASE + ds + "/"
          rid = ledger_start(LEDGER_TABLE, FEED, ds, uri)
          zp = os.path.join(stage, "faf5.zip")
          cp = os.path.join(stage, "faf5.csv")
          try:
            try:
                download_to_file("https://faf.ornl.gov/faf5/Data/Download_Files/FAF5.7.1_2018-2024.zip", zp, timeout=(20, 600))
            except Exception:  # noqa: BLE001
                download_to_file("https://faf.ornl.gov/faf5/Data/Download_Files/FAF5.7.1.zip", zp, timeout=(20, 600))
            with zipfile.ZipFile(zp) as zf:
                target = next(n for n in zf.namelist() if n.lower().endswith(".csv") and "metadata" not in n.lower())
                with zf.open(target) as src, open(cp, "wb") as dst:
                    shutil.copyfileobj(src, dst)
            os.unlink(zp)
            con.execute(f"CREATE OR REPLACE TEMP TABLE t_faf5 AS SELECT * FROM read_csv('{cp}', header=true, all_varchar=true, normalize_names=true, strict_mode=false, null_padding=true, ignore_errors=true)")
            cols = [r[0] for r in con.execute("DESCRIBE t_faf5").fetchall()]
            proj = ", ".join(f"NULLIF(TRIM(CAST({sql_ident(c)} AS VARCHAR)), '') AS {sql_ident(_snake(c))}" for c in cols)
            rows, idxs = publish_duckdb_query_to_lance(
                con,
                f"SELECT {proj}, '{wm}' AS snapshot_date, now() AS ingested_at FROM t_faf5",
                uri,
                btree_cols=["dms_orig", "dms_dest", "sctg2"],
                bitmap_cols=["dms_mode", "trade_type"],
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

        # 4. NHTSA Safety Recalls (FLAT_RCL_POST_2010.zip — headerless tab-delimited, 27 cols)
        if not _want("nhtsa"):
            pass
        else:
          ds = "nhtsa_safety_recalls"
          uri = ACTIVE_BASE + ds + "/"
          rid = ledger_start(LEDGER_TABLE, FEED, ds, uri)
          zp = os.path.join(stage, "rcl.zip")
          tp = os.path.join(stage, "rcl.txt")
          try:
            download_to_file("https://static.nhtsa.gov/odi/ffdd/rcl/FLAT_RCL_POST_2010.zip", zp, timeout=(20, 300))
            with zipfile.ZipFile(zp) as zf:
                target = next(n for n in zf.namelist() if n.lower().endswith(".txt"))
                with zf.open(target) as src, open(tp, "wb") as dst:
                    shutil.copyfileobj(src, dst)
            os.unlink(zp)
            con.execute(
                f"CREATE OR REPLACE TEMP TABLE t_rcl AS SELECT * FROM read_csv('{tp}', delim='\\t', header=false, all_varchar=true, quote='', escape='', null_padding=true, strict_mode=false, ignore_errors=true, sample_size=-1)"
            )
            raw_cols = [r[0] for r in con.execute("DESCRIBE t_rcl").fetchall()]
            proj_parts = []
            for idx, rc in enumerate(raw_cols):
                cname = NHTSA_RCL_COLS[idx] if idx < len(NHTSA_RCL_COLS) else f"extra_{idx}"
                proj_parts.append(f"NULLIF(TRIM(CAST({sql_ident(rc)} AS VARCHAR)), '') AS {sql_ident(cname)}")
            rows, idxs = publish_duckdb_query_to_lance(
                con,
                f"SELECT {', '.join(proj_parts)}, '{wm}' AS snapshot_date, now() AS ingested_at FROM t_rcl",
                uri,
                btree_cols=["campno", "maketxt", "mfgname"],
                bitmap_cols=["rcltypecd", "yeartxt"],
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
            for p in (zp, tp):
                if os.path.exists(p):
                    os.unlink(p)

        # 5. Texas Motor Fuel Transporters (data.texas.gov jy3w-jm2u)
        if not _want("tx_fuel"):
            pass
        else:
          ds = "tx_motor_fuel_transporters"
          uri = ACTIVE_BASE + ds + "/"
          rid = ledger_start(LEDGER_TABLE, FEED, ds, uri)
          cp = os.path.join(stage, f"{ds}.csv")
          try:
            download_socrata_soda_parallel_csv("data.texas.gov", "jy3w-jm2u", cp, page_size=50_000, workers=2)
            con.execute(f"CREATE OR REPLACE TEMP TABLE t_txfuel AS SELECT * FROM read_csv('{cp}', header=true, all_varchar=true, normalize_names=true, strict_mode=false, null_padding=true, ignore_errors=true)")
            cols = [r[0] for r in con.execute("DESCRIBE t_txfuel").fetchall()]
            proj = ", ".join(f"NULLIF(TRIM(CAST({sql_ident(c)} AS VARCHAR)), '') AS {sql_ident(_snake(c))}" for c in cols)
            rows, idxs = publish_duckdb_query_to_lance(
                con,
                f"SELECT {proj}, '{wm}' AS snapshot_date, now() AS ingested_at FROM t_txfuel",
                uri,
                btree_cols=["taxpayer_number", "taxpayer_name"],
                bitmap_cols=["state", "permit_type"],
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
            if os.path.exists(cp):
                os.unlink(cp)

        payload = {"status": "success" if not errors else "error", "feed": FEED, "rows": sum(results.values()), "datasets": results, "errors": errors}
        post_trigger_callback(trigger_callback_url, payload)
        if errors:
            raise RuntimeError(f"freight_hazmat errors: {errors}")
        return payload
    finally:
        con.close()
        shutil.rmtree(stage, ignore_errors=True)
