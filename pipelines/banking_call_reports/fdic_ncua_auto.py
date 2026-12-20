"""Automated FDIC BankFind API & NCUA Quarterly Call Report ingestion (Gen-3 Lance v2.1).

Upgrades ``fdic_bankfind`` and ``ncua_credit_unions`` from manual landing drops to automated
``self_download`` and adds full NCUA Call Report financial tables.

Modal app: ``banking-call-reports-pipelines``
Ledgers:
  - ``ops.fdic_runs`` (existing schema — promotes ``fdic_bankfind`` to CURRENT)
  - ``ops.ncua_runs`` (existing schema — promotes ``ncua_credit_unions`` to CURRENT)
  - ``ops.banking_cre_runs`` (NCUA FS220 / FS220A / account descriptions)
"""

from __future__ import annotations

import datetime as dt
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
    download_to_file,
    ledger_finish,
    ledger_start,
    post_trigger_callback,
    publish_duckdb_query_to_lance,
    sql_ident,
    utc_watermark,
)

FEED = "banking_call_reports"
EXTRA_LEDGER = "banking_cre_runs"
FDIC_BASE = "https://banks.data.fdic.gov/api"

image = build_ingest_image(local_packages=("pipelines.banking_call_reports",))
app = modal.App("banking-call-reports-pipelines", image=image)


def _snake(name: str) -> str:
    s = re.sub(r"[^0-9a-z]+", "_", str(name).strip().lower())
    return re.sub(r"_+", "_", s).strip("_") or "col"


def _record_existing_ledger(table: str, dataset: str, uri: str, source_file: str, as_of: str, rows: int, idxs: list[str], status: str, started_at: dt.datetime, error: str | None = None) -> None:
    import psycopg

    dsn = os.environ.get("HQX_DB_URL_POOLED") or os.environ.get("HQX_DB_URL")
    if not dsn:
        return
    try:
        with psycopg.connect(dsn) as conn, conn.cursor() as cur:
            cur.execute(
                f"""
                INSERT INTO ops.{table}
                    (dataset, dataset_uri, source_file, as_of, rows_processed, rejected_rows,
                     indexes_built, status, error, started_at, completed_at, recorded_at)
                VALUES (%s, %s, %s, %s::date, %s, 0, %s, %s, %s, %s, now(), now())
                """,
                (dataset, uri, source_file, as_of, int(rows), idxs, status, (error or "")[:2000] or None, started_at),
            )
            conn.commit()
    except Exception as exc:  # noqa: BLE001
        print(f"WARN: ledger write ops.{table} ({dataset}) failed: {exc}", flush=True)


def _download_fdic_endpoint_csv(endpoint: str, dest: str, *, filters: str | None = None, sort_by: str | None = None) -> int:
    import requests

    os.makedirs(os.path.dirname(dest) or ".", exist_ok=True)
    limit = 10_000
    offset = 0
    total_rows = 0
    wrote_header = False
    hdrs = {"User-Agent": BROWSER_UA}

    with open(dest, "wb") as out:
        while True:
            params: dict[str, str] = {"format": "csv", "limit": str(limit), "offset": str(offset)}
            if filters:
                params["filters"] = filters
            if sort_by:
                params["sort_by"] = sort_by
                params["sort_order"] = "ASC"
            raw: bytes | None = None
            last_exc: Exception | None = None
            for attempt in range(4):
                try:
                    r = requests.get(f"{FDIC_BASE}/{endpoint}", params=params, headers=hdrs, timeout=(15, 180))
                    r.raise_for_status()
                    raw = r.content
                    break
                except Exception as exc:  # noqa: BLE001
                    last_exc = exc
                    time.sleep(3 * (attempt + 1))
            if raw is None:
                raise RuntimeError(f"FDIC API failed {endpoint} offset={offset}: {last_exc}")
            lines = raw.splitlines(keepends=True)
            if not lines or len(lines) <= 1:
                break
            data_lines = lines[1:] if wrote_header else lines
            out.writelines(data_lines)
            wrote_header = True
            batch_n = len(lines) - 1
            total_rows += batch_n
            if total_rows % 50_000 == 0 or batch_n < limit:
                print(f"  [fdic] {endpoint}: {total_rows:,} rows downloaded", flush=True)
            if batch_n < limit:
                break
            offset += limit
    return total_rows


@app.function(
    secrets=MODAL_SECRETS,
    cpu=8,
    memory=32768,
    ephemeral_disk=524288,
    timeout=3600,
    retries=0,
)
def ingest_fdic_api(trigger_callback_url: str | None = None) -> dict:
    import duckdb
    import requests

    stage = tempfile.mkdtemp(prefix="fdic_api_")
    as_of = utc_watermark()
    con = duckdb.connect(":memory:")
    con.execute("PRAGMA threads=8;")
    con.execute(f"PRAGMA temp_directory='{stage}';")
    results: dict[str, int] = {}

    try:
        # Resolve latest SOD year dynamically
        sod_meta = requests.get(f"{FDIC_BASE}/sod", params={"format": "json", "limit": "1", "sort_by": "YEAR", "sort_order": "DESC"}, headers={"User-Agent": BROWSER_UA}, timeout=(15, 60)).json()
        sod_year = str(sod_meta["data"][0]["data"]["YEAR"]) if sod_meta.get("data") else str(dt.datetime.now(dt.timezone.utc).year - 1)
        print(f"[fdic] latest SOD year={sod_year}", flush=True)

        jobs = [
            ("institutions", "institutions", "fdic_institutions", None, "CERT", ["cert", "name"], ["active", "bkclass", "stalp", "specgrp"]),
            ("financial", "financials", "fdic_financial", "REPDTE:[20230331 TO 20991231]", "CERT", ["cert", "repdte"], ["stalp", "bkclass", "active"]),
            ("locations", "locations", "fdic_locations", None, "UNINUM", ["uninum", "cert"], ["stalp", "bkclass", "servtype", "mainoff"]),
            ("sod", "sod", "fdic_sod", f"YEAR:{sod_year}", "UNINUMBR", ["uninumbr", "cert"], ["year", "stalpbr", "bkclass"]),
            ("structure_changes", "history", "fdic_structure_changes", 'PROCDATE:["2020-01-01" TO "2099-12-31"]', "TRANSNUM", ["cert", "transnum"], ["changecode", "pstalp", "class"]),
            ("failures", "failures", "fdic_failures", None, "CERT", ["cert", "faildate"], ["pstalp", "chclass", "restype"]),
        ]

        for ledger_ds, ep, active_dir, flt, sort_col, btree, bitmap in jobs:
            t0 = dt.datetime.now(dt.timezone.utc)
            uri = ACTIVE_BASE + active_dir + "/"
            cp = os.path.join(stage, f"{ledger_ds}.csv")
            try:
                _download_fdic_endpoint_csv(ep, cp, filters=flt, sort_by=sort_col)
                con.execute(
                    f"CREATE OR REPLACE TEMP TABLE t_{ledger_ds} AS SELECT * FROM read_csv('{cp}', header=true, all_varchar=true, quote='\"', escape='\"', strict_mode=false, null_padding=true, ignore_errors=true, sample_size=-1)"
                )
                cols = [r[0] for r in con.execute(f"DESCRIBE t_{ledger_ds}").fetchall()]
                proj = ", ".join(f"NULLIF(TRIM(CAST({sql_ident(c)} AS VARCHAR)), '') AS {sql_ident(_snake(c))}" for c in cols)
                rows, idxs = publish_duckdb_query_to_lance(
                    con,
                    f"SELECT {proj}, 'fdic_api:{ep}' AS source_file, '{as_of}' AS snapshot_date, now() AS ingested_at FROM t_{ledger_ds}",
                    uri,
                    btree_cols=btree,
                    bitmap_cols=bitmap,
                    stage_root=stage,
                )
                results[ledger_ds] = rows
                _record_existing_ledger("fdic_runs", ledger_ds, uri, f"fdic_api:{ep}", as_of, rows, idxs, "success", t0)
            except Exception as exc:
                _record_existing_ledger("fdic_runs", ledger_ds, uri, f"fdic_api:{ep}", as_of, 0, [], "error", t0, error=f"{type(exc).__name__}: {exc}")
                raise
            finally:
                if os.path.exists(cp):
                    os.unlink(cp)

        total = sum(results.values())
        payload = {"status": "success", "feed": "fdic_bankfind", "rows": total, "datasets": results}
        post_trigger_callback(trigger_callback_url, payload)
        return payload
    except Exception as exc:
        post_trigger_callback(trigger_callback_url, {"status": "error", "feed": "fdic_bankfind", "rows": 0, "error": f"{type(exc).__name__}: {exc}"[:400]})
        raise
    finally:
        con.close()
        shutil.rmtree(stage, ignore_errors=True)


def _resolve_latest_ncua_zip() -> tuple[str, str]:
    import requests

    r = requests.get("https://ncua.gov/analysis/credit-union-corporate-call-report-data/quarterly-data", headers={"User-Agent": BROWSER_UA}, timeout=(15, 45))
    r.raise_for_status()
    zips = sorted(set(re.findall(r"(/files/publications/analysis/call-report-data-(\d{4})-(\d{2})\.zip)", r.text, re.I)), key=lambda t: (t[1], t[2]))
    if not zips:
        raise RuntimeError("No NCUA quarterly call report ZIP link found")
    path, yr, mo = zips[-1]
    end_day = {"03": "31", "06": "30", "09": "30", "12": "31"}.get(mo, "28")
    return "https://ncua.gov" + path, f"{yr}-{mo}-{end_day}"


@app.function(
    secrets=MODAL_SECRETS,
    cpu=8,
    memory=32768,
    ephemeral_disk=524288,
    timeout=3600,
    retries=0,
)
def ingest_ncua_bulk(trigger_callback_url: str | None = None) -> dict:
    import duckdb

    stage = tempfile.mkdtemp(prefix="ncua_bulk_")
    t0 = dt.datetime.now(dt.timezone.utc)
    con = duckdb.connect(":memory:")
    con.execute("PRAGMA threads=8;")
    con.execute(f"PRAGMA temp_directory='{stage}';")
    results: dict[str, int] = {}

    try:
        zip_url, as_of = _resolve_latest_ncua_zip()
        src_name = os.path.basename(zip_url)
        print(f"[ncua] downloading {zip_url} (as_of={as_of})", flush=True)
        zp = os.path.join(stage, src_name)
        download_to_file(zip_url, zp)

        ex_dir = os.path.join(stage, "ncua_extracted")
        os.makedirs(ex_dir, exist_ok=True)
        with zipfile.ZipFile(zp) as zf:
            zf.extractall(ex_dir)

        files_ci = {f.lower(): os.path.join(root, f) for root, _d, fs in os.walk(ex_dir) for f in fs}

        def _load_txt(name_low: str, tbl: str) -> list[str]:
            p = files_ci.get(name_low)
            if not p:
                return []
            con.execute(
                f"CREATE OR REPLACE TEMP TABLE {tbl} AS SELECT * FROM read_csv('{p}', header=true, all_varchar=true, quote='\"', escape='\"', strict_mode=false, null_padding=true, ignore_errors=true, normalize_names=true, sample_size=-1)"
            )
            return [r[0] for r in con.execute(f"DESCRIBE {tbl}").fetchall()]

        # 1. FOICU -> ncua_credit_unions (existing ops.ncua_runs ledger!)
        foicu_cols = _load_txt("foicu.txt", "ncua_foicu")
        if not foicu_cols:
            raise RuntimeError(f"FOICU.txt missing in {src_name}; found {sorted(files_ci.keys())[:20]}")
        foicu_proj = ", ".join(f"NULLIF(TRIM(CAST({sql_ident(c)} AS VARCHAR)), '') AS {sql_ident(_snake(c))}" for c in foicu_cols)
        charter_expr = "NULLIF(TRIM(CAST(cu_number AS VARCHAR)), '') AS charter_number, " if "cu_number" in foicu_cols else ""
        ncua_uri = ACTIVE_BASE + "ncua_credit_unions/"
        rows_cu, idxs_cu = publish_duckdb_query_to_lance(
            con,
            f"SELECT {charter_expr}{foicu_proj}, '{src_name}' AS source_file, '{as_of}' AS snapshot_date, now() AS ingested_at FROM ncua_foicu",
            ncua_uri,
            btree_cols=["charter_number", "cu_number", "join_number"],
            bitmap_cols=["cu_type", "state", "region"],
            stage_root=stage,
        )
        results["ncua_credit_unions"] = rows_cu
        _record_existing_ledger("ncua_runs", "ncua_credit_unions", ncua_uri, src_name, as_of, rows_cu, idxs_cu, "success", t0)

        # 2. FS220 + FS220A joined with FOICU -> ncua_call_report_financials
        fs220_cols = _load_txt("fs220.txt", "ncua_fs220")
        if fs220_cols:
            fin_uri = ACTIVE_BASE + "ncua_call_report_financials/"
            rid_f = ledger_start(EXTRA_LEDGER, FEED, "ncua_call_report_financials", fin_uri)
            try:
                fs220a_cols = _load_txt("fs220a.txt", "ncua_fs220a")
                key_col = "cu_number" if "cu_number" in fs220_cols else fs220_cols[0]
                fs_set = set(fs220_cols)
                foicu_extras = [c for c in ("cu_name", "state", "city", "join_number") if c in foicu_cols and c not in fs_set]
                f_sel = (", " + ", ".join(f"f.{sql_ident(c)}" for c in foicu_extras)) if foicu_extras else ""
                if fs220a_cols and "cu_number" in fs220a_cols and "cycle_date" in fs220a_cols and "cycle_date" in fs220_cols:
                    extra_a = [c for c in fs220a_cols if c not in fs_set and c not in set(foicu_extras)]
                    a_sel = (", " + ", ".join(f"a.{sql_ident(c)}" for c in extra_a)) if extra_a else ""
                    sql = f"""
                        SELECT b.*{f_sel}{a_sel}, '{as_of}' AS snapshot_date
                        FROM ncua_fs220 b
                        LEFT JOIN ncua_foicu f ON TRIM(b.{sql_ident(key_col)}) = TRIM(f.cu_number)
                        LEFT JOIN ncua_fs220a a ON TRIM(b.cu_number) = TRIM(a.cu_number) AND TRIM(b.cycle_date) = TRIM(a.cycle_date)
                    """
                else:
                    sql = f"""
                        SELECT b.*{f_sel}, '{as_of}' AS snapshot_date
                        FROM ncua_fs220 b
                        LEFT JOIN ncua_foicu f ON TRIM(b.{sql_ident(key_col)}) = TRIM(f.cu_number)
                    """
                rows_f, idxs_f = publish_duckdb_query_to_lance(
                    con,
                    sql,
                    fin_uri,
                    btree_cols=["cu_number", "join_number", "cycle_date"],
                    bitmap_cols=["state"],
                    stage_root=stage,
                )
                results["ncua_call_report_financials"] = rows_f
                ledger_finish(EXTRA_LEDGER, rid_f, feed=FEED, dataset="ncua_call_report_financials", dataset_uri=fin_uri, status="success", rows_written=rows_f, indices_built=idxs_f, watermark=as_of)
            except Exception as exc:
                ledger_finish(EXTRA_LEDGER, rid_f, feed=FEED, dataset="ncua_call_report_financials", dataset_uri=fin_uri, status="error", rows_written=0, indices_built=[], watermark=as_of, error=f"{type(exc).__name__}: {exc}")
                raise

        # 3. AcctDesc.txt (or ACCT_DESC.txt) -> ncua_account_descriptions
        desc_cols = _load_txt("acctdesc.txt", "ncua_acct_desc") or _load_txt("acct_desc.txt", "ncua_acct_desc")
        if desc_cols:
            d_uri = ACTIVE_BASE + "ncua_account_descriptions/"
            rid_d = ledger_start(EXTRA_LEDGER, FEED, "ncua_account_descriptions", d_uri)
            try:
                rows_d, idxs_d = publish_duckdb_query_to_lance(
                    con,
                    f"SELECT *, '{as_of}' AS snapshot_date FROM ncua_acct_desc",
                    d_uri,
                    btree_cols=["account"],
                    bitmap_cols=["tablename"],
                    stage_root=stage,
                )
                results["ncua_account_descriptions"] = rows_d
                ledger_finish(EXTRA_LEDGER, rid_d, feed=FEED, dataset="ncua_account_descriptions", dataset_uri=d_uri, status="success", rows_written=rows_d, indices_built=idxs_d, watermark=as_of)
            except Exception as exc:
                ledger_finish(EXTRA_LEDGER, rid_d, feed=FEED, dataset="ncua_account_descriptions", dataset_uri=d_uri, status="error", rows_written=0, indices_built=[], watermark=as_of, error=f"{type(exc).__name__}: {exc}")
                raise

        payload = {"status": "success", "feed": "ncua_credit_unions", "as_of": as_of, "rows": sum(results.values()), "datasets": results}
        post_trigger_callback(trigger_callback_url, payload)
        return payload
    except Exception as exc:
        _record_existing_ledger("ncua_runs", "ncua_credit_unions", ACTIVE_BASE + "ncua_credit_unions/", "ncua_bulk", utc_watermark(), 0, [], "error", t0, error=f"{type(exc).__name__}: {exc}")
        post_trigger_callback(trigger_callback_url, {"status": "error", "feed": "ncua_credit_unions", "rows": 0, "error": f"{type(exc).__name__}: {exc}"[:400]})
        raise
    finally:
        con.close()
        shutil.rmtree(stage, ignore_errors=True)
