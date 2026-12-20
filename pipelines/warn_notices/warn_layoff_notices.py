"""Modal pipeline — State WARN Act layoff and closure notices (TX TWC Socrata + CA EDD XLSX)."""

from __future__ import annotations

import os
import shutil
import tempfile

import modal

from core.name_norm import name_norm
from pipelines._shared.public_ingest_common import (
    ACTIVE_BASE,
    BUCKET,
    MODAL_SECRETS,
    build_ingest_image,
    download_socrata_soda_csv,
    download_to_file,
    ledger_finish,
    ledger_start,
    post_trigger_callback,
    publish_duckdb_query_to_lance,
    s3_client,
    sql_ident,
    utc_watermark,
)

FEED = "warn_notices"
LEDGER_TABLE = "warn_notice_runs"

app = modal.App("warn-notices-pipelines", image=build_ingest_image(local_packages=("pipelines.warn_notices",)))


def _pick_expr(cols: list[str], *candidates: str) -> str:
    lower_map = {c.lower(): c for c in cols}
    for cand in candidates:
        actual = lower_map.get(cand.lower())
        if actual:
            return f"NULLIF(TRIM(CAST({sql_ident(actual)} AS VARCHAR)), '')"
    for cand in candidates:
        cl = cand.lower()
        for c in cols:
            if cl in c.lower():
                return f"NULLIF(TRIM(CAST({sql_ident(c)} AS VARCHAR)), '')"
    return "NULL::VARCHAR"


def _load_csv_temp(con, path: str, tbl: str) -> list[str]:
    con.execute(
        f"CREATE OR REPLACE TEMP TABLE {tbl} AS "
        f"SELECT * FROM read_csv('{path}', all_varchar=true, header=true, "
        f"quote='\"', escape='\"', strict_mode=false, ignore_errors=true)"
    )
    return [r[0] for r in con.execute(f"DESCRIBE {tbl}").fetchall()]


def _raw_json_expr(cols: list[str]) -> str:
    keep = cols[:40]
    pairs = ", ".join(f"{sql_ident(c)} := {sql_ident(c)}" for c in keep)
    return f"CAST(to_json(struct_pack({pairs})) AS VARCHAR)"



@app.function(
    secrets=MODAL_SECRETS,
    cpu=4,
    memory=16384,
    ephemeral_disk=524288,
    timeout=1800,
    retries=0,
)
def ingest_warn_notices(trigger_callback_url: str | None = None) -> dict:
    import duckdb
    import fastexcel
    import pyarrow as pa

    ds_name = "warn_layoff_notices"
    uri = ACTIVE_BASE + ds_name + "/"
    rid = ledger_start(LEDGER_TABLE, FEED, ds_name, uri)
    stage = tempfile.mkdtemp(prefix="warn_")
    wm = utc_watermark()
    status = "error"
    err_msg: str | None = None
    rows = 0

    try:
        con = duckdb.connect(":memory:")
        con.execute("PRAGMA threads=4;")
        union_queries: list[str] = []
        counts: dict[str, str] = {}

        # 1. TX TWC Socrata (via SODA /resource/)
        tx_csv = os.path.join(stage, "tx_warn.csv")
        try:
            download_socrata_soda_csv("data.texas.gov", "8w53-c4f6", tx_csv, max_rows=200_000)
            cols = _load_csv_temp(con, tx_csv, "t_tx_warn")
            co = _pick_expr(cols, "JOB_SITE_NAME", "Company", "Employer")
            addr = _pick_expr(cols, "ADDRESS", "Street")
            city = _pick_expr(cols, "CITY_NAME", "City")
            county = _pick_expr(cols, "COUNTY_NAME", "County")
            nd = _pick_expr(cols, "NOTICE_DATE", "Notice Date")
            ed = _pick_expr(cols, "LayOff_Date", "Effective Date", "Layoff Date")
            emp = _pick_expr(cols, "TOTAL_LAYOFF_NUMBER", "Employees", "Number of Workers")
            typ = _pick_expr(cols, "Closure/Layoff", "Type", "Action")
            con.execute(
                f"""
                CREATE OR REPLACE TEMP TABLE p_tx_warn AS
                SELECT
                    'TX:' || CAST(row_number() OVER () AS VARCHAR) AS warn_uid,
                    'TX' AS source_state,
                    {co} AS company_name,
                    {name_norm(co)} AS normalized_company_name,
                    {addr} AS address,
                    {city} AS city,
                    {county} AS county,
                    {nd} AS notice_date,
                    {ed} AS effective_date,
                    {emp} AS employees_affected,
                    {typ} AS closure_or_layoff_type,
                    {_raw_json_expr(cols)} AS raw_json
                FROM t_tx_warn
                """
            )
            counts["TX"] = str(con.execute("SELECT count(*) FROM p_tx_warn").fetchone()[0])
            union_queries.append("SELECT * FROM p_tx_warn")
        except Exception as exc:  # noqa: BLE001
            print(f"WARN [warn_notices] TX failed: {exc}", flush=True)
            counts["TX"] = f"ERR:{type(exc).__name__}"

        # 2. CA EDD daily XLSX (with R2 landing fallback when Modal egress gets 403)
        ca_xlsx = os.path.join(stage, "ca_warn.xlsx")
        try:
            try:
                download_to_file(
                    "https://edd.ca.gov/siteassets/files/jobs_and_training/warn/warn_report1.xlsx",
                    ca_xlsx,
                    timeout=(15, 180),
                    retries=2,
                )
            except Exception as dl_exc:  # noqa: BLE001
                print(f"WARN [warn_notices] CA direct failed ({dl_exc}); falling back to R2 landing/warn/ca_warn_report1.xlsx", flush=True)
                s3_client().download_file(BUCKET, "landing/warn/ca_warn_report1.xlsx", ca_xlsx)
            wb = fastexcel.read_excel(ca_xlsx)
            ca_tables = []
            for sname in wb.sheet_names:
                if "report" not in sname.lower() or "summary" in sname.lower():
                    continue
                raw = wb.load_sheet(sname, header_row=None).to_arrow()
                if raw.num_rows < 15:
                    continue
                # Find header row containing both "Company" and "County"
                py_rows = raw.to_pylist()
                hdr_idx = None
                for i, r in enumerate(py_rows[:15]):
                    vals = " ".join(str(v or "") for v in r.values()).lower()
                    if "company" in vals and "county" in vals:
                        hdr_idx = i
                        break
                if hdr_idx is None:
                    continue
                hdr_vals = [str(v or f"col_{idx}").strip() for idx, v in enumerate(py_rows[hdr_idx].values())]
                data_rows = py_rows[hdr_idx + 1 :]
                col_arrays = {}
                keys = list(raw.schema.names)
                for k, cname in zip(keys, hdr_vals, strict=False):
                    col_arrays[cname] = pa.array(
                        [None if r.get(k) is None else str(r.get(k)) for r in data_rows],
                        type=pa.string(),
                    )
                t_sheet = pa.table(col_arrays)
                if t_sheet.num_rows > 0:
                    ca_tables.append(t_sheet)
            if ca_tables:
                merged_ca = pa.concat_tables(ca_tables, promote_options="default")
                con.register("t_ca_warn", merged_ca)
                cols = list(merged_ca.schema.names)
                co = _pick_expr(cols, "Company", "Employer")
                addr = _pick_expr(cols, "Address")
                city = _pick_expr(cols, "City")
                county = _pick_expr(cols, "County/Parish", "County")
                nd = _pick_expr(cols, "Notice Date")
                ed = _pick_expr(cols, "Effective Date")
                emp = _pick_expr(cols, "No. Of Employees", "Employees")
                typ = _pick_expr(cols, "Layoff/Closure", "Type")
                con.execute(
                    f"""
                    CREATE OR REPLACE TEMP TABLE p_ca_warn AS
                    SELECT
                        'CA:' || CAST(row_number() OVER () AS VARCHAR) AS warn_uid,
                        'CA' AS source_state,
                        {co} AS company_name,
                        {name_norm(co)} AS normalized_company_name,
                        {addr} AS address,
                        {city} AS city,
                        {county} AS county,
                        {nd} AS notice_date,
                        {ed} AS effective_date,
                        {emp} AS employees_affected,
                        {typ} AS closure_or_layoff_type,
                        {_raw_json_expr(cols)} AS raw_json
                    FROM t_ca_warn
                    WHERE {co} IS NOT NULL
                    """
                )
                counts["CA"] = str(con.execute("SELECT count(*) FROM p_ca_warn").fetchone()[0])
                union_queries.append("SELECT * FROM p_ca_warn")
        except Exception as exc:  # noqa: BLE001
            print(f"WARN [warn_notices] CA failed: {exc}", flush=True)
            counts["CA"] = f"ERR:{type(exc).__name__}"

        if not union_queries:
            raise RuntimeError("No WARN notice datasets succeeded")

        rows, idxs = publish_duckdb_query_to_lance(
            con,
            " UNION ALL ".join(union_queries),
            uri,
            btree_cols=["warn_uid", "normalized_company_name", "notice_date", "effective_date"],
            bitmap_cols=["source_state"],
            stage_root=stage,
        )
        ledger_finish(LEDGER_TABLE, rid, feed=FEED, dataset=ds_name, dataset_uri=uri, status="success", rows_written=rows, indices_built=idxs, watermark=f"{wm} {counts}")
        status = "success"
        return {"status": "success", "dataset": ds_name, "rows": rows, "sources": counts}
    except Exception as exc:
        err_msg = f"{type(exc).__name__}: {exc}"
        ledger_finish(LEDGER_TABLE, rid, feed=FEED, dataset=ds_name, dataset_uri=uri, status="error", rows_written=0, indices_built=[], watermark=wm, error=err_msg)
        raise
    finally:
        shutil.rmtree(stage, ignore_errors=True)
        post_trigger_callback(trigger_callback_url, {"status": status, "feed": ds_name, "rows": rows, "error": err_msg})
