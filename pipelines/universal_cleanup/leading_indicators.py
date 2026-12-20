"""Modal pipeline — Commercial & municipal leading indicators for Universal Cleanup:
  1. us_bankruptcy_dockets               (CourtListener bulk S3 — all 95 US Bankruptcy Courts, 2018+)
  2. warn_layoff_notices                 (TX TWC Socrata + CA EDD daily XLSX)
  3. municipal_cleanup_permits           (NYC, Chicago, Cook County, MO, Seattle, LA, Montgomery MD, Austin, Cambridge)
  4. cleanup_procurement_opportunities   (SAM.gov active/archived + NYC City Record + Montgomery MD solicitations)
"""

from __future__ import annotations

import os
import re
import shutil
import tempfile
import urllib.parse

import modal

from core.name_norm import name_norm
from pipelines.universal_cleanup._common import (
    ACTIVE_BASE,
    BROWSER_UA,
    BUCKET,
    MODAL_SECRETS,
    build_cleanup_image,
    download_socrata_soda_csv,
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

FEED = "cleanup_leading_indicators"
LEDGER_TABLE = "cleanup_leading_indicator_runs"
CL_S3_BASE = "https://com-courtlistener-storage.s3-us-west-2.amazonaws.com"

CLEANUP_KW_REGEX = (
    r"\b(asbestos|abatement|lead paint|mold remediation|hazmat|hazardous waste|"
    r"brownfield|superfund|underground storage tank|ust removal|spill cleanup|"
    r"environmental remediation|demolition|decommission|soil remediation)\b"
)

app = modal.App("cleanup-leading-indicators", image=build_cleanup_image(apt_packages=("lbzip2",)))


def _latest_cl_key(prefix: str, fallback: str) -> str:
    import requests

    try:
        r = requests.get(
            CL_S3_BASE + "/",
            params={"prefix": prefix},
            headers={"User-Agent": BROWSER_UA},
            timeout=(15, 30),
        )
        r.raise_for_status()
        keys = sorted(re.findall(r"<Key>(" + re.escape(prefix) + r"[^<]+\.csv\.bz2)</Key>", r.text))
        if keys:
            return keys[-1]
    except Exception as exc:  # noqa: BLE001
        print(f"WARN: CourtListener listing failed for {prefix}: {exc}; using fallback {fallback}", flush=True)
    return fallback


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
    cpu=8,
    memory=32768,
    ephemeral_disk=524288,
    timeout=2700,
    retries=0,
)
def ingest_us_bankruptcy_dockets(trigger_callback_url: str | None = None) -> dict:
    import subprocess
    import time
    import duckdb

    ds_name = "us_bankruptcy_dockets"
    uri = ACTIVE_BASE + ds_name + "/"
    rid = ledger_start(LEDGER_TABLE, FEED, ds_name, uri)
    stage = tempfile.mkdtemp(prefix="cl_bk_")
    wm = utc_watermark()
    status = "error"
    err_msg: str | None = None
    rows = 0

    try:
        courts_key = _latest_cl_key("bulk-data/courts-", "bulk-data/courts-2026-09-30.csv.bz2")
        dockets_key = _latest_cl_key("bulk-data/dockets-", "bulk-data/dockets-2026-09-30.csv.bz2")
        wm = os.path.basename(dockets_key).replace("dockets-", "").replace(".csv.bz2", "")
        print(f"[bankruptcy] downloading {courts_key} and {dockets_key}", flush=True)

        courts_bz2 = os.path.join(stage, "courts.csv.bz2")
        courts_csv = os.path.join(stage, "courts.csv")
        dockets_bz2 = os.path.join(stage, "dockets.csv.bz2")
        dockets_csv = os.path.join(stage, "dockets.csv")

        download_to_file(f"{CL_S3_BASE}/{courts_key}", courts_bz2, timeout=(20, 120))
        subprocess.run(["lbzip2", "-d", "-f", "-n", "8", courts_bz2], check=True)

        t0 = time.monotonic()
        nb = download_to_file(f"{CL_S3_BASE}/{dockets_key}", dockets_bz2, timeout=(20, 1200))
        print(
            f"[bankruptcy] dockets.csv.bz2={(nb or 0) / 1e9:.2f} GB downloaded in {time.monotonic() - t0:.1f}s; decompressing with lbzip2 -n 8…",
            flush=True,
        )
        t_dec = time.monotonic()
        subprocess.run(["lbzip2", "-d", "-f", "-n", "8", dockets_bz2], check=True)
        if os.path.exists(dockets_bz2):
            os.unlink(dockets_bz2)
        print(
            f"[bankruptcy] decompressed dockets.csv={os.path.getsize(dockets_csv) / 1e9:.2f} GB in {time.monotonic() - t_dec:.1f}s",
            flush=True,
        )

        con = duckdb.connect(":memory:")
        con.execute("PRAGMA threads=8;")
        os.makedirs(os.path.join(stage, "spill"), exist_ok=True)
        con.execute(f"PRAGMA temp_directory='{os.path.join(stage, 'spill')}';")

        con.execute(
            f"""
            CREATE OR REPLACE TEMP TABLE bk_courts AS
            SELECT id AS court_id, full_name AS court_name, jurisdiction
            FROM read_csv('{courts_csv}', all_varchar=true, header=true, sep=',', quote='"', escape='\\', strict_mode=false, ignore_errors=true)
            WHERE jurisdiction IN ('FB', 'FBP')
            """
        )
        n_courts = con.execute("SELECT count(*) FROM bk_courts").fetchone()[0]
        print(f"[bankruptcy] filtering across {n_courts} US Bankruptcy Courts (date_filed >= 2018-01-01)", flush=True)

        clean_expr = (
            "NULLIF(TRIM(regexp_replace("
            "COALESCE(d.case_name, d.case_name_short, ''), "
            "'^(?i)\\s*(in\\s+re:?\\s+|in\\s+the\\s+matter\\s+of:?\\s+)', '')), '')"
        )
        sql = f"""
            SELECT
                d.id,
                d.court_id,
                c.court_name,
                d.docket_number,
                d.docket_number_core,
                d.docket_number_raw,
                d.pacer_case_id,
                d.date_filed,
                d.date_terminated,
                d.date_last_filing,
                d.case_name,
                d.case_name_short,
                {clean_expr} AS clean_debtor_name,
                {name_norm(clean_expr)} AS normalized_debtor_name,
                d.cause,
                d.nature_of_suit,
                d.jurisdiction_type,
                d.slug,
                NULLIF(regexp_extract(
                    COALESCE(d.cause, '') || ' ' || COALESCE(d.nature_of_suit, '') || ' ' || COALESCE(d.docket_number_raw, ''),
                    '(?i)ch(?:apter|\\.)?\\s*(7|11|12|13|15)', 1
                ), '') AS bankruptcy_chapter,
                CASE
                    WHEN regexp_matches(
                        UPPER(COALESCE({clean_expr}, '')),
                        '\\b(LLC|L\\.L\\.C|INC|CORP|CORPORATION|CO\\.?|COMPANY|LTD|LP|LLP|HOLDINGS|GROUP|ENTERPRISES|INDUSTRIES|INDUSTRIAL|MANUFACTURING|CHEM|CHEMICAL|PETROLEUM|ENERGY|OIL|GAS|REFINERY|LOGISTICS|TRANSPORT|ENVIRONMENTAL|PLATING|FOUNDRY|MILL|PLANT|CONSTRUCTION|DEVELOPMENT|PROPERTIES|REALTY|PARTNERS)\\b'
                    ) THEN 'Y' ELSE 'N'
                END AS is_likely_commercial
            FROM read_csv('{dockets_csv}', all_varchar=true, header=true, sep=',',
                          quote='"', escape='\\', strict_mode=false, ignore_errors=true) d
            INNER JOIN bk_courts c ON d.court_id = c.court_id
            WHERE TRY_CAST(d.date_filed AS DATE) >= DATE '2018-01-01'
        """
        rows, idxs = publish_duckdb_query_to_lance(
            con,
            sql,
            uri,
            btree_cols=["id", "docket_number", "normalized_debtor_name", "date_filed"],
            bitmap_cols=["court_id", "is_likely_commercial", "bankruptcy_chapter"],
            stage_root=stage,
        )
        ledger_finish(LEDGER_TABLE, rid, feed=FEED, dataset=ds_name, dataset_uri=uri, status="success", rows_written=rows, indices_built=idxs, watermark=wm)
        status = "success"
        return {"status": "success", "dataset": ds_name, "rows": rows, "watermark": wm}
    except Exception as exc:
        err_msg = f"{type(exc).__name__}: {exc}"
        ledger_finish(LEDGER_TABLE, rid, feed=FEED, dataset=ds_name, dataset_uri=uri, status="error", rows_written=0, indices_built=[], watermark=wm, error=err_msg)
        raise
    finally:
        shutil.rmtree(stage, ignore_errors=True)
        post_trigger_callback(trigger_callback_url, {"status": status, "feed": ds_name, "rows": rows, "error": err_msg})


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


@app.function(
    secrets=MODAL_SECRETS,
    cpu=6,
    memory=24576,
    ephemeral_disk=524288,
    timeout=2700,
    retries=0,
)
def ingest_municipal_cleanup_permits(trigger_callback_url: str | None = None) -> dict:
    import duckdb

    ds_name = "municipal_cleanup_permits"
    uri = ACTIVE_BASE + ds_name + "/"
    rid = ledger_start(LEDGER_TABLE, FEED, ds_name, uri)
    stage = tempfile.mkdtemp(prefix="muni_permits_")
    wm = utc_watermark()
    status = "error"
    err_msg: str | None = None
    rows = 0

    specs = [
        ("NY", "NYC", "asbestos", "nyc_dep_acp7", "data.cityofnewyork.us", "vq35-j9qm", None),
        ("NY", "NYC", "demolition", "nyc_dob_demo", "data.cityofnewyork.us", "ipu4-2q9a", "permit_type='DM'"),
        ("IL", "Chicago", "asbestos_demolition", "chi_asbestos_demo", "data.cityofchicago.org", "qhb4-qx8k", None),
        ("IL", "Chicago", "environmental_permit", "chi_env_permits", "data.cityofchicago.org", "ir7v-8mc8", None),
        ("IL", "Chicago", "lust_hold", "chi_lust_holds", "data.cityofchicago.org", "6gqn-e2ij", None),
        ("IL", "Chicago", "demolition", "chi_demo_permits", "data.cityofchicago.org", "ydr8-5enu", "permit_type='PERMIT - WRECKING/DEMOLITION'"),
        ("IL", "Cook County", "asbestos_demolition", "cook_asbestos_demo", "datacatalog.cookcountyil.gov", "gpmj-6p9q", None),
        ("MO", "Missouri", "asbestos_demolition", "mo_neshap_demo", "data.mo.gov", "vatz-3gek", None),
        ("MO", "Missouri", "asbestos_notification", "mo_asbestos_courtesy", "data.mo.gov", "utxx-8sht", None),
        ("WA", "Seattle", "demolition", "sea_demo_permits", "data.seattle.gov", "76t5-zqzr", "upper(permitclassmapped) like '%DEMO%' OR upper(permittypedesc) like '%DEMO%'"),
        ("WA", "Seattle", "ust", "sea_ust_records", "cos-data.seattle.gov", "xvj2-ai6y", None),
        ("CA", "Los Angeles", "demolition", "la_demo_permits", "data.lacity.org", "pi9x-tg5x", "upper(permit_type) like '%DEMO%'"),
        ("MD", "Montgomery County", "demolition", "moco_demo_permits", "data.montgomerycountymd.gov", "b6ht-fw3x", None),
        ("MD", "Montgomery County", "commercial_demolition", "moco_comm_demo", "data.montgomerycountymd.gov", "ha72-8evs", None),
        ("TX", "Austin", "ust", "austin_usts", "datahub.austintexas.gov", "vnm5-mh93", None),
        ("MA", "Cambridge", "asbestos", "cambridge_asbestos", "data.cambridgema.gov", "jrxr-y9ty", None),
        ("MA", "Cambridge", "demolition", "cambridge_demo", "data.cambridgema.gov", "kcfi-ackv", None),
    ]

    try:
        con = duckdb.connect(":memory:")
        con.execute("PRAGMA threads=6;")
        os.makedirs(os.path.join(stage, "spill"), exist_ok=True)
        con.execute(f"PRAGMA temp_directory='{os.path.join(stage, 'spill')}';")

        union_queries: list[str] = []
        counts: dict[str, str] = {}

        for st_code, juris, cat, tag, domain, view_id, where in specs:
            cp = os.path.join(stage, f"{tag}.csv")
            try:
                nr = download_socrata_soda_csv(domain, view_id, cp, where=where, max_rows=500_000)
                print(f"[permits] {tag}: {nr:,} rows via SODA", flush=True)
                cols = _load_csv_temp(con, cp, f"t_{tag}")
                n_s = con.execute(f"SELECT count(*) FROM t_{tag}").fetchone()[0]
                counts[tag] = str(n_s)
                if n_s == 0:
                    continue
                pno = _pick_expr(cols, "Permit Number", "PERMIT#", "permit_number", "Project Number", "Job #", "Notification Number", "Application Number", "ID")
                owner = _pick_expr(cols, "Owner Name", "OWNER_NAME", "Owner", "Facility Name", "Property Owner", "Applicant", "Business Name")
                contr = _pick_expr(cols, "Contractor", "Abatement Contractor", "Permittee", "CONTACT_1_NAME", "Demolition Contractor", "Vendor")
                addr = _pick_expr(cols, "Address", "STREET", "OriginalAddress1", "Location", "Site Address", "Work Location", "Street Address")
                zip_c = _pick_expr(cols, "ZIP", "Zip Code", "Postal Code", "OriginalZip", "zip_code")
                dt_c = _pick_expr(cols, "Issue Date", "Issued Date", "Start Date", "Date Issued", "Application Date", "Received Date", "Created Date")
                st_c = _pick_expr(cols, "Status", "Permit Status", "StatusCurrent", "Current Status")
                desc_c = _pick_expr(cols, "Description", "Work Description", "Scope", "WORK_DESCRIPTION", "Comments", "Type")
                pt = f"p_{tag}"
                con.execute(
                    f"""
                    CREATE OR REPLACE TEMP TABLE {pt} AS
                    SELECT
                        '{tag}:' || COALESCE({pno}, CAST(row_number() OVER () AS VARCHAR)) AS permit_uid,
                        '{st_code}' AS state,
                        '{juris}' AS jurisdiction,
                        '{cat}' AS permit_category,
                        '{tag}' AS source_dataset,
                        {pno} AS permit_number,
                        {owner} AS owner_name,
                        {name_norm(owner)} AS normalized_owner_name,
                        {contr} AS contractor_name,
                        {name_norm(contr)} AS normalized_contractor_name,
                        {addr} AS street_address,
                        {zip_c} AS zip_code,
                        {dt_c} AS issue_or_start_date,
                        {st_c} AS status,
                        {desc_c} AS work_description,
                        {_raw_json_expr(cols)} AS raw_json
                    FROM t_{tag}
                    """
                )
                union_queries.append(f"SELECT * FROM {pt}")
            except Exception as exc:  # noqa: BLE001
                print(f"WARN [permits] {tag} failed: {type(exc).__name__}: {exc}", flush=True)
                counts[tag] = f"ERR:{type(exc).__name__}"

        if not union_queries:
            raise RuntimeError("No municipal cleanup permit datasets succeeded")

        rows, idxs = publish_duckdb_query_to_lance(
            con,
            " UNION ALL ".join(union_queries),
            uri,
            btree_cols=["permit_uid", "permit_number", "normalized_owner_name", "normalized_contractor_name", "issue_or_start_date", "zip_code"],
            bitmap_cols=["state", "permit_category", "jurisdiction"],
            stage_root=stage,
        )
        ledger_finish(LEDGER_TABLE, rid, feed=FEED, dataset=ds_name, dataset_uri=uri, status="success", rows_written=rows, indices_built=idxs, watermark=f"{wm} ok={sum(1 for v in counts.values() if not v.startswith('ERR'))}/{len(counts)}")
        status = "success"
        return {"status": "success", "dataset": ds_name, "rows": rows, "sources": counts}
    except Exception as exc:
        err_msg = f"{type(exc).__name__}: {exc}"
        ledger_finish(LEDGER_TABLE, rid, feed=FEED, dataset=ds_name, dataset_uri=uri, status="error", rows_written=0, indices_built=[], watermark=wm, error=err_msg)
        raise
    finally:
        shutil.rmtree(stage, ignore_errors=True)
        post_trigger_callback(trigger_callback_url, {"status": status, "feed": ds_name, "rows": rows, "error": err_msg})


@app.function(
    secrets=MODAL_SECRETS,
    cpu=4,
    memory=16384,
    ephemeral_disk=524288,
    timeout=1800,
    retries=0,
)
def ingest_cleanup_procurement_opps(trigger_callback_url: str | None = None) -> dict:
    import duckdb
    import lance

    ds_name = "cleanup_procurement_opportunities"
    uri = ACTIVE_BASE + ds_name + "/"
    rid = ledger_start(LEDGER_TABLE, FEED, ds_name, uri)
    stage = tempfile.mkdtemp(prefix="cleanup_proc_")
    wm = utc_watermark()
    status = "error"
    err_msg: str | None = None
    rows = 0

    try:
        so = r2_storage_options()
        con = duckdb.connect(":memory:")
        con.execute("PRAGMA threads=4;")
        union_queries: list[str] = []
        counts: dict[str, str] = {}

        # 1. SAM.gov active opportunities
        try:
            ds_sam = lance.dataset("s3://data-sink/sam-gov-opps/active/", storage_options=so)
            t_sam = ds_sam.scanner(
                columns=[
                    "notice_id", "solicitation_number", "title", "department_agency",
                    "posted_date", "response_deadline", "notice_type", "naics_code",
                    "classification_code", "pop_city", "pop_state", "pop_zip",
                    "award_amount", "awardee", "link", "description",
                ]
            ).to_table()
            con.register("r_sam_act", t_sam)
            con.execute(
                f"""
                CREATE OR REPLACE TEMP TABLE p_sam_act AS
                SELECT
                    'sam_active:' || COALESCE(CAST(notice_id AS VARCHAR), '') AS opportunity_uid,
                    'sam_gov_active' AS source_portal,
                    CAST(solicitation_number AS VARCHAR) AS solicitation_number,
                    CAST(title AS VARCHAR) AS title,
                    CAST(department_agency AS VARCHAR) AS agency_or_buyer,
                    CAST(posted_date AS VARCHAR) AS posted_date,
                    CAST(response_deadline AS VARCHAR) AS response_deadline,
                    CAST(notice_type AS VARCHAR) AS notice_type,
                    CASE
                        WHEN regexp_matches(LOWER(COALESCE(CAST(title AS VARCHAR), '')), '(asbestos|abatement|lead paint|mold)') THEN 'abatement'
                        WHEN regexp_matches(LOWER(COALESCE(CAST(title AS VARCHAR), '')), '(demolit|decommission)') THEN 'demolition'
                        WHEN regexp_matches(LOWER(COALESCE(CAST(title AS VARCHAR), '')), '(hazmat|hazardous waste|spill)') THEN 'hazmat'
                        ELSE 'remediation'
                    END AS cleanup_category,
                    CAST(naics_code AS VARCHAR) AS naics_code,
                    CAST(classification_code AS VARCHAR) AS psc_code,
                    CAST(pop_city AS VARCHAR) AS city,
                    CAST(pop_state AS VARCHAR) AS state,
                    CAST(pop_zip AS VARCHAR) AS zip_code,
                    CAST(award_amount AS VARCHAR) AS award_amount,
                    CAST(awardee AS VARCHAR) AS awardee,
                    CAST(link AS VARCHAR) AS source_url,
                    SUBSTR(CAST(description AS VARCHAR), 1, 2000) AS description_excerpt
                FROM r_sam_act
                WHERE CAST(naics_code AS VARCHAR) IN ('562910', '562112', '562211', '562998', '238910')
                   OR CAST(classification_code AS VARCHAR) IN ('F108', 'F999', 'S205')
                   OR regexp_matches(
                        LOWER(COALESCE(CAST(title AS VARCHAR), '') || ' ' || COALESCE(CAST(description AS VARCHAR), '')),
                        '{CLEANUP_KW_REGEX}'
                   )
                """
            )
            counts["sam_active"] = str(con.execute("SELECT count(*) FROM p_sam_act").fetchone()[0])
            union_queries.append("SELECT * FROM p_sam_act")
        except Exception as exc:  # noqa: BLE001
            print(f"WARN [proc] sam_active failed: {exc}", flush=True)
            counts["sam_active"] = f"ERR:{type(exc).__name__}"

        # 2. NYC City Record Online municipal solicitations/awards
        try:
            nyc_where = (
                "upper(short_title) like '%ASBESTOS%' OR upper(short_title) like '%REMEDIATION%' "
                "OR upper(short_title) like '%DEMOLITION%' OR upper(short_title) like '%HAZMAT%' "
                "OR upper(short_title) like '%ENVIRONMENTAL%' OR upper(short_title) like '%ABATEMENT%' "
                "OR upper(short_title) like '%TANK%'"
            )
            nyc_url = "https://data.cityofnewyork.us/resource/dg92-zbpx.csv?" + urllib.parse.urlencode({"$where": nyc_where, "$limit": "100000"})
            nyc_csv = os.path.join(stage, "nyc_cro.csv")
            download_to_file(nyc_url, nyc_csv, timeout=(15, 240))
            cols = _load_csv_temp(con, nyc_csv, "t_nyc_cro")
            con.execute(
                f"""
                CREATE OR REPLACE TEMP TABLE p_nyc_cro AS
                SELECT
                    'nyc_cro:' || COALESCE({_pick_expr(cols, 'request_id', 'pin')}, CAST(row_number() OVER () AS VARCHAR)) AS opportunity_uid,
                    'nyc_city_record' AS source_portal,
                    {_pick_expr(cols, 'pin', 'request_id')} AS solicitation_number,
                    {_pick_expr(cols, 'short_title', 'title')} AS title,
                    {_pick_expr(cols, 'agency_name', 'agency')} AS agency_or_buyer,
                    {_pick_expr(cols, 'start_date', 'posted_date')} AS posted_date,
                    {_pick_expr(cols, 'due_date', 'end_date')} AS response_deadline,
                    {_pick_expr(cols, 'type_of_notice_description', 'section_name')} AS notice_type,
                    'municipal_cleanup' AS cleanup_category,
                    NULL::VARCHAR AS naics_code,
                    NULL::VARCHAR AS psc_code,
                    'New York' AS city,
                    'NY' AS state,
                    NULL::VARCHAR AS zip_code,
                    {_pick_expr(cols, 'contract_amount')} AS award_amount,
                    {_pick_expr(cols, 'vendor_name')} AS awardee,
                    NULL::VARCHAR AS source_url,
                    SUBSTR(COALESCE({_pick_expr(cols, 'additional_description_1', 'short_title')}, ''), 1, 2000) AS description_excerpt
                FROM t_nyc_cro
                """
            )
            counts["nyc_city_record"] = str(con.execute("SELECT count(*) FROM p_nyc_cro").fetchone()[0])
            union_queries.append("SELECT * FROM p_nyc_cro")
        except Exception as exc:  # noqa: BLE001
            print(f"WARN [proc] nyc_city_record failed: {exc}", flush=True)
            counts["nyc_city_record"] = f"ERR:{type(exc).__name__}"

        # 3. Montgomery County MD Solicitations
        try:
            moco_csv = os.path.join(stage, "moco_sol.csv")
            download_to_file("https://data.montgomerycountymd.gov/api/views/eeq6-nnwe/rows.csv?accessType=DOWNLOAD", moco_csv, timeout=(15, 180))
            cols = _load_csv_temp(con, moco_csv, "t_moco_sol")
            ttl = _pick_expr(cols, "Title", "Description", "Solicitation Title")
            con.execute(
                f"""
                CREATE OR REPLACE TEMP TABLE p_moco_sol AS
                SELECT
                    'moco_sol:' || COALESCE({_pick_expr(cols, 'Solicitation Number', 'Number', 'ID')}, CAST(row_number() OVER () AS VARCHAR)) AS opportunity_uid,
                    'montgomery_md' AS source_portal,
                    {_pick_expr(cols, 'Solicitation Number', 'Number')} AS solicitation_number,
                    {ttl} AS title,
                    {_pick_expr(cols, 'Department', 'Agency')} AS agency_or_buyer,
                    {_pick_expr(cols, 'Issue Date', 'Posted Date', 'Open Date')} AS posted_date,
                    {_pick_expr(cols, 'Due Date', 'Close Date')} AS response_deadline,
                    {_pick_expr(cols, 'Type', 'Solicitation Type')} AS notice_type,
                    'municipal_cleanup' AS cleanup_category,
                    NULL::VARCHAR AS naics_code,
                    NULL::VARCHAR AS psc_code,
                    'Rockville' AS city,
                    'MD' AS state,
                    NULL::VARCHAR AS zip_code,
                    NULL::VARCHAR AS award_amount,
                    NULL::VARCHAR AS awardee,
                    {_pick_expr(cols, 'URL', 'Link')} AS source_url,
                    SUBSTR(COALESCE({ttl}, ''), 1, 2000) AS description_excerpt
                FROM t_moco_sol
                WHERE regexp_matches(LOWER(COALESCE({ttl}, '')), '{CLEANUP_KW_REGEX}')
                """
            )
            counts["montgomery_md"] = str(con.execute("SELECT count(*) FROM p_moco_sol").fetchone()[0])
            union_queries.append("SELECT * FROM p_moco_sol")
        except Exception as exc:  # noqa: BLE001
            print(f"WARN [proc] montgomery_md failed: {exc}", flush=True)
            counts["montgomery_md"] = f"ERR:{type(exc).__name__}"

        if not union_queries:
            raise RuntimeError("No cleanup procurement sources succeeded")

        rows, idxs = publish_duckdb_query_to_lance(
            con,
            " UNION ALL ".join(union_queries),
            uri,
            btree_cols=["opportunity_uid", "solicitation_number", "posted_date", "response_deadline"],
            bitmap_cols=["source_portal", "state", "cleanup_category"],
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
