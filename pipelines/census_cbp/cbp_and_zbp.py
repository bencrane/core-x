"""Modal pipeline — U.S. Census Bureau County Business Patterns (CBP) and
ZIP Code Business Patterns (ZBP) bulk archives (2021–2023).

Standardizes NAICS codes to ``naics_2022`` via ``s3://data-sink/active/naics_concordance/``
and publishes 2 Gen-3 Lance v2.1 datasets under ``s3://data-sink/active/``:
  - census_cbp_establishments/   (us, state, cbsa, county levels; 2021–2023)
  - census_zbp_establishments/   (5-digit ZCTA/ZIP detail joined to totals; 2021–2023)
"""

from __future__ import annotations

import os
import shutil
import tempfile
import zipfile

import modal

from pipelines._shared.public_ingest_common import (
    ACTIVE_BASE,
    MODAL_SECRETS,
    build_ingest_image,
    download_to_file,
    ledger_finish,
    ledger_start,
    post_trigger_callback,
    publish_duckdb_query_to_lance,
    r2_storage_options,
    sql_ident,
    utc_watermark,
)

FEED = "census_cbp"
LEDGER_TABLE = "census_cbp_runs"
CBP_BASE = "https://www2.census.gov/programs-surveys/cbp/datasets"
YEARS = (2021, 2022, 2023)

app = modal.App("census-cbp-pipelines", image=build_ingest_image(local_packages=("pipelines.census_cbp",)))


def _new_con(stage: str, threads: int = 6):
    import duckdb

    spill = os.path.join(stage, "spill")
    os.makedirs(spill, exist_ok=True)
    con = duckdb.connect(":memory:")
    con.execute(f"PRAGMA threads={threads};")
    con.execute(f"PRAGMA temp_directory='{spill}';")
    return con


def _load_naics_concordance(con) -> None:
    import lance

    so = r2_storage_options()
    ds = lance.dataset("s3://data-sink/active/naics_concordance/", storage_options=so)
    t = ds.scanner(
        columns=["from_vintage", "from_code", "to_vintage", "to_code"],
        filter="from_vintage = '2017' AND to_vintage = '2022'",
    ).to_table()
    con.register("_naics_xw_raw", t)
    con.execute(
        """
        CREATE OR REPLACE TEMP TABLE naics17_to_22 AS
        SELECT
            TRIM(CAST(from_code AS VARCHAR)) AS from_code,
            TRIM(CAST(to_code AS VARCHAR)) AS to_code
        FROM _naics_xw_raw
        WHERE from_code IS NOT NULL AND to_code IS NOT NULL
        QUALIFY row_number() OVER (PARTITION BY TRIM(CAST(from_code AS VARCHAR)) ORDER BY TRIM(CAST(to_code AS VARCHAR))) = 1
        """
    )


def _download_unzip_txt(url: str, stage: str, tag: str) -> str:
    zp = os.path.join(stage, f"{tag}.zip")
    download_to_file(url, zp, timeout=(20, 240), retries=4)
    with zipfile.ZipFile(zp) as zf:
        members = [m for m in zf.namelist() if m.lower().endswith((".txt", ".csv"))]
        if not members:
            raise RuntimeError(f"No txt/csv member in {url}")
        target = os.path.join(stage, f"{tag}.csv")
        with zf.open(members[0]) as src, open(target, "wb") as dst:
            shutil.copyfileobj(src, dst, length=4 * 1024 * 1024)
    os.unlink(zp)
    return target


def _pick(cols: list[str], name: str) -> str:
    return f"NULLIF(TRIM(CAST({sql_ident(name)} AS VARCHAR)), '')" if name in cols else "NULL::VARCHAR"


@app.function(
    secrets=MODAL_SECRETS,
    cpu=6,
    memory=24576,
    ephemeral_disk=524288,
    timeout=2700,
    retries=0,
)
def ingest_census_cbp(trigger_callback_url: str | None = None) -> dict:
    ds_name = "census_cbp_establishments"
    uri = ACTIVE_BASE + ds_name + "/"
    rid = ledger_start(LEDGER_TABLE, FEED, ds_name, uri)
    stage = tempfile.mkdtemp(prefix="census_cbp_")
    wm = f"2021-2023_{utc_watermark()}"
    status = "error"
    err_msg: str | None = None
    rows = 0

    try:
        con = _new_con(stage, threads=6)
        _load_naics_concordance(con)
        union_parts: list[str] = []

        for year in YEARS:
            yy = str(year)[-2:]
            for level, suffix in (("us", "us"), ("state", "st"), ("cbsa", "msa"), ("county", "co")):
                tag = f"cbp{yy}_{suffix}"
                url = f"{CBP_BASE}/{year}/cbp{yy}{suffix}.zip"
                csv_path = _download_unzip_txt(url, stage, tag)
                raw_tbl = f"r_{tag}"
                proj_tbl = f"p_{tag}"
                con.execute(
                    f"""
                    CREATE OR REPLACE TEMP TABLE {raw_tbl} AS
                    SELECT * FROM read_csv(
                        '{csv_path}',
                        all_varchar=true,
                        header=true,
                        quote='"',
                        escape='"',
                        strict_mode=false,
                        ignore_errors=true,
                        normalize_names=true,
                        sample_size=-1
                    )
                    """
                )
                cols = [r[0] for r in con.execute(f"DESCRIBE {raw_tbl}").fetchall()]
                fipst = _pick(cols, "fipstate")
                fipcty = _pick(cols, "fipscty")
                msa_c = _pick(cols, "msa")
                naics_c = _pick(cols, "naics")
                n_clean = f"NULLIF(regexp_replace(COALESCE({naics_c}, ''), '[-/]+$', ''), '')"
                naics_2022_expr = (
                    f"COALESCE(xw.to_code, {n_clean})" if year < 2022 else n_clean
                )
                state_expr = f"lpad({fipst}, 2, '0')" if level in ("state", "county") else "NULL::VARCHAR"
                county_expr = f"lpad({fipst}, 2, '0') || lpad({fipcty}, 3, '0')" if level == "county" else "NULL::VARCHAR"
                cbsa_expr = msa_c if level == "cbsa" else "NULL::VARCHAR"
                con.execute(
                    f"""
                    CREATE OR REPLACE TEMP TABLE {proj_tbl} AS
                    SELECT
                        '{year}' AS year,
                        '{level}' AS geo_level,
                        {state_expr} AS state_fips,
                        {county_expr} AS county_fips,
                        {cbsa_expr} AS cbsa_code,
                        {_pick(cols, 'lfo')} AS lfo,
                        {naics_c} AS naics_raw,
                        {n_clean} AS naics_clean,
                        {naics_2022_expr} AS naics_2022,
                        CASE
                            WHEN {n_clean} IS NOT NULL AND regexp_matches({n_clean}, '^[0-9]+$') THEN CAST(length({n_clean}) AS VARCHAR)
                            ELSE '0'
                        END AS naics_digits,
                        {_pick(cols, 'est')} AS est,
                        {_pick(cols, 'emp')} AS emp,
                        {_pick(cols, 'emp_nf')} AS emp_nf,
                        {_pick(cols, 'qp1')} AS qp1,
                        {_pick(cols, 'qp1_nf')} AS qp1_nf,
                        {_pick(cols, 'ap')} AS ap,
                        {_pick(cols, 'ap_nf')} AS ap_nf,
                        {_pick(cols, 'n<5')} AS n_lt_5,
                        {_pick(cols, 'n5_9')} AS n5_9,
                        {_pick(cols, 'n10_19')} AS n10_19,
                        {_pick(cols, 'n20_49')} AS n20_49,
                        {_pick(cols, 'n50_99')} AS n50_99,
                        {_pick(cols, 'n100_249')} AS n100_249,
                        {_pick(cols, 'n250_499')} AS n250_499,
                        {_pick(cols, 'n500_999')} AS n500_999,
                        {_pick(cols, 'n1000')} AS n1000,
                        {_pick(cols, 'n1000_1')} AS n1000_1,
                        {_pick(cols, 'n1000_2')} AS n1000_2,
                        {_pick(cols, 'n1000_3')} AS n1000_3,
                        {_pick(cols, 'n1000_4')} AS n1000_4
                    FROM {raw_tbl}
                    LEFT JOIN naics17_to_22 xw ON {n_clean} = xw.from_code
                    """
                )
                n_s = con.execute(f"SELECT count(*) FROM {proj_tbl}").fetchone()[0]
                print(f"[census_cbp] {tag}: {n_s:,} rows", flush=True)
                union_parts.append(f"SELECT * FROM {proj_tbl}")
                os.unlink(csv_path)

        rows, idxs = publish_duckdb_query_to_lance(
            con,
            " UNION ALL ".join(union_parts),
            uri,
            btree_cols=["naics_2022", "county_fips", "state_fips", "cbsa_code"],
            bitmap_cols=["year", "geo_level"],
            stage_root=stage,
        )
        ledger_finish(
            LEDGER_TABLE, rid, feed=FEED, dataset=ds_name, dataset_uri=uri,
            status="success", rows_written=rows, indices_built=idxs, watermark=wm,
        )
        status = "success"
        return {"status": "success", "dataset": ds_name, "rows": rows, "watermark": wm}
    except Exception as exc:
        err_msg = f"{type(exc).__name__}: {exc}"
        ledger_finish(
            LEDGER_TABLE, rid, feed=FEED, dataset=ds_name, dataset_uri=uri,
            status="error", rows_written=0, indices_built=[], watermark=wm, error=err_msg,
        )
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
def ingest_census_zbp(trigger_callback_url: str | None = None) -> dict:
    ds_name = "census_zbp_establishments"
    uri = ACTIVE_BASE + ds_name + "/"
    rid = ledger_start(LEDGER_TABLE, FEED, ds_name, uri)
    stage = tempfile.mkdtemp(prefix="census_zbp_")
    wm = f"2021-2023_{utc_watermark()}"
    status = "error"
    err_msg: str | None = None
    rows = 0

    try:
        con = _new_con(stage, threads=6)
        _load_naics_concordance(con)
        union_parts: list[str] = []

        for year in YEARS:
            yy = str(year)[-2:]
            detail_csv = _download_unzip_txt(f"{CBP_BASE}/{year}/zbp{yy}detail.zip", stage, f"zbp{yy}_detail")
            totals_csv = _download_unzip_txt(f"{CBP_BASE}/{year}/zbp{yy}totals.zip", stage, f"zbp{yy}_totals")
            dtbl = f"rd_{yy}"
            ttbl = f"rt_{yy}"
            ptbl = f"p_zbp_{yy}"
            con.execute(
                f"""
                CREATE OR REPLACE TEMP TABLE {dtbl} AS
                SELECT * FROM read_csv('{detail_csv}', all_varchar=true, header=true, quote='"', escape='"', strict_mode=false, ignore_errors=true, normalize_names=true, sample_size=-1)
                """
            )
            con.execute(
                f"""
                CREATE OR REPLACE TEMP TABLE {ttbl} AS
                SELECT * FROM read_csv('{totals_csv}', all_varchar=true, header=true, quote='"', escape='"', strict_mode=false, ignore_errors=true, normalize_names=true, sample_size=-1)
                """
            )
            dcols = [r[0] for r in con.execute(f"DESCRIBE {dtbl}").fetchall()]
            tcols = [r[0] for r in con.execute(f"DESCRIBE {ttbl}").fetchall()]

            def dp(name: str) -> str:
                return f"NULLIF(TRIM(CAST(d.{sql_ident(name)} AS VARCHAR)), '')" if name in dcols else "NULL::VARCHAR"

            def tp(name: str) -> str:
                return f"NULLIF(TRIM(CAST(t.{sql_ident(name)} AS VARCHAR)), '')" if name in tcols else "NULL::VARCHAR"

            naics_c = dp("naics")
            n_clean = f"NULLIF(regexp_replace(COALESCE({naics_c}, ''), '[-/]+$', ''), '')"
            naics_2022_expr = f"COALESCE(xw.to_code, {n_clean})" if year < 2022 else n_clean
            con.execute(
                f"""
                CREATE OR REPLACE TEMP TABLE {ptbl} AS
                SELECT
                    '{year}' AS year,
                    lpad(TRIM(CAST(d.zip AS VARCHAR)), 5, '0') AS zip_code,
                    {dp('name')} AS place_name,
                    {dp('city')} AS city,
                    {dp('stabbr')} AS state_abbr,
                    {dp('cty_name')} AS county_name,
                    {naics_c} AS naics_raw,
                    {n_clean} AS naics_clean,
                    {naics_2022_expr} AS naics_2022,
                    CASE
                        WHEN {n_clean} IS NOT NULL AND regexp_matches({n_clean}, '^[0-9]+$') THEN CAST(length({n_clean}) AS VARCHAR)
                        ELSE '0'
                    END AS naics_digits,
                    {dp('est')} AS est,
                    {dp('n<5')} AS n_lt_5,
                    {dp('n5_9')} AS n5_9,
                    {dp('n10_19')} AS n10_19,
                    {dp('n20_49')} AS n20_49,
                    {dp('n50_99')} AS n50_99,
                    {dp('n100_249')} AS n100_249,
                    {dp('n250_499')} AS n250_499,
                    {dp('n500_999')} AS n500_999,
                    {dp('n1000')} AS n1000,
                    {tp('est')} AS zip_total_est,
                    {tp('emp')} AS zip_total_emp,
                    {tp('qp1')} AS zip_total_qp1,
                    {tp('ap')} AS zip_total_ap
                FROM {dtbl} d
                LEFT JOIN {ttbl} t
                    ON lpad(TRIM(CAST(d.zip AS VARCHAR)), 5, '0') = lpad(TRIM(CAST(t.zip AS VARCHAR)), 5, '0')
                LEFT JOIN naics17_to_22 xw
                    ON {n_clean} = xw.from_code
                """
            )
            n_s = con.execute(f"SELECT count(*) FROM {ptbl}").fetchone()[0]
            print(f"[census_zbp] {year}: {n_s:,} rows", flush=True)
            union_parts.append(f"SELECT * FROM {ptbl}")
            os.unlink(detail_csv)
            os.unlink(totals_csv)

        rows, idxs = publish_duckdb_query_to_lance(
            con,
            " UNION ALL ".join(union_parts),
            uri,
            btree_cols=["zip_code", "naics_2022", "state_abbr"],
            bitmap_cols=["year"],
            stage_root=stage,
        )
        ledger_finish(
            LEDGER_TABLE, rid, feed=FEED, dataset=ds_name, dataset_uri=uri,
            status="success", rows_written=rows, indices_built=idxs, watermark=wm,
        )
        status = "success"
        return {"status": "success", "dataset": ds_name, "rows": rows, "watermark": wm}
    except Exception as exc:
        err_msg = f"{type(exc).__name__}: {exc}"
        ledger_finish(
            LEDGER_TABLE, rid, feed=FEED, dataset=ds_name, dataset_uri=uri,
            status="error", rows_written=0, indices_built=[], watermark=wm, error=err_msg,
        )
        raise
    finally:
        shutil.rmtree(stage, ignore_errors=True)
        post_trigger_callback(trigger_callback_url, {"status": status, "feed": ds_name, "rows": rows, "error": err_msg})
