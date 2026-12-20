"""Modal pipeline — U.S. Census Bureau Annual Business Survey (ABS) and
Nonemployer Statistics by Demographics (NES-D) bulk data releases.

Ingests pipe-delimited bulk archives directly from ``www2.census.gov`` (no API key required),
standardizes ``naics_2022`` via ``s3://data-sink/active/naics_concordance/``, normalizes
``geo_level`` / ``state_fips`` / ``county_fips`` / ``cbsa_code``, and publishes 5 Gen-3 Lance v2.1
datasets under ``s3://data-sink/active/``:
  - census_abs_owner_characteristics/
  - census_abs_company_summary/
  - census_abs_business_characteristics/
  - census_nesd_company_summary/
  - census_nesd_owner_characteristics/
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

FEED = "census_abs"
LEDGER_TABLE = "census_abs_runs"
ABS_BASE = "https://www2.census.gov/programs-surveys/abs/data"

app = modal.App("census-abs-pipelines", image=build_ingest_image(local_packages=("pipelines.census_abs",)))


def _new_con(stage: str, threads: int = 8):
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


def _extract_abs_dat_files(zip_urls: list[tuple[str, str, bool]], out_dir: str) -> list[tuple[str, str]]:
    """Download each (url, label, optional) Census ABS ZIP, extract data member(s), strip leading '#'
    from line 1's header column, and return [(label, extracted_path), ...]."""
    os.makedirs(out_dir, exist_ok=True)
    extracted: list[tuple[str, str]] = []
    for url, label, optional in zip_urls:
        zp = os.path.join(out_dir, f"{label}.zip")
        try:
            download_to_file(url, zp, timeout=(20, 300), retries=2 if optional else 4)
        except Exception as exc:  # noqa: BLE001
            if optional:
                print(f"WARN [census_abs] optional {label} skipped ({url}): {exc}", flush=True)
                continue
            raise
        with zipfile.ZipFile(zp) as zf:
            members = [
                m for m in zf.namelist()
                if m.lower().endswith((".dat", ".csv", ".txt"))
                and not m.upper().endswith(("_FIELDS.TXT", "_README.TXT"))
            ]
            if not members:
                if optional:
                    print(f"WARN [census_abs] no data member in {label}; skipping", flush=True)
                    os.unlink(zp)
                    continue
                raise RuntimeError(f"No data member found in {url}")
            for i, member in enumerate(members):
                target = os.path.join(out_dir, f"{label}_{i}.dat")
                with zf.open(member) as src, open(target, "wb") as dst:
                    first = src.readline()
                    if first.startswith(b"#"):
                        first = first[1:]
                    dst.write(first)
                    shutil.copyfileobj(src, dst, length=4 * 1024 * 1024)
                sz_mb = os.path.getsize(target) / 1e6
                print(f"[census_abs] extracted {label} ({member}) -> {sz_mb:.2f} MB", flush=True)
                extracted.append((label, target))
        os.unlink(zp)
    return extracted


def _build_normalized_abs_sql(con, items: list[tuple[str, str]], *, exclude_2024_for_labels: set[str], tbl: str) -> str:
    """Load extracted pipe-delimited .dat files into DuckDB temp table `tbl` and return canonical SELECT SQL."""
    parts: list[str] = []
    for idx, (label, path) in enumerate(items):
        sub_tbl = f"_{tbl}_{idx}"
        con.execute(
            f"""
            CREATE OR REPLACE TEMP TABLE {sub_tbl} AS
            SELECT *
            FROM read_csv(
                '{path}',
                delim='|',
                header=true,
                all_varchar=true,
                quote='',
                escape='',
                ignore_errors=true,
                null_padding=true,
                normalize_names=true,
                sample_size=-1
            )
            """
        )
        cols = [r[0] for r in con.execute(f"DESCRIBE {sub_tbl}").fetchall()]
        yr_src = "_year" if "_year" in cols else ("year" if "year" in cols else None)
        where = ""
        if label in exclude_2024_for_labels and yr_src:
            where = f"WHERE TRIM(COALESCE({sql_ident(yr_src)}, '')) <> '2024'"
        n_rows = con.execute(f"SELECT count(*) FROM {sub_tbl} {where}").fetchone()[0]
        print(f"[census_abs] loaded {label}: {n_rows:,} rows ({len(cols)} cols)", flush=True)
        parts.append(f"SELECT *, '{label}' AS source_release FROM {sub_tbl} {where}")

    con.execute(f"CREATE OR REPLACE TEMP TABLE {tbl} AS " + " UNION ALL BY NAME ".join(parts))
    all_cols = [r[0] for r in con.execute(f"DESCRIBE {tbl}").fetchall()]

    def col_or_null(name: str) -> str:
        return f"NULLIF(TRIM(CAST(r.{sql_ident(name)} AS VARCHAR)), '')" if name in all_cols else "NULL::VARCHAR"

    geo_id = col_or_null("geo_id")
    geotype = col_or_null("geotype")
    st_col = col_or_null("st")
    n22_col = col_or_null("naics2022")
    n17_col = col_or_null("naics2017")
    yr_col = col_or_null("_year") if "_year" in all_cols else col_or_null("year")

    # Pass through every source column except the ones we promote explicitly first
    promoted = {"year", "_year", "geo_id", "geotype", "st", "naics2022", "naics2017"}
    passthrough = [
        f"NULLIF(TRIM(CAST(r.{sql_ident(c)} AS VARCHAR)), '') AS {sql_ident(c)}"
        for c in all_cols
        if c not in promoted
    ]
    passthrough_sql = ",\n            ".join(passthrough)

    return f"""
        SELECT
            {yr_col} AS year,
            CASE
                WHEN {geo_id} = '0100000US' THEN 'us'
                WHEN {geo_id} LIKE '0400000US%' THEN 'state'
                WHEN {geo_id} LIKE '310%US%' THEN 'cbsa'
                WHEN {geo_id} LIKE '0500000US%' THEN 'county'
                ELSE COALESCE({geotype}, 'other')
            END AS geo_level,
            {geo_id} AS geo_id,
            {geotype} AS geotype,
            CASE
                WHEN {geo_id} LIKE '0400000US%' THEN substr({geo_id}, 10, 2)
                WHEN {geo_id} LIKE '0500000US%' THEN substr({geo_id}, 10, 2)
                WHEN length(COALESCE({st_col}, '')) = 2 AND {st_col} NOT IN ('00', '99') THEN {st_col}
            END AS state_fips,
            CASE
                WHEN {geo_id} LIKE '0500000US%' THEN substr({geo_id}, 10, 5)
            END AS county_fips,
            CASE
                WHEN {geo_id} LIKE '310%US%' THEN right({geo_id}, 5)
            END AS cbsa_code,
            COALESCE({n22_col}, {n17_col}) AS naics_code,
            COALESCE({n22_col}, xw.to_code, {n17_col}) AS naics_2022,
            {n22_col} AS naics2022,
            {n17_col} AS naics2017,
            {passthrough_sql}
        FROM {tbl} r
        LEFT JOIN naics17_to_22 xw
            ON {n22_col} IS NULL AND {n17_col} = xw.from_code
    """


def _publish_abs_dataset(
    con,
    stage: str,
    ds_name: str,
    zip_urls: list[tuple[str, str, bool]],
    *,
    exclude_2024_for_labels: set[str],
    btree_cols: list[str],
    bitmap_cols: list[str],
) -> int:
    uri = ACTIVE_BASE + ds_name + "/"
    wm = utc_watermark()
    rid = ledger_start(LEDGER_TABLE, FEED, ds_name, uri)
    ds_stage = os.path.join(stage, ds_name)
    try:
        items = _extract_abs_dat_files(zip_urls, ds_stage)
        if not items:
            raise RuntimeError(f"No data files extracted for {ds_name}")
        sql = _build_normalized_abs_sql(con, items, exclude_2024_for_labels=exclude_2024_for_labels, tbl=f"m_{ds_name}")
        rows, idxs = publish_duckdb_query_to_lance(
            con,
            sql,
            uri,
            btree_cols=btree_cols,
            bitmap_cols=bitmap_cols,
            stage_root=ds_stage,
        )
        ledger_finish(
            LEDGER_TABLE, rid, feed=FEED, dataset=ds_name, dataset_uri=uri,
            status="success", rows_written=rows, indices_built=idxs, watermark=wm,
        )
        return rows
    except Exception as exc:
        ledger_finish(
            LEDGER_TABLE, rid, feed=FEED, dataset=ds_name, dataset_uri=uri,
            status="error", rows_written=0, indices_built=[], watermark=wm, error=f"{type(exc).__name__}: {exc}",
        )
        raise
    finally:
        shutil.rmtree(ds_stage, ignore_errors=True)


@app.function(
    secrets=MODAL_SECRETS,
    cpu=8,
    memory=32768,
    ephemeral_disk=524288,
    timeout=3600,
    retries=0,
)
def ingest_census_abs(trigger_callback_url: str | None = None) -> dict:
    stage = tempfile.mkdtemp(prefix="census_abs_")
    results: dict[str, int] = {}
    status = "error"
    err_msg: str | None = None
    try:
        con = _new_con(stage, threads=8)
        _load_naics_concordance(con)

        # 1. Owner Characteristics (2024 required; 2023-2021 if available)
        results["census_abs_owner_characteristics"] = _publish_abs_dataset(
            con,
            stage,
            "census_abs_owner_characteristics",
            [
                (f"{ABS_BASE}/2024/ABSCBO2024.zip", "abscbo_2024", False),
                (f"{ABS_BASE}/2023/AB2300CSCBO.zip", "abscbo_2023", False),
                (f"{ABS_BASE}/2022/AB2200CSCBO.zip", "abscbo_2022", True),
                (f"{ABS_BASE}/2021/AB2100CSCBO.zip", "abscbo_2021", True),
            ],
            exclude_2024_for_labels=set(),
            btree_cols=["naics_2022", "geo_id", "state_fips", "cbsa_code"],
            bitmap_cols=["year", "geo_level", "qdesc_label"],
        )

        # 2. Company Summary (2024 single-year + multi-year series excluding 2024)
        my_labels = {f"abscs_my_{s}" for s in ("A", "B", "C", "D")}
        results["census_abs_company_summary"] = _publish_abs_dataset(
            con,
            stage,
            "census_abs_company_summary",
            [(f"{ABS_BASE}/2024/ABSCS2024.zip", "abscs_2024", False)]
            + [(f"{ABS_BASE}/2024/AB00MYCSA01{s}.zip", f"abscs_my_{s}", False) for s in ("A", "B", "C", "D")],
            exclude_2024_for_labels=my_labels,
            btree_cols=["naics_2022", "geo_id", "state_fips", "cbsa_code", "county_fips"],
            bitmap_cols=["year", "geo_level"],
        )

        # 3. Characteristics of Businesses (2024)
        results["census_abs_business_characteristics"] = _publish_abs_dataset(
            con,
            stage,
            "census_abs_business_characteristics",
            [(f"{ABS_BASE}/2024/ABSCB2024.zip", "abscb_2024", False)],
            exclude_2024_for_labels=set(),
            btree_cols=["naics_2022", "geo_id", "state_fips", "cbsa_code"],
            bitmap_cols=["year", "geo_level", "qdesc_label"],
        )

        status = "success"
        return {"status": "success", "feed": FEED, "datasets": results}
    except Exception as exc:
        err_msg = f"{type(exc).__name__}: {exc}"
        raise
    finally:
        shutil.rmtree(stage, ignore_errors=True)
        post_trigger_callback(
            trigger_callback_url,
            {"status": status, "feed": "census_abs", "rows": sum(results.values()), "error": err_msg},
        )


@app.function(
    secrets=MODAL_SECRETS,
    cpu=8,
    memory=32768,
    ephemeral_disk=524288,
    timeout=3600,
    retries=0,
)
def ingest_census_nesd(trigger_callback_url: str | None = None) -> dict:
    stage = tempfile.mkdtemp(prefix="census_nesd_")
    results: dict[str, int] = {}
    status = "error"
    err_msg: str | None = None
    try:
        con = _new_con(stage, threads=8)
        _load_naics_concordance(con)

        # 1. NES-D Company Summary (2024 single-year + multi-year series excluding 2024)
        my_labels = {f"nesd_my_{s}" for s in ("A", "B", "C", "D")}
        results["census_nesd_company_summary"] = _publish_abs_dataset(
            con,
            stage,
            "census_nesd_company_summary",
            [(f"{ABS_BASE}/2024/ABSNESD2024.zip", "nesd_2024", False)]
            + [(f"{ABS_BASE}/2024/AB00MYNESD01{s}.zip", f"nesd_my_{s}", False) for s in ("A", "B", "C", "D")],
            exclude_2024_for_labels=my_labels,
            btree_cols=["naics_2022", "geo_id", "state_fips", "cbsa_code", "county_fips"],
            bitmap_cols=["year", "geo_level"],
        )

        # 2. NES-D Owner Characteristics (2024)
        results["census_nesd_owner_characteristics"] = _publish_abs_dataset(
            con,
            stage,
            "census_nesd_owner_characteristics",
            [(f"{ABS_BASE}/2024/ABSNESDO2024.zip", "nesdo_2024", False)],
            exclude_2024_for_labels=set(),
            btree_cols=["naics_2022", "geo_id", "state_fips", "cbsa_code"],
            bitmap_cols=["year", "geo_level", "qdesc_label"],
        )

        status = "success"
        return {"status": "success", "feed": FEED, "datasets": results}
    except Exception as exc:
        err_msg = f"{type(exc).__name__}: {exc}"
        raise
    finally:
        shutil.rmtree(stage, ignore_errors=True)
        post_trigger_callback(
            trigger_callback_url,
            {"status": status, "feed": "census_nesd", "rows": sum(results.values()), "error": err_msg},
        )
