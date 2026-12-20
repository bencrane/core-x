"""USPTO PatentsView bulk grants, disambiguated assignees, and government-interest contract links.

Modal app: ``uspto-patents-pipelines``
Ledger: ``ops.uspto_patents_runs``
Upstream: Zenodo Record 15783125 (final PatentsView bulk TSV release mirror).
Outputs (Gen-3 Lance v2.1 on Cloudflare R2):
  - ``s3://data-sink/active/uspto_patent_gov_interest/``
  - ``s3://data-sink/active/uspto_patent_grants/``
  - ``s3://data-sink/active/uspto_patent_assignees/``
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
    curl_download_to_file,
    ledger_finish,
    ledger_start,
    post_trigger_callback,
    publish_duckdb_query_to_lance,
    utc_watermark,
)

FEED = "uspto_patents"
LEDGER_TABLE = "uspto_patents_runs"
ZENODO_API_URL = "https://zenodo.org/api/records/15783125"

image = build_ingest_image(local_packages=("pipelines.uspto_patents",))
app = modal.App("uspto-patents-pipelines", image=image)


def _fetch_zenodo_files() -> dict[str, str]:
    from curl_cffi import requests as creq

    r = creq.get(ZENODO_API_URL, impersonate="chrome", timeout=30)
    if r.status_code >= 400:
        raise RuntimeError(f"Zenodo API HTTP {r.status_code}")
    return {f["key"]: f["links"]["self"] for f in r.json().get("files", [])}


def _dl_unzip_tsv(url_map: dict[str, str], key: str, stage: str) -> str:
    if key not in url_map:
        raise RuntimeError(f"Missing Zenodo file key: {key}")
    zp = os.path.join(stage, key)
    print(f"Downloading PatentsView {key}", flush=True)
    curl_download_to_file(url_map[key], zp, timeout=600)
    out_tsv = os.path.join(stage, key.replace(".zip", ""))
    with zipfile.ZipFile(zp) as zf:
        members = [m for m in zf.namelist() if m.lower().endswith(".tsv")]
        if not members:
            raise RuntimeError(f"No TSV member inside {key}")
        with zf.open(members[0]) as src, open(out_tsv, "wb") as dst:
            shutil.copyfileobj(src, dst)
    os.unlink(zp)
    return out_tsv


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
    def _want(k: str) -> bool:
        return not wanted or k in wanted

    stage = tempfile.mkdtemp(prefix="uspto_pat_")
    wm = utc_watermark()
    con = duckdb.connect(":memory:")
    con.execute("PRAGMA threads=8;")
    con.execute(f"PRAGMA temp_directory='{stage}';")
    results: dict[str, int] = {}
    errors: dict[str, str] = {}

    try:
        url_map = _fetch_zenodo_files()
        print(f"Resolved {len(url_map)} files from Zenodo record 15783125", flush=True)

        # 3A: Government-interest contract-linked patents & pre-grant applications
        if _want("gov_interest"):
            ds = "uspto_patent_gov_interest"
            uri = ACTIVE_BASE + ds + "/"
            rid = ledger_start(LEDGER_TABLE, FEED, ds, uri)
            sub_stage = os.path.join(stage, "gi")
            os.makedirs(sub_stage, exist_ok=True)
            try:
                g_gi = _dl_unzip_tsv(url_map, "g_gov_interest.tsv.zip", sub_stage)
                g_c = _dl_unzip_tsv(url_map, "g_gov_interest_contracts.tsv.zip", sub_stage)
                g_o = _dl_unzip_tsv(url_map, "g_gov_interest_org.tsv.zip", sub_stage)
                pg_gi = _dl_unzip_tsv(url_map, "pg_gov_interest.tsv.zip", sub_stage)
                pg_c = _dl_unzip_tsv(url_map, "pg_gov_interest_contracts.tsv.zip", sub_stage)
                pg_o = _dl_unzip_tsv(url_map, "pg_gov_interest_org.tsv.zip", sub_stage)

                for tbl, path in [
                    ("g_gi", g_gi), ("g_c", g_c), ("g_o", g_o),
                    ("pg_gi", pg_gi), ("pg_c", pg_c), ("pg_o", pg_o),
                ]:
                    con.execute(
                        f"CREATE OR REPLACE TEMP TABLE {tbl} AS "
                        f"SELECT * FROM read_csv('{path}', delim='\\t', header=true, quote='\"', all_varchar=true, parallel=false, null_padding=true, ignore_errors=true)"
                    )

                sql = f"""
                SELECT
                    g.patent_id AS document_id,
                    'grant' AS record_type,
                    g.patent_id,
                    CAST(NULL AS VARCHAR) AS pgpub_id,
                    c.contract_award_number,
                    o.gi_organization_id AS organization_id,
                    o.level_one,
                    o.level_two,
                    o.level_three,
                    o.fedagency_name,
                    g.gi_statement,
                    '{wm}' AS ingested_at_utc
                FROM g_gi g
                LEFT JOIN g_c c ON g.patent_id = c.patent_id
                LEFT JOIN g_o o ON g.patent_id = o.patent_id
                UNION ALL
                SELECT
                    p.pgpub_id AS document_id,
                    'pgpub' AS record_type,
                    CAST(NULL AS VARCHAR) AS patent_id,
                    p.pgpub_id,
                    c.contract_award_number,
                    o.gi_organization_id AS organization_id,
                    o.level_one,
                    o.level_two,
                    o.level_three,
                    o.fedagency_name,
                    p.gi_statement,
                    '{wm}' AS ingested_at_utc
                FROM pg_gi p
                LEFT JOIN pg_c c ON p.pgpub_id = c.pgpub_id
                LEFT JOIN pg_o o ON p.pgpub_id = o.pgpub_id
                """
                rows, idxs = publish_duckdb_query_to_lance(
                    con,
                    sql,
                    uri,
                    btree_cols=["document_id", "patent_id", "pgpub_id", "contract_award_number", "fedagency_name"],
                    bitmap_cols=["record_type", "level_one"],
                    stage_root=stage,
                )
                ledger_finish(LEDGER_TABLE, rid, feed=FEED, dataset=ds, dataset_uri=uri, status="success", rows_written=rows, indices_built=idxs, watermark=wm)
                results[ds] = rows
                con.execute("CREATE OR REPLACE TEMP TABLE g_gi_ids AS SELECT DISTINCT patent_id FROM g_gi WHERE patent_id IS NOT NULL")
                for t in ("g_gi", "g_c", "g_o", "pg_gi", "pg_c", "pg_o"):
                    con.execute(f"DROP TABLE IF EXISTS {t}")
                shutil.rmtree(sub_stage, ignore_errors=True)
            except Exception as exc:  # noqa: BLE001
                errors[ds] = str(exc)
                ledger_finish(LEDGER_TABLE, rid, feed=FEED, dataset=ds, dataset_uri=uri, status="error", rows_written=0, indices_built=[], watermark=wm, error=str(exc))

        # 3B: Granted patents + application filing dates + primary/all CPC subclasses
        if _want("grants"):
            ds = "uspto_patent_grants"
            uri = ACTIVE_BASE + ds + "/"
            rid = ledger_start(LEDGER_TABLE, FEED, ds, uri)
            sub_stage = os.path.join(stage, "grants")
            os.makedirs(sub_stage, exist_ok=True)
            try:
                g_pat = _dl_unzip_tsv(url_map, "g_patent.tsv.zip", sub_stage)
                g_app = _dl_unzip_tsv(url_map, "g_application.tsv.zip", sub_stage)
                g_cpc = _dl_unzip_tsv(url_map, "g_cpc_current.tsv.zip", sub_stage)

                # Ensure g_gi_ids exists even when invoked with only="grants"
                has_gi_tbl = con.execute("SELECT COUNT(*) FROM information_schema.tables WHERE table_name='g_gi_ids'").fetchone()[0] > 0
                if not has_gi_tbl:
                    g_gi_tmp = _dl_unzip_tsv(url_map, "g_gov_interest.tsv.zip", sub_stage)
                    con.execute(
                        f"CREATE OR REPLACE TEMP TABLE g_gi_ids AS SELECT DISTINCT patent_id FROM "
                        f"read_csv('{g_gi_tmp}', delim='\\t', header=true, quote='\"', all_varchar=true, parallel=false, null_padding=true, ignore_errors=true) "
                        f"WHERE patent_id IS NOT NULL"
                    )
                    os.unlink(g_gi_tmp)

                con.execute(
                    f"CREATE OR REPLACE TEMP TABLE g_pat AS "
                    f"SELECT * FROM read_csv('{g_pat}', delim='\\t', header=true, quote='\"', all_varchar=true, parallel=false, null_padding=true, ignore_errors=true)"
                )
                con.execute(
                    f"CREATE OR REPLACE TEMP TABLE g_app AS "
                    f"SELECT * FROM read_csv('{g_app}', delim='\\t', header=true, quote='\"', all_varchar=true, parallel=false, null_padding=true, ignore_errors=true)"
                )
                con.execute(
                    f"""
                    CREATE OR REPLACE TEMP TABLE g_cpc_agg AS
                    SELECT
                        patent_id,
                        COALESCE(
                            MIN(cpc_subclass) FILTER (WHERE cpc_type = 'inventional' OR cpc_sequence = '0'),
                            MIN(cpc_subclass)
                        ) AS primary_cpc_subclass,
                        COALESCE(
                            MIN(cpc_group) FILTER (WHERE cpc_type = 'inventional' OR cpc_sequence = '0'),
                            MIN(cpc_group)
                        ) AS primary_cpc_group,
                        string_agg(DISTINCT cpc_subclass, '|' ORDER BY cpc_subclass) AS all_cpc_subclasses
                    FROM read_csv('{g_cpc}', delim='\\t', header=true, quote='\"', all_varchar=true, parallel=false, null_padding=true, ignore_errors=true)
                    GROUP BY patent_id
                    """
                )
                sql = f"""
                SELECT
                    p.patent_id,
                    p.patent_type,
                    p.patent_date,
                    p.patent_title,
                    p.wipo_kind,
                    TRY_CAST(p.num_claims AS INTEGER) AS num_claims,
                    TRY_CAST(p.withdrawn AS INTEGER) AS withdrawn,
                    a.application_id,
                    a.filing_date,
                    a.series_code,
                    c.primary_cpc_subclass,
                    c.primary_cpc_group,
                    c.all_cpc_subclasses,
                    (gi.patent_id IS NOT NULL) AS has_gov_interest,
                    '{wm}' AS ingested_at_utc
                FROM g_pat p
                LEFT JOIN g_app a ON p.patent_id = a.patent_id
                LEFT JOIN g_cpc_agg c ON p.patent_id = c.patent_id
                LEFT JOIN g_gi_ids gi ON p.patent_id = gi.patent_id
                """
                rows, idxs = publish_duckdb_query_to_lance(
                    con,
                    sql,
                    uri,
                    btree_cols=["patent_id", "patent_date", "filing_date", "primary_cpc_subclass", "application_id"],
                    bitmap_cols=["patent_type", "has_gov_interest", "wipo_kind"],
                    stage_root=stage,
                )
                ledger_finish(LEDGER_TABLE, rid, feed=FEED, dataset=ds, dataset_uri=uri, status="success", rows_written=rows, indices_built=idxs, watermark=wm)
                results[ds] = rows
                for t in ("g_pat", "g_app", "g_cpc_agg"):
                    con.execute(f"DROP TABLE IF EXISTS {t}")
                shutil.rmtree(sub_stage, ignore_errors=True)
            except Exception as exc:  # noqa: BLE001
                errors[ds] = str(exc)
                ledger_finish(LEDGER_TABLE, rid, feed=FEED, dataset=ds, dataset_uri=uri, status="error", rows_written=0, indices_built=[], watermark=wm, error=str(exc))

        # 3C: Disambiguated assignees (granted + pre-grant) with optional location enrichment
        if _want("assignees"):
            ds = "uspto_patent_assignees"
            uri = ACTIVE_BASE + ds + "/"
            rid = ledger_start(LEDGER_TABLE, FEED, ds, uri)
            sub_stage = os.path.join(stage, "assignees")
            os.makedirs(sub_stage, exist_ok=True)
            try:
                g_asg = _dl_unzip_tsv(url_map, "g_assignee_disambiguated.tsv.zip", sub_stage)
                pg_asg = _dl_unzip_tsv(url_map, "pg_assignee_disambiguated.tsv.zip", sub_stage)
                loc_join = ""
                loc_cols = """
                    CAST(NULL AS VARCHAR) AS disambig_city,
                    CAST(NULL AS VARCHAR) AS disambig_state,
                    CAST(NULL AS VARCHAR) AS disambig_country,
                    CAST(NULL AS DOUBLE) AS latitude,
                    CAST(NULL AS DOUBLE) AS longitude
                """
                if "g_location_disambiguated.tsv.zip" in url_map:
                    g_loc = _dl_unzip_tsv(url_map, "g_location_disambiguated.tsv.zip", sub_stage)
                    con.execute(
                        f"CREATE OR REPLACE TEMP TABLE g_loc AS "
                        f"SELECT location_id, ANY_VALUE(disambig_city) AS disambig_city, "
                        f"ANY_VALUE(disambig_state) AS disambig_state, ANY_VALUE(disambig_country) AS disambig_country, "
                        f"ANY_VALUE(TRY_CAST(latitude AS DOUBLE)) AS latitude, ANY_VALUE(TRY_CAST(longitude AS DOUBLE)) AS longitude "
                        f"FROM read_csv('{g_loc}', delim='\\t', header=true, quote='\"', all_varchar=true, parallel=false, null_padding=true, ignore_errors=true) "
                        f"GROUP BY location_id"
                    )
                    loc_join = "LEFT JOIN g_loc l ON u.location_id = l.location_id"
                    loc_cols = "l.disambig_city, l.disambig_state, l.disambig_country, l.latitude, l.longitude"

                con.execute(
                    f"""
                    CREATE OR REPLACE TEMP TABLE u_asg AS
                    SELECT
                        patent_id AS document_id,
                        'grant' AS record_type,
                        patent_id,
                        CAST(NULL AS VARCHAR) AS pgpub_id,
                        assignee_sequence,
                        assignee_id,
                        disambig_assignee_organization,
                        disambig_assignee_individual_name_first,
                        disambig_assignee_individual_name_last,
                        assignee_type,
                        location_id
                    FROM read_csv('{g_asg}', delim='\\t', header=true, quote='\"', all_varchar=true, parallel=false, null_padding=true, ignore_errors=true)
                    UNION ALL
                    SELECT
                        pgpub_id AS document_id,
                        'pgpub' AS record_type,
                        CAST(NULL AS VARCHAR) AS patent_id,
                        pgpub_id,
                        assignee_sequence,
                        assignee_id,
                        disambig_assignee_organization,
                        disambig_assignee_individual_name_first,
                        disambig_assignee_individual_name_last,
                        assignee_type,
                        location_id
                    FROM read_csv('{pg_asg}', delim='\\t', header=true, quote='\"', all_varchar=true, parallel=false, null_padding=true, ignore_errors=true)
                    """
                )
                sql = f"""
                SELECT
                    u.document_id,
                    u.record_type,
                    u.patent_id,
                    u.pgpub_id,
                    u.assignee_sequence,
                    u.assignee_id,
                    u.disambig_assignee_organization,
                    u.disambig_assignee_individual_name_first,
                    u.disambig_assignee_individual_name_last,
                    u.assignee_type,
                    u.location_id,
                    {loc_cols},
                    '{wm}' AS ingested_at_utc
                FROM u_asg u
                {loc_join}
                """
                rows, idxs = publish_duckdb_query_to_lance(
                    con,
                    sql,
                    uri,
                    btree_cols=["document_id", "patent_id", "assignee_id", "disambig_assignee_organization"],
                    bitmap_cols=["record_type", "assignee_type", "disambig_state", "disambig_country"],
                    stage_root=stage,
                )
                ledger_finish(LEDGER_TABLE, rid, feed=FEED, dataset=ds, dataset_uri=uri, status="success", rows_written=rows, indices_built=idxs, watermark=wm)
                results[ds] = rows
                con.execute("DROP TABLE IF EXISTS u_asg")
                con.execute("DROP TABLE IF EXISTS g_loc")
                shutil.rmtree(sub_stage, ignore_errors=True)
            except Exception as exc:  # noqa: BLE001
                errors[ds] = str(exc)
                ledger_finish(LEDGER_TABLE, rid, feed=FEED, dataset=ds, dataset_uri=uri, status="error", rows_written=0, indices_built=[], watermark=wm, error=str(exc))

        status = "error" if errors else "success"
        payload = {"status": status, "feed": FEED, "rows": sum(results.values()), "datasets": results, "errors": errors}
        post_trigger_callback(trigger_callback_url, payload)
        if errors:
            raise RuntimeError(f"uspto_patents errors: {errors}")
        return payload
    finally:
        con.close()
        shutil.rmtree(stage, ignore_errors=True)
