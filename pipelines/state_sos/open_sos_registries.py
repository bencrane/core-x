"""Modal pipeline — Free open-data Secretary of State / franchise business registries
for Connecticut (``data.ct.gov/n7gp-d28j``), Oregon (``data.oregon.gov/tckn-sxa6``),
and Texas (``data.texas.gov/9cir-efmm``).

Uses parallel SODA ``/resource/<id>.csv`` pagination and local NVMe Lance v2.1 publishing.
"""

from __future__ import annotations

import os
import shutil
import tempfile

import modal

from core.name_norm import name_norm
from pipelines._shared.public_ingest_common import (
    ACTIVE_BASE,
    MODAL_SECRETS,
    build_ingest_image,
    download_socrata_soda_parallel_csv,
    ledger_finish,
    ledger_start,
    post_trigger_callback,
    publish_duckdb_query_to_lance,
    sql_ident,
    utc_watermark,
)

FEED = "state_sos_open"
LEDGER_TABLE = "state_sos_open_runs"

app = modal.App("state-sos-open-pipelines", image=build_ingest_image(local_packages=("pipelines.state_sos",)))


def _new_con(stage: str, threads: int = 6):
    import duckdb

    spill = os.path.join(stage, "spill")
    os.makedirs(spill, exist_ok=True)
    con = duckdb.connect(":memory:")
    con.execute(f"PRAGMA threads={threads};")
    con.execute(f"PRAGMA temp_directory='{spill}';")
    return con


def _load_csv(con, path: str, tbl: str) -> list[str]:
    con.execute(
        f"""
        CREATE OR REPLACE TEMP TABLE {tbl} AS
        SELECT * FROM read_csv(
            '{path}',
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
    return [r[0] for r in con.execute(f"DESCRIBE {tbl}").fetchall()]


def _c(cols: list[str], name: str) -> str:
    return f"NULLIF(TRIM(CAST({sql_ident(name)} AS VARCHAR)), '')" if name in cols else "NULL::VARCHAR"


def _d(cols: list[str], name: str, *, null_sentinel_year_1: bool = False) -> str:
    expr = _c(cols, name)
    if expr == "NULL::VARCHAR":
        return "NULL::DATE"
    parsed = f"COALESCE(TRY_CAST({expr} AS DATE), TRY_CAST(TRY_STRPTIME({expr}, '%m/%d/%Y') AS DATE))"
    if null_sentinel_year_1:
        return f"CASE WHEN {parsed} <= DATE '0001-12-31' THEN NULL::DATE ELSE {parsed} END"
    return parsed


@app.function(
    secrets=MODAL_SECRETS,
    cpu=6,
    memory=24576,
    ephemeral_disk=524288,
    timeout=3600,
    retries=0,
)
def ingest_ct_sos_entities(trigger_callback_url: str | None = None) -> dict:
    ds_name = "ct_sos_entities"
    uri = ACTIVE_BASE + ds_name + "/"
    rid = ledger_start(LEDGER_TABLE, FEED, ds_name, uri)
    stage = tempfile.mkdtemp(prefix="ct_sos_")
    wm = utc_watermark()
    status = "error"
    err_msg: str | None = None
    rows = 0

    try:
        csv_path = os.path.join(stage, "ct_sos.csv")
        download_socrata_soda_parallel_csv("data.ct.gov", "n7gp-d28j", csv_path, page_size=100_000, workers=6)
        con = _new_con(stage, threads=6)
        cols = _load_csv(con, csv_path, "r_ct")
        name_e = _c(cols, "name")
        sql = f"""
            SELECT
                {_c(cols, 'id')} AS entity_id,
                {name_e} AS entity_name,
                {name_norm(name_e)} AS normalized_entity_name,
                {_c(cols, 'business_type')} AS business_type,
                {_c(cols, 'status')} AS status,
                {_c(cols, 'sub_status')} AS sub_status,
                {_c(cols, 'citizenship')} AS citizenship,
                {_c(cols, 'state_or_territory_formation')} AS state_or_territory_formation,
                {_d(cols, 'date_registration', null_sentinel_year_1=True)} AS registration_date,
                {_d(cols, 'dissolution_date', null_sentinel_year_1=True)} AS dissolution_date,
                {_c(cols, 'reason_for_administrative')} AS admin_dissolution_reason,
                {_c(cols, 'naics_code')} AS naics_code,
                {_c(cols, 'naics_sub_code')} AS naics_sub_code,
                {_c(cols, 'billingstreet')} AS billingstreet,
                {_c(cols, 'billingcity')} AS billingcity,
                {_c(cols, 'billingstate')} AS billingstate,
                {_c(cols, 'billingpostalcode')} AS zip_code,
                {_c(cols, 'woman_owned_organization')} AS woman_owned_organization,
                {_c(cols, 'veteran_owned_organization')} AS veteran_owned_organization,
                {_c(cols, 'minority_owned_organization')} AS minority_owned_organization,
                {_c(cols, 'total_authorized_shares')} AS total_authorized_shares,
                {_c(cols, 'accountnumber')} AS accountnumber,
                CAST('{wm}' AS DATE) AS snapshot_date
            FROM r_ct
        """
        rows, idxs = publish_duckdb_query_to_lance(
            con,
            sql,
            uri,
            btree_cols=["entity_id", "normalized_entity_name", "registration_date", "naics_code", "zip_code"],
            bitmap_cols=["status", "business_type"],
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
    timeout=3600,
    retries=0,
)
def ingest_or_sos_businesses(trigger_callback_url: str | None = None) -> dict:
    ds_name = "or_sos_businesses"
    uri = ACTIVE_BASE + ds_name + "/"
    rid = ledger_start(LEDGER_TABLE, FEED, ds_name, uri)
    stage = tempfile.mkdtemp(prefix="or_sos_")
    wm = utc_watermark()
    status = "error"
    err_msg: str | None = None
    rows = 0

    try:
        csv_path = os.path.join(stage, "or_sos.csv")
        download_socrata_soda_parallel_csv("data.oregon.gov", "tckn-sxa6", csv_path, page_size=100_000, workers=6)
        con = _new_con(stage, threads=6)
        cols = _load_csv(con, csv_path, "r_or")
        bname = _c(cols, "business_name")
        sql = f"""
            SELECT
                {_c(cols, 'registry_number')} AS registry_number,
                {bname} AS business_name,
                {name_norm(bname)} AS normalized_business_name,
                {_c(cols, 'entity_type')} AS entity_type,
                {_d(cols, 'registry_date')} AS registry_date,
                {_c(cols, 'associated_name_type')} AS associated_name_type,
                {_c(cols, 'first_name')} AS first_name,
                {_c(cols, 'middle_name')} AS middle_name,
                {_c(cols, 'last_name')} AS last_name,
                {_c(cols, 'entity_of_record_reg_number')} AS entity_of_record_reg_number,
                {_c(cols, 'entity_of_record_name')} AS entity_of_record_name,
                {_c(cols, 'address')} AS address,
                {_c(cols, 'address_continued')} AS address_continued,
                {_c(cols, 'city')} AS city,
                {_c(cols, 'state')} AS state,
                {_c(cols, 'zip')} AS zip_code,
                {_c(cols, 'jurisdiction')} AS jurisdiction,
                {_c(cols, 'business_details')} AS business_details,
                CAST('{wm}' AS DATE) AS snapshot_date
            FROM r_or
        """
        rows, idxs = publish_duckdb_query_to_lance(
            con,
            sql,
            uri,
            btree_cols=["registry_number", "normalized_business_name", "registry_date", "zip_code"],
            bitmap_cols=["entity_type", "associated_name_type"],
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
    timeout=3600,
    retries=0,
)
def ingest_tx_sos_franchise(trigger_callback_url: str | None = None) -> dict:
    ds_name = "tx_sos_franchise_entities"
    uri = ACTIVE_BASE + ds_name + "/"
    rid = ledger_start(LEDGER_TABLE, FEED, ds_name, uri)
    stage = tempfile.mkdtemp(prefix="tx_sos_")
    wm = utc_watermark()
    status = "error"
    err_msg: str | None = None
    rows = 0

    try:
        csv_path = os.path.join(stage, "tx_sos.csv")
        download_socrata_soda_parallel_csv("data.texas.gov", "9cir-efmm", csv_path, page_size=100_000, workers=6)
        con = _new_con(stage, threads=6)
        cols = _load_csv(con, csv_path, "r_tx")
        tname = _c(cols, "taxpayer_name")
        sql = f"""
            SELECT
                {_c(cols, 'taxpayer_number')} AS taxpayer_number,
                {tname} AS taxpayer_name,
                {name_norm(tname)} AS normalized_taxpayer_name,
                {_c(cols, 'secretary_of_state_sos_or_coa_file_number')} AS sos_file_number,
                {_c(cols, 'taxpayer_organizational_type')} AS org_type_code,
                {_d(cols, 'sos_charter_date')} AS sos_charter_date,
                {_d(cols, 'sos_status_date')} AS sos_status_date,
                {_c(cols, 'sos_status_code')} AS sos_status_code,
                {_c(cols, 'right_to_transact_business_code')} AS right_to_transact_business_code,
                {_d(cols, 'responsibility_beginning_date')} AS responsibility_beginning_date,
                {_c(cols, '_621111')} AS naics_code,
                {_c(cols, 'taxpayer_address')} AS taxpayer_address,
                {_c(cols, 'taxpayer_city')} AS taxpayer_city,
                {_c(cols, 'taxpayer_state')} AS taxpayer_state,
                {_c(cols, 'taxpayer_zip')} AS zip_code,
                {_c(cols, 'taxpayer_county_code')} AS taxpayer_county_code,
                CAST('{wm}' AS DATE) AS snapshot_date
            FROM r_tx
        """
        rows, idxs = publish_duckdb_query_to_lance(
            con,
            sql,
            uri,
            btree_cols=["taxpayer_number", "sos_file_number", "normalized_taxpayer_name", "sos_charter_date", "naics_code", "zip_code"],
            bitmap_cols=["sos_status_code", "right_to_transact_business_code", "org_type_code"],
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
