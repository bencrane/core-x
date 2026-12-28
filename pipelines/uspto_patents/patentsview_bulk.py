"""USPTO Patents data plane — Historical PatentsView (<=2024) + Live USPTO Open Data Portal (2025+).

Modal app: ``uspto-patents-pipelines``
Ledgers:
  - ``ops.uspto_patents_runs`` (run-level execution & row counts, monitored by ops-watchdog)
  - ``ops.uspto_patents_ingested_files`` (per-ZIP incremental watermark across ODP products)

R2 Landing Cache (landed once sequentially at concurrency=1 to guarantee zero USPTO throttling):
  - ``s3://data-sink/landing/uspto/patents/{PTGRXML,APPXML,PASYR,PASDL,PTMNFEE2}/<file>.zip``

R2 Active Lance v2.1 Datasets:
  - ``s3://data-sink/active/uspto_patent_grants/``             (1976–present granted patents)
  - ``s3://data-sink/active/uspto_patent_applications/``       (2025–present pre-grant published applications)
  - ``s3://data-sink/active/uspto_patent_fulltext/``           (abstract, claims, spec, drawing captions & figure manifest)
  - ``s3://data-sink/active/uspto_patent_assignees/``          (1976–present assignees across grants & applications)
  - ``s3://data-sink/active/uspto_patent_inventors/``          (inventors + locations across grants & applications)
  - ``s3://data-sink/active/uspto_patent_gov_interest/``       (1976–present federal agency & contract/grant links)
  - ``s3://data-sink/active/uspto_patent_assignments/``        (1900–present ownership transfers, M&A & security liens)
  - ``s3://data-sink/active/uspto_patent_maintenance_events/`` (1981–present maintenance fee payments & expirations)
  - ``s3://data-sink/active/uspto_patent_drawing_assets/``     (on-demand high-res drawing PDFs + rendered PNG sheets)
"""

from __future__ import annotations

import concurrent.futures
import os
import shutil
import tempfile
import zipfile
from typing import Any

import modal
import pyarrow as pa

from pipelines._shared.public_ingest_common import (
    ACTIVE_BASE,
    BUCKET,
    DATA_STORAGE_VERSION,
    MAX_ROWS_PER_FILE,
    MODAL_SECRETS,
    build_ingest_image,
    curl_download_to_file,
    ledger_finish,
    ledger_start,
    post_trigger_callback,
    publish_duckdb_query_to_lance,
    r2_storage_options,
    s3_client,
    utc_watermark,
)

FEED = "uspto_patents"
LEDGER_TABLE = "uspto_patents_runs"
ZENODO_API_URL = "https://zenodo.org/api/records/15783125"

USPTO_SECRETS = [*MODAL_SECRETS, modal.Secret.from_name("uspto-api")]

image = (
    modal.Image.debian_slim(python_version="3.12")
    .pip_install(
        "duckdb>=1.5,<2",
        "pylance>=7",
        "pyarrow>=17",
        "boto3>=1.34",
        "requests>=2.32",
        "psycopg[binary]>=3.2",
        "fastexcel>=0.11",
        "openpyxl>=3.1",
        "curl_cffi>=0.7",
        "lxml>=5.2",
        "pypdfium2>=4.30",
        "Pillow>=10.4",
    )
    .env(
        {
            "TMPDIR": "/tmp",
            "LANCE_MEM_POOL_SIZE": str(48 * 1024**3),
            "LANCE_MAX_TEMP_DIRECTORY_SIZE": str(300 * 1024**3),
            "AWS_RESPONSE_CHECKSUM_VALIDATION": "when_required",
            "AWS_REQUEST_CHECKSUM_CALCULATION": "when_required",
        }
    )
    .add_local_python_source("core", "pipelines._shared", "pipelines.uspto_patents")
)
app = modal.App("uspto-patents-pipelines", image=image)

# ──────────────────────────────────────────────────────────────────────────────
# Explicit PyArrow Schemas (prevents string vs large_string drift on merge_insert)
# ──────────────────────────────────────────────────────────────────────────────
GRANTS_SCHEMA = pa.schema(
    [
        pa.field("patent_id", pa.string()),
        pa.field("patent_type", pa.string()),
        pa.field("patent_date", pa.string()),
        pa.field("patent_title", pa.string()),
        pa.field("wipo_kind", pa.string()),
        pa.field("num_claims", pa.int32()),
        pa.field("withdrawn", pa.int32()),
        pa.field("application_id", pa.string()),
        pa.field("filing_date", pa.string()),
        pa.field("series_code", pa.string()),
        pa.field("primary_cpc_subclass", pa.string()),
        pa.field("primary_cpc_group", pa.string()),
        pa.field("all_cpc_subclasses", pa.string()),
        pa.field("has_gov_interest", pa.bool_()),
        pa.field("ingested_at_utc", pa.string()),
    ]
)

APPLICATIONS_SCHEMA = pa.schema(
    [
        pa.field("pgpub_id", pa.string()),
        pa.field("wipo_kind", pa.string()),
        pa.field("published_date", pa.string()),
        pa.field("application_id", pa.string()),
        pa.field("filing_date", pa.string()),
        pa.field("series_code", pa.string()),
        pa.field("application_type", pa.string()),
        pa.field("invention_title", pa.string()),
        pa.field("primary_assignee_name", pa.string()),
        pa.field("primary_assignee_city", pa.string()),
        pa.field("primary_assignee_state", pa.string()),
        pa.field("primary_assignee_country", pa.string()),
        pa.field("inventor_count", pa.int32()),
        pa.field("primary_inventor_name", pa.string()),
        pa.field("num_claims", pa.int32()),
        pa.field("num_figures", pa.int32()),
        pa.field("primary_cpc_subclass", pa.string()),
        pa.field("primary_cpc_group", pa.string()),
        pa.field("all_cpc_subclasses", pa.string()),
        pa.field("has_gov_interest", pa.bool_()),
        pa.field("source_file", pa.string()),
        pa.field("ingested_at_utc", pa.string()),
    ]
)

FULLTEXT_SCHEMA = pa.schema(
    [
        pa.field("document_uid", pa.string()),
        pa.field("record_type", pa.string()),
        pa.field("document_id", pa.string()),
        pa.field("patent_id", pa.string()),
        pa.field("pgpub_id", pa.string()),
        pa.field("application_id", pa.string()),
        pa.field("published_date", pa.string()),
        pa.field("filing_date", pa.string()),
        pa.field("invention_title", pa.string()),
        pa.field("primary_assignee_name", pa.string()),
        pa.field("primary_cpc_subclass", pa.string()),
        pa.field("primary_cpc_group", pa.string()),
        pa.field("all_cpc_subclasses", pa.string()),
        pa.field("abstract_text", pa.string()),
        pa.field("independent_claim_1", pa.string()),
        pa.field("claims_json", pa.string()),
        pa.field("brief_description_of_drawings", pa.string()),
        pa.field("figures_json", pa.string()),
        pa.field("num_figures", pa.int32()),
        pa.field("num_drawing_sheets", pa.int32()),
        pa.field("gov_interest_statement", pa.string()),
        pa.field("specification_text", pa.string()),
        pa.field("source_file", pa.string()),
        pa.field("ingested_at_utc", pa.string()),
    ]
)

ASSIGNEES_SCHEMA = pa.schema(
    [
        pa.field("document_id", pa.string()),
        pa.field("record_type", pa.string()),
        pa.field("patent_id", pa.string()),
        pa.field("pgpub_id", pa.string()),
        pa.field("assignee_sequence", pa.string()),
        pa.field("assignee_id", pa.string()),
        pa.field("disambig_assignee_organization", pa.string()),
        pa.field("disambig_assignee_individual_name_first", pa.string()),
        pa.field("disambig_assignee_individual_name_last", pa.string()),
        pa.field("assignee_type", pa.string()),
        pa.field("location_id", pa.string()),
        pa.field("disambig_city", pa.string()),
        pa.field("disambig_state", pa.string()),
        pa.field("disambig_country", pa.string()),
        pa.field("latitude", pa.float64()),
        pa.field("longitude", pa.float64()),
        pa.field("ingested_at_utc", pa.string()),
    ]
)

INVENTORS_SCHEMA = pa.schema(
    [
        pa.field("inventor_row_uid", pa.string()),
        pa.field("record_type", pa.string()),
        pa.field("document_id", pa.string()),
        pa.field("patent_id", pa.string()),
        pa.field("pgpub_id", pa.string()),
        pa.field("application_id", pa.string()),
        pa.field("published_date", pa.string()),
        pa.field("inventor_sequence", pa.string()),
        pa.field("first_name", pa.string()),
        pa.field("last_name", pa.string()),
        pa.field("full_name", pa.string()),
        pa.field("city", pa.string()),
        pa.field("state", pa.string()),
        pa.field("country", pa.string()),
        pa.field("source_file", pa.string()),
        pa.field("ingested_at_utc", pa.string()),
    ]
)

GOV_INTEREST_SCHEMA = pa.schema(
    [
        pa.field("document_id", pa.string()),
        pa.field("record_type", pa.string()),
        pa.field("patent_id", pa.string()),
        pa.field("pgpub_id", pa.string()),
        pa.field("contract_award_number", pa.string()),
        pa.field("organization_id", pa.string()),
        pa.field("level_one", pa.string()),
        pa.field("level_two", pa.string()),
        pa.field("level_three", pa.string()),
        pa.field("fedagency_name", pa.string()),
        pa.field("gi_statement", pa.string()),
        pa.field("ingested_at_utc", pa.string()),
    ]
)

ASSIGNMENTS_SCHEMA = pa.schema(
    [
        pa.field("rf_id", pa.string()),
        pa.field("reel_no", pa.string()),
        pa.field("frame_no", pa.string()),
        pa.field("recorded_date", pa.string()),
        pa.field("last_update_date", pa.string()),
        pa.field("execution_date", pa.string()),
        pa.field("purge_indicator", pa.string()),
        pa.field("page_count", pa.int32()),
        pa.field("conveyance_text", pa.string()),
        pa.field("conveyance_type", pa.string()),
        pa.field("primary_assignor_name", pa.string()),
        pa.field("assignor_count", pa.int32()),
        pa.field("assignors_all", pa.string()),
        pa.field("primary_assignee_name", pa.string()),
        pa.field("primary_assignee_city", pa.string()),
        pa.field("primary_assignee_state", pa.string()),
        pa.field("primary_assignee_country", pa.string()),
        pa.field("primary_assignee_postcode", pa.string()),
        pa.field("assignee_count", pa.int32()),
        pa.field("assignees_all", pa.string()),
        pa.field("correspondent_name", pa.string()),
        pa.field("property_count", pa.int32()),
        pa.field("sample_invention_title", pa.string()),
        pa.field("primary_patent_id", pa.string()),
        pa.field("primary_application_id", pa.string()),
        pa.field("primary_pgpub_id", pa.string()),
        pa.field("patent_ids", pa.list_(pa.string())),
        pa.field("application_ids", pa.list_(pa.string())),
        pa.field("source_file", pa.string()),
        pa.field("ingested_at_utc", pa.string()),
    ]
)


def _norm_id_sql(col: str) -> str:
    return f"NULLIF(regexp_replace(upper(trim(coalesce({col}, ''))), '^([A-Z]*)0+([0-9]+)$', '\\1\\2'), '')"


def _norm_date_sql(col: str) -> str:
    clean = f"regexp_replace(coalesce({col}, ''), '[^0-9]', '', 'g')"
    return (
        f"CASE WHEN length({clean}) = 8 "
        f"THEN substr({clean}, 1, 4) || '-' || substr({clean}, 5, 2) || '-' || substr({clean}, 7, 2) "
        f"ELSE NULLIF(trim({col}), '') END"
    )


def _dataset_exists(uri: str, so: dict[str, str]) -> bool:
    import lance

    try:
        lance.dataset(uri, storage_options=so)
        return True
    except Exception:  # noqa: BLE001
        return False


def _cast_record_batch_reader(con, sql: str, target_schema: pa.Schema, batch_size: int = 4096) -> pa.RecordBatchReader:
    raw_reader = con.execute(sql).fetch_record_batch(batch_size)

    def _gen():
        for batch in raw_reader:
            if batch.num_rows > 0:
                yield pa.Table.from_batches([batch]).cast(target_schema).to_batches()[0]

    return pa.RecordBatchReader.from_batches(target_schema, _gen())


def _build_indexes(
    uri: str,
    so: dict[str, str],
    *,
    btree_cols: tuple[str, ...] = (),
    bitmap_cols: tuple[str, ...] = (),
    label_list_cols: tuple[str, ...] = (),
) -> list[str]:
    import lance

    ds = lance.dataset(uri, storage_options=so)
    built: list[str] = []
    for col in btree_cols:
        try:
            ds.create_scalar_index(col, index_type="BTREE", replace=True)
            built.append(col)
        except Exception as exc:  # noqa: BLE001
            print(f"  WARN BTREE {uri} {col}: {exc}", flush=True)
    for col in bitmap_cols:
        try:
            ds.create_scalar_index(col, index_type="BITMAP", replace=True)
            built.append(col)
        except Exception as exc:  # noqa: BLE001
            print(f"  WARN BITMAP {uri} {col}: {exc}", flush=True)
    for col in label_list_cols:
        try:
            ds.create_scalar_index(col, index_type="LABEL_LIST", replace=True)
            built.append(col)
        except Exception as exc:  # noqa: BLE001
            print(f"  WARN LABEL_LIST {uri} {col}: {exc}", flush=True)
    return built


def _optimize_indices_safe(uri: str, so: dict[str, str]) -> None:
    import lance

    if not _dataset_exists(uri, so):
        return
    try:
        ds = lance.dataset(uri, storage_options=so)
        ds.optimize.optimize_indices()
        print(f"  [index-opt] OK {uri}", flush=True)
    except Exception as exc:  # noqa: BLE001
        print(f"  [index-opt] WARN {uri}: {exc}", flush=True)


def _upsert_or_create_lance(
    con,
    sql: str,
    uri: str,
    schema: pa.Schema,
    merge_key: str | list[str],
    so: dict[str, str],
    *,
    btree_cols: tuple[str, ...] = (),
    bitmap_cols: tuple[str, ...] = (),
    max_rows_per_file: int = MAX_ROWS_PER_FILE,
    batch_size: int = 8192,
) -> bool:
    """Create dataset with indices if absent; append directly when keys are disjoint (zero
    ExternalSorter memory pressure on wide full-text columns); otherwise delete-by-source_file/key
    + append (or merge_insert for thin legacy schemas)."""
    import lance

    cnt = con.execute(f"SELECT COUNT(*) FROM ({sql}) t").fetchone()[0]
    if cnt == 0:
        return False

    if not _dataset_exists(uri, so):
        reader = _cast_record_batch_reader(con, sql, schema, batch_size=batch_size)
        lance.write_dataset(
            reader,
            uri,
            mode="overwrite",
            schema=schema,
            data_storage_version=DATA_STORAGE_VERSION,
            max_rows_per_file=max_rows_per_file,
            storage_options=so,
        )
        _build_indexes(uri, so, btree_cols=btree_cols, bitmap_cols=bitmap_cols)
        return True

    ds = lance.dataset(uri, storage_options=so)
    target_schema = ds.schema
    key_cols = [merge_key] if isinstance(merge_key, str) else list(merge_key)

    # Project ONLY the lightweight key column(s) to check whether any incoming key already exists
    existing_keys_tbl = ds.to_table(columns=key_cols)
    con.register("__existing_lance_keys", existing_keys_tbl)
    try:
        join_pred = " AND ".join(f'inc."{k}" = ex."{k}"' for k in key_cols)
        overlap_cnt = con.execute(
            f"SELECT COUNT(*) FROM ({sql}) inc WHERE EXISTS ("
            f"SELECT 1 FROM __existing_lance_keys ex WHERE {join_pred})"
        ).fetchone()[0]
    finally:
        try:
            con.unregister("__existing_lance_keys")
        except Exception:  # noqa: BLE001
            pass
        del existing_keys_tbl

    if overlap_cnt == 0:
        print(f"  [upsert-fast-append] {uri}: {cnt:,} disjoint new rows -> direct append", flush=True)
        reader_aligned = _cast_record_batch_reader(con, sql, target_schema, batch_size=batch_size)
        lance.write_dataset(
            reader_aligned,
            uri,
            mode="append",
            schema=target_schema,
            data_storage_version=DATA_STORAGE_VERSION,
            max_rows_per_file=max_rows_per_file,
            storage_options=so,
        )
        return True

    # Overlap exists (re-run or partial retry). Prefer delete-by-source_file + append on wide tables.
    if "source_file" in target_schema.names:
        src_files = [
            r[0]
            for r in con.execute(f"SELECT DISTINCT source_file FROM ({sql}) WHERE source_file IS NOT NULL").fetchall()
            if r[0]
        ]
        if src_files:
            print(
                f"  [upsert-replace-files] {uri}: overlap={overlap_cnt:,} across {len(src_files)} source_file(s) -> delete+append",
                flush=True,
            )
            for i in range(0, len(src_files), 200):
                in_list = ", ".join("'" + s.replace("'", "''") + "'" for s in src_files[i : i + 200])
                ds.delete(f"source_file IN ({in_list})")
            reader_aligned = _cast_record_batch_reader(con, sql, target_schema, batch_size=batch_size)
            lance.write_dataset(
                reader_aligned,
                uri,
                mode="append",
                schema=target_schema,
                data_storage_version=DATA_STORAGE_VERSION,
                max_rows_per_file=max_rows_per_file,
                storage_options=so,
            )
            return True

    if isinstance(merge_key, str) and overlap_cnt <= 10000:
        overlap_vals = [
            r[0]
            for r in con.execute(f'SELECT "{merge_key}" FROM ({sql})').fetchall()
            if r[0] is not None
        ]
        for i in range(0, len(overlap_vals), 2000):
            in_list = ", ".join("'" + str(v).replace("'", "''") + "'" for v in overlap_vals[i : i + 2000])
            ds.delete(f"{merge_key} IN ({in_list})")
        reader_aligned = _cast_record_batch_reader(con, sql, target_schema, batch_size=batch_size)
        lance.write_dataset(
            reader_aligned,
            uri,
            mode="append",
            schema=target_schema,
            data_storage_version=DATA_STORAGE_VERSION,
            max_rows_per_file=max_rows_per_file,
            storage_options=so,
        )
        return True

    print(f"  [upsert-merge] {uri}: overlap={overlap_cnt:,} -> merge_insert({merge_key})", flush=True)
    reader_aligned = _cast_record_batch_reader(con, sql, target_schema, batch_size=batch_size)
    (
        ds.merge_insert(merge_key)
        .when_matched_update_all()
        .when_not_matched_insert_all()
        .execute(reader_aligned)
    )
    return True


def _upsert_gov_interest(con, sql: str, uri: str, so: dict[str, str], record_type: str) -> int:
    """Idempotently replace gov-interest rows for incoming `(record_type, document_id)` pairs."""
    import lance

    tbl = con.execute(sql).fetch_arrow_table()
    if tbl.num_rows == 0:
        return 0
    if not _dataset_exists(uri, so):
        tbl_cast = tbl.cast(GOV_INTEREST_SCHEMA)
        lance.write_dataset(
            tbl_cast,
            uri,
            mode="overwrite",
            data_storage_version=DATA_STORAGE_VERSION,
            max_rows_per_file=MAX_ROWS_PER_FILE,
            storage_options=so,
        )
        _build_indexes(
            uri,
            so,
            btree_cols=("document_id", "patent_id", "pgpub_id", "contract_award_number", "fedagency_name"),
            bitmap_cols=("record_type", "level_one"),
        )
        return int(tbl_cast.num_rows)

    ds = lance.dataset(uri, storage_options=so)
    tbl_cast = tbl.cast(ds.schema)
    doc_ids = sorted({str(x) for x in tbl_cast.column("document_id").to_pylist() if x})
    for i in range(0, len(doc_ids), 1500):
        chunk = doc_ids[i : i + 1500]
        in_sql = ", ".join("'" + d.replace("'", "''") + "'" for d in chunk)
        ds.delete(f"record_type = '{record_type}' AND document_id IN ({in_sql})")
    lance.write_dataset(
        tbl_cast,
        uri,
        mode="append",
        data_storage_version=DATA_STORAGE_VERSION,
        max_rows_per_file=MAX_ROWS_PER_FILE,
        storage_options=so,
    )
    return int(tbl_cast.num_rows)


# Top-level worker functions for ProcessPoolExecutor (must be picklable)
def _worker_parse_grant_zip(args: tuple[str, str, str]) -> tuple[str, str, dict[str, int]]:
    from pipelines.uspto_patents.xml_parsers import parse_ptgrxml_zip

    zip_path, out_dir, fname = args
    try:
        counts = parse_ptgrxml_zip(zip_path, out_dir, fname)
        return fname, out_dir, counts
    finally:
        try:
            os.unlink(zip_path)
        except OSError:
            pass


def _worker_parse_app_zip(args: tuple[str, str, str]) -> tuple[str, str, dict[str, int]]:
    from pipelines.uspto_patents.xml_parsers import parse_appxml_zip

    zip_path, out_dir, fname = args
    try:
        counts = parse_appxml_zip(zip_path, out_dir, fname)
        return fname, out_dir, counts
    finally:
        try:
            os.unlink(zip_path)
        except OSError:
            pass


def _worker_parse_assignment_zip(args: tuple[str, str, str]) -> tuple[str, str, int]:
    from pipelines.uspto_patents.xml_parsers import parse_assignment_zip

    zip_path, out_ndjson, fname = args
    try:
        cnt = parse_assignment_zip(zip_path, out_ndjson, fname)
        return fname, out_ndjson, cnt
    finally:
        try:
            os.unlink(zip_path)
        except OSError:
            pass


# ──────────────────────────────────────────────────────────────────────────────
# 1. Zero-Throttle Sequential ODP -> R2 Landing Worker
# ──────────────────────────────────────────────────────────────────────────────
@app.function(
    secrets=USPTO_SECRETS,
    cpu=2,
    memory=4096,
    timeout=14400,
    retries=0,
    max_containers=1,
)
@modal.concurrent(max_inputs=1)
def land_odp_bulk(
    products: str = "PTMNFEE2,PTGRXML,APPXML,PASYR,PASDL",
    from_date: str = "2025-01-01",
    to_date: str = "",
    max_files: int = 0,
    pacing_seconds: float = 1.5,
    trigger_callback_url: str | None = None,
) -> dict[str, Any]:
    """Land missing USPTO ODP bulk ZIPs to R2 sequentially (`max_containers=1`, `max_inputs=1`)."""
    from pipelines.uspto_patents.odp_client import land_product_zips_sequential

    rid = ledger_start(LEDGER_TABLE, FEED, "uspto_odp_landing", f"s3://{BUCKET}/landing/uspto/patents/")
    wm = utc_watermark()
    summaries: dict[str, Any] = {}
    status = "error"
    err_msg: str | None = None
    total_downloaded = 0
    try:
        wanted = [p.strip().upper() for p in products.split(",") if p.strip()]
        for pid in wanted:
            if pid == "PTMNFEE2":
                res = land_product_zips_sequential(
                    pid,
                    from_date=None,
                    to_date=to_date or None,
                    latest_only=True,
                    pacing_seconds=pacing_seconds,
                )
            elif pid == "PASYR":
                res = land_product_zips_sequential(
                    pid,
                    from_date=None,
                    to_date=None,
                    latest_only=False,
                    max_files=max_files,
                    pacing_seconds=pacing_seconds,
                )
            elif pid == "PASDL":
                pasdl_from = max(from_date, "2026-04-08") if from_date else "2026-04-08"
                res = land_product_zips_sequential(
                    pid,
                    from_date=pasdl_from,
                    to_date=to_date or None,
                    latest_only=False,
                    max_files=max_files,
                    pacing_seconds=pacing_seconds,
                )
            else:
                res = land_product_zips_sequential(
                    pid,
                    from_date=from_date or None,
                    to_date=to_date or None,
                    latest_only=False,
                    max_files=max_files,
                    pacing_seconds=pacing_seconds,
                )
            summaries[pid] = res
            total_downloaded += int(res["downloaded_count"])
        status = "success"
        return {"status": status, "feed": FEED, "downloaded_files": total_downloaded, "products": summaries}
    except Exception as exc:
        err_msg = str(exc)
        raise
    finally:
        ledger_finish(
            LEDGER_TABLE,
            rid,
            feed=FEED,
            dataset="uspto_odp_landing",
            dataset_uri=f"s3://{BUCKET}/landing/uspto/patents/",
            status=status,
            rows_written=total_downloaded,
            indices_built=[],
            watermark=wm,
            error=err_msg,
        )
        post_trigger_callback(
            trigger_callback_url,
            {"status": status, "feed": FEED, "rows": total_downloaded, "products": summaries, "error": err_msg},
        )


# ──────────────────────────────────────────────────────────────────────────────
# 2. Maintenance Fee Events (`PTMNFEE2` -> `uspto_patent_maintenance_events`)
# ──────────────────────────────────────────────────────────────────────────────
@app.function(
    secrets=USPTO_SECRETS,
    cpu=8,
    memory=32768,
    ephemeral_disk=524288,
    timeout=3600,
    retries=0,
)
def ingest_odp_maintenance_fees(
    reprocess: bool = False,
    trigger_callback_url: str | None = None,
) -> dict[str, Any]:
    """Ingest latest cumulative `PTMNFEE2` maintenance-fee history into R2 Lance v2.1."""
    import duckdb
    import lance

    from pipelines.uspto_patents.odp_client import (
        LANDING_PREFIX,
        get_ingested_file_names,
        list_r2_landed_files,
        mark_files_ingested,
    )

    ds_name = "uspto_patent_maintenance_events"
    uri = f"{ACTIVE_BASE}{ds_name}/"
    rid = ledger_start(LEDGER_TABLE, FEED, ds_name, uri)
    wm = utc_watermark()
    stage = tempfile.mkdtemp(prefix="uspto_maint_")
    status = "error"
    err_msg: str | None = None
    rows_written = 0
    idxs_built: list[str] = []

    try:
        s3 = s3_client()
        so = r2_storage_options()
        landed = list_r2_landed_files("PTMNFEE2", s3=s3)
        if not landed:
            raise RuntimeError("No landed PTMNFEE2 ZIPs found in R2; run land_odp_bulk first.")
        latest_fname = sorted(landed.keys())[-1]
        ingested = get_ingested_file_names("PTMNFEE2")
        if not reprocess and latest_fname in ingested and _dataset_exists(uri, so):
            rows_written = lance.dataset(uri, storage_options=so).count_rows()
            status = "success"
            return {"status": status, "dataset": ds_name, "rows": rows_written, "skipped": True, "file": latest_fname}

        r2_key = f"{LANDING_PREFIX}PTMNFEE2/{latest_fname}"
        local_zip = os.path.join(stage, latest_fname)
        s3.download_file(BUCKET, r2_key, local_zip)

        txt_path = os.path.join(stage, "maint_events.txt")
        with zipfile.ZipFile(local_zip) as zf:
            members = [
                m for m in zf.namelist()
                if m.lower().endswith(".txt") and "desc" not in m.lower()
            ]
            if not members:
                raise RuntimeError(f"No event .txt found inside {latest_fname}")
            with zf.open(members[0]) as src, open(txt_path, "wb") as dst:
                shutil.copyfileobj(src, dst)
        os.unlink(local_zip)

        con = duckdb.connect(":memory:")
        try:
            con.execute("PRAGMA threads=8;")
            con.execute(f"PRAGMA temp_directory='{stage}';")
            escaped_txt = txt_path.replace("'", "''")
            escaped_file = latest_fname.replace("'", "''")
            sql = f"""
            WITH raw_lines AS (
                SELECT line
                FROM read_csv(
                    '{escaped_txt}',
                    delim='\\n',
                    header=false,
                    quote='',
                    columns={{'line': 'VARCHAR'}},
                    ignore_errors=true
                )
                WHERE length(trim(line)) >= 52
            ),
            parsed AS (
                SELECT
                    {_norm_id_sql("substr(line, 1, 13)")} AS patent_id,
                    NULLIF(trim(substr(line, 15, 8)), '') AS application_id,
                    NULLIF(trim(substr(line, 24, 1)), '') AS entity_size_code,
                    {_norm_date_sql("substr(line, 26, 8)")} AS filing_date,
                    {_norm_date_sql("substr(line, 35, 8)")} AS grant_date,
                    {_norm_date_sql("substr(line, 44, 8)")} AS event_date,
                    NULLIF(trim(substr(line, 53, 6)), '') AS event_code
                FROM raw_lines
            )
            SELECT
                patent_id,
                application_id,
                entity_size_code,
                filing_date,
                grant_date,
                event_date,
                event_code,
                (event_code = 'EXP.') AS is_expired_event,
                CASE
                    WHEN event_code = 'EXP.' THEN 'expired'
                    WHEN event_code = 'EXPX' THEN 'reinstated'
                    WHEN event_code IN ('M1551', 'M2551', 'M3551', 'F170', 'F173', 'F273', 'M170', 'M173') THEN '3.5_year'
                    WHEN event_code IN ('M1552', 'M2552', 'M3552', 'F171', 'F174', 'F274', 'M171', 'M174') THEN '7.5_year'
                    WHEN event_code IN ('M1553', 'M2553', 'M3553', 'F172', 'F175', 'F275', 'M172', 'M175') THEN '11.5_year'
                    WHEN event_code IN ('M1554', 'M1555', 'M1556', 'M2554', 'M2555', 'M2556', 'F176', 'F177', 'F277', 'M176', 'M177') THEN 'surcharge'
                    ELSE 'other'
                END AS payment_window,
                '{escaped_file}' AS source_file,
                '{wm}' AS ingested_at_utc
            FROM parsed
            WHERE patent_id IS NOT NULL AND event_code IS NOT NULL
            """
            rows_written, idxs_built = publish_duckdb_query_to_lance(
                con,
                sql,
                uri,
                btree_cols=["patent_id", "application_id", "event_date", "grant_date"],
                bitmap_cols=["event_code", "payment_window", "is_expired_event", "entity_size_code"],
                stage_root=stage,
            )
        finally:
            con.close()

        mark_files_ingested(
            [
                {
                    "product_id": "PTMNFEE2",
                    "file_name": latest_fname,
                    "r2_landing_key": r2_key,
                    "file_size": landed[latest_fname],
                    "release_date": None,
                    "records_parsed": rows_written,
                }
            ]
        )
        status = "success"
        return {"status": status, "dataset": ds_name, "rows": rows_written, "file": latest_fname}
    except Exception as exc:
        err_msg = str(exc)
        raise
    finally:
        shutil.rmtree(stage, ignore_errors=True)
        ledger_finish(
            LEDGER_TABLE,
            rid,
            feed=FEED,
            dataset=ds_name,
            dataset_uri=uri,
            status=status,
            rows_written=rows_written,
            indices_built=idxs_built,
            watermark=wm,
            error=err_msg,
        )
        post_trigger_callback(
            trigger_callback_url,
            {"status": status, "feed": FEED, "dataset": ds_name, "rows": rows_written, "error": err_msg},
        )


# ──────────────────────────────────────────────────────────────────────────────
# 3. Patent Assignments (`PASYR` + `PASDL` -> `uspto_patent_assignments`)
# ──────────────────────────────────────────────────────────────────────────────
@app.function(
    secrets=USPTO_SECRETS,
    cpu=16,
    memory=65536,
    ephemeral_disk=524288,
    timeout=10800,
    retries=0,
)
def ingest_odp_assignments(
    reprocess: bool = False,
    rebuild_full: bool = False,
    max_files: int = 0,
    trigger_callback_url: str | None = None,
) -> dict[str, Any]:
    """Ingest `PASYR` (1900–2026 backfile) + `PASDL` (daily deltas) into `uspto_patent_assignments`."""
    import duckdb
    import lance

    from pipelines.uspto_patents.odp_client import (
        LANDING_PREFIX,
        get_ingested_file_names,
        list_r2_landed_files,
        mark_files_ingested,
    )

    ds_name = "uspto_patent_assignments"
    uri = f"{ACTIVE_BASE}{ds_name}/"
    rid = ledger_start(LEDGER_TABLE, FEED, ds_name, uri)
    wm = utc_watermark()
    stage = tempfile.mkdtemp(prefix="uspto_asg_")
    status = "error"
    err_msg: str | None = None
    rows_written = 0
    idxs_built: list[str] = []

    try:
        s3 = s3_client()
        so = r2_storage_options()
        exists_on_r2 = False if rebuild_full else _dataset_exists(uri, so)

        work_items: list[tuple[str, str, int]] = []
        for pid in ("PASYR", "PASDL"):
            landed = list_r2_landed_files(pid, s3=s3)
            already = set() if (reprocess or not exists_on_r2) else get_ingested_file_names(pid)
            for fname in sorted(landed.keys()):
                if fname not in already:
                    work_items.append((pid, fname, landed[fname]))

        if max_files and max_files > 0:
            work_items = work_items[:max_files]

        if not work_items:
            rows_written = lance.dataset(uri, storage_options=so).count_rows() if exists_on_r2 else 0
            status = "success"
            return {"status": status, "dataset": ds_name, "rows": rows_written, "files_processed": 0}

        print(f"[assignments] Parsing {len(work_items)} landed ZIP(s) (exists_on_r2={exists_on_r2})", flush=True)
        ndjson_dir = os.path.join(stage, "ndjson")
        zip_dir = os.path.join(stage, "zips")
        os.makedirs(ndjson_dir, exist_ok=True)
        os.makedirs(zip_dir, exist_ok=True)

        # Download in batches of 32 ZIPs -> parallel parse across 10 workers so /tmp stays bounded
        ndjson_files: list[str] = []
        ingested_meta: list[dict[str, Any]] = []
        for bstart in range(0, len(work_items), 32):
            batch = work_items[bstart : bstart + 32]
            parse_args: list[tuple[str, str, str]] = []
            meta_by_fname: dict[str, tuple[str, int]] = {}
            for idx, (pid, fname, fsize) in enumerate(batch):
                lzip = os.path.join(zip_dir, f"{bstart + idx:04d}_{fname}")
                out_nd = os.path.join(ndjson_dir, f"{bstart + idx:04d}_{fname}.ndjson")
                s3.download_file(BUCKET, f"{LANDING_PREFIX}{pid}/{fname}", lzip)
                parse_args.append((lzip, out_nd, fname))
                meta_by_fname[fname] = (pid, fsize)

            with concurrent.futures.ProcessPoolExecutor(max_workers=10) as pool:
                for fname, out_nd, cnt in pool.map(_worker_parse_assignment_zip, parse_args):
                    pid, fsize = meta_by_fname[fname]
                    if cnt > 0 and os.path.exists(out_nd) and os.path.getsize(out_nd) > 0:
                        ndjson_files.append(out_nd)
                    ingested_meta.append(
                        {
                            "product_id": pid,
                            "file_name": fname,
                            "r2_landing_key": f"{LANDING_PREFIX}{pid}/{fname}",
                            "file_size": fsize,
                            "release_date": None,
                            "records_parsed": cnt,
                        }
                    )
            print(
                f"  [assignments] Parsed {min(bstart + 32, len(work_items))}/{len(work_items)} ZIPs",
                flush=True,
            )

        if not ndjson_files:
            mark_files_ingested(ingested_meta)
            rows_written = lance.dataset(uri, storage_options=so).count_rows() if exists_on_r2 else 0
            status = "success"
            return {"status": status, "dataset": ds_name, "rows": rows_written, "files_processed": len(work_items)}

        con = duckdb.connect(":memory:")
        try:
            con.execute("PRAGMA threads=12;")
            con.execute("PRAGMA memory_limit='24GB';")
            con.execute(f"PRAGMA temp_directory='{stage}';")
            files_sql = "[" + ", ".join("'" + p.replace("'", "''") + "'" for p in ndjson_files) + "]"
            sql = f"""
            WITH raw AS (
                SELECT *
                FROM read_json(
                    {files_sql},
                    format='newline_delimited',
                    maximum_object_size=67108864,
                    columns={{
                        'reel_no': 'VARCHAR',
                        'frame_no': 'VARCHAR',
                        'raw_recorded_date': 'VARCHAR',
                        'raw_last_update_date': 'VARCHAR',
                        'purge_indicator': 'VARCHAR',
                        'page_count': 'INTEGER',
                        'conveyance_text': 'VARCHAR',
                        'correspondent_name': 'VARCHAR',
                        'assignors': 'VARCHAR[]',
                        'raw_execution_date': 'VARCHAR',
                        'assignees': 'VARCHAR[]',
                        'primary_assignee_city': 'VARCHAR',
                        'primary_assignee_state': 'VARCHAR',
                        'primary_assignee_country': 'VARCHAR',
                        'primary_assignee_postcode': 'VARCHAR',
                        'property_count': 'INTEGER',
                        'sample_invention_title': 'VARCHAR',
                        'raw_patent_ids': 'VARCHAR[]',
                        'raw_application_ids': 'VARCHAR[]',
                        'raw_pgpub_ids': 'VARCHAR[]',
                        'source_file': 'VARCHAR'
                    }}
                )
                WHERE reel_no IS NOT NULL AND frame_no IS NOT NULL
            ),
            projected AS (
                SELECT
                    trim(reel_no) || '-' || trim(frame_no) AS rf_id,
                    trim(reel_no) AS reel_no,
                    trim(frame_no) AS frame_no,
                    {_norm_date_sql("raw_recorded_date")} AS recorded_date,
                    {_norm_date_sql("raw_last_update_date")} AS last_update_date,
                    {_norm_date_sql("raw_execution_date")} AS execution_date,
                    NULLIF(trim(purge_indicator), '') AS purge_indicator,
                    CAST(page_count AS INTEGER) AS page_count,
                    NULLIF(trim(conveyance_text), '') AS conveyance_text,
                    CASE
                        WHEN upper(coalesce(conveyance_text, '')) LIKE '%RELEASE%' THEN 'release'
                        WHEN upper(coalesce(conveyance_text, '')) LIKE '%SECURITY%'
                          OR upper(coalesce(conveyance_text, '')) LIKE '%MORTGAGE%'
                          OR upper(coalesce(conveyance_text, '')) LIKE '%LIEN%'
                          OR upper(coalesce(conveyance_text, '')) LIKE '%COLLATERAL%' THEN 'security_interest'
                        WHEN upper(coalesce(conveyance_text, '')) LIKE '%MERGER%' THEN 'merger'
                        WHEN upper(coalesce(conveyance_text, '')) LIKE '%CHANGE OF NAME%'
                          OR upper(coalesce(conveyance_text, '')) LIKE '%NAME CHANGE%' THEN 'name_change'
                        WHEN upper(coalesce(conveyance_text, '')) LIKE '%LICENSE%' THEN 'license'
                        WHEN upper(coalesce(conveyance_text, '')) LIKE '%CONFIRMATORY%'
                          OR upper(coalesce(conveyance_text, '')) LIKE '%GOVERNMENT%' THEN 'government_interest'
                        WHEN upper(coalesce(conveyance_text, '')) LIKE '%ASSIGNMENT%' THEN 'assignment'
                        ELSE 'other'
                    END AS conveyance_type,
                    assignors[1] AS primary_assignor_name,
                    CAST( coalesce(len(assignors), 0) AS INTEGER ) AS assignor_count,
                    NULLIF(array_to_string(assignors, ' | '), '') AS assignors_all,
                    assignees[1] AS primary_assignee_name,
                    NULLIF(trim(primary_assignee_city), '') AS primary_assignee_city,
                    NULLIF(trim(primary_assignee_state), '') AS primary_assignee_state,
                    NULLIF(trim(primary_assignee_country), '') AS primary_assignee_country,
                    NULLIF(trim(primary_assignee_postcode), '') AS primary_assignee_postcode,
                    CAST( coalesce(len(assignees), 0) AS INTEGER ) AS assignee_count,
                    NULLIF(array_to_string(assignees, ' | '), '') AS assignees_all,
                    NULLIF(trim(correspondent_name), '') AS correspondent_name,
                    CAST( coalesce(property_count, 0) AS INTEGER ) AS property_count,
                    NULLIF(trim(sample_invention_title), '') AS sample_invention_title,
                    list_filter(list_transform(raw_patent_ids, x -> regexp_replace(upper(trim(x)), '^([A-Z]*)0+([0-9]+)$', '\\1\\2')), s -> s <> '') AS norm_pat_ids,
                    list_filter(list_transform(raw_application_ids, x -> trim(x)), s -> s <> '') AS norm_app_ids,
                    list_filter(list_transform(raw_pgpub_ids, x -> trim(x)), s -> s <> '') AS norm_pgpub_ids,
                    source_file,
                    '{wm}' AS ingested_at_utc
                FROM raw
            )
            SELECT
                rf_id,
                reel_no,
                frame_no,
                recorded_date,
                last_update_date,
                execution_date,
                purge_indicator,
                page_count,
                conveyance_text,
                conveyance_type,
                primary_assignor_name,
                assignor_count,
                assignors_all,
                primary_assignee_name,
                primary_assignee_city,
                primary_assignee_state,
                primary_assignee_country,
                primary_assignee_postcode,
                assignee_count,
                assignees_all,
                correspondent_name,
                property_count,
                sample_invention_title,
                norm_pat_ids[1] AS primary_patent_id,
                norm_app_ids[1] AS primary_application_id,
                norm_pgpub_ids[1] AS primary_pgpub_id,
                norm_pat_ids AS patent_ids,
                norm_app_ids AS application_ids,
                source_file,
                ingested_at_utc
            FROM projected
            QUALIFY row_number() OVER (
                PARTITION BY rf_id
                ORDER BY last_update_date DESC NULLS LAST, recorded_date DESC NULLS LAST, source_file DESC
            ) = 1
            """
            btree_cols = (
                "rf_id",
                "reel_no",
                "recorded_date",
                "last_update_date",
                "primary_assignee_name",
                "primary_assignor_name",
                "primary_patent_id",
                "primary_application_id",
            )
            bitmap_cols = (
                "conveyance_type",
                "purge_indicator",
                "primary_assignee_state",
                "primary_assignee_country",
            )

            if not exists_on_r2:
                rows_written, idxs_built = publish_duckdb_query_to_lance(
                    con,
                    sql,
                    uri,
                    btree_cols=list(btree_cols),
                    bitmap_cols=list(bitmap_cols),
                    stage_root=stage,
                )
                extra = _build_indexes(uri, so, label_list_cols=("patent_ids", "application_ids"))
                idxs_built.extend(extra)
            else:
                _upsert_or_create_lance(
                    con,
                    sql,
                    uri,
                    ASSIGNMENTS_SCHEMA,
                    "rf_id",
                    so,
                    btree_cols=btree_cols,
                    bitmap_cols=bitmap_cols,
                )
                _optimize_indices_safe(uri, so)
                rows_written = lance.dataset(uri, storage_options=so).count_rows()
                idxs_built = list(btree_cols) + list(bitmap_cols)
        finally:
            con.close()

        mark_files_ingested(ingested_meta)
        status = "success"
        return {
            "status": status,
            "dataset": ds_name,
            "rows": rows_written,
            "files_processed": len(work_items),
        }
    except Exception as exc:
        err_msg = str(exc)
        raise
    finally:
        shutil.rmtree(stage, ignore_errors=True)
        ledger_finish(
            LEDGER_TABLE,
            rid,
            feed=FEED,
            dataset=ds_name,
            dataset_uri=uri,
            status=status,
            rows_written=rows_written,
            indices_built=idxs_built,
            watermark=wm,
            error=err_msg,
        )
        post_trigger_callback(
            trigger_callback_url,
            {"status": status, "feed": FEED, "dataset": ds_name, "rows": rows_written, "error": err_msg},
        )


# ──────────────────────────────────────────────────────────────────────────────
# Shared DuckDB SQL builders for Fulltext, Assignees, Inventors & Gov-Interest
# ──────────────────────────────────────────────────────────────────────────────
_CPC_STRUCT_TYPE = "STRUCT(seq VARCHAR, subclass VARCHAR, \"group\" VARCHAR, pos VARCHAR, val VARCHAR)[]"


def _cpc_projections_sql(col: str = "cpcs") -> tuple[str, str, str]:
    prim_sub = (
        f"coalesce("
        f"list_filter({col}, x -> x.pos = 'F' AND x.val = 'I')[1].subclass, "
        f"list_filter({col}, x -> x.val = 'I')[1].subclass, "
        f"{col}[1].subclass)"
    )
    prim_grp = (
        f"coalesce("
        f"list_filter({col}, x -> x.pos = 'F' AND x.val = 'I')[1].\"group\", "
        f"list_filter({col}, x -> x.val = 'I')[1].\"group\", "
        f"{col}[1].\"group\")"
    )
    all_subs = (
        f"NULLIF(array_to_string(list_sort(list_distinct("
        f"list_filter(list_transform({col}, x -> x.subclass), s -> s IS NOT NULL AND s <> '')"
        f")), '|'), '')"
    )
    return prim_sub, prim_grp, all_subs


def _ingest_fulltext_assignees_inventors_gi(
    con,
    *,
    record_type: str,
    ft_files: list[str],
    asg_files: list[str],
    inv_files: list[str],
    gi_files: list[str],
    wm: str,
    so: dict[str, str],
) -> dict[str, int]:
    touched: dict[str, int] = {}
    prim_sub, prim_grp, all_subs = _cpc_projections_sql("cpcs")

    # Fulltext
    if ft_files:
        ft_uri = f"{ACTIVE_BASE}uspto_patent_fulltext/"
        flist = "[" + ", ".join("'" + p.replace("'", "''") + "'" for p in ft_files) + "]"
        doc_expr = _norm_id_sql("raw_doc_id") if record_type == "grant" else "NULLIF(trim(raw_doc_id), '')"
        pat_expr = _norm_id_sql("raw_patent_id") if record_type == "grant" else "CAST(NULL AS VARCHAR)"
        pgp_expr = "CAST(NULL AS VARCHAR)" if record_type == "grant" else "NULLIF(trim(raw_pgpub_id), '')"
        ft_sql = f"""
        WITH raw AS (
            SELECT *
            FROM read_json(
                {flist},
                format='newline_delimited',
                maximum_object_size=67108864,
                columns={{
                    'record_type': 'VARCHAR',
                    'raw_doc_id': 'VARCHAR',
                    'raw_patent_id': 'VARCHAR',
                    'raw_pgpub_id': 'VARCHAR',
                    'application_id': 'VARCHAR',
                    'raw_published_date': 'VARCHAR',
                    'raw_filing_date': 'VARCHAR',
                    'invention_title': 'VARCHAR',
                    'primary_assignee_name': 'VARCHAR',
                    'cpcs': '{_CPC_STRUCT_TYPE}',
                    'abstract_text': 'VARCHAR',
                    'independent_claim_1': 'VARCHAR',
                    'claims_json': 'VARCHAR',
                    'brief_description_of_drawings': 'VARCHAR',
                    'figures_json': 'VARCHAR',
                    'num_figures': 'INTEGER',
                    'num_drawing_sheets': 'INTEGER',
                    'gov_interest_statement': 'VARCHAR',
                    'specification_text': 'VARCHAR',
                    'source_file': 'VARCHAR'
                }}
            )
        ),
        proj AS (
            SELECT
                record_type || ':' || ({doc_expr}) AS document_uid,
                record_type,
                {doc_expr} AS document_id,
                {pat_expr} AS patent_id,
                {pgp_expr} AS pgpub_id,
                NULLIF(trim(application_id), '') AS application_id,
                {_norm_date_sql("raw_published_date")} AS published_date,
                {_norm_date_sql("raw_filing_date")} AS filing_date,
                NULLIF(trim(invention_title), '') AS invention_title,
                NULLIF(trim(primary_assignee_name), '') AS primary_assignee_name,
                {prim_sub} AS primary_cpc_subclass,
                {prim_grp} AS primary_cpc_group,
                {all_subs} AS all_cpc_subclasses,
                abstract_text,
                independent_claim_1,
                claims_json,
                brief_description_of_drawings,
                figures_json,
                CAST(coalesce(num_figures, 0) AS INTEGER) AS num_figures,
                CAST(coalesce(num_drawing_sheets, 0) AS INTEGER) AS num_drawing_sheets,
                gov_interest_statement,
                specification_text,
                source_file,
                '{wm}' AS ingested_at_utc
            FROM raw
            WHERE ({doc_expr}) IS NOT NULL
        )
        SELECT *
        FROM proj
        QUALIFY row_number() OVER (PARTITION BY document_uid ORDER BY published_date DESC NULLS LAST, source_file DESC) = 1
        """
        did_write = _upsert_or_create_lance(
            con,
            ft_sql,
            ft_uri,
            FULLTEXT_SCHEMA,
            "document_uid",
            so,
            btree_cols=(
                "document_uid",
                "document_id",
                "patent_id",
                "pgpub_id",
                "application_id",
                "published_date",
                "primary_assignee_name",
                "primary_cpc_subclass",
            ),
            bitmap_cols=("record_type",),
            max_rows_per_file=65536,
            batch_size=4096,
        )
        if did_write:
            touched["uspto_patent_fulltext"] = 1

    # Assignees (extends existing 12.08M-row uspto_patent_assignees)
    if asg_files:
        asg_uri = f"{ACTIVE_BASE}uspto_patent_assignees/"
        flist = "[" + ", ".join("'" + p.replace("'", "''") + "'" for p in asg_files) + "]"
        doc_expr = _norm_id_sql("raw_doc_id") if record_type == "grant" else "NULLIF(trim(raw_doc_id), '')"
        pat_expr = _norm_id_sql("raw_patent_id") if record_type == "grant" else "CAST(NULL AS VARCHAR)"
        pgp_expr = "CAST(NULL AS VARCHAR)" if record_type == "grant" else "NULLIF(trim(raw_pgpub_id), '')"
        asg_sql = f"""
        WITH raw AS (
            SELECT *
            FROM read_json(
                {flist},
                format='newline_delimited',
                columns={{
                    'record_type': 'VARCHAR',
                    'raw_doc_id': 'VARCHAR',
                    'raw_patent_id': 'VARCHAR',
                    'raw_pgpub_id': 'VARCHAR',
                    'assignee_sequence': 'VARCHAR',
                    'org': 'VARCHAR',
                    'first_name': 'VARCHAR',
                    'last_name': 'VARCHAR',
                    'role': 'VARCHAR',
                    'city': 'VARCHAR',
                    'state': 'VARCHAR',
                    'country': 'VARCHAR'
                }}
            )
        ),
        proj AS (
            SELECT
                {doc_expr} AS document_id,
                record_type,
                {pat_expr} AS patent_id,
                {pgp_expr} AS pgpub_id,
                coalesce(NULLIF(trim(assignee_sequence), ''), '0') AS assignee_sequence,
                md5('odp:' || lower(trim(coalesce(org, coalesce(first_name, '') || ' ' || coalesce(last_name, ''))))) AS assignee_id,
                NULLIF(trim(org), '') AS disambig_assignee_organization,
                NULLIF(trim(first_name), '') AS disambig_assignee_individual_name_first,
                NULLIF(trim(last_name), '') AS disambig_assignee_individual_name_last,
                NULLIF(regexp_replace(trim(coalesce(role, '')), '^0+', ''), '') AS assignee_type,
                CAST(NULL AS VARCHAR) AS location_id,
                NULLIF(trim(city), '') AS disambig_city,
                NULLIF(trim(state), '') AS disambig_state,
                NULLIF(trim(country), '') AS disambig_country,
                CAST(NULL AS DOUBLE) AS latitude,
                CAST(NULL AS DOUBLE) AS longitude,
                '{wm}' AS ingested_at_utc
            FROM raw
            WHERE ({doc_expr}) IS NOT NULL
        )
        SELECT *
        FROM proj
        QUALIFY row_number() OVER (PARTITION BY record_type, document_id, assignee_sequence ORDER BY assignee_id) = 1
        """
        did_write = _upsert_or_create_lance(
            con,
            asg_sql,
            asg_uri,
            ASSIGNEES_SCHEMA,
            ["record_type", "document_id", "assignee_sequence"],
            so,
            btree_cols=("document_id", "patent_id", "assignee_id", "disambig_assignee_organization"),
            bitmap_cols=("record_type", "assignee_type", "disambig_state", "disambig_country"),
        )
        if did_write:
            touched["uspto_patent_assignees"] = 1

    # Inventors
    if inv_files:
        inv_uri = f"{ACTIVE_BASE}uspto_patent_inventors/"
        flist = "[" + ", ".join("'" + p.replace("'", "''") + "'" for p in inv_files) + "]"
        doc_expr = _norm_id_sql("raw_doc_id") if record_type == "grant" else "NULLIF(trim(raw_doc_id), '')"
        pat_expr = _norm_id_sql("raw_patent_id") if record_type == "grant" else "CAST(NULL AS VARCHAR)"
        pgp_expr = "CAST(NULL AS VARCHAR)" if record_type == "grant" else "NULLIF(trim(raw_pgpub_id), '')"
        inv_sql = f"""
        WITH raw AS (
            SELECT *
            FROM read_json(
                {flist},
                format='newline_delimited',
                columns={{
                    'record_type': 'VARCHAR',
                    'raw_doc_id': 'VARCHAR',
                    'raw_patent_id': 'VARCHAR',
                    'raw_pgpub_id': 'VARCHAR',
                    'application_id': 'VARCHAR',
                    'raw_published_date': 'VARCHAR',
                    'inventor_sequence': 'VARCHAR',
                    'first_name': 'VARCHAR',
                    'last_name': 'VARCHAR',
                    'city': 'VARCHAR',
                    'state': 'VARCHAR',
                    'country': 'VARCHAR',
                    'source_file': 'VARCHAR'
                }}
            )
        ),
        proj AS (
            SELECT
                record_type || ':' || ({doc_expr}) || ':' || coalesce(NULLIF(trim(inventor_sequence), ''), '0') AS inventor_row_uid,
                record_type,
                {doc_expr} AS document_id,
                {pat_expr} AS patent_id,
                {pgp_expr} AS pgpub_id,
                NULLIF(trim(application_id), '') AS application_id,
                {_norm_date_sql("raw_published_date")} AS published_date,
                coalesce(NULLIF(trim(inventor_sequence), ''), '0') AS inventor_sequence,
                NULLIF(trim(first_name), '') AS first_name,
                NULLIF(trim(last_name), '') AS last_name,
                NULLIF(trim(coalesce(first_name, '') || ' ' || coalesce(last_name, '')), '') AS full_name,
                NULLIF(trim(city), '') AS city,
                NULLIF(trim(state), '') AS state,
                NULLIF(trim(country), '') AS country,
                source_file,
                '{wm}' AS ingested_at_utc
            FROM raw
            WHERE ({doc_expr}) IS NOT NULL
        )
        SELECT *
        FROM proj
        QUALIFY row_number() OVER (PARTITION BY inventor_row_uid ORDER BY published_date DESC NULLS LAST, source_file DESC) = 1
        """
        did_write = _upsert_or_create_lance(
            con,
            inv_sql,
            inv_uri,
            INVENTORS_SCHEMA,
            "inventor_row_uid",
            so,
            btree_cols=("inventor_row_uid", "document_id", "patent_id", "pgpub_id", "application_id", "full_name", "published_date"),
            bitmap_cols=("record_type", "state", "country"),
        )
        if did_write:
            touched["uspto_patent_inventors"] = 1

    # Government interest
    if gi_files:
        gi_uri = f"{ACTIVE_BASE}uspto_patent_gov_interest/"
        flist = "[" + ", ".join("'" + p.replace("'", "''") + "'" for p in gi_files) + "]"
        doc_expr = _norm_id_sql("raw_doc_id") if record_type == "grant" else "NULLIF(trim(raw_doc_id), '')"
        pat_expr = _norm_id_sql("raw_patent_id") if record_type == "grant" else "CAST(NULL AS VARCHAR)"
        pgp_expr = "CAST(NULL AS VARCHAR)" if record_type == "grant" else "NULLIF(trim(raw_pgpub_id), '')"
        gi_sql = f"""
        WITH raw AS (
            SELECT *
            FROM read_json(
                {flist},
                format='newline_delimited',
                columns={{
                    'record_type': 'VARCHAR',
                    'raw_doc_id': 'VARCHAR',
                    'raw_patent_id': 'VARCHAR',
                    'raw_pgpub_id': 'VARCHAR',
                    'contract_award_number': 'VARCHAR',
                    'level_one': 'VARCHAR',
                    'fedagency_name': 'VARCHAR',
                    'gi_statement': 'VARCHAR'
                }}
            )
        )
        SELECT
            {doc_expr} AS document_id,
            record_type,
            {pat_expr} AS patent_id,
            {pgp_expr} AS pgpub_id,
            NULLIF(trim(contract_award_number), '') AS contract_award_number,
            CAST(NULL AS VARCHAR) AS organization_id,
            NULLIF(trim(level_one), '') AS level_one,
            CAST(NULL AS VARCHAR) AS level_two,
            CAST(NULL AS VARCHAR) AS level_three,
            NULLIF(trim(fedagency_name), '') AS fedagency_name,
            NULLIF(trim(gi_statement), '') AS gi_statement,
            '{wm}' AS ingested_at_utc
        FROM raw
        WHERE ({doc_expr}) IS NOT NULL
        QUALIFY row_number() OVER (
            PARTITION BY record_type, ({doc_expr}), coalesce(contract_award_number, '')
            ORDER BY fedagency_name DESC NULLS LAST
        ) = 1
        """
        n_gi = _upsert_gov_interest(con, gi_sql, gi_uri, so, record_type=record_type)
        if n_gi > 0:
            touched["uspto_patent_gov_interest"] = 1

    return touched


# ──────────────────────────────────────────────────────────────────────────────
# 4. ODP Patent Grants (`PTGRXML` -> grants + fulltext + assignees + inventors + gov_interest)
# ──────────────────────────────────────────────────────────────────────────────
@app.function(
    secrets=USPTO_SECRETS,
    cpu=16,
    memory=65536,
    ephemeral_disk=524288,
    timeout=14400,
    retries=0,
)
def ingest_odp_grants(
    reprocess: bool = False,
    chunk_size: int = 25,
    max_files: int = 0,
    trigger_callback_url: str | None = None,
) -> dict[str, Any]:
    """Ingest landed `PTGRXML` ZIPs into `uspto_patent_grants` + fulltext/assignees/inventors/gov_interest."""
    import duckdb
    import lance

    from pipelines.uspto_patents.odp_client import (
        LANDING_PREFIX,
        get_ingested_file_names,
        list_r2_landed_files,
        mark_files_ingested,
    )

    ds_name = "uspto_patent_grants"
    uri = f"{ACTIVE_BASE}{ds_name}/"
    rid = ledger_start(LEDGER_TABLE, FEED, "uspto_odp_grants", uri)
    wm = utc_watermark()
    stage = tempfile.mkdtemp(prefix="uspto_odp_gr_")
    status = "error"
    err_msg: str | None = None
    total_grants_rows = 0

    try:
        s3 = s3_client()
        so = r2_storage_options()
        landed = list_r2_landed_files("PTGRXML", s3=s3)
        already = set() if reprocess else get_ingested_file_names("PTGRXML")
        todo = [(fn, landed[fn]) for fn in sorted(landed.keys()) if fn not in already]
        if max_files and max_files > 0:
            todo = todo[:max_files]

        if not todo:
            total_grants_rows = lance.dataset(uri, storage_options=so).count_rows() if _dataset_exists(uri, so) else 0
            status = "success"
            return {"status": status, "dataset": ds_name, "rows": total_grants_rows, "files_processed": 0}

        print(f"[odp-grants] Processing {len(todo)} PTGRXML ZIP(s) in chunks of {chunk_size}", flush=True)
        touched_uris: set[str] = set()
        prim_sub, prim_grp, all_subs = _cpc_projections_sql("cpcs")

        for cstart in range(0, len(todo), chunk_size):
            chunk = todo[cstart : cstart + chunk_size]
            cdir = os.path.join(stage, f"chunk_{cstart:04d}")
            os.makedirs(cdir, exist_ok=True)
            parse_args: list[tuple[str, str, str]] = []
            size_by_fn: dict[str, int] = {}
            for idx, (fname, fsize) in enumerate(chunk):
                lzip = os.path.join(cdir, f"{idx:03d}_{fname}")
                odir = os.path.join(cdir, f"out_{idx:03d}")
                s3.download_file(BUCKET, f"{LANDING_PREFIX}PTGRXML/{fname}", lzip)
                parse_args.append((lzip, odir, fname))
                size_by_fn[fname] = fsize

            gr_files, ft_files, asg_files, inv_files, gi_files = [], [], [], [], []
            meta_batch: list[dict[str, Any]] = []
            with concurrent.futures.ProcessPoolExecutor(max_workers=10) as pool:
                for fname, odir, counts in pool.map(_worker_parse_grant_zip, parse_args):
                    for lst, name in (
                        (gr_files, "grants.ndjson"),
                        (ft_files, "fulltext.ndjson"),
                        (asg_files, "assignees.ndjson"),
                        (inv_files, "inventors.ndjson"),
                        (gi_files, "gov_interest.ndjson"),
                    ):
                        p = os.path.join(odir, name)
                        if os.path.exists(p) and os.path.getsize(p) > 0:
                            lst.append(p)
                    meta_batch.append(
                        {
                            "product_id": "PTGRXML",
                            "file_name": fname,
                            "r2_landing_key": f"{LANDING_PREFIX}PTGRXML/{fname}",
                            "file_size": size_by_fn[fname],
                            "release_date": None,
                            "records_parsed": int(counts.get("grants", 0)),
                        }
                    )

            con = duckdb.connect(":memory:")
            try:
                con.execute("PRAGMA threads=12;")
                con.execute("PRAGMA memory_limit='24GB';")
                con.execute(f"PRAGMA temp_directory='{cdir}';")
                if gr_files:
                    flist = "[" + ", ".join("'" + p.replace("'", "''") + "'" for p in gr_files) + "]"
                    pid_expr = _norm_id_sql("raw_patent_id")
                    gr_sql = f"""
                    WITH raw AS (
                        SELECT *
                        FROM read_json(
                            {flist},
                            format='newline_delimited',
                            maximum_object_size=67108864,
                            columns={{
                                'raw_patent_id': 'VARCHAR',
                                'patent_type': 'VARCHAR',
                                'raw_patent_date': 'VARCHAR',
                                'patent_title': 'VARCHAR',
                                'wipo_kind': 'VARCHAR',
                                'num_claims': 'INTEGER',
                                'application_id': 'VARCHAR',
                                'raw_filing_date': 'VARCHAR',
                                'series_code': 'VARCHAR',
                                'cpcs': '{_CPC_STRUCT_TYPE}',
                                'has_gov_interest': 'BOOLEAN',
                                'source_file': 'VARCHAR'
                            }}
                        )
                    ),
                    proj AS (
                        SELECT
                            {pid_expr} AS patent_id,
                            NULLIF(trim(patent_type), '') AS patent_type,
                            {_norm_date_sql("raw_patent_date")} AS patent_date,
                            NULLIF(trim(patent_title), '') AS patent_title,
                            NULLIF(trim(wipo_kind), '') AS wipo_kind,
                            CAST(coalesce(num_claims, 0) AS INTEGER) AS num_claims,
                            CAST(0 AS INTEGER) AS withdrawn,
                            NULLIF(trim(application_id), '') AS application_id,
                            {_norm_date_sql("raw_filing_date")} AS filing_date,
                            NULLIF(trim(series_code), '') AS series_code,
                            {prim_sub} AS primary_cpc_subclass,
                            {prim_grp} AS primary_cpc_group,
                            {all_subs} AS all_cpc_subclasses,
                            CAST(coalesce(has_gov_interest, false) AS BOOLEAN) AS has_gov_interest,
                            '{wm}' AS ingested_at_utc,
                            source_file
                        FROM raw
                        WHERE ({pid_expr}) IS NOT NULL
                    )
                    SELECT * EXCLUDE (source_file)
                    FROM proj
                    QUALIFY row_number() OVER (PARTITION BY patent_id ORDER BY patent_date DESC NULLS LAST, source_file DESC) = 1
                    """
                    if _upsert_or_create_lance(
                        con,
                        gr_sql,
                        uri,
                        GRANTS_SCHEMA,
                        "patent_id",
                        so,
                        btree_cols=("patent_id", "patent_date", "filing_date", "primary_cpc_subclass", "application_id"),
                        bitmap_cols=("patent_type", "has_gov_interest", "wipo_kind"),
                    ):
                        touched_uris.add(uri)

                sub_touched = _ingest_fulltext_assignees_inventors_gi(
                    con,
                    record_type="grant",
                    ft_files=ft_files,
                    asg_files=asg_files,
                    inv_files=inv_files,
                    gi_files=gi_files,
                    wm=wm,
                    so=so,
                )
                for ds_key in sub_touched:
                    touched_uris.add(f"{ACTIVE_BASE}{ds_key}/")
            finally:
                con.close()
                shutil.rmtree(cdir, ignore_errors=True)

            mark_files_ingested(meta_batch)
            print(f"  [odp-grants] Checkpointed {min(cstart + chunk_size, len(todo))}/{len(todo)} ZIPs", flush=True)

        for t_uri in sorted(touched_uris):
            _optimize_indices_safe(t_uri, so)

        total_grants_rows = lance.dataset(uri, storage_options=so).count_rows()
        status = "success"
        return {
            "status": status,
            "dataset": ds_name,
            "rows": total_grants_rows,
            "files_processed": len(todo),
        }
    except Exception as exc:
        err_msg = str(exc)
        raise
    finally:
        shutil.rmtree(stage, ignore_errors=True)
        ledger_finish(
            LEDGER_TABLE,
            rid,
            feed=FEED,
            dataset="uspto_odp_grants",
            dataset_uri=uri,
            status=status,
            rows_written=total_grants_rows,
            indices_built=["patent_id", "document_uid", "assignee_id", "inventor_row_uid"],
            watermark=wm,
            error=err_msg,
        )
        post_trigger_callback(
            trigger_callback_url,
            {"status": status, "feed": FEED, "dataset": "uspto_odp_grants", "rows": total_grants_rows, "error": err_msg},
        )


# ──────────────────────────────────────────────────────────────────────────────
# 5. ODP Pre-Grant Applications (`APPXML` -> applications + fulltext + assignees + inventors + gov_interest)
# ──────────────────────────────────────────────────────────────────────────────
@app.function(
    secrets=USPTO_SECRETS,
    cpu=16,
    memory=65536,
    ephemeral_disk=524288,
    timeout=14400,
    retries=0,
)
def ingest_odp_applications(
    reprocess: bool = False,
    chunk_size: int = 25,
    max_files: int = 0,
    trigger_callback_url: str | None = None,
) -> dict[str, Any]:
    """Ingest landed `APPXML` ZIPs into `uspto_patent_applications` + fulltext/assignees/inventors/gov_interest."""
    import duckdb
    import lance

    from pipelines.uspto_patents.odp_client import (
        LANDING_PREFIX,
        get_ingested_file_names,
        list_r2_landed_files,
        mark_files_ingested,
    )

    ds_name = "uspto_patent_applications"
    uri = f"{ACTIVE_BASE}{ds_name}/"
    rid = ledger_start(LEDGER_TABLE, FEED, ds_name, uri)
    wm = utc_watermark()
    stage = tempfile.mkdtemp(prefix="uspto_odp_ap_")
    status = "error"
    err_msg: str | None = None
    total_app_rows = 0

    try:
        s3 = s3_client()
        so = r2_storage_options()
        landed = list_r2_landed_files("APPXML", s3=s3)
        already = set() if (reprocess or not _dataset_exists(uri, so)) else get_ingested_file_names("APPXML")
        todo = [(fn, landed[fn]) for fn in sorted(landed.keys()) if fn not in already]
        if max_files and max_files > 0:
            todo = todo[:max_files]

        if not todo:
            total_app_rows = lance.dataset(uri, storage_options=so).count_rows() if _dataset_exists(uri, so) else 0
            status = "success"
            return {"status": status, "dataset": ds_name, "rows": total_app_rows, "files_processed": 0}

        print(f"[odp-apps] Processing {len(todo)} APPXML ZIP(s) in chunks of {chunk_size}", flush=True)
        touched_uris: set[str] = set()
        prim_sub, prim_grp, all_subs = _cpc_projections_sql("cpcs")

        for cstart in range(0, len(todo), chunk_size):
            chunk = todo[cstart : cstart + chunk_size]
            cdir = os.path.join(stage, f"chunk_{cstart:04d}")
            os.makedirs(cdir, exist_ok=True)
            parse_args: list[tuple[str, str, str]] = []
            size_by_fn: dict[str, int] = {}
            for idx, (fname, fsize) in enumerate(chunk):
                lzip = os.path.join(cdir, f"{idx:03d}_{fname}")
                odir = os.path.join(cdir, f"out_{idx:03d}")
                s3.download_file(BUCKET, f"{LANDING_PREFIX}APPXML/{fname}", lzip)
                parse_args.append((lzip, odir, fname))
                size_by_fn[fname] = fsize

            ap_files, ft_files, asg_files, inv_files, gi_files = [], [], [], [], []
            meta_batch: list[dict[str, Any]] = []
            with concurrent.futures.ProcessPoolExecutor(max_workers=10) as pool:
                for fname, odir, counts in pool.map(_worker_parse_app_zip, parse_args):
                    for lst, name in (
                        (ap_files, "apps.ndjson"),
                        (ft_files, "fulltext.ndjson"),
                        (asg_files, "assignees.ndjson"),
                        (inv_files, "inventors.ndjson"),
                        (gi_files, "gov_interest.ndjson"),
                    ):
                        p = os.path.join(odir, name)
                        if os.path.exists(p) and os.path.getsize(p) > 0:
                            lst.append(p)
                    meta_batch.append(
                        {
                            "product_id": "APPXML",
                            "file_name": fname,
                            "r2_landing_key": f"{LANDING_PREFIX}APPXML/{fname}",
                            "file_size": size_by_fn[fname],
                            "release_date": None,
                            "records_parsed": int(counts.get("apps", 0)),
                        }
                    )

            con = duckdb.connect(":memory:")
            try:
                con.execute("PRAGMA threads=12;")
                con.execute("PRAGMA memory_limit='24GB';")
                con.execute(f"PRAGMA temp_directory='{cdir}';")
                if ap_files:
                    flist = "[" + ", ".join("'" + p.replace("'", "''") + "'" for p in ap_files) + "]"
                    ap_sql = f"""
                    WITH raw AS (
                        SELECT *
                        FROM read_json(
                            {flist},
                            format='newline_delimited',
                            maximum_object_size=67108864,
                            columns={{
                                'raw_pgpub_id': 'VARCHAR',
                                'wipo_kind': 'VARCHAR',
                                'raw_published_date': 'VARCHAR',
                                'application_id': 'VARCHAR',
                                'raw_filing_date': 'VARCHAR',
                                'series_code': 'VARCHAR',
                                'application_type': 'VARCHAR',
                                'invention_title': 'VARCHAR',
                                'primary_assignee_name': 'VARCHAR',
                                'primary_assignee_city': 'VARCHAR',
                                'primary_assignee_state': 'VARCHAR',
                                'primary_assignee_country': 'VARCHAR',
                                'inventor_count': 'INTEGER',
                                'primary_inventor_name': 'VARCHAR',
                                'num_claims': 'INTEGER',
                                'num_figures': 'INTEGER',
                                'cpcs': '{_CPC_STRUCT_TYPE}',
                                'has_gov_interest': 'BOOLEAN',
                                'source_file': 'VARCHAR'
                            }}
                        )
                    ),
                    proj AS (
                        SELECT
                            NULLIF(trim(raw_pgpub_id), '') AS pgpub_id,
                            NULLIF(trim(wipo_kind), '') AS wipo_kind,
                            {_norm_date_sql("raw_published_date")} AS published_date,
                            NULLIF(trim(application_id), '') AS application_id,
                            {_norm_date_sql("raw_filing_date")} AS filing_date,
                            NULLIF(trim(series_code), '') AS series_code,
                            NULLIF(trim(application_type), '') AS application_type,
                            NULLIF(trim(invention_title), '') AS invention_title,
                            NULLIF(trim(primary_assignee_name), '') AS primary_assignee_name,
                            NULLIF(trim(primary_assignee_city), '') AS primary_assignee_city,
                            NULLIF(trim(primary_assignee_state), '') AS primary_assignee_state,
                            NULLIF(trim(primary_assignee_country), '') AS primary_assignee_country,
                            CAST(coalesce(inventor_count, 0) AS INTEGER) AS inventor_count,
                            NULLIF(trim(primary_inventor_name), '') AS primary_inventor_name,
                            CAST(coalesce(num_claims, 0) AS INTEGER) AS num_claims,
                            CAST(coalesce(num_figures, 0) AS INTEGER) AS num_figures,
                            {prim_sub} AS primary_cpc_subclass,
                            {prim_grp} AS primary_cpc_group,
                            {all_subs} AS all_cpc_subclasses,
                            CAST(coalesce(has_gov_interest, false) AS BOOLEAN) AS has_gov_interest,
                            source_file,
                            '{wm}' AS ingested_at_utc
                        FROM raw
                        WHERE NULLIF(trim(raw_pgpub_id), '') IS NOT NULL
                    )
                    SELECT *
                    FROM proj
                    QUALIFY row_number() OVER (PARTITION BY pgpub_id ORDER BY published_date DESC NULLS LAST, source_file DESC) = 1
                    """
                    if _upsert_or_create_lance(
                        con,
                        ap_sql,
                        uri,
                        APPLICATIONS_SCHEMA,
                        "pgpub_id",
                        so,
                        btree_cols=(
                            "pgpub_id",
                            "application_id",
                            "published_date",
                            "filing_date",
                            "primary_cpc_subclass",
                            "primary_assignee_name",
                        ),
                        bitmap_cols=(
                            "application_type",
                            "has_gov_interest",
                            "primary_assignee_country",
                            "primary_assignee_state",
                            "wipo_kind",
                        ),
                    ):
                        touched_uris.add(uri)

                sub_touched = _ingest_fulltext_assignees_inventors_gi(
                    con,
                    record_type="pgpub",
                    ft_files=ft_files,
                    asg_files=asg_files,
                    inv_files=inv_files,
                    gi_files=gi_files,
                    wm=wm,
                    so=so,
                )
                for ds_key in sub_touched:
                    touched_uris.add(f"{ACTIVE_BASE}{ds_key}/")
            finally:
                con.close()
                shutil.rmtree(cdir, ignore_errors=True)

            mark_files_ingested(meta_batch)
            print(f"  [odp-apps] Checkpointed {min(cstart + chunk_size, len(todo))}/{len(todo)} ZIPs", flush=True)

        for t_uri in sorted(touched_uris):
            _optimize_indices_safe(t_uri, so)

        total_app_rows = lance.dataset(uri, storage_options=so).count_rows()
        status = "success"
        return {
            "status": status,
            "dataset": ds_name,
            "rows": total_app_rows,
            "files_processed": len(todo),
        }
    except Exception as exc:
        err_msg = str(exc)
        raise
    finally:
        shutil.rmtree(stage, ignore_errors=True)
        ledger_finish(
            LEDGER_TABLE,
            rid,
            feed=FEED,
            dataset=ds_name,
            dataset_uri=uri,
            status=status,
            rows_written=total_app_rows,
            indices_built=["pgpub_id", "document_uid", "assignee_id", "inventor_row_uid"],
            watermark=wm,
            error=err_msg,
        )
        post_trigger_callback(
            trigger_callback_url,
            {"status": status, "feed": FEED, "dataset": ds_name, "rows": total_app_rows, "error": err_msg},
        )


# ──────────────────────────────────────────────────────────────────────────────
# 6. Unified Weekly Sync Orchestrator (Trigger.dev target) & Drawing Hydrator
# ──────────────────────────────────────────────────────────────────────────────
@app.function(
    secrets=USPTO_SECRETS,
    cpu=16,
    memory=65536,
    ephemeral_disk=524288,
    timeout=14400,
    retries=0,
    max_containers=1,
)
@modal.concurrent(max_inputs=1)
def ingest_odp_weekly_sync(
    from_date: str = "2025-01-01",
    pacing_seconds: float = 1.5,
    trigger_callback_url: str | None = None,
) -> dict[str, Any]:
    """End-to-end incremental USPTO ODP sync: sequential R2 landing -> Lance v2.1 upserts."""
    status = "error"
    err_msg: str | None = None
    summary: dict[str, Any] = {}
    total_rows = 0
    try:
        so = r2_storage_options()
        products = ["PTMNFEE2", "PTGRXML", "APPXML", "PASDL"]
        if not _dataset_exists(f"{ACTIVE_BASE}uspto_patent_assignments/", so):
            products.insert(3, "PASYR")

        summary["landing"] = land_odp_bulk.local(
            products=",".join(products),
            from_date=from_date,
            pacing_seconds=pacing_seconds,
        )
        summary["maintenance_fees"] = ingest_odp_maintenance_fees.local()
        summary["assignments"] = ingest_odp_assignments.local()
        summary["grants"] = ingest_odp_grants.local()
        summary["applications"] = ingest_odp_applications.local()

        total_rows = sum(
            int(summary[k].get("rows") or 0)
            for k in ("maintenance_fees", "assignments", "grants", "applications")
        )
        status = "success"
        return {"status": status, "feed": FEED, "rows": total_rows, "steps": summary}
    except Exception as exc:
        err_msg = str(exc)
        raise
    finally:
        post_trigger_callback(
            trigger_callback_url,
            {"status": status, "feed": FEED, "rows": total_rows, "steps": summary, "error": err_msg},
        )


@app.function(
    secrets=USPTO_SECRETS,
    cpu=4,
    memory=16384,
    timeout=3600,
    retries=0,
)
def hydrate_patent_drawings(
    patent_ids: list[str] | None = None,
    pgpub_ids: list[str] | None = None,
    application_ids: list[str] | None = None,
    assignee_query: str = "",
    limit: int = 20,
    dpi: int = 200,
    force: bool = False,
    trigger_callback_url: str | None = None,
) -> dict[str, Any]:
    """Hydrate high-res applicant drawing PDFs & rendered PNG sheets to R2 on demand."""
    from pipelines.uspto_patents.drawing_hydrator import DRAWING_ASSETS_DATASET, DRAWING_ASSETS_URI, hydrate_drawings_batch

    rid = ledger_start(LEDGER_TABLE, FEED, DRAWING_ASSETS_DATASET, DRAWING_ASSETS_URI)
    wm = utc_watermark()
    status = "error"
    err_msg: str | None = None
    hydrated = 0
    out: dict[str, Any] = {}
    try:
        out = hydrate_drawings_batch(
            patent_ids=patent_ids,
            pgpub_ids=pgpub_ids,
            application_ids=application_ids,
            assignee_query=assignee_query,
            limit=limit,
            dpi=dpi,
            force=force,
        )
        hydrated = int(out.get("hydrated") or 0)
        status = "success"
        return {"status": status, "feed": FEED, **out}
    except Exception as exc:
        err_msg = str(exc)
        raise
    finally:
        ledger_finish(
            LEDGER_TABLE,
            rid,
            feed=FEED,
            dataset=DRAWING_ASSETS_DATASET,
            dataset_uri=DRAWING_ASSETS_URI,
            status=status,
            rows_written=hydrated,
            indices_built=["document_uid", "patent_id", "pgpub_id", "application_id", "primary_assignee_name"],
            watermark=wm,
            error=err_msg,
        )
        post_trigger_callback(
            trigger_callback_url,
            {"status": status, "feed": FEED, "dataset": DRAWING_ASSETS_DATASET, "rows": hydrated, "error": err_msg},
        )


# ──────────────────────────────────────────────────────────────────────────────
# 7. Historical 1976–2024 PatentsView Bulk Bootstrap (Zenodo Archive)
# ──────────────────────────────────────────────────────────────────────────────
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
    """Bootstrap historical 1976–2024 PatentsView tables from Zenodo Record 15783125."""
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
