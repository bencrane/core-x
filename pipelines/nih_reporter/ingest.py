"""Compute worker — NIH RePORTER / ExPORTER bulk ingest (5 Lance datasets).

Part of the ``nih-reporter-pipelines`` Modal app. Self-contained Gen-3 worker:
  reporter.nih.gov ExPORTER JSON catalog -> annual CSV/ZIPs -> DuckDB union_by_name=true
    -> local Lance v2.1 datasets with BTREE/BITMAP scalar indexes
    -> hardened boto3 staged-swap publish to s3://data-sink/active/nih_exporter_*/
    -> fresh R2 read-back verify gate

Datasets produced:
  - s3://data-sink/active/nih_exporter_clinical_studies/   (core_project_num <-> nct_id!)
  - s3://data-sink/active/nih_exporter_patents/            (patent_id <-> project_id!)
  - s3://data-sink/active/nih_exporter_publinks/           (pmid <-> project_number!)
  - s3://data-sink/active/nih_exporter_publications/       (46 years of NIH publications)
  - s3://data-sink/active/nih_exporter_projects/           (42 years of NIH grant projects)
"""

from __future__ import annotations

import os

import modal

BUCKET = "data-sink"
FEED = "nih_reporter_exporter"
SCRATCH_DIR = "/tmp/nih_reporter"
BASE_URL = "https://reporter.nih.gov"
USER_AGENT = "ClinicallyTrialed-DataFactory/1.0 (+https://clinicallytrialed.com)"

MAX_ROWS_PER_FILE = 1048576
MAX_BYTES_PER_FILE = 90 * 1024**3
DATA_STORAGE_VERSION = "2.1"

_R2_PUBLISH_ATTEMPTS = 4
_R2_RETRY_BACKOFF_S = 8
_R2_SINGLE_COPY_MAX = 5 * 1024**3

OPS_DDL = """
CREATE SCHEMA IF NOT EXISTS ops;
CREATE TABLE IF NOT EXISTS ops.nih_reporter_runs (
    id             bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    feed           text        NOT NULL,
    phase          text        NOT NULL,
    family         text,
    dataset_uri    text,
    files_count    integer,
    rows_processed bigint,
    indices_count  integer,
    status         text        NOT NULL,
    error          text,
    started_at     timestamptz,
    completed_at   timestamptz,
    recorded_at    timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS nih_runs_family_idx      ON ops.nih_reporter_runs (family);
CREATE INDEX IF NOT EXISTS nih_runs_status_idx      ON ops.nih_reporter_runs (status);
CREATE INDEX IF NOT EXISTS nih_runs_recorded_at_idx ON ops.nih_reporter_runs (recorded_at DESC);
"""

FAMILIES: dict[str, dict] = {
    "clinical_studies": {
        "mode": "single",
        "doc_type": "EXPCS",
        "key_id": "1",
        "uri": f"s3://{BUCKET}/active/nih_exporter_clinical_studies/",
        "btree": ["core_project_number", "clinicaltrials_gov_id"],
        "bitmap": ["study_status"],
        "probe_col": "clinicaltrials_gov_id",
    },
    "patents": {
        "mode": "single",
        "doc_type": "EXPPAT",
        "key_id": "1",
        "uri": f"s3://{BUCKET}/active/nih_exporter_patents/",
        "btree": ["patent_id", "project_id", "patent_org_name"],
        "bitmap": [],
        "probe_col": "patent_id",
    },
    "publinks": {
        "mode": "catalog",
        "file_group": "LINK",
        "uri": f"s3://{BUCKET}/active/nih_exporter_publinks/",
        "btree": ["pmid", "project_number"],
        "bitmap": [],
        "probe_col": "pmid",
    },
    "publications": {
        "mode": "catalog",
        "file_group": "PUBLICATION",
        "uri": f"s3://{BUCKET}/active/nih_exporter_publications/",
        "btree": ["pmid", "pmc_id"],
        "bitmap": ["pub_year", "country"],
        "probe_col": "pmid",
    },
    "projects": {
        "mode": "catalog",
        "file_group": "PROJECT",
        "uri": f"s3://{BUCKET}/active/nih_exporter_projects/",
        "btree": ["application_id", "core_project_num", "full_project_num", "org_name"],
        "bitmap": ["fy", "ic_name", "org_state"],
        "probe_col": "application_id",
    },
}

image = modal.Image.debian_slim(python_version="3.12").pip_install(
    "duckdb>=1.5,<2",
    "lancedb>=0.15",
    "pylance>=7",
    "pyarrow>=17",
    "boto3>=1.35",
    "requests>=2.32",
    "psycopg[binary]>=3.2",
).env({"LANCE_BYPASS_SPILLING": "true"})

app = modal.App("nih-reporter-pipelines", image=image)


def _r2_storage_options() -> dict[str, str]:
    endpoint = os.environ.get("R2_ENDPOINT")
    account_id = os.environ.get("R2_ACCOUNT_ID")
    if not endpoint and account_id:
        endpoint = f"https://{account_id}.r2.cloudflarestorage.com"
    if not endpoint:
        raise RuntimeError("Set R2_ENDPOINT or R2_ACCOUNT_ID in the Modal secret.")
    return {
        "aws_access_key_id": os.environ["R2_ACCESS_KEY_ID"],
        "aws_secret_access_key": os.environ["R2_SECRET_ACCESS_KEY"],
        "endpoint": endpoint,
        "region": "auto",
    }


def _s3_client():
    import boto3
    from botocore.config import Config

    so = _r2_storage_options()
    cfg = Config(
        request_checksum_calculation="when_required",
        response_checksum_validation="when_required",
        retries={"max_attempts": 5, "mode": "standard"},
        s3={"addressing_style": "path"},
    )
    return boto3.client(
        "s3", endpoint_url=so["endpoint"],
        aws_access_key_id=so["aws_access_key_id"],
        aws_secret_access_key=so["aws_secret_access_key"],
        region_name="auto", config=cfg,
    )


def _upload_rank(rel: str) -> int:
    if rel.startswith("_versions/"):
        return 4
    if rel.startswith("_transactions/"):
        return 3
    if rel.startswith("_indices/"):
        return 2
    return 1


def _ordered_rels(rels) -> list[str]:
    return sorted(rels, key=lambda r: (_upload_rank(r), r))


def _list_prefix_sizes(s3, prefix: str) -> dict[str, int]:
    out: dict[str, int] = {}
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=prefix):
        for o in page.get("Contents", []):
            rel = o["Key"][len(prefix):]
            if rel:
                out[rel] = o["Size"]
    return out


def _local_file_sizes(local_dir: str) -> dict[str, int]:
    out: dict[str, int] = {}
    for root, _dirs, files in os.walk(local_dir):
        for fn in files:
            lp = os.path.join(root, fn)
            rel = os.path.relpath(lp, local_dir).replace(os.sep, "/")
            out[rel] = os.path.getsize(lp)
    return out


def _upload_file_retry(s3, local_path: str, key: str) -> None:
    import time

    last: Exception | None = None
    for attempt in range(1, _R2_PUBLISH_ATTEMPTS + 1):
        try:
            s3.upload_file(local_path, BUCKET, key)
            return
        except Exception as exc:  # noqa: BLE001
            last = exc
            if attempt < _R2_PUBLISH_ATTEMPTS:
                time.sleep(_R2_RETRY_BACKOFF_S * attempt)
    raise RuntimeError(f"upload failed: {key}: {last}")


def _copy_key_retry(s3, src_key: str, dst_key: str) -> None:
    import time

    last: Exception | None = None
    for attempt in range(1, _R2_PUBLISH_ATTEMPTS + 1):
        try:
            s3.copy_object(Bucket=BUCKET, Key=dst_key, CopySource={"Bucket": BUCKET, "Key": src_key})
            return
        except Exception as exc:  # noqa: BLE001
            last = exc
            if attempt < _R2_PUBLISH_ATTEMPTS:
                time.sleep(_R2_RETRY_BACKOFF_S * attempt)
    raise RuntimeError(f"copy failed: {src_key} -> {dst_key}: {last}")


def _delete_keys(s3, keys: list[str]) -> int:
    n = 0
    for i in range(0, len(keys), 1000):
        batch = [{"Key": k} for k in keys[i:i + 1000]]
        s3.delete_objects(Bucket=BUCKET, Delete={"Objects": batch, "Quiet": True})
        n += len(batch)
    return n


def _delete_prefix(s3, prefix: str) -> int:
    keys: list[str] = []
    n = 0
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=prefix):
        for o in page.get("Contents", []):
            keys.append(o["Key"])
            if len(keys) == 1000:
                n += _delete_keys(s3, keys)
                keys = []
    if keys:
        n += _delete_keys(s3, keys)
    return n


def _publish_full_swap(s3, live_prefix: str, local_dir: str) -> int:
    local_sizes = _local_file_sizes(local_dir)
    if not local_sizes:
        raise RuntimeError(f"refusing to publish empty dataset to {live_prefix}")
    staging = live_prefix.rstrip("/") + "__staging/"
    ordered = _ordered_rels(local_sizes)
    staged_before = _list_prefix_sizes(s3, staging)
    for rel in ordered:
        if staged_before.get(rel) == local_sizes[rel]:
            continue
        _upload_file_retry(s3, os.path.join(local_dir, rel.replace("/", os.sep)), staging + rel)
    stale = [staging + rel for rel in staged_before if rel not in local_sizes]
    if stale:
        _delete_keys(s3, stale)
    staged_after = _list_prefix_sizes(s3, staging)
    if staged_after != local_sizes:
        raise RuntimeError(f"staging verify failed for {staging}")
    _delete_prefix(s3, live_prefix)
    for rel in ordered:
        if local_sizes[rel] > _R2_SINGLE_COPY_MAX:
            _upload_file_retry(s3, os.path.join(local_dir, rel.replace("/", os.sep)), live_prefix + rel)
        else:
            _copy_key_retry(s3, staging + rel, live_prefix + rel)
    if _list_prefix_sizes(s3, live_prefix) != local_sizes:
        raise RuntimeError(f"live verify failed after swap for {live_prefix}")
    try:
        _delete_prefix(s3, staging)
    except Exception:
        pass
    return len(local_sizes)


def _list_committed_indices(ds) -> list:
    for attr in ("list_indices", "list_indexes"):
        fn = getattr(ds, attr, None)
        if fn is None:
            continue
        try:
            return [
                {k: ix.get(k) for k in ("name", "type", "fields")}
                if isinstance(ix, dict)
                else {"name": getattr(ix, "name", None), "type": str(getattr(ix, "type", None)), "fields": getattr(ix, "fields", None)}
                for ix in fn()
            ]
        except Exception as exc:  # noqa: BLE001
            return [{"error": str(exc)}]
    return []


def _verify_published(uri: str, expected_rows: int, probe_col: str, storage_options: dict) -> dict:
    import lance

    ds = lance.dataset(uri, storage_options=storage_options)
    rows = ds.count_rows()
    if rows != expected_rows:
        raise RuntimeError(f"verify {uri}: R2 rows={rows:,} != local {expected_rows:,}")
    healthy = [i for i in _list_committed_indices(ds) if "error" not in i]
    if rows > 0:
        probe = ds.scanner(filter=f"{probe_col} IS NOT NULL", columns=[probe_col], limit=1, prefilter=True).to_table().num_rows
        if probe < 1:
            raise RuntimeError(f"verify {uri}: probe on {probe_col} returned 0 rows")
    return {"rows": rows, "cols": len(ds.schema), "indices": len(healthy)}


def _record_run(phase, family, dataset_uri, files_count, rows, indices_count,
                status, error, started_at, completed_at) -> None:
    import psycopg

    dsn = os.environ.get("HQX_DB_URL_POOLED")
    if not dsn:
        return
    try:
        with psycopg.connect(dsn) as conn, conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO ops.nih_reporter_runs
                    (feed, phase, family, dataset_uri, files_count, rows_processed,
                     indices_count, status, error, started_at, completed_at)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                """,
                (FEED, phase, family, dataset_uri, files_count, rows, indices_count,
                 status, error, started_at, completed_at),
            )
            conn.commit()
    except Exception as exc:  # noqa: BLE001
        print(f"WARN: ops.* write failed: {exc}")


def _post_callback(url, payload, attempts: int = 3) -> None:
    if not url:
        return
    import time
    import requests

    for i in range(attempts):
        try:
            resp = requests.post(url, json=payload, timeout=30)
            if resp.status_code < 300:
                return
        except Exception:
            pass
        time.sleep(2 * (i + 1))


def _snake(name: str) -> str:
    import re
    return re.sub(r"[^0-9a-z]+", "_", name.strip().lower()).strip("_")


def _sanitise_bytes_to_utf8(raw_bytes: bytes, out_path: str) -> None:
    # Try strict UTF-8 first (preserves accents), fall back to cp1252/latin-1 cleanly
    try:
        text = raw_bytes.decode("utf-8-sig")
    except UnicodeDecodeError:
        text = raw_bytes.decode("cp1252", errors="replace")
    with open(out_path, "w", encoding="utf-8", newline="") as f:
        f.write(text)


def _download_doc_to_csvs(session, doc_type: str, key_id: str, dest_dir: str, label: str) -> list[str]:
    import time
    import zipfile

    url = f"{BASE_URL}/services/exporter/DownloadFromDocService?DocType={doc_type}&KeyId={key_id}"
    last = None
    raw = b""
    for attempt in range(4):
        try:
            resp = session.get(url, timeout=(30, 300))
            if resp.status_code == 200 and resp.content:
                raw = resp.content
                break
            last = f"HTTP {resp.status_code}"
            time.sleep(5 * (attempt + 1))
        except Exception as exc:  # noqa: BLE001
            last = str(exc)
            time.sleep(5 * (attempt + 1))
    if not raw:
        raise RuntimeError(f"Failed to download {label} ({url}): {last}")

    out_paths: list[str] = []
    if raw[:4] == b"PK\x03\x04":
        import io
        with zipfile.ZipFile(io.BytesIO(raw)) as zf:
            csv_members = [m for m in zf.namelist() if m.lower().endswith(".csv")]
            for idx, m in enumerate(csv_members):
                out_p = os.path.join(dest_dir, f"{label}_{idx}.csv")
                _sanitise_bytes_to_utf8(zf.read(m), out_p)
                out_paths.append(out_p)
    else:
        out_p = os.path.join(dest_dir, f"{label}.csv")
        _sanitise_bytes_to_utf8(raw, out_p)
        out_paths.append(out_p)
    return out_paths


@app.function(secrets=[modal.Secret.from_name("hqx-postgres")], timeout=60 * 5)
def apply_state_schema() -> dict:
    import psycopg

    with psycopg.connect(os.environ["HQX_DB_URL_POOLED"]) as conn, conn.cursor() as cur:
        cur.execute(OPS_DDL)
        conn.commit()
    return {"status": "success", "table": "ops.nih_reporter_runs"}


@app.function(
    secrets=[modal.Secret.from_name("r2-credentials"), modal.Secret.from_name("hqx-postgres")],
    timeout=60 * 180,
    memory=32768,
    cpu=8.0,
    ephemeral_disk=524288,
    retries=2,
)
def refresh_all(
    only_family: str | None = None,
    trigger_callback_url: str | None = None,
) -> dict:
    import datetime as dt
    import shutil
    import time

    import duckdb
    import lance
    import requests

    targets = [only_family] if only_family else list(FAMILIES.keys())
    s3 = _s3_client()
    so = _r2_storage_options()
    session = requests.Session()
    session.headers.update({"User-Agent": USER_AGENT})

    summary: dict[str, dict] = {}
    failures: list[dict] = []

    for family in targets:
        cfg = FAMILIES[family]
        uri = cfg["uri"]
        prefix = uri.split(f"s3://{BUCKET}/", 1)[1]
        started_at = dt.datetime.now(dt.timezone.utc)
        fam_dir = os.path.join(SCRATCH_DIR, family)
        csv_dir = os.path.join(fam_dir, "csvs")
        local_ds = os.path.join(fam_dir, "lance")
        duck_spill = os.path.join(fam_dir, "spill")
        shutil.rmtree(fam_dir, ignore_errors=True)
        os.makedirs(csv_dir, exist_ok=True)
        os.makedirs(duck_spill, exist_ok=True)
        files_count = 0

        try:
            if cfg["mode"] == "single":
                print(f"[{family}] downloading single file DocType={cfg['doc_type']}")
                csvs = _download_doc_to_csvs(session, cfg["doc_type"], cfg["key_id"], csv_dir, family)
                files_count = len(csvs)
            else:
                r = session.post(f"{BASE_URL}/services/exporter/allFilesInfo",
                                 json={"file_group": cfg["file_group"]}, timeout=30)
                r.raise_for_status()
                items = r.json()
                print(f"[{family}] catalog returned {len(items)} files for group={cfg['file_group']}")
                for it in items:
                    dt_code = it.get("doc_type_code")
                    key_id = str(it.get("doc_key_id"))
                    fy = it.get("fy") or key_id
                    if not dt_code or not key_id:
                        continue
                    try:
                        csvs = _download_doc_to_csvs(session, dt_code, key_id, csv_dir, f"{family}_{fy}_{key_id}")
                        files_count += len(csvs)
                    except Exception as exc:  # noqa: BLE001
                        print(f"  WARN [{family}] skipped {it.get('file_name')}: {exc}")
                    time.sleep(0.8)  # polite pacing against NIH
                print(f"[{family}] extracted {files_count} CSV files")

            if files_count == 0:
                raise RuntimeError(f"no CSV files downloaded for {family}")

            glob_path = os.path.join(csv_dir, "*.csv").replace("'", "''")
            read_opts = (
                "all_varchar=true, header=true, delim=',', quote='\"', escape='\"', "
                "union_by_name=true, sample_size=-1, ignore_errors=true, null_padding=true, parallel=false"
            )
            con = duckdb.connect(":memory:")
            try:
                con.execute("PRAGMA threads=8;")
                con.execute("SET enable_progress_bar=false;")
                con.execute("SET memory_limit='22GB';")
                con.execute("SET preserve_insertion_order=false;")
                con.execute(f"SET temp_directory='{duck_spill}';")

                desc = con.execute(f"DESCRIBE SELECT * FROM read_csv('{glob_path}', {read_opts})").fetchall()
                exprs = []
                seen: dict[str, int] = {}
                for row in desc:
                    src = row[0]
                    alias = _snake(src)
                    if not alias:
                        continue
                    if alias in seen:
                        seen[alias] += 1
                        alias = f"{alias}_{seen[alias]}"
                    else:
                        seen[alias] = 1
                    q = '"' + src.replace('"', '""') + '"'
                    exprs.append(f"nullif(trim({q}), '') AS {alias}")
                sql = (
                    f"SELECT {', '.join(exprs)}, CAST(now() AS TIMESTAMPTZ) AS ingested_at "
                    f"FROM read_csv('{glob_path}', {read_opts})"
                )
                reader = con.sql(sql).to_arrow_reader(MAX_ROWS_PER_FILE)
                lance.write_dataset(
                    reader, local_ds, schema=reader.schema, mode="create",
                    data_storage_version=DATA_STORAGE_VERSION,
                    max_rows_per_file=MAX_ROWS_PER_FILE,
                    max_bytes_per_file=MAX_BYTES_PER_FILE,
                )
            finally:
                con.close()

            shutil.rmtree(csv_dir, ignore_errors=True)
            ds = lance.dataset(local_ds)
            local_rows = ds.count_rows()
            print(f"[{family}] materialized {local_rows:,} rows locally; building indexes...")
            for col in cfg["btree"]:
                try:
                    ds.create_scalar_index(col, index_type="BTREE", replace=True)
                except Exception as exc:  # noqa: BLE001
                    print(f"  WARN BTREE {family}.{col}: {exc}")
            for col in cfg["bitmap"]:
                try:
                    ds.create_scalar_index(col, index_type="BITMAP", replace=True)
                except Exception as exc:  # noqa: BLE001
                    print(f"  WARN BITMAP {family}.{col}: {exc}")

            _publish_full_swap(s3, prefix, local_ds)
            v = _verify_published(uri, local_rows, cfg["probe_col"], so)
            print(f"[{family}] VERIFIED OK: {v}")
            summary[family] = {**v, "uri": uri, "files": files_count}
            _record_run("refresh_all", family, uri, files_count, v["rows"], v["indices"],
                        "success", None, started_at, dt.datetime.now(dt.timezone.utc))
        except Exception as exc:  # noqa: BLE001
            print(f"[{family}] FAILED: {exc}")
            failures.append({"family": family, "error": str(exc)[:1000]})
            _record_run("refresh_all", family, uri, files_count, 0, 0,
                        "error", str(exc)[:2000], started_at, dt.datetime.now(dt.timezone.utc))
        finally:
            shutil.rmtree(fam_dir, ignore_errors=True)

    status = "success" if not failures else ("error" if len(failures) == len(targets) else "partial")
    result = {"status": status, "feed": FEED, "families": summary, "failures": failures}
    _post_callback(trigger_callback_url, result)
    if status == "error":
        raise RuntimeError(f"NIH ExPORTER refresh failed: {failures}")
    return result
