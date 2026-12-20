"""Shared Gen-3 Lance v2.1, Socrata SODA, ArcGIS, HTTP, and ops-ledger helpers for public data ingestions."""

from __future__ import annotations

import concurrent.futures
import datetime as dt
import json
import os
import shutil
import tempfile
import threading
import time
import uuid

import modal

BUCKET = "data-sink"
ACTIVE_BASE = f"s3://{BUCKET}/active/"
DATA_STORAGE_VERSION = "2.1"
MAX_ROWS_PER_FILE = 1_048_576
LANCE_BATCH_SIZE = 100_000

BROWSER_UA = (
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
)

MODAL_SECRETS = [
    modal.Secret.from_name("r2-credentials"),
    modal.Secret.from_name("hqx-postgres"),
    modal.Secret.from_name("ops-alerts"),
]


def build_ingest_image(*, local_packages: tuple[str, ...] = (), apt_packages: tuple[str, ...] = ()) -> modal.Image:
    """Standard Gen-3 Modal image for public data ingestion pipelines (NVMe spill-safe Lance v2.1)."""
    img = modal.Image.debian_slim(python_version="3.12")
    if apt_packages:
        img = img.apt_install(*apt_packages)
    return (
        img.pip_install(
            "duckdb>=1.5,<2",
            "pylance>=7",
            "pyarrow>=17",
            "boto3>=1.34",
            "requests>=2.32",
            "psycopg[binary]>=3.2",
            "fastexcel>=0.11",
            "openpyxl>=3.1",
            "curl_cffi>=0.7",
        )
        .env(
            {
                "TMPDIR": "/tmp",
                "LANCE_MEM_POOL_SIZE": str(24 * 1024**3),
                "LANCE_MAX_TEMP_DIRECTORY_SIZE": str(200 * 1024**3),
                "AWS_RESPONSE_CHECKSUM_VALIDATION": "when_required",
                "AWS_REQUEST_CHECKSUM_CALCULATION": "when_required",
            }
        )
        .add_local_python_source("core", "pipelines._shared", *local_packages)
    )


def r2_storage_options() -> dict[str, str]:
    endpoint = os.environ.get("R2_ENDPOINT")
    if not endpoint and os.environ.get("R2_ACCOUNT_ID"):
        endpoint = f"https://{os.environ['R2_ACCOUNT_ID']}.r2.cloudflarestorage.com"
    if not endpoint:
        raise RuntimeError("Set R2_ENDPOINT or R2_ACCOUNT_ID")
    return {
        "aws_access_key_id": os.environ["R2_ACCESS_KEY_ID"],
        "aws_secret_access_key": os.environ["R2_SECRET_ACCESS_KEY"],
        "endpoint": endpoint,
        "region": "auto",
    }


def s3_client(max_pool: int = 32):
    import boto3
    from botocore.config import Config

    so = r2_storage_options()
    return boto3.client(
        "s3",
        endpoint_url=so["endpoint"],
        aws_access_key_id=so["aws_access_key_id"],
        aws_secret_access_key=so["aws_secret_access_key"],
        region_name="auto",
        config=Config(
            max_pool_connections=max_pool,
            retries={"max_attempts": 5, "mode": "standard"},
        ),
    )


def sql_ident(col: str) -> str:
    return '"' + col.replace('"', '""') + '"'


def safe_alert(msg: str) -> None:
    try:
        from core.ops_alert import alert

        alert(msg[:3500])
    except Exception as exc:  # noqa: BLE001
        print(f"WARN: alert skipped: {exc}", flush=True)


def post_trigger_callback(url: str | None, payload: dict) -> None:
    if not url:
        return
    import requests

    for attempt in range(3):
        try:
            requests.post(url, json=payload, timeout=15)
            return
        except Exception as exc:  # noqa: BLE001
            print(f"WARN: callback attempt {attempt + 1} failed: {exc}", flush=True)
            time.sleep(2 * (attempt + 1))


def ensure_ops_ledger(table_name: str) -> None:
    import psycopg

    dsn = os.environ.get("HQX_DB_URL_POOLED") or os.environ.get("HQX_DB_URL")
    if not dsn:
        return
    with psycopg.connect(dsn) as conn, conn.cursor() as cur:
        cur.execute("CREATE SCHEMA IF NOT EXISTS ops")
        cur.execute(
            f"""
            CREATE TABLE IF NOT EXISTS ops."{table_name}" (
                id            bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
                run_id        text NOT NULL,
                feed          text NOT NULL,
                dataset       text NOT NULL,
                dataset_uri   text,
                rows_written  bigint DEFAULT 0,
                indexes_built text,
                watermark     text,
                status        text NOT NULL,
                error         text,
                started_at    timestamptz NOT NULL DEFAULT now(),
                completed_at  timestamptz,
                recorded_at   timestamptz NOT NULL DEFAULT now()
            )
            """
        )
        conn.commit()


def ledger_start(table_name: str, feed: str, dataset: str, dataset_uri: str) -> int | None:
    import psycopg

    dsn = os.environ.get("HQX_DB_URL_POOLED") or os.environ.get("HQX_DB_URL")
    if not dsn:
        return None
    try:
        ensure_ops_ledger(table_name)
        with psycopg.connect(dsn) as conn, conn.cursor() as cur:
            cur.execute(
                f"""
                INSERT INTO ops."{table_name}"
                    (run_id, feed, dataset, dataset_uri, status, started_at, recorded_at)
                VALUES (%s, %s, %s, %s, 'running', now(), now())
                RETURNING id
                """,
                (str(uuid.uuid4()), feed, dataset, dataset_uri),
            )
            (row_id,) = cur.fetchone()
            conn.commit()
        return row_id
    except Exception as exc:  # noqa: BLE001
        print(f"WARN: ledger_start({table_name}, {dataset}) failed: {exc}", flush=True)
        return None


def ledger_finish(
    table_name: str,
    run_id: int | None,
    *,
    feed: str,
    dataset: str,
    dataset_uri: str,
    status: str,
    rows_written: int,
    indices_built: list[str],
    watermark: str | None = None,
    error: str | None = None,
) -> None:
    import psycopg

    idx_str = ",".join(indices_built) if indices_built else None
    err_str = (error or "")[:2000] or None
    dsn = os.environ.get("HQX_DB_URL_POOLED") or os.environ.get("HQX_DB_URL")
    if dsn:
        try:
            with psycopg.connect(dsn) as conn, conn.cursor() as cur:
                if run_id is not None:
                    cur.execute(
                        f"""
                        UPDATE ops."{table_name}"
                        SET status = %s,
                            rows_written = %s,
                            indexes_built = %s,
                            watermark = %s,
                            error = %s,
                            completed_at = now(),
                            recorded_at = now()
                        WHERE id = %s
                        """,
                        (status, int(rows_written), idx_str, watermark, err_str, run_id),
                    )
                else:
                    cur.execute(
                        f"""
                        INSERT INTO ops."{table_name}"
                            (run_id, feed, dataset, dataset_uri, rows_written, indexes_built,
                             watermark, status, error, started_at, completed_at, recorded_at)
                        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, now(), now(), now())
                        """,
                        (
                            str(uuid.uuid4()),
                            feed,
                            dataset,
                            dataset_uri,
                            int(rows_written),
                            idx_str,
                            watermark,
                            status,
                            err_str,
                        ),
                    )
                conn.commit()
        except Exception as exc:  # noqa: BLE001
            print(f"WARN: ledger_finish({table_name}, {dataset}) failed: {exc}", flush=True)
    if status != "success":
        safe_alert(f"[{feed}] {dataset} failed: {err_str or 'unknown error'}")


def download_to_file(
    url: str,
    dest: str,
    *,
    headers: dict[str, str] | None = None,
    timeout: tuple[int, int] = (15, 300),
    retries: int = 3,
    allow_404: bool = False,
) -> int | None:
    """Stream HTTP GET to disk with explicit timeouts and retries. Returns bytes written or None on allowed 404."""
    import requests

    os.makedirs(os.path.dirname(dest) or ".", exist_ok=True)
    hdrs = {"User-Agent": BROWSER_UA}
    if headers:
        hdrs.update(headers)
    last_exc: Exception | None = None
    for attempt in range(retries):
        try:
            with requests.get(url, headers=hdrs, stream=True, timeout=timeout) as resp:
                if allow_404 and resp.status_code == 404:
                    return None
                resp.raise_for_status()
                nbytes = 0
                with open(dest, "wb") as fh:
                    for chunk in resp.iter_content(chunk_size=1024 * 1024):
                        if chunk:
                            fh.write(chunk)
                            nbytes += len(chunk)
                return nbytes
        except Exception as exc:  # noqa: BLE001
            last_exc = exc
            print(f"  download retry {attempt + 1}/{retries} {url[:90]}: {type(exc).__name__}: {exc}", flush=True)
            time.sleep(3 * (attempt + 1))
    raise RuntimeError(f"download failed after {retries} attempts: {url}: {last_exc}")


def curl_download_to_file(
    url: str,
    dest: str,
    *,
    headers: dict[str, str] | None = None,
    timeout: int = 300,
    retries: int = 3,
    allow_404: bool = False,
) -> int | None:
    """Stream HTTP GET to disk via curl_cffi (Chrome TLS impersonation) for WAF-protected .gov hosts."""
    from curl_cffi import requests as creq

    os.makedirs(os.path.dirname(dest) or ".", exist_ok=True)
    last_exc: Exception | None = None
    for attempt in range(retries):
        resp = None
        try:
            resp = creq.get(
                url,
                headers=headers or {},
                impersonate="chrome",
                stream=True,
                allow_redirects=True,
                timeout=timeout,
            )
            if allow_404 and resp.status_code == 404:
                return None
            if resp.status_code >= 400:
                raise RuntimeError(f"HTTP {resp.status_code} for {url}")
            nbytes = 0
            with open(dest, "wb") as fh:
                for chunk in resp.iter_content(chunk_size=1024 * 1024):
                    if chunk:
                        fh.write(chunk)
                        nbytes += len(chunk)
            return nbytes
        except Exception as exc:  # noqa: BLE001
            last_exc = exc
            print(f"  curl download retry {attempt + 1}/{retries} {url[:90]}: {type(exc).__name__}: {exc}", flush=True)
            time.sleep(3 * (attempt + 1))
        finally:
            if resp is not None:
                try:
                    resp.close()
                except Exception:  # noqa: BLE001
                    pass
    raise RuntimeError(f"curl download failed after {retries} attempts: {url}: {last_exc}")


def publish_duckdb_query_to_lance(
    con,
    sql: str,
    uri: str,
    *,
    btree_cols: list[str] | tuple[str, ...] = (),
    bitmap_cols: list[str] | tuple[str, ...] = (),
    stage_root: str = "/tmp",
) -> tuple[int, list[str]]:
    """Stream a DuckDB SQL result to local NVMe Lance v2.1, build scalar indices locally,
    then upload to R2 (data/indices first, _versions/ manifests last) with parity check."""
    import lance

    assert uri.startswith(f"s3://{BUCKET}/"), uri
    prefix = uri.replace(f"s3://{BUCKET}/", "").rstrip("/") + "/"
    so = r2_storage_options()
    stage = tempfile.mkdtemp(prefix="uc_lance_", dir=stage_root)
    local_ds = os.path.join(stage, "ds")
    try:
        reader = con.execute(sql).fetch_record_batch(LANCE_BATCH_SIZE)
        lance.write_dataset(
            reader,
            local_ds,
            mode="create",
            data_storage_version=DATA_STORAGE_VERSION,
            max_rows_per_file=MAX_ROWS_PER_FILE,
        )
        ds = lance.dataset(local_ds)
        local_rows = ds.count_rows()
        present = {c: c for c in ds.schema.names}
        present_lower = {c.lower(): c for c in ds.schema.names}
        built: list[str] = []

        if local_rows > 0:
            for col in btree_cols:
                actual = present.get(col) or present_lower.get(col.lower())
                if not actual:
                    continue
                try:
                    ds.create_scalar_index(actual, index_type="BTREE")
                    built.append(actual)
                except Exception as exc:  # noqa: BLE001
                    print(f"  WARN BTREE {uri} {actual}: {exc}", flush=True)
            for col in bitmap_cols:
                actual = present.get(col) or present_lower.get(col.lower())
                if not actual or actual in built:
                    continue
                try:
                    ds.create_scalar_index(actual, index_type="BITMAP")
                    built.append(actual)
                except Exception as exc:  # noqa: BLE001
                    print(f"  WARN BITMAP {uri} {actual}: {exc}", flush=True)

        # Collect local files, separating _versions/ manifests so they upload last
        data_files: list[tuple[str, str]] = []
        manifest_files: list[tuple[str, str]] = []
        for root, _dirs, files in os.walk(local_ds):
            for fname in files:
                lp = os.path.join(root, fname)
                rel = os.path.relpath(lp, local_ds).replace(os.sep, "/")
                target_key = prefix + rel
                if rel.startswith("_versions/"):
                    manifest_files.append((lp, target_key))
                else:
                    data_files.append((lp, target_key))

        s3 = s3_client(max_pool=32)
        old_keys: list[dict[str, str]] = []
        for page in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=prefix):
            old_keys.extend({"Key": o["Key"]} for o in page.get("Contents", []))
        for i in range(0, len(old_keys), 1000):
            s3.delete_objects(Bucket=BUCKET, Delete={"Objects": old_keys[i : i + 1000], "Quiet": True})

        def _upload_one(item: tuple[str, str]) -> None:
            lp, key = item
            s3.upload_file(lp, BUCKET, key)

        with concurrent.futures.ThreadPoolExecutor(max_workers=16) as ex:
            list(ex.map(_upload_one, data_files))
        for item in manifest_files:
            _upload_one(item)

        remote = lance.dataset(uri, storage_options=so)
        remote_rows = remote.count_rows()
        assert remote_rows == local_rows, f"R2 parity mismatch for {uri}: {remote_rows} != {local_rows}"
        print(
            f"[publish] OK {uri} rows={remote_rows:,} cols={len(ds.schema.names)} "
            f"files={len(data_files) + len(manifest_files)} indices={built}",
            flush=True,
        )
        return remote_rows, built
    finally:
        shutil.rmtree(stage, ignore_errors=True)


def fetch_arcgis_layer_jsonl(
    layer_url: str,
    out_jsonl: str,
    *,
    workers: int = 12,
    batch_size: int = 1000,
    where: str = "1=1",
) -> int:
    """Fetch all features from an ArcGIS FeatureServer/MapServer layer via objectIds batching."""
    import requests

    layer_url = layer_url.rstrip("/")
    os.makedirs(os.path.dirname(out_jsonl) or ".", exist_ok=True)
    hdrs = {"User-Agent": BROWSER_UA}

    # Fetch objectIds (handles servers that cap returnIdsOnly or return unsorted IDs)
    r = requests.get(
        f"{layer_url}/query",
        params={"where": where, "returnIdsOnly": "true", "f": "json"},
        headers=hdrs,
        timeout=(15, 120),
    )
    r.raise_for_status()
    payload = r.json()
    if "error" in payload:
        raise RuntimeError(f"ArcGIS IDs error on {layer_url}: {payload['error']}")
    oids = sorted(payload.get("objectIds") or [])
    if not oids:
        with open(out_jsonl, "w", encoding="utf-8"):
            pass
        return 0

    batches = [oids[i : i + batch_size] for i in range(0, len(oids), batch_size)]
    print(f"[arcgis] {layer_url} -> {len(oids):,} objectIds in {len(batches)} batches (workers={workers})", flush=True)

    lock = threading.Lock()
    written = 0
    done_batches = 0
    t0 = time.monotonic()

    def _fetch_batch(batch: list[int]) -> list[str]:
        last_exc: Exception | None = None
        for attempt in range(4):
            try:
                resp = requests.post(
                    f"{layer_url}/query",
                    data={
                        "objectIds": ",".join(map(str, batch)),
                        "outFields": "*",
                        "outSR": "4326",
                        "f": "json",
                    },
                    headers=hdrs,
                    timeout=(15, 120),
                )
                resp.raise_for_status()
                data = resp.json()
                if "error" in data:
                    raise RuntimeError(f"ArcGIS batch error: {data['error']}")
                lines = []
                for feat in data.get("features") or []:
                    attrs = dict(feat.get("attributes") or {})
                    geom = feat.get("geometry") or {}
                    if isinstance(geom, dict):
                        if "x" in geom and "y" in geom:
                            attrs["_geom_lon"] = geom.get("x")
                            attrs["_geom_lat"] = geom.get("y")
                    # Convert all non-None values cleanly to preserve consistent JSON schema
                    lines.append(json.dumps(attrs, default=str))
                return lines
            except Exception as exc:  # noqa: BLE001
                last_exc = exc
                time.sleep(2 * (attempt + 1))
        raise RuntimeError(f"ArcGIS batch failed on {layer_url}: {last_exc}")

    with open(out_jsonl, "w", encoding="utf-8") as fh:
        with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as ex:
            for lines in ex.map(_fetch_batch, batches):
                if lines:
                    fh.write("\n".join(lines) + "\n")
                with lock:
                    written += len(lines)
                    done_batches += 1
                    if done_batches % 50 == 0 or done_batches == len(batches):
                        rate = written / max(1e-6, time.monotonic() - t0)
                        print(
                            f"  [arcgis] {done_batches}/{len(batches)} batches "
                            f"rows={written:,}/{len(oids):,} ({rate:.0f} rows/s)",
                            flush=True,
                        )
    return written


def download_socrata_soda_csv(
    domain: str,
    view_id: str,
    dest: str,
    *,
    where: str | None = None,
    page_size: int = 50000,
    max_rows: int = 1_000_000,
    timeout: tuple[int, int] = (15, 180),
) -> int:
    """Download a Socrata dataset via SODA /resource/<id>.csv pagination (works where
    /api/views/<id>/rows.csv returns 410 Gone). Writes one merged CSV with a single header."""
    import requests

    os.makedirs(os.path.dirname(dest) or ".", exist_ok=True)
    base_url = f"https://{domain}/resource/{view_id}.csv"
    hdrs = {"User-Agent": BROWSER_UA}
    offset = 0
    total_rows = 0
    wrote_header = False

    with open(dest, "wb") as out_fh:
        while offset < max_rows:
            params = {"$limit": str(page_size), "$offset": str(offset)}
            if where:
                params["$where"] = where
            last_exc: Exception | None = None
            raw_bytes: bytes | None = None
            for attempt in range(3):
                try:
                    r = requests.get(base_url, params=params, headers=hdrs, timeout=timeout)
                    r.raise_for_status()
                    raw_bytes = r.content
                    break
                except Exception as exc:  # noqa: BLE001
                    last_exc = exc
                    time.sleep(2 * (attempt + 1))
            if raw_bytes is None:
                if total_rows > 0:
                    print(f"  WARN SODA {domain}/{view_id} offset={offset}: {last_exc} (keeping {total_rows:,} rows)", flush=True)
                    break
                raise RuntimeError(f"SODA download failed {domain}/{view_id}: {last_exc}")

            lines = raw_bytes.splitlines(keepends=True)
            if not lines:
                break
            data_lines = lines[1:] if wrote_header else lines
            row_count = len(lines) - 1 if len(lines) > 1 else 0
            if row_count == 0:
                if not wrote_header:
                    out_fh.write(raw_bytes)
                break
            for ln in data_lines:
                out_fh.write(ln)
            wrote_header = True
            total_rows += row_count
            if row_count < page_size:
                break
            offset += page_size
    return total_rows


def download_socrata_soda_parallel_csv(
    domain: str,
    view_id: str,
    dest: str,
    *,
    page_size: int = 100_000,
    workers: int = 6,
    where: str | None = None,
    timeout: tuple[int, int] = (30, 300),
) -> tuple[int, int]:
    """Download a large Socrata tabular dataset via parallel SODA /resource/<id>.csv pages.

    Returns ``(total_rows_reported, total_bytes_written)``.
    """
    import concurrent.futures
    import shutil
    import tempfile

    import requests

    os.makedirs(os.path.dirname(dest) or ".", exist_ok=True)
    hdrs = {"User-Agent": BROWSER_UA}
    app_token = os.environ.get("SOCRATA_APP_TOKEN")
    if app_token:
        hdrs["X-App-Token"] = app_token

    cnt_params: dict[str, str] = {"$select": "count(*) as n"}
    if where:
        cnt_params["$where"] = where
    cnt_resp = requests.get(
        f"https://{domain}/resource/{view_id}.json",
        params=cnt_params,
        headers=hdrs,
        timeout=60,
    )
    cnt_resp.raise_for_status()
    total_rows = int(cnt_resp.json()[0]["n"])
    if total_rows == 0:
        with open(dest, "wb"):
            pass
        return 0, 0

    offsets = list(range(0, total_rows, page_size))
    print(
        f"[soda] {domain}/{view_id}: {total_rows:,} rows across {len(offsets)} page(s) "
        f"(page_size={page_size:,}, workers={workers})",
        flush=True,
    )
    chunk_dir = tempfile.mkdtemp(prefix=f"soda_{view_id}_")
    backoff = (3, 10, 25, 60)

    def _fetch_page(idx: int, offset: int) -> tuple[int, str, int]:
        chunk_path = os.path.join(chunk_dir, f"page_{idx:05d}.csv")
        last_exc: Exception | None = None
        for attempt in range(4):
            try:
                params: dict[str, str] = {
                    "$order": ":id",
                    "$limit": str(page_size),
                    "$offset": str(offset),
                }
                if where:
                    params["$where"] = where
                n_bytes = 0
                with requests.get(
                    f"https://{domain}/resource/{view_id}.csv",
                    params=params,
                    headers=hdrs,
                    stream=True,
                    timeout=timeout,
                ) as resp:
                    resp.raise_for_status()
                    with open(chunk_path, "wb") as fh:
                        for block in resp.iter_content(chunk_size=1 << 20):
                            if block:
                                fh.write(block)
                                n_bytes += len(block)
                return idx, chunk_path, n_bytes
            except Exception as exc:  # noqa: BLE001
                last_exc = exc
                if attempt < 3:
                    wait = backoff[min(attempt, len(backoff) - 1)]
                    print(
                        f"WARN [soda] {domain}/{view_id} offset={offset} "
                        f"attempt {attempt + 1}/4 failed: {exc}; retrying in {wait}s",
                        flush=True,
                    )
                    time.sleep(wait)
        raise RuntimeError(f"SODA page failed for {domain}/{view_id} offset={offset}: {last_exc}")

    try:
        paths: dict[int, str] = {}
        with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as ex:
            futs = [ex.submit(_fetch_page, i, off) for i, off in enumerate(offsets)]
            done_n = 0
            for fut in concurrent.futures.as_completed(futs):
                idx, cp, _nb = fut.result()
                paths[idx] = cp
                done_n += 1
                if done_n % 10 == 0 or done_n == len(offsets):
                    print(f"  [soda] {domain}/{view_id}: {done_n}/{len(offsets)} pages downloaded", flush=True)

        total_bytes = 0
        with open(dest, "wb") as out_fh:
            for idx in range(len(offsets)):
                cp = paths[idx]
                with open(cp, "rb") as in_fh:
                    if idx > 0:
                        in_fh.readline()
                    for block in iter(lambda: in_fh.read(4 << 20), b""):
                        out_fh.write(block)
                        total_bytes += len(block)
                os.unlink(cp)
        print(f"[soda] {domain}/{view_id}: assembled {dest} ({total_bytes / 1e6:.2f} MB)", flush=True)
        return total_rows, total_bytes
    finally:
        shutil.rmtree(chunk_dir, ignore_errors=True)


def utc_watermark() -> str:
    return dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%d")
