"""Zero-throttle USPTO Open Data Portal (ODP) Bulk Data client & R2 landing cache.

Guarantees zero USPTO throttling and protects the 20-downloads/file/year ODP cap:
  1. Checks `s3://data-sink/landing/uspto/patents/<product>/<fileName>` first via a single
     paginated S3 listing; any ZIP already present in R2 with matching byte length causes
     ZERO HTTP requests to `api.uspto.gov`.
  2. Downloads uncached ZIPs strictly sequentially (`concurrency = 1`), with polite pacing
     (`1.5s` + jitter) between files, honoring `Retry-After` on HTTP 429 / 5xx and failing
     closed immediately on HTTP 401 / 403.
  3. Tracks parsed files in `ops.uspto_patents_ingested_files` so weekly incremental syncs
     only parse newly released bulk files while allowing zero-USPTO re-parses from R2.
"""

from __future__ import annotations

import os
import random
import tempfile
import time
from typing import Any

from pipelines._shared.public_ingest_common import BROWSER_UA, BUCKET, s3_client

ODP_API_BASE = "https://api.uspto.gov/api/v1"
LANDING_PREFIX = "landing/uspto/patents/"
DRAWING_ASSETS_PREFIX = "assets/uspto_patent_drawings/"


def get_uspto_api_key() -> str:
    key = (os.environ.get("USPTO_API_KEY") or "").strip()
    if not key:
        raise RuntimeError("Missing USPTO_API_KEY in environment (Doppler core-x/prd or Modal secret 'uspto-api')")
    return key


def _pg_dsn() -> str | None:
    return (
        os.environ.get("HQX_DB_URL_POOLED")
        or os.environ.get("HQX_DB_URL_DIRECT")
        or os.environ.get("HQX_DB_URL")
    )


def ensure_ingested_files_table() -> None:
    dsn = _pg_dsn()
    if not dsn:
        return
    import psycopg

    with psycopg.connect(dsn) as conn, conn.cursor() as cur:
        cur.execute("CREATE SCHEMA IF NOT EXISTS ops")
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS ops.uspto_patents_ingested_files (
                product_id      TEXT NOT NULL,
                file_name       TEXT NOT NULL,
                r2_landing_key  TEXT NOT NULL,
                file_size       BIGINT,
                release_date    TEXT,
                records_parsed  BIGINT NOT NULL DEFAULT 0,
                ingested_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
                PRIMARY KEY (product_id, file_name)
            )
            """
        )
        conn.commit()


def get_ingested_file_names(product_id: str) -> set[str]:
    dsn = _pg_dsn()
    if not dsn:
        return set()
    import psycopg

    ensure_ingested_files_table()
    with psycopg.connect(dsn) as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT file_name FROM ops.uspto_patents_ingested_files WHERE product_id = %s",
            (product_id.upper(),),
        )
        return {r[0] for r in cur.fetchall()}


def mark_files_ingested(entries: list[dict[str, Any]]) -> None:
    dsn = _pg_dsn()
    if not dsn or not entries:
        return
    import psycopg

    ensure_ingested_files_table()
    with psycopg.connect(dsn) as conn, conn.cursor() as cur:
        for e in entries:
            cur.execute(
                """
                INSERT INTO ops.uspto_patents_ingested_files
                    (product_id, file_name, r2_landing_key, file_size, release_date, records_parsed, ingested_at)
                VALUES (%s, %s, %s, %s, %s, %s, now())
                ON CONFLICT (product_id, file_name) DO UPDATE SET
                    r2_landing_key = EXCLUDED.r2_landing_key,
                    file_size      = EXCLUDED.file_size,
                    release_date   = EXCLUDED.release_date,
                    records_parsed = EXCLUDED.records_parsed,
                    ingested_at    = now()
                """,
                (
                    str(e["product_id"]).upper(),
                    str(e["file_name"]),
                    str(e["r2_landing_key"]),
                    int(e.get("file_size") or 0),
                    e.get("release_date"),
                    int(e.get("records_parsed") or 0),
                ),
            )
        conn.commit()


def odp_request_with_backoff(
    session,
    url: str,
    *,
    params: dict[str, str] | None = None,
    stream: bool = False,
    timeout: tuple[int, int] = (20, 300),
    max_attempts: int = 5,
):
    """Execute a polite GET against `api.uspto.gov` with Retry-After backoff and fail-closed auth checks."""
    key = get_uspto_api_key()
    headers = {
        "X-API-KEY": key,
        "User-Agent": BROWSER_UA,
        "Accept": "application/json" if not stream else "*/*",
    }
    last_exc: Exception | None = None
    for attempt in range(max_attempts):
        resp = None
        try:
            resp = session.get(
                url,
                params=params,
                headers=headers,
                stream=stream,
                timeout=timeout,
                allow_redirects=True,
            )
            if resp.status_code in (401, 403):
                body_preview = "" if stream else resp.text[:300]
                resp.close()
                raise RuntimeError(
                    f"Fail-closed HTTP {resp.status_code} from USPTO ODP ({url}): {body_preview}"
                )
            if resp.status_code == 429 or resp.status_code >= 500:
                retry_after = resp.headers.get("Retry-After")
                wait_s = float(retry_after) if (retry_after and retry_after.isdigit()) else min(120.0, (2 ** attempt) * 5.0)
                wait_s += random.uniform(0.5, 2.0)
                code = resp.status_code
                resp.close()
                print(f"  [odp] HTTP {code} on {url[:90]} — sleeping {wait_s:.1f}s (attempt {attempt + 1}/{max_attempts})", flush=True)
                time.sleep(wait_s)
                continue
            resp.raise_for_status()
            return resp
        except RuntimeError:
            raise
        except Exception as exc:  # noqa: BLE001
            if resp is not None:
                try:
                    resp.close()
                except Exception:  # noqa: BLE001
                    pass
            last_exc = exc
            wait_s = min(60.0, (2 ** attempt) * 3.0) + random.uniform(0.25, 1.0)
            print(f"  [odp] transport retry {attempt + 1}/{max_attempts} on {url[:90]}: {exc} (sleep {wait_s:.1f}s)", flush=True)
            time.sleep(wait_s)
    raise RuntimeError(f"USPTO ODP request exhausted {max_attempts} attempts for {url}: {last_exc}")


def list_odp_product_files(
    product_id: str,
    *,
    from_date: str | None = None,
    to_date: str | None = None,
    extension: str = ".zip",
) -> list[dict[str, Any]]:
    """Query USPTO ODP metadata once for `product_id` and return chronologically sorted file descriptors."""
    import requests

    pid = product_id.strip().upper()
    params: dict[str, str] = {}
    if from_date:
        params["fileDataFromDate"] = from_date
        # USPTO ODP silently ignores fileDataFromDate unless fileDataToDate is also supplied!
        params["fileDataToDate"] = to_date or "2035-12-31"
    elif to_date:
        params["fileDataFromDate"] = "1900-01-01"
        params["fileDataToDate"] = to_date

    with requests.Session() as sess:
        resp = odp_request_with_backoff(
            sess,
            f"{ODP_API_BASE}/datasets/products/{pid}",
            params=params or None,
            stream=False,
            timeout=(20, 60),
        )
        payload = resp.json()

    bags = payload.get("bulkDataProductBag") or []
    if not bags:
        return []
    raw_files = (bags[0].get("productFileBag") or {}).get("fileDataBag") or []
    out: list[dict[str, Any]] = []
    ext_lower = extension.lower()
    for f in raw_files:
        fname = (f.get("fileName") or "").strip()
        fsize = int(f.get("fileSize") or 0)
        furi = (f.get("fileDownloadURI") or "").strip()
        if not fname or not furi or fsize <= 0:
            continue
        if ext_lower and not fname.lower().endswith(ext_lower):
            continue
        f_from = (f.get("fileDataFromDate") or "").strip()
        f_to = (f.get("fileDataToDate") or "").strip()
        if from_date and f_from and f_from[:10] < from_date[:10]:
            continue
        if to_date and f_to and f_to[:10] > to_date[:10]:
            continue
        out.append(
            {
                "product_id": pid,
                "file_name": fname,
                "file_size": fsize,
                "download_uri": furi,
                "release_date": f.get("fileReleaseDate") or "",
                "data_from_date": f_from,
                "data_to_date": f_to,
                "r2_landing_key": f"{LANDING_PREFIX}{pid}/{fname}",
            }
        )
    out.sort(key=lambda x: (x["data_from_date"], x["file_name"]))
    return out


def list_r2_landed_files(product_id: str, s3=None) -> dict[str, int]:
    """Return `{file_name: size_bytes}` for all objects under `s3://data-sink/landing/uspto/patents/<product_id>/`."""
    client = s3 or s3_client()
    prefix = f"{LANDING_PREFIX}{product_id.strip().upper()}/"
    landed: dict[str, int] = {}
    for page in client.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=prefix):
        for obj in page.get("Contents") or []:
            key = obj["Key"]
            fname = key[len(prefix):]
            if fname and "/" not in fname:
                landed[fname] = int(obj["Size"])
    return landed


def land_product_zips_sequential(
    product_id: str,
    *,
    from_date: str | None = None,
    to_date: str | None = None,
    latest_only: bool = False,
    max_files: int = 0,
    pacing_seconds: float = 1.5,
    stage_dir: str = "/tmp",
) -> dict[str, Any]:
    """Sequentially land missing ODP bulk ZIPs to R2 (`concurrency=1`) so USPTO never throttles."""
    import requests

    pid = product_id.strip().upper()
    s3 = s3_client()
    remote_files = list_odp_product_files(pid, from_date=from_date, to_date=to_date)
    if latest_only and remote_files:
        remote_files = [max(remote_files, key=lambda x: (x["release_date"], x["file_name"]))]
    if max_files and max_files > 0:
        remote_files = remote_files[-max_files:]

    landed_map = list_r2_landed_files(pid, s3=s3)
    to_fetch = [
        f for f in remote_files
        if landed_map.get(f["file_name"]) != f["file_size"]
    ]
    cached_count = len(remote_files) - len(to_fetch)
    print(
        f"[odp-land] {pid}: catalog={len(remote_files)} cached_in_r2={cached_count} to_download={len(to_fetch)}",
        flush=True,
    )

    downloaded_bytes = 0
    downloaded_files: list[str] = []

    if to_fetch:
        with requests.Session() as sess:
            for idx, item in enumerate(to_fetch, start=1):
                fname = item["file_name"]
                expected = item["file_size"]
                r2_key = item["r2_landing_key"]
                fd, tmp_path = tempfile.mkstemp(prefix=f"odp_{pid}_", suffix=".zip", dir=stage_dir)
                os.close(fd)
                t0 = time.monotonic()
                try:
                    resp = odp_request_with_backoff(
                        sess,
                        item["download_uri"],
                        stream=True,
                        timeout=(20, 600),
                    )
                    written = 0
                    try:
                        with open(tmp_path, "wb") as fh:
                            for chunk in resp.iter_content(chunk_size=2 * 1024 * 1024):
                                if chunk:
                                    fh.write(chunk)
                                    written += len(chunk)
                    finally:
                        resp.close()

                    if expected > 0 and written != expected:
                        raise RuntimeError(
                            f"Byte size mismatch on {pid}/{fname}: got {written:,}, expected {expected:,}"
                        )
                    s3.upload_file(tmp_path, BUCKET, r2_key)
                    downloaded_bytes += written
                    downloaded_files.append(fname)
                    elapsed = time.monotonic() - t0
                    print(
                        f"  [odp-land] {pid} ({idx}/{len(to_fetch)}) {fname} "
                        f"({written / (1024 * 1024):.1f} MB in {elapsed:.1f}s) -> s3://{BUCKET}/{r2_key}",
                        flush=True,
                    )
                finally:
                    try:
                        os.unlink(tmp_path)
                    except OSError:
                        pass

                if idx < len(to_fetch) and pacing_seconds > 0:
                    time.sleep(pacing_seconds + random.uniform(0.1, 0.45))

    return {
        "product_id": pid,
        "catalog_files": len(remote_files),
        "cached_in_r2": cached_count,
        "downloaded_count": len(downloaded_files),
        "downloaded_mb": round(downloaded_bytes / (1024 * 1024), 2),
        "files_ready": [f["file_name"] for f in remote_files],
    }
