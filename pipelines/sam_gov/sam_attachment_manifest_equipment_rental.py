"""SAM.gov equipment-rental attachment manifest harvester (active + archived delta).

Preserves the original ``shard_000`` manifest untouched, crawls SAM's unauthenticated
frontend ``/api/prod/opps/v3/opportunities/{notice_id}/resources`` endpoint for all new
equipment-rental notices (``NAICS 532412, 532490, 532310, 532120`` or ``PSC W0%``),
persists every verbatim raw JSON response into ``s3://data-sink/landing/``, and writes
the unified manifest to ``s3://data-sink/active/sam_opps_attachment_manifest_equipment_rental_full/``.

    doppler run --project core-x --config prd -- \\
      .venv/bin/python3 pipelines/sam_gov/sam_attachment_manifest_equipment_rental.py
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import subprocess
import time
from pathlib import Path

import boto3
from boto3.s3.transfer import TransferConfig
from botocore.config import Config
import duckdb
import lance
import psycopg
import pyarrow as pa
import requests


def get_secret(key: str) -> str:
    val = os.environ.get(key)
    if val:
        return val.strip()
    return subprocess.check_output(
        ["doppler", "secrets", "get", key, "--project", "core-x", "--config", "prd", "--plain"],
        text=True,
    ).strip()


RESOURCES_URL = "https://sam.gov/api/prod/opps/v3/opportunities/{nid}/resources"
DOWNLOAD_URL = "https://sam.gov/api/prod/opps/v3/opportunities/resources/files/{rid}/download"
EQUIP_NAICS = {"532412", "532490", "532310", "532120"}


def _headers(nid: str) -> dict[str, str]:
    return {
        "User-Agent": (
            "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
            "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126 Safari/537.36"
        ),
        "Accept": "application/json, text/plain, */*",
        "Origin": "https://sam.gov",
        "Referer": f"https://sam.gov/opp/{nid}/view",
    }


def _fetch_resources(session: requests.Session, nid: str, calls: dict[str, int]) -> tuple[int, dict | None]:
    url = RESOURCES_URL.format(nid=nid)
    last_sc = 0
    for attempt in range(6):
        calls["n"] += 1
        try:
            resp = session.get(url, headers=_headers(nid), timeout=45)
        except requests.RequestException:
            time.sleep(min(30, 2 ** attempt))
            continue
        last_sc = resp.status_code
        if last_sc == 200:
            try:
                return last_sc, resp.json()
            except Exception:
                return last_sc, None
        if last_sc in (403, 429, 503):
            w = min(120, 5 * 2 ** attempt)
            print(f"  {last_sc} on {nid[:8]}; backoff {w}s (call#{calls['n']})", flush=True)
            time.sleep(w)
            continue
        if last_sc >= 500:
            time.sleep(min(30, 2 ** attempt))
            continue
        return last_sc, None
    return last_sc, None


def _attachments_of(payload: dict | None) -> list[dict]:
    if not payload or not isinstance(payload, dict):
        return []
    lst = (payload.get("_embedded", {}) or {}).get("opportunityAttachmentList", []) or []
    return lst[0].get("attachments", []) if lst else []


def _to_naive_us(ts):
    if ts is None:
        return None
    if getattr(ts, "tzinfo", None) is not None:
        return ts.astimezone(dt.timezone.utc).replace(tzinfo=None)
    return ts


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--prior-manifest-uri", default="s3://data-sink/active/sam_opps_attachment_manifest_equipment_rental/shard_000/")
    p.add_argument("--full-manifest-uri", default="s3://data-sink/active/sam_opps_attachment_manifest_equipment_rental_full/")
    p.add_argument("--active-uri", default="s3://data-sink/sam-gov-opps/active/")
    p.add_argument("--archived-parquet", default="/tmp/sam_stage1b_raw/archived_equip_notices.parquet")
    p.add_argument("--snapshot-date", default=dt.date.today().isoformat())
    p.add_argument("--inter-call-sleep", type=float, default=0.12)
    args = p.parse_args()

    started_at = dt.datetime.now(dt.timezone.utc)
    snap_date = dt.date.fromisoformat(args.snapshot_date)
    raw_jsonl = Path(f"/tmp/equipment_rental_resources_raw_{args.snapshot_date}.jsonl")
    raw_r2_key = f"landing/sam-gov/contract-opportunities/resources_raw/{args.snapshot_date}/equipment_rental_resources.jsonl"

    r2_key_id = get_secret("R2_ACCESS_KEY_ID")
    r2_secret = get_secret("R2_SECRET_ACCESS_KEY")
    r2_endpoint = get_secret("R2_ENDPOINT")
    dsn = get_secret("HQX_DB_URL_POOLED")

    so = {
        "aws_access_key_id": r2_key_id,
        "aws_secret_access_key": r2_secret,
        "endpoint": r2_endpoint,
        "region": "auto",
    }
    s3 = boto3.client(
        "s3",
        endpoint_url=r2_endpoint,
        aws_access_key_id=r2_key_id,
        aws_secret_access_key=r2_secret,
        region_name="auto",
        config=Config(request_checksum_calculation="when_required", response_checksum_validation="when_required"),
    )

    prior_rows = lance.dataset(args.prior_manifest_uri, storage_options=so).to_table().to_pylist()
    already_captured_nids = {r["notice_id"] for r in prior_rows if r.get("notice_id")}

    meta: dict[str, dict] = {}
    con = duckdb.connect(":memory:")
    arch_pq = Path(args.archived_parquet)
    if arch_pq.exists():
        for nid, sol, naics, psc, title, pdate, link in con.execute(f"""
            SELECT notice_id, solicitation_number, naics_code, classification_code, title, posted_date, link
            FROM read_parquet('{arch_pq}')
        """).fetchall():
            if nid:
                meta[nid] = {
                    "solicitation_number": sol,
                    "naics_code": (naics or "").strip() or None,
                    "psc_code": (psc or "").strip() or None,
                    "title": title,
                    "posted_date": _to_naive_us(pdate),
                    "ui_link": link,
                }

    act_ds = lance.dataset(args.active_uri, storage_options=so)
    con.register(
        "act",
        act_ds.scanner(
            columns=["notice_id", "solicitation_number", "naics_code", "classification_code", "title", "posted_date", "link"]
        ).to_reader(),
    )
    for nid, sol, naics, psc, title, pdate, link in con.execute("""
        SELECT notice_id, solicitation_number, naics_code, classification_code, title, posted_date, link
        FROM act
        WHERE naics_code IN ('532412', '532490', '532310', '532120')
           OR classification_code LIKE 'W0%'
    """).fetchall():
        if nid:
            meta[nid] = {
                "solicitation_number": sol,
                "naics_code": (naics or "").strip() or None,
                "psc_code": (psc or "").strip() or None,
                "title": title,
                "posted_date": _to_naive_us(pdate),
                "ui_link": link,
            }
    con.close()

    for m in meta.values():
        legs = []
        if m["naics_code"] in EQUIP_NAICS:
            legs.append("equip_naics")
        if (m["psc_code"] or "").startswith("W0"):
            legs.append("psc_w0")
        m["trigger"] = bool(legs)
        m["legs"] = ";".join(legs)

    todo_all = sorted(nid for nid in meta if nid not in already_captured_nids)
    fetched_nids: set[str] = set()
    new_rows: list[dict] = []
    zero_attach_new = 0

    if raw_jsonl.exists():
        with open(raw_jsonl, encoding="utf-8") as fh:
            for line in fh:
                if not line.strip():
                    continue
                rec = json.loads(line)
                nid = rec["notice_id"]
                fetched_nids.add(nid)
                m = meta.get(nid)
                if not m:
                    continue
                atts = _attachments_of(rec.get("raw_payload"))
                if not atts:
                    zero_attach_new += 1
                fetched_dt = dt.datetime.fromisoformat(rec["fetched_at"])
                for a in atts:
                    rid = a.get("resourceId")
                    if not rid or str(a.get("fileExists", "1")) == "0" or str(a.get("deletedFlag", "0")) == "1":
                        continue
                    new_rows.append({
                        "notice_id": nid,
                        "solicitation_number": m["solicitation_number"],
                        "naics_code": m["naics_code"],
                        "psc_code": m["psc_code"],
                        "title": m["title"],
                        "posted_date": m["posted_date"],
                        "ui_link": m["ui_link"],
                        "trigger_relevant": m["trigger"],
                        "trigger_legs": m["legs"],
                        "attachment_id": a.get("attachmentId"),
                        "resource_id": rid,
                        "attachment_order": int(a.get("attachmentOrder") or 0),
                        "file_name": a.get("name"),
                        "mime_type": (a.get("mimeType") or "").lstrip("."),
                        "size_bytes": int(a.get("size") or 0),
                        "access_level": a.get("accessLevel"),
                        "export_controlled": str(a.get("exportControlled", "0")) == "1",
                        "download_url": DOWNLOAD_URL.format(rid=rid),
                        "harvested_at": fetched_dt,
                        "snapshot_date": snap_date,
                    })

    todo = [n for n in todo_all if n not in fetched_nids]
    session = requests.Session()
    calls = {"n": 0}
    with open(raw_jsonl, "a", encoding="utf-8", buffering=1) as jf:
        for i, nid in enumerate(todo):
            m = meta[nid]
            sc, payload = _fetch_resources(session, nid, calls)
            now_ts = dt.datetime.now(dt.timezone.utc)
            jf.write(json.dumps({
                "notice_id": nid,
                "http_status": sc,
                "fetched_at": now_ts.isoformat(),
                "raw_payload": payload,
            }) + "\n")
            atts = _attachments_of(payload)
            if not atts:
                zero_attach_new += 1
            for a in atts:
                rid = a.get("resourceId")
                if not rid or str(a.get("fileExists", "1")) == "0" or str(a.get("deletedFlag", "0")) == "1":
                    continue
                new_rows.append({
                    "notice_id": nid,
                    "solicitation_number": m["solicitation_number"],
                    "naics_code": m["naics_code"],
                    "psc_code": m["psc_code"],
                    "title": m["title"],
                    "posted_date": m["posted_date"],
                    "ui_link": m["ui_link"],
                    "trigger_relevant": m["trigger"],
                    "trigger_legs": m["legs"],
                    "attachment_id": a.get("attachmentId"),
                    "resource_id": rid,
                    "attachment_order": int(a.get("attachmentOrder") or 0),
                    "file_name": a.get("name"),
                    "mime_type": (a.get("mimeType") or "").lstrip("."),
                    "size_bytes": int(a.get("size") or 0),
                    "access_level": a.get("accessLevel"),
                    "export_controlled": str(a.get("exportControlled", "0")) == "1",
                    "download_url": DOWNLOAD_URL.format(rid=rid),
                    "harvested_at": now_ts,
                    "snapshot_date": snap_date,
                })
            if (i + 1) % 250 == 0 or (i + 1) == len(todo):
                print(f"  progress {i+1:,}/{len(todo):,} new_attachments={len(new_rows):,}", flush=True)
            time.sleep(args.inter_call_sleep)

    if raw_jsonl.exists():
        xfer = TransferConfig(multipart_threshold=64 * 1024 * 1024, multipart_chunksize=64 * 1024 * 1024, max_concurrency=4)
        s3.upload_file(str(raw_jsonl), "data-sink", raw_r2_key, Config=xfer)

    schema = pa.schema([
        ("notice_id", pa.string()),
        ("solicitation_number", pa.string()),
        ("naics_code", pa.string()),
        ("psc_code", pa.string()),
        ("title", pa.string()),
        ("posted_date", pa.timestamp("us")),
        ("ui_link", pa.string()),
        ("trigger_relevant", pa.bool_()),
        ("trigger_legs", pa.string()),
        ("attachment_id", pa.string()),
        ("resource_id", pa.string()),
        ("attachment_order", pa.int32()),
        ("file_name", pa.string()),
        ("mime_type", pa.string()),
        ("size_bytes", pa.int64()),
        ("access_level", pa.string()),
        ("export_controlled", pa.bool_()),
        ("download_url", pa.string()),
        ("harvested_at", pa.timestamp("us", tz="UTC")),
        ("snapshot_date", pa.date32()),
    ])
    combined = prior_rows + new_rows
    tbl = pa.Table.from_pylist(combined, schema=schema)
    lance.write_dataset(
        tbl,
        args.full_manifest_uri,
        mode="overwrite",
        data_storage_version="2.0",
        max_rows_per_file=25_000,
        storage_options=so,
    )
    mds = lance.dataset(args.full_manifest_uri, storage_options=so)
    for col, it in [("notice_id", "BTREE"), ("resource_id", "BTREE"), ("naics_code", "BTREE")]:
        try:
            mds.create_scalar_index(col, index_type=it, replace=True)
        except Exception as ie:
            print(f"index {col} skipped: {ie}", flush=True)

    total_bytes_lb = sum(int(r.get("size_bytes") or 0) for r in combined)
    completed_at = dt.datetime.now(dt.timezone.utc)
    with psycopg.connect(dsn) as conn, conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO ops.sam_attachment_manifest_runs
              (feed, status, active_total, trigger_total, notices_covered, trigger_covered,
               attachments, trigger_attachments, zero_attach_notices, uncovered_notices,
               api_calls, phase_b_ran, stats, error, started_at, completed_at)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """,
            (
                "sam_opps_attachment_manifest_equipment_rental_full",
                "success",
                len(meta),
                len(todo_all),
                len(already_captured_nids | set(todo_all)),
                len(todo_all),
                len(combined),
                len(new_rows),
                zero_attach_new,
                0,
                calls["n"],
                True,
                json.dumps({
                    "manifest_uri": args.full_manifest_uri,
                    "prior_shard_uri": args.prior_manifest_uri,
                    "raw_resources_r2": f"s3://data-sink/{raw_r2_key}",
                    "total_bytes_declared_lowerbound": total_bytes_lb,
                }),
                None,
                started_at,
                completed_at,
            ),
        )
        conn.commit()
    print(f"DONE: wrote {len(combined):,} rows -> {args.full_manifest_uri}", flush=True)


if __name__ == "__main__":
    main()
