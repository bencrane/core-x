#!/usr/bin/env python3
"""Ingest USDA AMS weekly refrigerated truck rates and availability from
AgTransport Socrata (`acar-e3r8`) into Cloudflare R2 Lance v2.1.

Brand-neutral output:
  - s3://data-sink/active/usda_ams_truck_rates
"""
from __future__ import annotations

import os
from datetime import datetime, timezone
from typing import Any

import httpx
import lance
import pyarrow as pa

BUCKET = os.environ.get("R2_BUCKET", "data-sink")
R2_ENDPOINT = os.environ.get("R2_ENDPOINT") or os.environ.get("R2_ENDPOINT_URL", "")
STORAGE_OPTIONS = {
    "aws_access_key_id": os.environ["R2_ACCESS_KEY_ID"],
    "aws_secret_access_key": os.environ["R2_SECRET_ACCESS_KEY"],
    "aws_endpoint": R2_ENDPOINT,
    "aws_region": "auto",
}
USER_AGENT = "PublicDataResearch/1.0 (contact@example.com)"
API_URL = "https://agtransport.usda.gov/resource/acar-e3r8.json"
OUT_URI = f"s3://{BUCKET}/active/usda_ams_truck_rates"

AVAIL_LABELS = {
    1: "Surplus",
    2: "Slight Surplus",
    3: "Adequate",
    4: "Slight Shortage",
    5: "Shortage",
}

SCHEMA = pa.schema([
    ("report_date", pa.string()),
    ("year", pa.int32()),
    ("month", pa.int32()),
    ("quarter", pa.int32()),
    ("week", pa.int32()),
    ("region", pa.string()),
    ("origin", pa.string()),
    ("destination", pa.string()),
    ("commodity", pa.string()),
    ("distance_miles", pa.float64()),
    ("week_low_usd", pa.float64()),
    ("week_high_usd", pa.float64()),
    ("midpoint_usd", pa.float64()),
    ("rate_per_mile", pa.float64()),
    ("availability_score", pa.int32()),
    ("availability_label", pa.string()),
    ("ingested_at", pa.string()),
])


def sfloat(v: Any) -> float | None:
    if v is None or v == "":
        return None
    try:
        return float(v)
    except (ValueError, TypeError):
        return None


def sint(v: Any) -> int | None:
    if v is None or v == "":
        return None
    try:
        return int(float(v))
    except (ValueError, TypeError):
        return None


def main() -> None:
    ingested_at = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    rows: list[dict[str, Any]] = []
    limit = 50000
    offset = 0
    print("[USDA AMS] Paginating acar-e3r8 (year >= 2019)...")
    with httpx.Client(timeout=60.0, follow_redirects=True, headers={"User-Agent": USER_AGENT}) as client:
        while True:
            resp = client.get(
                API_URL,
                params={
                    "$where": "year >= '2019'",
                    "$order": "date ASC",
                    "$limit": limit,
                    "$offset": offset,
                },
            )
            resp.raise_for_status()
            batch = resp.json()
            if not batch:
                break
            for r in batch:
                avail = sint(r.get("availability"))
                rdate = str(r.get("date") or "")[:10]
                if not rdate:
                    continue
                rows.append({
                    "report_date": rdate,
                    "year": sint(r.get("year")) or int(rdate[:4]),
                    "month": sint(r.get("month")) or int(rdate[5:7]),
                    "quarter": sint(r.get("quarter")) or 0,
                    "week": sint(r.get("week")) or 0,
                    "region": str(r.get("region") or "").strip(),
                    "origin": str(r.get("origin") or "").strip(),
                    "destination": str(r.get("destination") or "").strip(),
                    "commodity": str(r.get("commodity") or "").strip(),
                    "distance_miles": sfloat(r.get("distance")),
                    "week_low_usd": sfloat(r.get("weeklow")),
                    "week_high_usd": sfloat(r.get("weekhigh")),
                    "midpoint_usd": sfloat(r.get("midpoint")),
                    "rate_per_mile": sfloat(r.get("rpm")),
                    "availability_score": avail,
                    "availability_label": AVAIL_LABELS.get(avail or 0, "Unknown"),
                    "ingested_at": ingested_at,
                })
            print(f"  fetched offset={offset:,} batch={len(batch):,} total={len(rows):,}")
            if len(batch) < limit:
                break
            offset += limit

    if not rows:
        raise RuntimeError("No USDA AMS truck rate rows fetched!")

    print(f"Writing {len(rows):,} rows to {OUT_URI} ...")
    lance.write_dataset(
        pa.Table.from_pylist(rows, schema=SCHEMA),
        OUT_URI,
        mode="overwrite",
        data_storage_version="2.1",
        storage_options=STORAGE_OPTIONS,
    )
    ds = lance.dataset(OUT_URI, storage_options=STORAGE_OPTIONS)
    latest = max(r["report_date"] for r in rows)
    print(f"VERIFIED READ-BACK: usda_ams_truck_rates -> {ds.count_rows():,} rows | latest={latest}")


if __name__ == "__main__":
    main()
