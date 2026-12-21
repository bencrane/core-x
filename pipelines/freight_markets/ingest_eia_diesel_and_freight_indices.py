#!/usr/bin/env python3
"""Ingest EIA weekly retail on-highway diesel prices (U.S. + PADDs + California),
BLS Freight Producer Price Indexes (Trucking, Brokerage, Warehousing), and
BTS Transportation Services Index (TSI) into Cloudflare R2 Lance v2.1.

Brand-neutral outputs:
  - s3://data-sink/active/eia_weekly_diesel_prices
  - s3://data-sink/active/bls_freight_ppi_monthly
  - s3://data-sink/active/bts_freight_tsi_monthly
"""
from __future__ import annotations

import csv
import html
import io
import os
import re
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

EIA_URI = f"s3://{BUCKET}/active/eia_weekly_diesel_prices"
PPI_URI = f"s3://{BUCKET}/active/bls_freight_ppi_monthly"
TSI_URI = f"s3://{BUCKET}/active/bts_freight_tsi_monthly"

EIA_SERIES = [
    ("EMD_EPD2D_PTE_NUS_DPG", "US", "U.S. National", "National"),
    ("EMD_EPD2D_PTE_R10_DPG", "PADD1", "East Coast (PADD 1)", "PADD"),
    ("EMD_EPD2D_PTE_R1X_DPG", "PADD1A", "New England (PADD 1A)", "Sub-PADD"),
    ("EMD_EPD2D_PTE_R1Y_DPG", "PADD1B", "Central Atlantic (PADD 1B)", "Sub-PADD"),
    ("EMD_EPD2D_PTE_R1Z_DPG", "PADD1C", "Lower Atlantic (PADD 1C)", "Sub-PADD"),
    ("EMD_EPD2D_PTE_R20_DPG", "PADD2", "Midwest (PADD 2)", "PADD"),
    ("EMD_EPD2D_PTE_R30_DPG", "PADD3", "Gulf Coast (PADD 3)", "PADD"),
    ("EMD_EPD2D_PTE_R40_DPG", "PADD4", "Rocky Mountain (PADD 4)", "PADD"),
    ("EMD_EPD2D_PTE_R50_DPG", "PADD5", "West Coast (PADD 5)", "PADD"),
    ("EMD_EPD2D_PTE_R5XCA_DPG", "PADD5_NO_CA", "West Coast less California", "Sub-PADD"),
    ("EMD_EPD2D_PTE_SCA_DPG", "CA", "California", "State"),
]

BLS_PC_FILES = [
    "pc.data.39.TruckTransportation",
    "pc.data.42.TransportationSupport",
    "pc.data.45.WarehousingStorage",
]

HEADLINE_PPI_SERIES = {
    "PCU484110484110": "General Freight Trucking, Local",
    "PCU484121484121": "General Freight Trucking, Long-Distance TL",
    "PCU484122484122": "General Freight Trucking, Long-Distance LTL",
    "PCU484210484210": "Used Household & Office Goods Moving",
    "PCU484220484220": "Specialized Freight Trucking, Local",
    "PCU484230484230": "Specialized Freight Trucking, Long-Distance",
    "PCU488510488510": "Freight Transportation Arrangement (Brokerage)",
    "PCU493110493110": "General Warehousing and Storage",
    "PCU493120493120": "Refrigerated Warehousing and Storage",
}

EIA_SCHEMA = pa.schema([
    ("series_id", pa.string()),
    ("region_code", pa.string()),
    ("region_name", pa.string()),
    ("region_level", pa.string()),
    ("price_date", pa.string()),
    ("year", pa.int32()),
    ("price_per_gal", pa.float64()),
    ("ingested_at", pa.string()),
])

PPI_SCHEMA = pa.schema([
    ("series_id", pa.string()),
    ("industry_code", pa.string()),
    ("series_title", pa.string()),
    ("is_headline", pa.bool_()),
    ("year", pa.int32()),
    ("period", pa.string()),
    ("year_month", pa.string()),
    ("index_value", pa.float64()),
    ("ingested_at", pa.string()),
])

TSI_SCHEMA = pa.schema([
    ("obs_id", pa.string()),
    ("obs_date", pa.string()),
    ("year_month", pa.string()),
    ("tsi_freight", pa.float64()),
    ("tsi_total", pa.float64()),
    ("tsi_passenger", pa.float64()),
    ("truck_d11", pa.float64()),
    ("idx_truck_d11", pa.float64()),
    ("rail_frt_carloads_d11", pa.float64()),
    ("rail_frt_intermodal_d11", pa.float64()),
    ("waterborne_d11", pa.float64()),
    ("ind_pro", pa.float64()),
    ("ingested_at", pa.string()),
])


def parse_eia_leaf(page_html: str, series_id: str, region_code: str, region_name: str, region_level: str, ingested_at: str) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for tr_match in re.finditer(r"<tr[^>]*>(.*?)</tr>", page_html, flags=re.S | re.I):
        tr = tr_match.group(1)
        if not re.search(r"\b(201[5-9]|202[0-9])-[A-Za-z]{3}\b", tr):
            continue
        cells = [
            re.sub(r"\s+", " ", html.unescape(re.sub(r"<[^>]+>", " ", c))).strip()
            for c in re.findall(r"<t[dh][^>]*>(.*?)</t[dh]>", tr, flags=re.S | re.I)
        ]
        if not cells:
            continue
        ym_m = re.search(r"(\d{4})-[A-Za-z]{3}", cells[0])
        if not ym_m:
            continue
        yr = int(ym_m.group(1))
        if yr < 2015:
            continue
        # Pairs follow after label cell: (MM/DD, price)
        for i in range(1, len(cells) - 1, 2):
            dt_str = cells[i]
            px_str = cells[i + 1]
            dm = re.match(r"^(\d{2})/(\d{2})$", dt_str)
            if not dm:
                continue
            try:
                px = float(px_str)
            except ValueError:
                continue
            mm, dd = int(dm.group(1)), int(dm.group(2))
            pdate = f"{yr:04d}-{mm:02d}-{dd:02d}"
            rows.append({
                "series_id": series_id,
                "region_code": region_code,
                "region_name": region_name,
                "region_level": region_level,
                "price_date": pdate,
                "year": yr,
                "price_per_gal": round(px, 3),
                "ingested_at": ingested_at,
            })
    return rows


def ingest_eia(client: httpx.Client, ingested_at: str) -> list[dict[str, Any]]:
    print(f"[EIA] Fetching {len(EIA_SERIES)} weekly retail diesel LeafHandler series...")
    out: list[dict[str, Any]] = []
    for sid, rcode, rname, rlvl in EIA_SERIES:
        url = f"https://www.eia.gov/dnav/pet/hist/LeafHandler.ashx?n=PET&s={sid}&f=W"
        resp = client.get(url)
        resp.raise_for_status()
        parsed = parse_eia_leaf(resp.text, sid, rcode, rname, rlvl, ingested_at)
        latest = max((r["price_date"] for r in parsed), default="none")
        print(f"  [EIA] {rcode:12s}: {len(parsed):4d} wks | latest={latest}")
        out.extend(parsed)
    return out


def ingest_bls_ppi(client: httpx.Client, ingested_at: str) -> list[dict[str, Any]]:
    base = "https://download.bls.gov/pub/time.series/pc"
    print("[BLS PC] Downloading pc.series ...")
    sr_text = client.get(f"{base}/pc.series").text
    sr_reader = csv.DictReader(io.StringIO(sr_text), delimiter="\t")
    if sr_reader.fieldnames:
        sr_reader.fieldnames = [h.strip() for h in sr_reader.fieldnames]
    series_meta: dict[str, dict[str, str]] = {}
    for raw in sr_reader:
        sid = (raw.get("series_id") or "").strip()
        ind = (raw.get("industry_code") or "").strip()
        if ind.startswith(("484", "4885", "4931")):
            series_meta[sid] = {
                "industry_code": ind,
                "series_title": (raw.get("series_title") or "").strip(),
            }
    print(f"  [BLS PC] Tracked {len(series_meta):,} trucking/brokerage/warehousing series")

    out: list[dict[str, Any]] = []
    for fname in BLS_PC_FILES:
        print(f"  [BLS PC] Downloading {fname} ...")
        text = client.get(f"{base}/{fname}").text
        reader = csv.DictReader(io.StringIO(text), delimiter="\t")
        if reader.fieldnames:
            reader.fieldnames = [h.strip() for h in reader.fieldnames]
        matched = 0
        for raw in reader:
            sid = (raw.get("series_id") or "").strip()
            meta = series_meta.get(sid)
            if meta is None:
                continue
            yr_s = (raw.get("year") or "").strip()
            per = (raw.get("period") or "").strip()
            if not yr_s.isdigit() or not per.startswith("M") or per == "M13":
                continue
            yr = int(yr_s)
            if yr < 2015:
                continue
            try:
                val = float((raw.get("value") or "").strip())
            except ValueError:
                continue
            title = HEADLINE_PPI_SERIES.get(sid) or meta["series_title"] or sid
            out.append({
                "series_id": sid,
                "industry_code": meta["industry_code"],
                "series_title": title,
                "is_headline": sid in HEADLINE_PPI_SERIES,
                "year": yr,
                "period": per,
                "year_month": f"{yr:04d}-{per[1:]}",
                "index_value": val,
                "ingested_at": ingested_at,
            })
            matched += 1
        print(f"    -> {matched:,} monthly rows")
    return out


def safe_float(val: Any) -> float | None:
    if val is None or val == "":
        return None
    try:
        return float(val)
    except (ValueError, TypeError):
        return None


def ingest_bts_tsi(client: httpx.Client, ingested_at: str) -> list[dict[str, Any]]:
    print("[BTS TSI] Fetching Transportation Services Index (bw6n-ddqk)...")
    url = "https://data.bts.gov/resource/bw6n-ddqk.json"
    resp = client.get(url, params={"$limit": 5000, "$order": "obs_date ASC"})
    resp.raise_for_status()
    raw_rows = resp.json()
    out: list[dict[str, Any]] = []
    for r in raw_rows:
        obs_date = str(r.get("obs_date") or "")[:10]
        if not obs_date:
            continue
        out.append({
            "obs_id": str(r.get("id") or obs_date),
            "obs_date": obs_date,
            "year_month": obs_date[:7],
            "tsi_freight": safe_float(r.get("tsi_freight")),
            "tsi_total": safe_float(r.get("tsi_total")),
            "tsi_passenger": safe_float(r.get("tsi_passenger")),
            "truck_d11": safe_float(r.get("truck_d11")),
            "idx_truck_d11": safe_float(r.get("idx_truck_d11")),
            "rail_frt_carloads_d11": safe_float(r.get("rail_frt_carloads_d11")),
            "rail_frt_intermodal_d11": safe_float(r.get("rail_frt_intermodal_d11")),
            "waterborne_d11": safe_float(r.get("waterborne_d11")),
            "ind_pro": safe_float(r.get("ind_pro")),
            "ingested_at": ingested_at,
        })
    print(f"  [BTS TSI] Parsed {len(out):,} monthly observations")
    return out


def main() -> None:
    ingested_at = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    with httpx.Client(timeout=120.0, follow_redirects=True, headers={"User-Agent": USER_AGENT}) as client:
        eia_rows = ingest_eia(client, ingested_at)
        ppi_rows = ingest_bls_ppi(client, ingested_at)
        tsi_rows = ingest_bts_tsi(client, ingested_at)

    if not eia_rows:
        raise RuntimeError("No EIA diesel rows ingested!")
    if not ppi_rows:
        raise RuntimeError("No BLS freight PPI rows ingested!")
    if not tsi_rows:
        raise RuntimeError("No BTS TSI rows ingested!")

    lance.write_dataset(pa.Table.from_pylist(eia_rows, schema=EIA_SCHEMA), EIA_URI, mode="overwrite", data_storage_version="2.1", storage_options=STORAGE_OPTIONS)
    lance.write_dataset(pa.Table.from_pylist(ppi_rows, schema=PPI_SCHEMA), PPI_URI, mode="overwrite", data_storage_version="2.1", storage_options=STORAGE_OPTIONS)
    lance.write_dataset(pa.Table.from_pylist(tsi_rows, schema=TSI_SCHEMA), TSI_URI, mode="overwrite", data_storage_version="2.1", storage_options=STORAGE_OPTIONS)

    eia_ds = lance.dataset(EIA_URI, storage_options=STORAGE_OPTIONS)
    ppi_ds = lance.dataset(PPI_URI, storage_options=STORAGE_OPTIONS)
    tsi_ds = lance.dataset(TSI_URI, storage_options=STORAGE_OPTIONS)
    print("\n=== VERIFIED READ-BACK ===")
    print(f"  eia_weekly_diesel_prices: {eia_ds.count_rows():,} rows | latest={max(r['price_date'] for r in eia_rows)}")
    print(f"  bls_freight_ppi_monthly:  {ppi_ds.count_rows():,} rows | latest={max(r['year_month'] for r in ppi_rows)}")
    print(f"  bts_freight_tsi_monthly:  {tsi_ds.count_rows():,} rows | latest={max(r['year_month'] for r in tsi_rows)}")


if __name__ == "__main__":
    main()
