#!/usr/bin/env python3
"""Ingest BLS JOLTS monthly turnover/openings and CES Temporary Help / Staffing
Services employment series into Cloudflare R2 Lance v2.1.

Brand-neutral outputs:
  - s3://data-sink/active/bls_jolts_monthly
  - s3://data-sink/active/bls_ces_staffing_monthly
"""
from __future__ import annotations

import csv
import io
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

JOLTS_URI = f"s3://{BUCKET}/active/bls_jolts_monthly"
CES_URI = f"s3://{BUCKET}/active/bls_ces_staffing_monthly"

CES_FILES = [
    "ce.data.00a.TotalNonfarm.Employment",
    "ce.data.05a.TotalPrivate.Employment",
    "ce.data.20a.Construction.Employment",
    "ce.data.30a.Manufacturing.Employment",
    "ce.data.43a.TransportationAndWarehousingAndUtilities.Employment",
    "ce.data.50a.Information.Employment",
    "ce.data.55a.FinancialActivities.Employment",
    "ce.data.60a.ProfessionalBusinessServices.Employment",
    "ce.data.65a.EducationAndHealthCare.Employment",
    "ce.data.70a.LeisureAndHospitality.Employment",
]

JOLTS_SCHEMA = pa.schema([
    ("series_id", pa.string()),
    ("year", pa.int32()),
    ("period", pa.string()),
    ("year_month", pa.string()),
    ("value", pa.float64()),
    ("seasonal", pa.string()),
    ("industry_code", pa.string()),
    ("industry_name", pa.string()),
    ("state_code", pa.string()),
    ("state_name", pa.string()),
    ("dataelement_code", pa.string()),
    ("dataelement_name", pa.string()),
    ("ratelevel_code", pa.string()),
    ("ratelevel_name", pa.string()),
    ("footnote_codes", pa.string()),
    ("ingested_at", pa.string()),
])

CES_SCHEMA = pa.schema([
    ("series_id", pa.string()),
    ("year", pa.int32()),
    ("period", pa.string()),
    ("year_month", pa.string()),
    ("value_thousands", pa.float64()),
    ("seasonal", pa.string()),
    ("supersector_code", pa.string()),
    ("industry_code", pa.string()),
    ("industry_name", pa.string()),
    ("data_type_code", pa.string()),
    ("series_title", pa.string()),
    ("naics_code", pa.string()),
    ("is_employment_services", pa.bool_()),
    ("is_temp_help_services", pa.bool_()),
    ("footnote_codes", pa.string()),
    ("ingested_at", pa.string()),
])


def fetch_text(client: httpx.Client, url: str) -> str:
    resp = client.get(url)
    resp.raise_for_status()
    return resp.text


def parse_tsv(text: str) -> list[dict[str, str]]:
    lines = text.splitlines()
    if not lines:
        return []
    reader = csv.DictReader(io.StringIO("\n".join(lines)), delimiter="\t")
    rows: list[dict[str, str]] = []
    for raw in reader:
        cleaned = {k.strip(): (v.strip() if v is not None else "") for k, v in raw.items() if k}
        rows.append(cleaned)
    return rows


def ingest_jolts(client: httpx.Client, ingested_at: str) -> list[dict[str, Any]]:
    base = "https://download.bls.gov/pub/time.series/jt"
    print("[JOLTS] Downloading lookup tables...")
    industries = {r["industry_code"]: r["industry_text"] for r in parse_tsv(fetch_text(client, f"{base}/jt.industry"))}
    states = {r["state_code"]: r["state_text"] for r in parse_tsv(fetch_text(client, f"{base}/jt.state"))}
    elements = {r["dataelement_code"]: r["dataelement_text"] for r in parse_tsv(fetch_text(client, f"{base}/jt.dataelement"))}
    series_rows = parse_tsv(fetch_text(client, f"{base}/jt.series"))
    series_meta: dict[str, dict[str, str]] = {}
    for s in series_rows:
        if s.get("area_code") != "00000" or s.get("sizeclass_code") != "00":
            continue
        series_meta[s["series_id"]] = s
    print(f"[JOLTS] Kept {len(series_meta):,} national/state series definitions (from {len(series_rows):,})")

    print("[JOLTS] Downloading jt.data.1.AllItems ...")
    data_text = fetch_text(client, f"{base}/jt.data.1.AllItems")
    reader = csv.DictReader(io.StringIO(data_text), delimiter="\t")
    if reader.fieldnames:
        reader.fieldnames = [h.strip() for h in reader.fieldnames]
    out: list[dict[str, Any]] = []
    for raw in reader:
        sid = (raw.get("series_id") or "").strip()
        meta = series_meta.get(sid)
        if meta is None:
            continue
        yr_str = (raw.get("year") or "").strip()
        per = (raw.get("period") or "").strip()
        if not yr_str.isdigit() or not per.startswith("M") or per == "M13":
            continue
        yr = int(yr_str)
        if yr < 2018:
            continue
        val_str = (raw.get("value") or "").strip()
        try:
            val = float(val_str)
        except ValueError:
            continue
        ind_code = meta.get("industry_code", "")
        st_code = meta.get("state_code", "")
        de_code = meta.get("dataelement_code", "")
        rl_code = meta.get("ratelevel_code", "")
        out.append({
            "series_id": sid,
            "year": yr,
            "period": per,
            "year_month": f"{yr:04d}-{per[1:]}",
            "value": val,
            "seasonal": meta.get("seasonal", ""),
            "industry_code": ind_code,
            "industry_name": industries.get(ind_code, ""),
            "state_code": st_code,
            "state_name": states.get(st_code, ""),
            "dataelement_code": de_code,
            "dataelement_name": elements.get(de_code, ""),
            "ratelevel_code": rl_code,
            "ratelevel_name": "Rate" if rl_code == "R" else ("Level (thousands)" if rl_code == "L" else rl_code),
            "footnote_codes": (raw.get("footnote_codes") or "").strip(),
            "ingested_at": ingested_at,
        })
    print(f"[JOLTS] Parsed {len(out):,} monthly rows (2018+)")
    return out


def ingest_ces(client: httpx.Client, ingested_at: str) -> list[dict[str, Any]]:
    base = "https://download.bls.gov/pub/time.series/ce"
    print("[CES] Downloading ce.series & ce.industry ...")
    industries = parse_tsv(fetch_text(client, f"{base}/ce.industry"))
    ind_map = {r["industry_code"]: r for r in industries}
    series_rows = parse_tsv(fetch_text(client, f"{base}/ce.series"))

    # Keep all-employees (data_type_code='01') seasonally adjusted national supersectors
    # plus all sub-industries under Employment Services (605613*) and Computer Systems Design (605415*).
    target_series: dict[str, dict[str, str]] = {}
    for s in series_rows:
        if s.get("data_type_code") != "01":
            continue
        ind_code = s.get("industry_code", "")
        seasonal = s.get("seasonal", "")
        is_emp_svc = ind_code.startswith("605613")
        is_key_ind = ind_code in {
            "00000000", "05000000", "20000000", "30000000", "43000000",
            "50000000", "55000000", "60000000", "60540000", "60541500",
            "60541600", "60560000", "65000000", "65620000", "65622000",
            "70000000",
        }
        if is_emp_svc or (is_key_ind and seasonal == "S") or (ind_code.startswith("605415") and seasonal == "S"):
            target_series[s["series_id"]] = s
    print(f"[CES] Selected {len(target_series):,} target employment series")

    out: list[dict[str, Any]] = []
    for fname in CES_FILES:
        print(f"[CES] Downloading {fname} ...")
        text = fetch_text(client, f"{base}/{fname}")
        reader = csv.DictReader(io.StringIO(text), delimiter="\t")
        if reader.fieldnames:
            reader.fieldnames = [h.strip() for h in reader.fieldnames]
        matched = 0
        for raw in reader:
            sid = (raw.get("series_id") or "").strip()
            meta = target_series.get(sid)
            if meta is None:
                continue
            yr_str = (raw.get("year") or "").strip()
            per = (raw.get("period") or "").strip()
            if not yr_str.isdigit() or not per.startswith("M") or per == "M13":
                continue
            yr = int(yr_str)
            if yr < 2015:
                continue
            val_str = (raw.get("value") or "").strip()
            try:
                val = float(val_str)
            except ValueError:
                continue
            ind_code = meta.get("industry_code", "")
            ind_info = ind_map.get(ind_code, {})
            ind_name = ind_info.get("industry_name", "")
            naics = ind_info.get("naics_code", "")
            out.append({
                "series_id": sid,
                "year": yr,
                "period": per,
                "year_month": f"{yr:04d}-{per[1:]}",
                "value_thousands": val,
                "seasonal": meta.get("seasonal", ""),
                "supersector_code": meta.get("supersector_code", ""),
                "industry_code": ind_code,
                "industry_name": ind_name,
                "data_type_code": meta.get("data_type_code", ""),
                "series_title": meta.get("series_title", ""),
                "naics_code": naics,
                "is_employment_services": ind_code.startswith("605613"),
                "is_temp_help_services": ind_code == "60561320",
                "footnote_codes": (raw.get("footnote_codes") or "").strip(),
                "ingested_at": ingested_at,
            })
            matched += 1
        print(f"  -> {matched:,} rows")
    print(f"[CES] Total parsed: {len(out):,} monthly rows (2015+)")
    return out


def main() -> None:
    ingested_at = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    headers = {"User-Agent": USER_AGENT}
    with httpx.Client(timeout=120.0, follow_redirects=True, headers=headers) as client:
        jolts_rows = ingest_jolts(client, ingested_at)
        ces_rows = ingest_ces(client, ingested_at)

    if not jolts_rows:
        raise RuntimeError("No JOLTS rows ingested!")
    if not ces_rows:
        raise RuntimeError("No CES rows ingested!")

    print(f"Writing {len(jolts_rows):,} rows to {JOLTS_URI} ...")
    lance.write_dataset(
        pa.Table.from_pylist(jolts_rows, schema=JOLTS_SCHEMA),
        JOLTS_URI,
        mode="overwrite",
        data_storage_version="2.1",
        storage_options=STORAGE_OPTIONS,
    )
    print(f"Writing {len(ces_rows):,} rows to {CES_URI} ...")
    lance.write_dataset(
        pa.Table.from_pylist(ces_rows, schema=CES_SCHEMA),
        CES_URI,
        mode="overwrite",
        data_storage_version="2.1",
        storage_options=STORAGE_OPTIONS,
    )

    # Read-back verification
    jt = lance.dataset(JOLTS_URI, storage_options=STORAGE_OPTIONS)
    ce = lance.dataset(CES_URI, storage_options=STORAGE_OPTIONS)
    jt_max_ym = max(r["year_month"] for r in jt.to_table(columns=["year_month"]).to_pylist())
    ce_max_ym = max(r["year_month"] for r in ce.to_table(columns=["year_month"]).to_pylist())
    temp_rows = [
        r for r in ce.to_table(columns=["series_id", "year_month", "value_thousands", "is_temp_help_services"]).to_pylist()
        if r["is_temp_help_services"] and r["series_id"].startswith("CES")
    ]
    temp_rows.sort(key=lambda r: r["year_month"])
    latest_temp = temp_rows[-1] if temp_rows else None
    print("\n=== VERIFIED READ-BACK ===")
    print(f"  bls_jolts_monthly:        {jt.count_rows():,} rows | latest={jt_max_ym}")
    print(f"  bls_ces_staffing_monthly: {ce.count_rows():,} rows | latest={ce_max_ym}")
    print(f"  CES6056132001 latest:     {latest_temp}")


if __name__ == "__main__":
    main()
