"""NYC ACRIS, Cook County parcels/sales, municipal building energy benchmarking, and FEMA NRI.

Modal app: ``cre-parcels-benchmarking-pipelines`` (ledger: ``ops.cre_parcels_runs``).
Outputs (Gen-3 Lance v2.1 on Cloudflare R2):
  - ``s3://data-sink/active/nyc_acris_master/``
  - ``s3://data-sink/active/nyc_acris_parties/``
  - ``s3://data-sink/active/nyc_acris_legals/``
  - ``s3://data-sink/active/cook_county_commercial_valuations/``
  - ``s3://data-sink/active/cook_county_parcel_universe/``
  - ``s3://data-sink/active/cook_county_parcel_sales/``
  - ``s3://data-sink/active/commercial_building_benchmarking/``
  - ``s3://data-sink/active/fema_nri_counties/``
  - ``s3://data-sink/active/fema_nri_tracts/``
"""

from __future__ import annotations

import json
import os
import re
import shutil
import tempfile
import zipfile

import modal

from pipelines._shared.public_ingest_common import (
    ACTIVE_BASE,
    MODAL_SECRETS,
    build_ingest_image,
    download_socrata_soda_parallel_csv,
    download_to_file,
    ledger_finish,
    ledger_start,
    post_trigger_callback,
    publish_duckdb_query_to_lance,
    r2_storage_options,
    sql_ident,
    utc_watermark,
)

FEED = "cre_parcels_benchmarking"
LEDGER_TABLE = "cre_parcels_runs"
ACRIS_WHERE = "document_id >= '2018010100000000' AND document_id < '2100000000000000'"

image = build_ingest_image(local_packages=("pipelines.cre_parcels_benchmarking",))
app = modal.App("cre-parcels-benchmarking-pipelines", image=image)


def _snake(name: str) -> str:
    s = re.sub(r"[^0-9a-z]+", "_", str(name).strip().lower())
    return re.sub(r"_+", "_", s).strip("_") or "col"


def _publish_csv(
    con,
    ds_name: str,
    csv_path: str,
    *,
    btree: list[str],
    bitmap: list[str],
    stage: str,
    wm: str,
    extra_select: str = "",
) -> int:
    uri = ACTIVE_BASE + ds_name + "/"
    rid = ledger_start(LEDGER_TABLE, FEED, ds_name, uri)
    try:
        con.execute(
            f"""
            CREATE OR REPLACE TEMP TABLE t_{ds_name} AS
            SELECT * FROM read_csv(
                '{csv_path}',
                header=true,
                all_varchar=true,
                quote='"',
                escape='"',
                strict_mode=false,
                null_padding=true,
                ignore_errors=true,
                normalize_names=true,
                sample_size=-1
            )
            """
        )
        cols = [r[0] for r in con.execute(f"DESCRIBE t_{ds_name}").fetchall()]
        proj = ", ".join(f"NULLIF(TRIM(CAST({sql_ident(c)} AS VARCHAR)), '') AS {sql_ident(_snake(c))}" for c in cols)
        extra = f", {extra_select}" if extra_select else ""
        rows, idxs = publish_duckdb_query_to_lance(
            con,
            f"SELECT {proj}{extra}, '{wm}' AS snapshot_date, now() AS ingested_at FROM t_{ds_name}",
            uri,
            btree_cols=[_snake(c) for c in btree],
            bitmap_cols=[_snake(c) for c in bitmap],
            stage_root=stage,
        )
        ledger_finish(LEDGER_TABLE, rid, feed=FEED, dataset=ds_name, dataset_uri=uri, status="success", rows_written=rows, indices_built=idxs, watermark=wm)
        return rows
    except Exception as exc:
        ledger_finish(LEDGER_TABLE, rid, feed=FEED, dataset=ds_name, dataset_uri=uri, status="error", rows_written=0, indices_built=[], watermark=wm, error=f"{type(exc).__name__}: {exc}")
        raise


@app.function(
    secrets=MODAL_SECRETS,
    cpu=8,
    memory=32768,
    ephemeral_disk=524288,
    timeout=7200,
    retries=0,
)
def ingest_nyc_acris(trigger_callback_url: str | None = None) -> dict:
    import duckdb

    stage = tempfile.mkdtemp(prefix="nyc_acris_")
    wm = utc_watermark()
    con = duckdb.connect(":memory:")
    con.execute("PRAGMA threads=8;")
    con.execute(f"PRAGMA temp_directory='{stage}';")
    results: dict[str, int] = {}
    errors: dict[str, str] = {}

    bbl_expr = (
        "CASE WHEN TRIM(borough) ~ '^[1-5]$' AND TRY_CAST(block AS INTEGER) IS NOT NULL "
        "AND TRY_CAST(lot AS INTEGER) IS NOT NULL THEN "
        "TRIM(borough) || lpad(CAST(TRY_CAST(block AS INTEGER) AS VARCHAR), 5, '0') "
        "|| lpad(CAST(TRY_CAST(lot AS INTEGER) AS VARCHAR), 4, '0') END AS bbl"
    )
    jobs = [
        ("nyc_acris_master", "bnx9-e6tj", ["document_id", "crfn", "recorded_datetime"], ["doc_type", "recorded_borough"], ""),
        ("nyc_acris_parties", "636b-3b5g", ["document_id", "name"], ["party_type", "state"], ""),
        ("nyc_acris_legals", "8h5j-fqxa", ["document_id", "bbl"], ["borough", "property_type"], bbl_expr),
    ]
    try:
        for ds_name, view_id, btree, bitmap, extra in jobs:
            cp = os.path.join(stage, f"{ds_name}.csv")
            try:
                download_socrata_soda_parallel_csv(
                    "data.cityofnewyork.us",
                    view_id,
                    cp,
                    page_size=100_000,
                    workers=6,
                    where=ACRIS_WHERE,
                )
                results[ds_name] = _publish_csv(con, ds_name, cp, btree=btree, bitmap=bitmap, stage=stage, wm=wm, extra_select=extra)
            except Exception as exc:  # noqa: BLE001
                errors[ds_name] = f"{type(exc).__name__}: {exc}"
                print(f"ERROR [{ds_name}]: {errors[ds_name]}", flush=True)
            finally:
                if os.path.exists(cp):
                    os.unlink(cp)

        payload = {"status": "success" if not errors else "error", "feed": "nyc_acris", "rows": sum(results.values()), "datasets": results, "errors": errors}
        post_trigger_callback(trigger_callback_url, payload)
        if errors:
            raise RuntimeError(f"nyc_acris errors: {errors}")
        return payload
    finally:
        con.close()
        shutil.rmtree(stage, ignore_errors=True)


def _norm_bench_row(city: str, state: str, raw: dict[str, object]) -> dict[str, str | None]:
    low = {_snake(k): (None if v is None else str(v).strip() or None) for k, v in raw.items()}

    def pick(*keys: str) -> str | None:
        for k in keys:
            if low.get(k):
                return low[k]
        return None

    return {
        "city": city,
        "state": state,
        "reporting_year": pick("data_year", "calendar_year", "reporting_year", "year_ending"),
        "building_id": pick("property_id", "id", "osebuildingid", "berdo_id", "nyc_building_identification_number_bin", "parcel_number"),
        "property_name": pick("property_name", "building_name"),
        "address": pick("address_1", "address", "street_address"),
        "postal_code": pick("postal_code", "zip_code", "zip"),
        "primary_property_type": pick("primary_property_type_self_selected", "primary_property_type", "primarypropertytype", "property_type", "largest_property_use_type"),
        "gross_floor_area_sqft": pick("property_gfa_self_reported_ft", "gross_floor_area_buildings_sq_ft", "propertygfatotal", "reported_gross_floor_area_sq_ft", "gross_floor_area_sq_ft"),
        "year_built": pick("year_built", "yearbuilt"),
        "energy_star_score": pick("energy_star_score", "energystarscore"),
        "site_eui_kbtu_sqft": pick("site_eui_kbtu_ft", "site_eui_kbtu_sq_ft", "siteeuikbtu_sf", "site_eui_kbtu_sf", "site_eui"),
        "ghg_emissions_metric_tons_co2e": pick("total_location_based_ghg_emissions_metric_tons_co2e", "total_ghg_emissions_metric_tons_co2e", "totalghgemissions", "total_reported_direct_and_indirect_emissions_co2e_metric_tons"),
        "raw_record_json": json.dumps(low, separators=(",", ":")),
    }


@app.function(
    secrets=MODAL_SECRETS,
    cpu=8,
    memory=32768,
    ephemeral_disk=524288,
    timeout=5400,
    retries=0,
)
def ingest_cook_benchmarking_fema(trigger_callback_url: str | None = None, only: str = "") -> dict:
    import csv

    import duckdb
    import fastexcel

    wanted = {x.strip() for x in only.split(",") if x.strip()}

    def _want(name: str) -> bool:
        return not wanted or name in wanted

    stage = tempfile.mkdtemp(prefix="cook_bench_fema_")
    wm = utc_watermark()
    con = duckdb.connect(":memory:")
    con.execute("PRAGMA threads=8;")
    con.execute(f"PRAGMA temp_directory='{stage}';")
    results: dict[str, int] = {}
    errors: dict[str, str] = {}

    try:
        # 1. Cook County Socrata tables
        cook_jobs = [
            ("cook_county_commercial_valuations", "csik-bsws", ["keypin", "year"], []),
            ("cook_county_parcel_universe", "pabr-t5kh", ["pin", "pin10"], ["class", "triad_name"]),
            ("cook_county_parcel_sales", "wvhk-k5uv", ["pin", "doc_no"], ["year", "class"]),
        ]
        for ds_name, view_id, btree, bitmap in (cook_jobs if _want("cook") else ()):
            cp = os.path.join(stage, f"{ds_name}.csv")
            try:
                download_socrata_soda_parallel_csv("datacatalog.cookcountyil.gov", view_id, cp, page_size=100_000, workers=6)
                results[ds_name] = _publish_csv(con, ds_name, cp, btree=btree, bitmap=bitmap, stage=stage, wm=wm)
            except Exception as exc:  # noqa: BLE001
                errors[ds_name] = f"{type(exc).__name__}: {exc}"
                print(f"ERROR [{ds_name}]: {errors[ds_name]}", flush=True)
            finally:
                if os.path.exists(cp):
                    os.unlink(cp)

        # 2. Municipal Commercial Building Energy Benchmarking (NYC, Chicago, Seattle, Boston)
        if _want("bench"):
            bench_uri = ACTIVE_BASE + "commercial_building_benchmarking/"
            rid_b = ledger_start(LEDGER_TABLE, FEED, "commercial_building_benchmarking", bench_uri)
            try:
                bench_jsonl = os.path.join(stage, "bench.jsonl")
                city_sources = [
                    ("New York City", "NY", "data.cityofnewyork.us", "5zyy-y8am"),
                    ("Chicago", "IL", "data.cityofchicago.org", "xq83-jr8c"),
                    ("Seattle", "WA", "data.seattle.gov", "teqw-tu6e"),
                ]
                with open(bench_jsonl, "w", encoding="utf-8") as out:
                    for city, st, dom, vid in city_sources:
                        cp = os.path.join(stage, f"bench_{vid}.csv")
                        download_socrata_soda_parallel_csv(dom, vid, cp, page_size=50_000, workers=4)
                        with open(cp, encoding="utf-8", errors="replace", newline="") as inf:
                            for row in csv.DictReader(inf):
                                out.write(json.dumps(_norm_bench_row(city, st, row), separators=(",", ":")) + "\n")
                        os.unlink(cp)
                    # Boston BERDO 2024 xlsx
                    bos_url = "https://data.boston.gov/dataset/b09a8b71-274b-4365-9ce6-49b8b44602ef/resource/87521565-7f15-4b8d-a225-ac4df9e3f309/download/2024-reported-energy-and-water-metrics-1.xlsx"
                    bos_x = os.path.join(stage, "boston_berdo.xlsx")
                    download_to_file(bos_url, bos_x)
                    wb = fastexcel.read_excel(bos_x)
                    for sname in wb.sheet_names:
                        try:
                            tbl = wb.load_sheet(sname).to_arrow()
                        except Exception:  # noqa: BLE001
                            continue
                        if tbl.num_rows == 0:
                            continue
                        for row in tbl.to_pylist():
                            out.write(json.dumps(_norm_bench_row("Boston", "MA", row), separators=(",", ":")) + "\n")
                    os.unlink(bos_x)

                rows_b, idxs_b = publish_duckdb_query_to_lance(
                    con,
                    f"SELECT *, '{wm}' AS snapshot_date, now() AS ingested_at FROM read_json_auto('{bench_jsonl}', maximum_object_size=33554432, sample_size=-1)",
                    bench_uri,
                    btree_cols=["postal_code", "building_id"],
                    bitmap_cols=["city", "reporting_year", "primary_property_type"],
                    stage_root=stage,
                )
                results["commercial_building_benchmarking"] = rows_b
                ledger_finish(LEDGER_TABLE, rid_b, feed=FEED, dataset="commercial_building_benchmarking", dataset_uri=bench_uri, status="success", rows_written=rows_b, indices_built=idxs_b, watermark=wm)
                os.unlink(bench_jsonl)
            except Exception as exc:  # noqa: BLE001
                err_s = f"{type(exc).__name__}: {exc}"
                errors["commercial_building_benchmarking"] = err_s
                ledger_finish(LEDGER_TABLE, rid_b, feed=FEED, dataset="commercial_building_benchmarking", dataset_uri=bench_uri, status="error", rows_written=0, indices_built=[], watermark=wm, error=err_s)
                print(f"ERROR [commercial_building_benchmarking]: {err_s}", flush=True)

        # 3. FEMA National Risk Index v1.20 (Counties + Census Tracts)
        fema_jobs = [
            ("fema_nri_counties", "https://www.fema.gov/about/reports-and-data/openfema/nri/v120/NRI_Table_Counties.zip", "NRI_Table_Counties.csv", ["stcofips"], ["stateabbrv", "risk_ratng"]),
            ("fema_nri_tracts", "https://www.fema.gov/about/reports-and-data/openfema/nri/v120/NRI_Table_CensusTracts.zip", "NRI_Table_CensusTracts.csv", ["tractfips", "stcofips"], ["stateabbrv", "risk_ratng"]),
        ]
        for ds_name, zurl, member, btree, bitmap in (fema_jobs if _want("fema") else ()):
            zp = os.path.join(stage, f"{ds_name}.zip")
            cp = os.path.join(stage, f"{ds_name}.csv")
            try:
                download_to_file(zurl, zp)
                with zipfile.ZipFile(zp) as zf:
                    target = next((n for n in zf.namelist() if n.lower().endswith(".csv") and member.lower() in n.lower()), None)
                    if not target:
                        target = next(n for n in zf.namelist() if n.lower().endswith(".csv"))
                    with zf.open(target) as src, open(cp, "wb") as dst:
                        shutil.copyfileobj(src, dst)
                os.unlink(zp)
                results[ds_name] = _publish_csv(con, ds_name, cp, btree=btree, bitmap=bitmap, stage=stage, wm=wm)
            except Exception as exc:  # noqa: BLE001
                retained = False
                if "403" in str(exc):
                    try:
                        import lance

                        existing_rows = lance.dataset(ACTIVE_BASE + ds_name + "/", storage_options=r2_storage_options()).count_rows()
                        if existing_rows > 0:
                            print(
                                f"WARN [{ds_name}]: fema.gov 403 from datacenter IP; retaining existing R2 dataset ({existing_rows:,} rows)",
                                flush=True,
                            )
                            results[ds_name] = existing_rows
                            retained = True
                    except Exception:  # noqa: BLE001
                        retained = False
                if not retained:
                    errors[ds_name] = f"{type(exc).__name__}: {exc}"
                    print(f"ERROR [{ds_name}]: {errors[ds_name]}", flush=True)
            finally:
                for p in (zp, cp):
                    if os.path.exists(p):
                        os.unlink(p)

        payload = {"status": "success" if not errors else "error", "feed": FEED, "rows": sum(results.values()), "datasets": results, "errors": errors}
        post_trigger_callback(trigger_callback_url, payload)
        if errors:
            raise RuntimeError(f"cook_benchmarking_fema errors: {errors}")
        return payload
    finally:
        con.close()
        shutil.rmtree(stage, ignore_errors=True)
