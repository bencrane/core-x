"""Facility compliance, building performance standards (BPS), HVAC/refrigerant regulations,
stationary refrigeration enforcement, and CMS hospital physical plant deferred-maintenance pipelines.

Modal app: ``facility-compliance-capex-pipelines``
Ledger: ``ops.facility_compliance_capex_runs``
Outputs (Gen-3 Lance v2.1 on Cloudflare R2):
  - ``s3://data-sink/active/building_performance_standards_compliance/``
  - ``s3://data-sink/active/federal_hvac_refrigerant_efficiency_rules/``
  - ``s3://data-sink/active/epa_stationary_refrigeration_enforcement/``
  - ``s3://data-sink/active/cms_hospital_plant_deferred_maintenance/``
"""

from __future__ import annotations

import csv
import json
import os
import shutil
import tempfile
import time
import zipfile
from typing import Any

import modal

from pipelines._shared.public_ingest_common import (
    ACTIVE_BASE,
    BROWSER_UA,
    MODAL_SECRETS,
    build_ingest_image,
    curl_download_to_file,
    download_socrata_soda_csv,
    download_socrata_soda_parallel_csv,
    download_to_file,
    fetch_arcgis_layer_jsonl,
    ledger_finish,
    ledger_start,
    post_trigger_callback,
    publish_duckdb_query_to_lance,
    r2_storage_options,
    utc_watermark,
)

FEED = "facility_compliance_capex"
LEDGER_TABLE = "facility_compliance_capex_runs"

FEDERAL_REGISTER_API = "https://www.federalregister.gov/api/v1/documents.json"
CMS_HCRIS_BASE = "https://downloads.cms.gov/FILES/HCRIS"
CMS_HOSPITAL_META_URL = "https://data.cms.gov/provider-data/api/1/metastore/schemas/dataset/items/xubh-q36u"

image = build_ingest_image(local_packages=("pipelines.facility_compliance_capex",))
app = modal.App("facility-compliance-capex-pipelines", image=image)


def _clean_val(v: Any) -> str:
    if v is None:
        return ""
    s = str(v).strip()
    if s.lower() in ("", "none", "null", "na", "n/a", "not available", "not applicable", "nan", "-"):
        return ""
    return s


def _pick(d: dict[str, Any], *keys: str) -> str:
    for k in keys:
        if k in d:
            val = _clean_val(d.get(k))
            if val:
                return val
    return ""


BPS_RAW_COLUMNS = [
    "jurisdiction_code",
    "bps_regime",
    "source_portal",
    "city",
    "state",
    "building_id",
    "parcel_or_bbl",
    "nyc_bin",
    "property_name",
    "owner_name",
    "address",
    "postal_code",
    "reporting_year_raw",
    "primary_property_type",
    "gross_floor_area_raw",
    "year_built_raw",
    "energy_star_score_raw",
    "site_eui_raw",
    "weather_norm_site_eui_raw",
    "source_eui_raw",
    "total_ghg_raw",
    "ghg_to_mt_mult",
    "ghg_intensity_raw",
    "electricity_raw",
    "elec_to_kbtu_mult",
    "natural_gas_raw",
    "gas_to_kbtu_mult",
    "district_steam_kbtu_raw",
    "fuel_oil_1_kbtu_raw",
    "fuel_oil_2_kbtu_raw",
    "fuel_oil_4_kbtu_raw",
    "fuel_oil_56_kbtu_raw",
    "other_fossil_kbtu_raw",
    "official_2030_target_eui_raw",
    "reported_compliance_status",
]


def _stage_existing_benchmarking_rows(writer: csv.writer) -> int:
    """Stream existing R2 commercial_building_benchmarking and extract rich fuel, GHG, and ID fields from raw_record_json."""
    import lance

    uri = ACTIVE_BASE + "commercial_building_benchmarking/"
    ds = lance.dataset(uri, storage_options=r2_storage_options())
    cols = [
        "city",
        "state",
        "reporting_year",
        "building_id",
        "property_name",
        "address",
        "postal_code",
        "primary_property_type",
        "gross_floor_area_sqft",
        "year_built",
        "energy_star_score",
        "site_eui_kbtu_sqft",
        "ghg_emissions_metric_tons_co2e",
        "raw_record_json",
    ]
    count = 0
    for batch in ds.to_batches(columns=cols, batch_size=25_000):
        rows = batch.to_pylist()
        for r in rows:
            city = _clean_val(r.get("city"))
            state = _clean_val(r.get("state"))
            raw_s = r.get("raw_record_json")
            d: dict[str, Any] = {}
            if raw_s:
                try:
                    d = json.loads(raw_s)
                except Exception:  # noqa: BLE001
                    d = {}

            if city == "New York City":
                writer.writerow(
                    [
                        "NYC",
                        "NYC Local Law 97 (LL97)",
                        "data.cityofnewyork.us/5zyy-y8am",
                        "New York City",
                        "NY",
                        _pick(d, "property_id", "nyc_building_identification") or _clean_val(r.get("building_id")),
                        _pick(d, "nyc_borough_block_and_lot"),
                        _pick(d, "nyc_building_identification"),
                        _pick(d, "property_name") or _clean_val(r.get("property_name")),
                        "",
                        _pick(d, "address_1", "address") or _clean_val(r.get("address")),
                        _pick(d, "postal_code") or _clean_val(r.get("postal_code")),
                        _pick(d, "report_year", "year_ending") or _clean_val(r.get("reporting_year")),
                        _pick(d, "primary_property_type_self", "primary_property_type", "largest_property_use_type")
                        or _clean_val(r.get("primary_property_type")),
                        _pick(
                            d,
                            "property_gfa_self_reported",
                            "property_gfa_self_reported_ft",
                            "property_gfa_calculated",
                            "largest_property_use_type_1",
                        )
                        or _clean_val(r.get("gross_floor_area_sqft")),
                        _pick(d, "year_built") or _clean_val(r.get("year_built")),
                        _pick(d, "energy_star_score") or _clean_val(r.get("energy_star_score")),
                        _pick(d, "site_eui_kbtu_ft") or _clean_val(r.get("site_eui_kbtu_sqft")),
                        _pick(d, "weather_normalized_site_eui"),
                        _pick(d, "source_eui_kbtu_ft"),
                        _pick(
                            d,
                            "total_location_based_ghg",
                            "total_location_based_ghg_emissions_metric_tons_co2e",
                            "total_ghg_emissions_metric_tons_co2e",
                        )
                        or _clean_val(r.get("ghg_emissions_metric_tons_co2e")),
                        "1.0",
                        _pick(d, "total_location_based_ghg_1"),
                        _pick(d, "electricity_use_grid_purchase"),
                        "1.0",
                        _pick(d, "natural_gas_use_kbtu"),
                        "1.0",
                        _pick(d, "district_steam_use_kbtu"),
                        _pick(d, "fuel_oil_1_use_kbtu"),
                        _pick(d, "fuel_oil_2_use_kbtu"),
                        _pick(d, "fuel_oil_4_use_kbtu"),
                        _pick(d, "fuel_oil_5_6_use_kbtu"),
                        _pick(d, "diesel_2_use_kbtu", "propane_use_kbtu", "kerosene_use_kbtu"),
                        "",
                        "",
                    ]
                )
            elif city == "Chicago":
                writer.writerow(
                    [
                        "CHICAGO",
                        "Chicago Energy Benchmarking Ordinance",
                        "data.cityofchicago.org/xq83-jr8c",
                        "Chicago",
                        "IL",
                        _pick(d, "id") or _clean_val(r.get("building_id")),
                        "",
                        "",
                        _pick(d, "property_name") or _clean_val(r.get("property_name")),
                        "",
                        _pick(d, "address") or _clean_val(r.get("address")),
                        _pick(d, "zip_code") or _clean_val(r.get("postal_code")),
                        _pick(d, "data_year") or _clean_val(r.get("reporting_year")),
                        _pick(d, "primary_property_type") or _clean_val(r.get("primary_property_type")),
                        _pick(d, "gross_floor_area_buildings_sq_ft") or _clean_val(r.get("gross_floor_area_sqft")),
                        _pick(d, "year_built") or _clean_val(r.get("year_built")),
                        _pick(d, "energy_star_score") or _clean_val(r.get("energy_star_score")),
                        _pick(d, "site_eui_kbtu_sq_ft") or _clean_val(r.get("site_eui_kbtu_sqft")),
                        _pick(d, "weather_normalized_site_eui_kbtu_sq_ft"),
                        _pick(d, "source_eui_kbtu_sq_ft"),
                        _pick(d, "total_ghg_emissions_metric_tons_co2e")
                        or _clean_val(r.get("ghg_emissions_metric_tons_co2e")),
                        "1.0",
                        _pick(d, "ghg_intensity_kg_co2e_sq_ft"),
                        _pick(d, "electricity_use_kbtu"),
                        "1.0",
                        _pick(d, "natural_gas_use_kbtu"),
                        "1.0",
                        _pick(d, "district_steam_use_kbtu"),
                        "",
                        "",
                        "",
                        "",
                        _pick(d, "all_other_fuel_use_kbtu"),
                        "",
                        _pick(d, "reporting_status"),
                    ]
                )
            elif city == "Seattle":
                elec_kbtu = _pick(d, "electricity_kbtu")
                elec_kwh = _pick(d, "electricity_kwh")
                gas_kbtu = _pick(d, "naturalgas_kbtu")
                gas_therms = _pick(d, "naturalgas_therms")
                writer.writerow(
                    [
                        "SEATTLE",
                        "Seattle Building Emissions Performance Standard (BEPS)",
                        "data.seattle.gov/teqw-tu6e",
                        "Seattle",
                        "WA",
                        _pick(d, "osebuildingid") or _clean_val(r.get("building_id")),
                        _pick(d, "taxparcelidentificationnumber"),
                        "",
                        _pick(d, "buildingname", "propertyname") or _clean_val(r.get("property_name")),
                        "",
                        _pick(d, "address") or _clean_val(r.get("address")),
                        _pick(d, "zipcode") or _clean_val(r.get("postal_code")),
                        _pick(d, "datayear") or _clean_val(r.get("reporting_year")),
                        _pick(d, "epapropertytype", "primarypropertytype", "largestpropertyusetype", "buildingtype")
                        or _clean_val(r.get("primary_property_type")),
                        _pick(d, "propertygfabuildings", "propertygfatotal", "selfreportgfabuildings")
                        or _clean_val(r.get("gross_floor_area_sqft")),
                        _pick(d, "yearbuilt") or _clean_val(r.get("year_built")),
                        _pick(d, "energystarscore") or _clean_val(r.get("energy_star_score")),
                        _pick(d, "siteeui_kbtu_sf") or _clean_val(r.get("site_eui_kbtu_sqft")),
                        _pick(d, "siteeuiwn_kbtu_sf"),
                        _pick(d, "sourceeui_kbtu_sf"),
                        _pick(d, "totalghgemissions") or _clean_val(r.get("ghg_emissions_metric_tons_co2e")),
                        "1.0",
                        _pick(d, "ghgemissionsintensity"),
                        elec_kbtu if elec_kbtu else elec_kwh,
                        "1.0" if elec_kbtu else "3.41214",
                        gas_kbtu if gas_kbtu else gas_therms,
                        "1.0" if gas_kbtu else "100.0",
                        _pick(d, "steamuse_kbtu"),
                        "",
                        "",
                        "",
                        "",
                        "",
                        "",
                        _pick(d, "compliancestatus"),
                    ]
                )
            else:
                # Boston BERDO 2.0
                writer.writerow(
                    [
                        "BOSTON",
                        "Boston BERDO 2.0",
                        "data.boston.gov/berdo",
                        city or "Boston",
                        state or "MA",
                        _pick(d, "berdo_id") or _clean_val(r.get("building_id")),
                        _pick(d, "tax_parcel_id"),
                        "",
                        _pick(d, "property_name", "building_name") or _clean_val(r.get("property_name")),
                        _pick(d, "property_owner_name"),
                        _pick(d, "building_address", "parcel_address") or _clean_val(r.get("address")),
                        _pick(d, "building_address_zip_code", "parcel_address_zip_code")
                        or _clean_val(r.get("postal_code")),
                        _pick(d, "reporting_year", "data_year") or _clean_val(r.get("reporting_year")) or "2024",
                        _pick(d, "largest_property_type", "primary_property_type")
                        or _clean_val(r.get("primary_property_type")),
                        _pick(d, "reported_gross_floor_area_sq_ft") or _clean_val(r.get("gross_floor_area_sqft")),
                        _pick(d, "year_built") or _clean_val(r.get("year_built")),
                        _pick(d, "energy_star_score") or _clean_val(r.get("energy_star_score")),
                        _pick(d, "site_eui_energy_use_intensity_kbtu_ft")
                        or _clean_val(r.get("site_eui_kbtu_sqft")),
                        _pick(d, "weather_normalized_site_eui"),
                        _pick(d, "source_eui"),
                        _pick(d, "estimated_total_ghg_emissions_kgco2e"),
                        "0.001",
                        "",
                        _pick(d, "electricity_usage_kwh"),
                        "3.41214",
                        _pick(d, "natural_gas_usage_kbtu"),
                        "1.0",
                        _pick(d, "district_steam_usage_kbtu"),
                        _pick(d, "fuel_oil_1_usage_kbtu"),
                        _pick(d, "fuel_oil_2_usage_kbtu"),
                        _pick(d, "fuel_oil_4_usage_kbtu"),
                        _pick(d, "fuel_oil_5_and_6_usage_kbtu"),
                        "",
                        "",
                        _pick(d, "compliance_status"),
                    ]
                )
            count += 1
    return count


def _stage_additional_bps_portals(writer: csv.writer, stage: str) -> dict[str, int]:
    """Download and stage additional live Socrata and ArcGIS BPS/benchmarking portals with per-source isolation."""
    counts: dict[str, int] = {}

    # 1. San Francisco Existing Buildings Energy Performance Ordinance (data.sfgov.org / 96ck-qcfe)
    try:
        sf_csv = os.path.join(stage, "sf_bps.csv")
        download_socrata_soda_parallel_csv("data.sfgov.org", "96ck-qcfe", sf_csv, page_size=50_000, workers=4)
        n = 0
        with open(sf_csv, encoding="utf-8", errors="replace", newline="") as fh:
            for d in csv.DictReader(fh):
                writer.writerow(
                    [
                        "SF",
                        "San Francisco Existing Buildings Energy Performance Ordinance",
                        "data.sfgov.org/96ck-qcfe",
                        "San Francisco",
                        "CA",
                        _pick(d, "parcel_number", "unique_identifier"),
                        _pick(d, "parcel_number"),
                        "",
                        _pick(d, "building_name"),
                        "",
                        _pick(d, "building_address"),
                        _pick(d, "postal_code"),
                        _pick(d, "benchmark_year"),
                        _pick(d, "property_type", "category"),
                        _pick(d, "floor_area"),
                        _pick(d, "year_built"),
                        _pick(d, "energy_star_score"),
                        _pick(d, "site_eui"),
                        _pick(d, "weather_normalized_site_eui"),
                        _pick(d, "source_eui"),
                        _pick(d, "total_ghg_emissions"),
                        "1.0",
                        _pick(d, "total_ghg_emissions_intensity"),
                        _pick(d, "electricity_use_grid_purchase"),
                        "3.41214",
                        _pick(d, "natural_gas_use"),
                        "1.0",
                        _pick(d, "district_steam_use"),
                        "",
                        "",
                        "",
                        "",
                        "",
                        "",
                        _pick(d, "benchmark_status"),
                    ]
                )
                n += 1
        counts["sf_96ck_qcfe"] = n
        os.unlink(sf_csv)
    except Exception as exc:  # noqa: BLE001
        print(f"WARN [BPS SF]: {exc}", flush=True)

    # 2. Los Angeles EBEWE Program (data.lacity.org / 9yda-i4ya)
    try:
        la_csv = os.path.join(stage, "la_bps.csv")
        download_socrata_soda_parallel_csv("data.lacity.org", "9yda-i4ya", la_csv, page_size=50_000, workers=4)
        n = 0
        with open(la_csv, encoding="utf-8", errors="replace", newline="") as fh:
            for d in csv.DictReader(fh):
                writer.writerow(
                    [
                        "LA",
                        "Los Angeles Existing Buildings Energy & Water Efficiency (EBEWE)",
                        "data.lacity.org/9yda-i4ya",
                        "Los Angeles",
                        "CA",
                        _pick(d, "building_id"),
                        _pick(d, "apn"),
                        "",
                        "",
                        _pick(d, "organization"),
                        _pick(d, "building_address"),
                        _pick(d, "postal_code"),
                        _pick(d, "program_year"),
                        _pick(d, "primary_property_1"),
                        _pick(d, "property_gfa_1"),
                        _pick(d, "year_built"),
                        _pick(d, "energy_star_score"),
                        _pick(d, "site_eui"),
                        _pick(d, "weather_normalized_3"),
                        _pick(d, "source_eui"),
                        _pick(d, "total_ghg_emissions"),
                        "1.0",
                        "",
                        "",
                        "1.0",
                        "",
                        "1.0",
                        "",
                        "",
                        "",
                        "",
                        "",
                        "",
                        "",
                        _pick(d, "compliance"),
                    ]
                )
                n += 1
        counts["la_9yda_i4ya"] = n
        os.unlink(la_csv)
    except Exception as exc:  # noqa: BLE001
        print(f"WARN [BPS LA]: {exc}", flush=True)

    # 3. Washington, DC Benchmarking (FeatureServer/45) + Official DC BEPS Compliance (FeatureServer/75)
    try:
        dc_beps_map: dict[str, dict[str, Any]] = {}
        dc75_p = os.path.join(stage, "dc_beps_75.jsonl")
        try:
            fetch_arcgis_layer_jsonl(
                "https://maps2.dcgis.dc.gov/DCGIS/rest/services/DCGIS_DATA/Environment_Energy_WebMercator/FeatureServer/75",
                dc75_p,
                workers=6,
                batch_size=1000,
            )
            with open(dc75_p, encoding="utf-8") as fh:
                for line in fh:
                    if not line.strip():
                        continue
                    obj = json.loads(line)
                    pid = _clean_val(obj.get("PID"))
                    if pid:
                        dc_beps_map[pid] = obj
            os.unlink(dc75_p)
        except Exception as exc75:  # noqa: BLE001
            print(f"WARN [BPS DC/75]: {exc75}", flush=True)

        dc45_p = os.path.join(stage, "dc_bench_45.jsonl")
        fetch_arcgis_layer_jsonl(
            "https://maps2.dcgis.dc.gov/DCGIS/rest/services/DCGIS_DATA/Environment_Energy_WebMercator/FeatureServer/45",
            dc45_p,
            workers=8,
            batch_size=1000,
        )
        n = 0
        with open(dc45_p, encoding="utf-8") as fh:
            for line in fh:
                if not line.strip():
                    continue
                d = json.loads(line)
                pid = _pick(d, "PID", "PMPROPERTYID")
                b75 = dc_beps_map.get(pid, {})
                comp_status = _pick(b75, "MEETS_BEPS") or _pick(d, "REPORTSTATUS")
                # Use BEPS target only when BEPS metric is Site EUI; Source EUI targets are >100 and handled via status
                beps_target = ""
                if "SITEEUI" in _pick(b75, "BEPS_METRIC_TYPE").upper():
                    beps_target = _pick(b75, "BEPS")
                writer.writerow(
                    [
                        "DC",
                        "Washington DC Building Energy Performance Standards (BEPS)",
                        "maps2.dcgis.dc.gov/Environment_Energy_WebMercator/45+75",
                        "Washington",
                        "DC",
                        pid,
                        _pick(d, "SSL"),
                        "",
                        _pick(d, "PROPERTYNAME") or _pick(b75, "PROPERTYNAME"),
                        _pick(d, "OWNEROFRECORD") or _pick(b75, "OWNEROFRECORD"),
                        _pick(d, "ADDRESSOFRECORD", "REPORTEDADDRESS"),
                        _pick(d, "POSTALCODE"),
                        _pick(d, "REPORTINGYEAR"),
                        _pick(d, "PRIMARYPROPERTYTYPE_EPACALC", "PRIMARYPROPERTYTYPE_SELFSELECT"),
                        _pick(d, "REPORTEDBUILDINGGROSSFLOORAREA", "TAXRECORDFLOORAREA"),
                        _pick(d, "YEARBUILT"),
                        _pick(d, "ENERGYSTARSCORE"),
                        _pick(d, "SITEEUI_KBTU_FT"),
                        _pick(d, "WEATHERNORMALZEDSITEEUI_KBTUFT"),
                        _pick(d, "SOURCEEUI_KBTU_FT"),
                        _pick(d, "TOTGHGEMISSIONS_METRICTONSCO2E"),
                        "1.0",
                        _pick(d, "TOTGHGEMISSINTENSITY_KGCO2EFT"),
                        _pick(d, "ELECTRICITYUSE_GRID_KWH"),
                        "3.41214",
                        _pick(d, "NATURALGASUSE_THERMS"),
                        "100.0",
                        _pick(d, "DISTRSTEAM_KBTU"),
                        "",
                        "",
                        "",
                        "",
                        _pick(d, "FUELOILANDDIESELFUELUSEKBTU"),
                        beps_target,
                        comp_status,
                    ]
                )
                n += 1
        counts["dc_beps_45"] = n
        os.unlink(dc45_p)
    except Exception as exc:  # noqa: BLE001
        print(f"WARN [BPS DC]: {exc}", flush=True)

    # 4. Energize Denver BPS Master Dataset (FeatureServer/28)
    try:
        den_p = os.path.join(stage, "denver_bps.jsonl")
        fetch_arcgis_layer_jsonl(
            "https://services1.arcgis.com/zdB7qR0BtYrg0Xpl/arcgis/rest/services/ODC__2022_Final_Master_Dataset/FeatureServer/28",
            den_p,
            workers=6,
            batch_size=1000,
        )
        n = 0
        with open(den_p, encoding="utf-8") as fh:
            for line in fh:
                if not line.strip():
                    continue
                d = json.loads(line)
                writer.writerow(
                    [
                        "DENVER",
                        "Energize Denver Building Performance Policy",
                        "services1.arcgis.com/ODC__2022_Final_Master_Dataset/28",
                        "Denver",
                        "CO",
                        _pick(d, "Building_ID"),
                        "",
                        "",
                        _pick(d, "Property_Name"),
                        "",
                        _pick(d, "Street"),
                        _pick(d, "Zipcode"),
                        _pick(d, "Reporting_Year") or "2022",
                        _pick(d, "Master_Property_Type", "Primary_Property_Type_Epa_Calcu"),
                        _pick(d, "Master_Sq_Ft"),
                        _pick(d, "Year_Built"),
                        _pick(d, "Energy_Star_Score"),
                        _pick(d, "Site_EUI__kBtu_Sq_Ft_"),
                        _pick(d, "Weather_Normalized_Site_EUI__kB"),
                        "",
                        _pick(d, "Total_GHG_Emissions__Metric_Ton"),
                        "1.0",
                        "",
                        _pick(d, "Electricity_Use_Grid_Purchase_a"),
                        "1.0",
                        _pick(d, "Natural_Gas_Use__kBtu_"),
                        "1.0",
                        _pick(d, "District_Steam_Use__kBtu_"),
                        "",
                        "",
                        "",
                        "",
                        "",
                        _pick(d, "Adjusted_Final_Target_EUI", "Original_Final_Target_EUI"),
                        _pick(d, "Compliance_Status"),
                    ]
                )
                n += 1
        counts["denver_28"] = n
        os.unlink(den_p)
    except Exception as exc:  # noqa: BLE001
        print(f"WARN [BPS Denver]: {exc}", flush=True)

    # 5. Montgomery County, MD BEPS Benchmarking (2022, 2023, 2024 views)
    for yr_default, vid in [("2024", "g6nn-rgwc"), ("2023", "ensr-8pr2"), ("2022", "a2za-msqw")]:
        try:
            mc_csv = os.path.join(stage, f"mc_{vid}.csv")
            download_socrata_soda_csv("data.montgomerycountymd.gov", vid, mc_csv)
            n = 0
            with open(mc_csv, encoding="utf-8", errors="replace", newline="") as fh:
                for d in csv.DictReader(fh):
                    writer.writerow(
                        [
                            "MONTGOMERY_MD",
                            "Montgomery County Building Energy Performance Standards (BEPS)",
                            f"data.montgomerycountymd.gov/{vid}",
                            _pick(d, "city") or "Rockville",
                            "MD",
                            _pick(d, "montgomery_county_building", "espm_property_id"),
                            "",
                            "",
                            _pick(d, "building_name", "property_name"),
                            "",
                            _pick(d, "address"),
                            _pick(d, "zip", "postal_code"),
                            _pick(d, "year_ending") or yr_default,
                            _pick(d, "primary_property_type_epa", "primary_property_type_self"),
                            _pick(d, "reported_property_gross_floor", "building_sq_ft"),
                            _pick(d, "year_built"),
                            _pick(d, "energy_star_score"),
                            _pick(d, "site_eui"),
                            _pick(d, "weather_normalized_site_eui"),
                            _pick(d, "source_eui"),
                            _pick(d, "total_ghg_emissions_metric"),
                            "1.0",
                            _pick(d, "ghg_emissions_intensity_kgco2e"),
                            _pick(d, "electricity_kwh"),
                            "3.41214",
                            _pick(d, "natural_gas_therms"),
                            "100.0",
                            "",
                            "",
                            "",
                            "",
                            "",
                            "",
                            "",
                            _pick(d, "benchmarking_report_status"),
                        ]
                    )
                    n += 1
            counts[f"montgomery_{vid}"] = n
            os.unlink(mc_csv)
        except Exception as exc:  # noqa: BLE001
            print(f"WARN [BPS Montgomery {vid}]: {exc}", flush=True)

    # 6. Cambridge, MA BEUDO 2015-2025 (data.cambridgema.gov / 72g6-j7aq)
    try:
        cam_csv = os.path.join(stage, "cambridge_beudo.csv")
        download_socrata_soda_csv("data.cambridgema.gov", "72g6-j7aq", cam_csv)
        n = 0
        with open(cam_csv, encoding="utf-8", errors="replace", newline="") as fh:
            for d in csv.DictReader(fh):
                writer.writerow(
                    [
                        "CAMBRIDGE_MA",
                        "Cambridge Building Energy Use Disclosure Ordinance (BEUDO)",
                        "data.cambridgema.gov/72g6-j7aq",
                        "Cambridge",
                        "MA",
                        _pick(d, "reporting_id"),
                        _pick(d, "ml"),
                        "",
                        "",
                        _pick(d, "owner"),
                        _pick(d, "address"),
                        _pick(d, "zip_code", "postal_code") or "02139",
                        _pick(d, "data_year"),
                        _pick(d, "primary_property_type_self_selected", "beudo_property_type"),
                        _pick(d, "property_gfa_self_reported_ft2", "pd_parcel_living_area"),
                        _pick(d, "year_built"),
                        _pick(d, "energy_star_score"),
                        _pick(d, "site_eui_kbtu_ft2"),
                        _pick(d, "weather_normalized_site_eui_kbtu_ft2"),
                        _pick(d, "source_eui_kbtu_ft2"),
                        _pick(d, "total_ghg_emissions_metric_tons_co2e"),
                        "1.0",
                        "",
                        _pick(d, "electricity_use_grid_purchase_kbtu"),
                        "1.0",
                        _pick(d, "natural_gas_use_kbtu"),
                        "1.0",
                        _pick(d, "district_steam_use_kbtu"),
                        _pick(d, "fuel_oil_1_use_kbtu"),
                        _pick(d, "fuel_oil_2_use_kbtu"),
                        _pick(d, "fuel_oil_4_use_kbtu"),
                        "",
                        "",
                        "",
                        _pick(d, "compliance_status"),
                    ]
                )
                n += 1
        counts["cambridge_72g6_j7aq"] = n
        os.unlink(cam_csv)
    except Exception as exc:  # noqa: BLE001
        print(f"WARN [BPS Cambridge]: {exc}", flush=True)

    # 7. Orlando BEWES (data.cityoforlando.net / f63n-kp6t) & Kansas City (data.kcmo.org / j5a7-mcmg)
    try:
        orl_csv = os.path.join(stage, "orlando_bewes.csv")
        download_socrata_soda_csv("data.cityoforlando.net", "f63n-kp6t", orl_csv)
        n = 0
        with open(orl_csv, encoding="utf-8", errors="replace", newline="") as fh:
            for d in csv.DictReader(fh):
                writer.writerow(
                    [
                        "ORLANDO",
                        "Orlando Building Energy & Water Efficiency Strategy (BEWES)",
                        "data.cityoforlando.net/f63n-kp6t",
                        "Orlando",
                        "FL",
                        _pick(d, "building_i"),
                        "",
                        "",
                        _pick(d, "property_n"),
                        "",
                        _pick(d, "property_a"),
                        _pick(d, "zip", "postal_cod"),
                        _pick(d, "year"),
                        _pick(d, "primary_us"),
                        _pick(d, "building_s"),
                        _pick(d, "year_built"),
                        _pick(d, "energy_sta"),
                        _pick(d, "site_eui"),
                        _pick(d, "weather_no"),
                        _pick(d, "source_eui"),
                        _pick(d, "total_ghg_"),
                        "1.0",
                        "",
                        "",
                        "1.0",
                        "",
                        "1.0",
                        "",
                        "",
                        "",
                        "",
                        "",
                        "",
                        "",
                        _pick(d, "compliance"),
                    ]
                )
                n += 1
        counts["orlando_f63n_kp6t"] = n
        os.unlink(orl_csv)
    except Exception as exc:  # noqa: BLE001
        print(f"WARN [BPS Orlando]: {exc}", flush=True)

    try:
        kc_csv = os.path.join(stage, "kcmo_bench.csv")
        download_socrata_soda_csv("data.kcmo.org", "j5a7-mcmg", kc_csv)
        n = 0
        with open(kc_csv, encoding="utf-8", errors="replace", newline="") as fh:
            for d in csv.DictReader(fh):
                direct = _pick(d, "direct_ghg_emissions_metric")
                indirect = _pick(d, "indirect_ghg_emissions_metric")
                tot_ghg = _pick(d, "total_ghg_emissions_metric")
                if not tot_ghg and (direct or indirect):
                    try:
                        tot_ghg = str((float(direct or 0) + float(indirect or 0)))
                    except ValueError:
                        tot_ghg = ""
                writer.writerow(
                    [
                        "KCMO",
                        "Kansas City Energy Empowerment Ordinance",
                        "data.kcmo.org/j5a7-mcmg",
                        _pick(d, "building_city") or "Kansas City",
                        "MO",
                        _pick(d, "kansas_city_building_id"),
                        "",
                        "",
                        _pick(d, "building_name"),
                        _pick(d, "owner_company"),
                        _pick(d, "building_address"),
                        _pick(d, "building_zip"),
                        _pick(d, "submission_year"),
                        _pick(d, "primary_type"),
                        _pick(d, "gross_floor_area"),
                        _pick(d, "year_built"),
                        _pick(d, "energy_star_score"),
                        _pick(d, "site_eui"),
                        _pick(d, "weather_normalized_site_eui"),
                        _pick(d, "source_eui"),
                        tot_ghg,
                        "1.0",
                        "",
                        "",
                        "1.0",
                        "",
                        "1.0",
                        "",
                        "",
                        "",
                        "",
                        "",
                        "",
                        "",
                        _pick(d, "submission_status_6", "compliance_required"),
                    ]
                )
                n += 1
        counts["kcmo_j5a7_mcmg"] = n
        os.unlink(kc_csv)
    except Exception as exc:  # noqa: BLE001
        print(f"WARN [BPS KCMO]: {exc}", flush=True)

    return counts


def _ingest_bps_compliance(con, stage: str, wm: str) -> int:
    ds_name = "building_performance_standards_compliance"
    uri = ACTIVE_BASE + ds_name + "/"
    rid = ledger_start(LEDGER_TABLE, FEED, ds_name, uri)
    raw_csv = os.path.join(stage, "bps_staged_raw.csv")
    try:
        with open(raw_csv, "w", encoding="utf-8", newline="") as fh:
            w = csv.writer(fh)
            w.writerow(BPS_RAW_COLUMNS)
            n_r2 = _stage_existing_benchmarking_rows(w)
            print(f"[bps] staged {n_r2:,} rows from R2 commercial_building_benchmarking", flush=True)
            extra_counts = _stage_additional_bps_portals(w, stage)
            print(f"[bps] staged additional portal rows: {extra_counts}", flush=True)

        con.execute(
            f"""
            CREATE OR REPLACE TEMP TABLE t_bps_raw AS
            SELECT * FROM read_csv(
                '{raw_csv}',
                header=true,
                all_varchar=true,
                parallel=false,
                null_padding=true,
                ignore_errors=true
            )
            """
        )

        sql = f"""
        WITH cleaned AS (
            SELECT
                jurisdiction_code,
                bps_regime,
                source_portal,
                NULLIF(TRIM(city), '') AS city,
                UPPER(NULLIF(TRIM(state), '')) AS state,
                NULLIF(regexp_replace(TRIM(building_id), '\\.0$', ''), '') AS building_id_clean,
                NULLIF(regexp_replace(TRIM(parcel_or_bbl), '\\.0$', ''), '') AS parcel_or_bbl,
                NULLIF(regexp_replace(TRIM(nyc_bin), '\\.0$', ''), '') AS nyc_bin,
                NULLIF(TRIM(property_name), '') AS property_name,
                NULLIF(TRIM(owner_name), '') AS owner_name,
                NULLIF(TRIM(address), '') AS address,
                CASE
                    WHEN regexp_extract(regexp_replace(TRIM(COALESCE(postal_code, '')), '\\.0$', ''), '^(\\d{{4,5}})', 1) != ''
                    THEN lpad(regexp_extract(regexp_replace(TRIM(COALESCE(postal_code, '')), '\\.0$', ''), '^(\\d{{4,5}})', 1), 5, '0')
                END AS postal_code,
                TRY_CAST(regexp_extract(COALESCE(reporting_year_raw, ''), '((?:19|20)\\d{{2}})', 1) AS INTEGER) AS reporting_year,
                NULLIF(TRIM(primary_property_type), '') AS primary_property_type,
                CASE
                    WHEN regexp_matches(COALESCE(primary_property_type, ''), '(?i)(hospital|medical|urgent care|ambulatory|clinic|health|nursing|senior care)') THEN 'Healthcare / Hospital'
                    WHEN regexp_matches(COALESCE(primary_property_type, ''), '(?i)(laboratory|data center|biotech|life science)') THEN 'Laboratory / Data Center'
                    WHEN regexp_matches(COALESCE(primary_property_type, ''), '(?i)(multifamily|residential|apartment|condo|dormitory|residence hall|housing)') THEN 'Multifamily'
                    WHEN regexp_matches(COALESCE(primary_property_type, ''), '(?i)(office|bank|financial|courthouse)') THEN 'Office'
                    WHEN regexp_matches(COALESCE(primary_property_type, ''), '(?i)(hotel|lodging|hospitality)') THEN 'Hotel / Hospitality'
                    WHEN regexp_matches(COALESCE(primary_property_type, ''), '(?i)(supermarket|grocery|food|restaurant)') THEN 'Supermarket / Food Service'
                    WHEN regexp_matches(COALESCE(primary_property_type, ''), '(?i)(retail|mall|store|wholesale|dealership)') THEN 'Retail'
                    WHEN regexp_matches(COALESCE(primary_property_type, ''), '(?i)(school|university|college|education|daycare|preschool)') THEN 'Education / University'
                    WHEN regexp_matches(COALESCE(primary_property_type, ''), '(?i)(warehouse|distribution|storage|industrial|manufacturing|refrigerated)') THEN 'Warehouse / Industrial'
                    ELSE 'Other'
                END AS normalized_property_category,
                CASE
                    WHEN TRY_CAST(replace(gross_floor_area_raw, ',', '') AS DOUBLE) > 0
                    THEN TRY_CAST(replace(gross_floor_area_raw, ',', '') AS DOUBLE)
                END AS gross_floor_area_sqft,
                CASE
                    WHEN TRY_CAST(regexp_replace(TRIM(year_built_raw), '\\.0$', '') AS INTEGER) BETWEEN 1700 AND 2030
                    THEN TRY_CAST(regexp_replace(TRIM(year_built_raw), '\\.0$', '') AS INTEGER)
                END AS year_built,
                CASE
                    WHEN TRY_CAST(replace(energy_star_score_raw, ',', '') AS DOUBLE) BETWEEN 1 AND 100
                    THEN TRY_CAST(replace(energy_star_score_raw, ',', '') AS DOUBLE)
                END AS energy_star_score,
                CASE
                    WHEN TRY_CAST(replace(site_eui_raw, ',', '') AS DOUBLE) BETWEEN 0.1 AND 2500.0
                    THEN TRY_CAST(replace(site_eui_raw, ',', '') AS DOUBLE)
                END AS site_eui_kbtu_sqft,
                CASE
                    WHEN TRY_CAST(replace(weather_norm_site_eui_raw, ',', '') AS DOUBLE) BETWEEN 0.1 AND 2500.0
                    THEN TRY_CAST(replace(weather_norm_site_eui_raw, ',', '') AS DOUBLE)
                END AS weather_normalized_site_eui,
                CASE
                    WHEN TRY_CAST(replace(source_eui_raw, ',', '') AS DOUBLE) BETWEEN 0.1 AND 5000.0
                    THEN TRY_CAST(replace(source_eui_raw, ',', '') AS DOUBLE)
                END AS source_eui_kbtu_sqft,
                CASE
                    WHEN TRY_CAST(replace(total_ghg_raw, ',', '') AS DOUBLE) >= 0
                    THEN TRY_CAST(replace(total_ghg_raw, ',', '') AS DOUBLE) * COALESCE(TRY_CAST(ghg_to_mt_mult AS DOUBLE), 1.0)
                END AS raw_total_ghg_emissions_mtco2e,
                CASE
                    WHEN TRY_CAST(replace(ghg_intensity_raw, ',', '') AS DOUBLE) BETWEEN 0.0 AND 250.0
                    THEN TRY_CAST(replace(ghg_intensity_raw, ',', '') AS DOUBLE)
                END AS reported_ghg_intensity_kgco2e_sqft,
                CASE
                    WHEN TRY_CAST(replace(electricity_raw, ',', '') AS DOUBLE) >= 0
                    THEN TRY_CAST(replace(electricity_raw, ',', '') AS DOUBLE) * COALESCE(TRY_CAST(elec_to_kbtu_mult AS DOUBLE), 1.0)
                END AS electricity_use_kbtu,
                CASE
                    WHEN TRY_CAST(replace(natural_gas_raw, ',', '') AS DOUBLE) >= 0
                    THEN TRY_CAST(replace(natural_gas_raw, ',', '') AS DOUBLE) * COALESCE(TRY_CAST(gas_to_kbtu_mult AS DOUBLE), 1.0)
                END AS natural_gas_use_kbtu,
                CASE
                    WHEN TRY_CAST(replace(district_steam_kbtu_raw, ',', '') AS DOUBLE) >= 0
                    THEN TRY_CAST(replace(district_steam_kbtu_raw, ',', '') AS DOUBLE)
                END AS district_steam_use_kbtu,
                (
                    COALESCE(GREATEST(TRY_CAST(replace(fuel_oil_1_kbtu_raw, ',', '') AS DOUBLE), 0.0), 0.0)
                    + COALESCE(GREATEST(TRY_CAST(replace(fuel_oil_2_kbtu_raw, ',', '') AS DOUBLE), 0.0), 0.0)
                    + COALESCE(GREATEST(TRY_CAST(replace(fuel_oil_4_kbtu_raw, ',', '') AS DOUBLE), 0.0), 0.0)
                    + COALESCE(GREATEST(TRY_CAST(replace(fuel_oil_56_kbtu_raw, ',', '') AS DOUBLE), 0.0), 0.0)
                    + COALESCE(GREATEST(TRY_CAST(replace(other_fossil_kbtu_raw, ',', '') AS DOUBLE), 0.0), 0.0)
                ) AS fuel_oil_sum_kbtu,
                (
                    TRY_CAST(replace(fuel_oil_1_kbtu_raw, ',', '') AS DOUBLE) IS NOT NULL
                    OR TRY_CAST(replace(fuel_oil_2_kbtu_raw, ',', '') AS DOUBLE) IS NOT NULL
                    OR TRY_CAST(replace(fuel_oil_4_kbtu_raw, ',', '') AS DOUBLE) IS NOT NULL
                    OR TRY_CAST(replace(fuel_oil_56_kbtu_raw, ',', '') AS DOUBLE) IS NOT NULL
                    OR TRY_CAST(replace(other_fossil_kbtu_raw, ',', '') AS DOUBLE) IS NOT NULL
                ) AS has_any_fuel_oil_col,
                CASE
                    WHEN TRY_CAST(replace(official_2030_target_eui_raw, ',', '') AS DOUBLE) > 0
                    THEN TRY_CAST(replace(official_2030_target_eui_raw, ',', '') AS DOUBLE)
                END AS official_2030_target_eui,
                NULLIF(TRIM(reported_compliance_status), '') AS reported_compliance_status
            FROM t_bps_raw
        ),
        dedup AS (
            SELECT
                *,
                COALESCE(building_id_clean, parcel_or_bbl, md5(COALESCE(address, '') || '|' || COALESCE(property_name, ''))) AS building_id
            FROM cleaned
            WHERE COALESCE(building_id_clean, parcel_or_bbl, address, property_name) IS NOT NULL
            QUALIFY row_number() OVER (
                PARTITION BY
                    jurisdiction_code,
                    COALESCE(building_id_clean, parcel_or_bbl, md5(COALESCE(address, '') || '|' || COALESCE(property_name, ''))),
                    COALESCE(reporting_year, -1)
                ORDER BY
                    (raw_total_ghg_emissions_mtco2e IS NOT NULL) DESC,
                    (site_eui_kbtu_sqft IS NOT NULL) DESC,
                    (gross_floor_area_sqft IS NOT NULL) DESC
            ) = 1
        ),
        enriched AS (
            SELECT
                jurisdiction_code || ':' || building_id || ':' || COALESCE(CAST(reporting_year AS VARCHAR), 'NA') AS record_uid,
                jurisdiction_code,
                bps_regime,
                source_portal,
                city,
                state,
                postal_code,
                building_id,
                parcel_or_bbl,
                nyc_bin,
                property_name,
                owner_name,
                address,
                reporting_year,
                (
                    row_number() OVER (
                        PARTITION BY jurisdiction_code, building_id
                        ORDER BY reporting_year DESC NULLS LAST
                    ) = 1
                ) AS is_latest_building_report,
                primary_property_type,
                normalized_property_category,
                gross_floor_area_sqft,
                year_built,
                CASE
                    WHEN year_built IS NOT NULL
                    THEN GREATEST(0, CAST(EXTRACT(YEAR FROM current_date) AS INTEGER) - year_built)
                END AS building_age_years,
                energy_star_score,
                site_eui_kbtu_sqft,
                weather_normalized_site_eui,
                source_eui_kbtu_sqft,
                -- Guard against 1000x self-reported ESPM unit typos (e.g. entering kgCO2e in the mtCO2e field -> >250 kgCO2e/sqft)
                CASE
                    WHEN raw_total_ghg_emissions_mtco2e IS NOT NULL
                         AND (
                             gross_floor_area_sqft IS NULL
                             OR (raw_total_ghg_emissions_mtco2e * 1000.0 / NULLIF(gross_floor_area_sqft, 0)) <= 250.0
                         )
                    THEN raw_total_ghg_emissions_mtco2e
                END AS total_ghg_emissions_mtco2e,
                COALESCE(
                    CASE
                        WHEN raw_total_ghg_emissions_mtco2e IS NOT NULL
                             AND gross_floor_area_sqft > 0
                             AND (raw_total_ghg_emissions_mtco2e * 1000.0 / gross_floor_area_sqft) <= 250.0
                        THEN ROUND((raw_total_ghg_emissions_mtco2e * 1000.0) / gross_floor_area_sqft, 4)
                    END,
                    reported_ghg_intensity_kgco2e_sqft
                ) AS ghg_intensity_kgco2e_sqft,
                electricity_use_kbtu,
                natural_gas_use_kbtu,
                district_steam_use_kbtu,
                CASE WHEN has_any_fuel_oil_col THEN fuel_oil_sum_kbtu END AS fuel_oil_use_kbtu,
                CASE
                    WHEN natural_gas_use_kbtu IS NOT NULL OR has_any_fuel_oil_col
                    THEN COALESCE(natural_gas_use_kbtu, 0.0) + fuel_oil_sum_kbtu
                END AS fossil_fuel_thermal_kbtu,
                (COALESCE(natural_gas_use_kbtu, 0.0) + fuel_oil_sum_kbtu) > 0.0 AS has_fossil_heating_load,
                CASE
                    WHEN (
                        COALESCE(electricity_use_kbtu, 0.0)
                        + COALESCE(natural_gas_use_kbtu, 0.0)
                        + COALESCE(district_steam_use_kbtu, 0.0)
                        + fuel_oil_sum_kbtu
                    ) > 0.0
                    THEN ROUND(
                        100.0 * (COALESCE(natural_gas_use_kbtu, 0.0) + fuel_oil_sum_kbtu)
                        / (
                            COALESCE(electricity_use_kbtu, 0.0)
                            + COALESCE(natural_gas_use_kbtu, 0.0)
                            + COALESCE(district_steam_use_kbtu, 0.0)
                            + fuel_oil_sum_kbtu
                        ),
                        2
                    )
                END AS fossil_fuel_share_pct,
                -- NYC LL97 2024-2029 statutory carbon limits (kgCO2e / sq ft) and peer reference limits
                CASE normalized_property_category
                    WHEN 'Healthcare / Hospital' THEN 23.81
                    WHEN 'Laboratory / Data Center' THEN 23.81
                    WHEN 'Supermarket / Food Service' THEN 11.81
                    WHEN 'Hotel / Hospitality' THEN 9.87
                    WHEN 'Office' THEN 8.46
                    WHEN 'Retail' THEN 8.46
                    WHEN 'Education / University' THEN 7.58
                    WHEN 'Multifamily' THEN 6.75
                    WHEN 'Warehouse / Industrial' THEN 5.74
                    ELSE 8.46
                END AS bps_2024_2029_ghg_limit_kgco2e_sqft,
                -- 2030 Phase-2 carbon intensity caps (NYC LL97 1 RCNY 103-14 & Boston BERDO 2.0 2030 standards)
                CASE
                    WHEN jurisdiction_code = 'BOSTON' THEN
                        CASE normalized_property_category
                            WHEN 'Healthcare / Hospital' THEN 15.40
                            WHEN 'Laboratory / Data Center' THEN 19.20
                            WHEN 'Supermarket / Food Service' THEN 5.40
                            WHEN 'Hotel / Hospitality' THEN 5.80
                            WHEN 'Office' THEN 5.30
                            WHEN 'Retail' THEN 5.40
                            WHEN 'Education / University' THEN 4.60
                            WHEN 'Multifamily' THEN 4.10
                            WHEN 'Warehouse / Industrial' THEN 2.80
                            ELSE 5.30
                        END
                    ELSE
                        CASE normalized_property_category
                            WHEN 'Healthcare / Hospital' THEN 9.77
                            WHEN 'Laboratory / Data Center' THEN 13.30
                            WHEN 'Supermarket / Food Service' THEN 6.75
                            WHEN 'Hotel / Hospitality' THEN 5.26
                            WHEN 'Office' THEN 4.53
                            WHEN 'Retail' THEN 4.03
                            WHEN 'Education / University' THEN 3.44
                            WHEN 'Multifamily' THEN 4.07
                            WHEN 'Warehouse / Industrial' THEN 1.10
                            ELSE 4.53
                        END
                END AS bps_2030_ghg_limit_kgco2e_sqft,
                -- Official building-specific 2030 EUI target (Energize Denver / DC BEPS) or ASHRAE 100 / WA Clean Buildings 2030 peer EUI benchmark
                COALESCE(
                    official_2030_target_eui,
                    CASE normalized_property_category
                        WHEN 'Healthcare / Hospital' THEN 120.0
                        WHEN 'Laboratory / Data Center' THEN 145.0
                        WHEN 'Supermarket / Food Service' THEN 110.0
                        WHEN 'Hotel / Hospitality' THEN 65.0
                        WHEN 'Office' THEN 50.0
                        WHEN 'Retail' THEN 48.0
                        WHEN 'Education / University' THEN 42.0
                        WHEN 'Multifamily' THEN 40.0
                        WHEN 'Warehouse / Industrial' THEN 22.0
                        ELSE 55.0
                    END
                ) AS peer_2030_site_eui_benchmark_kbtu_sqft,
                reported_compliance_status
            FROM dedup
        )
        SELECT
            record_uid,
            jurisdiction_code,
            bps_regime,
            source_portal,
            city,
            state,
            postal_code,
            building_id,
            parcel_or_bbl,
            nyc_bin,
            property_name,
            owner_name,
            address,
            reporting_year,
            is_latest_building_report,
            primary_property_type,
            normalized_property_category,
            gross_floor_area_sqft,
            year_built,
            building_age_years,
            energy_star_score,
            site_eui_kbtu_sqft,
            weather_normalized_site_eui,
            source_eui_kbtu_sqft,
            total_ghg_emissions_mtco2e,
            ghg_intensity_kgco2e_sqft,
            electricity_use_kbtu,
            natural_gas_use_kbtu,
            district_steam_use_kbtu,
            fuel_oil_use_kbtu,
            fossil_fuel_thermal_kbtu,
            fossil_fuel_share_pct,
            has_fossil_heating_load,
            bps_2024_2029_ghg_limit_kgco2e_sqft,
            bps_2030_ghg_limit_kgco2e_sqft,
            peer_2030_site_eui_benchmark_kbtu_sqft,
            reported_compliance_status,
            CASE
                WHEN ghg_intensity_kgco2e_sqft IS NOT NULL
                     AND COALESCE(gross_floor_area_sqft, 30000.0) >= CASE WHEN jurisdiction_code = 'BOSTON' THEN 20000.0 ELSE 25000.0 END
                THEN ghg_intensity_kgco2e_sqft > bps_2024_2029_ghg_limit_kgco2e_sqft
                ELSE FALSE
            END AS exceeds_2024_bps_benchmark,
            CASE
                WHEN jurisdiction_code IN ('NYC', 'BOSTON', 'CAMBRIDGE_MA')
                     AND ghg_intensity_kgco2e_sqft IS NOT NULL
                THEN (
                    COALESCE(gross_floor_area_sqft, 30000.0) >= CASE WHEN jurisdiction_code = 'NYC' THEN 25000.0 ELSE 20000.0 END
                    AND ghg_intensity_kgco2e_sqft > bps_2030_ghg_limit_kgco2e_sqft
                )
                WHEN COALESCE(weather_normalized_site_eui, site_eui_kbtu_sqft) IS NOT NULL
                THEN COALESCE(weather_normalized_site_eui, site_eui_kbtu_sqft) > peer_2030_site_eui_benchmark_kbtu_sqft
                WHEN ghg_intensity_kgco2e_sqft IS NOT NULL
                THEN ghg_intensity_kgco2e_sqft > bps_2030_ghg_limit_kgco2e_sqft
                WHEN regexp_matches(COALESCE(reported_compliance_status, ''), '(?i)(not complied|not compliant|does not meet|non-compliant|out of compliance|violation)')
                THEN TRUE
                ELSE FALSE
            END AS exceeds_2030_bps_benchmark,
            CASE
                WHEN total_ghg_emissions_mtco2e IS NOT NULL
                     AND gross_floor_area_sqft >= CASE WHEN jurisdiction_code = 'BOSTON' THEN 20000.0 ELSE 25000.0 END
                THEN ROUND(
                    GREATEST(0.0, total_ghg_emissions_mtco2e - (gross_floor_area_sqft * bps_2030_ghg_limit_kgco2e_sqft / 1000.0)),
                    2
                )
            END AS excess_2030_ghg_mtco2e,
            -- Statutory $268/tCO2e over cap for NYC LL97 (>=25k sqft) and $234/tCO2e ACP for Boston BERDO 2.0 (>=20k sqft)
            CASE
                WHEN jurisdiction_code = 'NYC'
                     AND total_ghg_emissions_mtco2e IS NOT NULL
                     AND gross_floor_area_sqft >= 25000.0
                     AND NOT regexp_matches(COALESCE(property_name, ''), '(?i)^INACTIVE\\b')
                THEN ROUND(
                    GREATEST(0.0, total_ghg_emissions_mtco2e - (gross_floor_area_sqft * bps_2024_2029_ghg_limit_kgco2e_sqft / 1000.0)) * 268.0,
                    2
                )
            END AS estimated_annual_2024_bps_penalty_usd,
            CASE
                WHEN jurisdiction_code = 'NYC'
                     AND total_ghg_emissions_mtco2e IS NOT NULL
                     AND gross_floor_area_sqft >= 25000.0
                     AND NOT regexp_matches(COALESCE(property_name, ''), '(?i)^INACTIVE\\b')
                THEN ROUND(
                    GREATEST(0.0, total_ghg_emissions_mtco2e - (gross_floor_area_sqft * bps_2030_ghg_limit_kgco2e_sqft / 1000.0)) * 268.0,
                    2
                )
                WHEN jurisdiction_code IN ('BOSTON', 'CAMBRIDGE_MA')
                     AND total_ghg_emissions_mtco2e IS NOT NULL
                     AND gross_floor_area_sqft >= 20000.0
                THEN ROUND(
                    GREATEST(0.0, total_ghg_emissions_mtco2e - (gross_floor_area_sqft * bps_2030_ghg_limit_kgco2e_sqft / 1000.0)) * 234.0,
                    2
                )
            END AS estimated_annual_bps_penalty_usd,
            '{wm}' AS snapshot_date,
            now() AS ingested_at
        FROM enriched
        """

        rows, idxs = publish_duckdb_query_to_lance(
            con,
            sql,
            uri,
            btree_cols=["record_uid", "building_id", "postal_code", "parcel_or_bbl", "property_name"],
            bitmap_cols=[
                "jurisdiction_code",
                "state",
                "reporting_year",
                "normalized_property_category",
                "exceeds_2030_bps_benchmark",
                "has_fossil_heating_load",
                "is_latest_building_report",
            ],
            stage_root=stage,
        )
        ledger_finish(
            LEDGER_TABLE,
            rid,
            feed=FEED,
            dataset=ds_name,
            dataset_uri=uri,
            status="success",
            rows_written=rows,
            indices_built=idxs,
            watermark=wm,
        )
        return rows
    except Exception as exc:
        ledger_finish(
            LEDGER_TABLE,
            rid,
            feed=FEED,
            dataset=ds_name,
            dataset_uri=uri,
            status="error",
            rows_written=0,
            indices_built=[],
            watermark=wm,
            error=f"{type(exc).__name__}: {exc}",
        )
        raise
    finally:
        con.execute("DROP TABLE IF EXISTS t_bps_raw")
        if os.path.exists(raw_csv):
            os.unlink(raw_csv)


def _ingest_federal_hvac_refrigerant_rules(con, stage: str, wm: str) -> int:
    """Query Federal Register API across EPA & DOE (2018-01-01..present) for AIM Act / HFCs,
    Section 608 stationary refrigeration, commercial HVAC/chiller/boiler/water-heater/walk-in rules,
    ASHRAE 90.1 building energy codes, and ENERGY STAR commercial equipment."""
    import requests

    ds_name = "federal_hvac_refrigerant_efficiency_rules"
    uri = ACTIVE_BASE + ds_name + "/"
    rid = ledger_start(LEDGER_TABLE, FEED, ds_name, uri)
    fr_csv = os.path.join(stage, "federal_register_raw.csv")

    fields = [
        "document_number",
        "citation",
        "title",
        "type",
        "action",
        "abstract",
        "dates",
        "publication_date",
        "effective_on",
        "comments_close_on",
        "agencies",
        "cfr_references",
        "docket_ids",
        "regulation_id_numbers",
        "significant",
        "html_url",
        "pdf_url",
        "topics",
    ]

    # Partition queries across exact CFR parts + targeted keyword queries so every query stays well below FR's 2,000-doc pagination cap
    query_specs: list[tuple[str, list[tuple[str, str]]]] = [
        ("cfr_40_82_ozone_sec608", [("conditions[cfr][title]", "40"), ("conditions[cfr][part]", "82")]),
        ("cfr_40_84_aim_hfc", [("conditions[cfr][title]", "40"), ("conditions[cfr][part]", "84")]),
        ("cfr_10_431_comm_equip", [("conditions[cfr][title]", "10"), ("conditions[cfr][part]", "431")]),
        ("cfr_10_433_fed_comm_bldg", [("conditions[cfr][title]", "10"), ("conditions[cfr][part]", "433")]),
        ("cfr_10_434_comm_bldg_code", [("conditions[cfr][title]", "10"), ("conditions[cfr][part]", "434")]),
        ("cfr_10_435_fed_bldg_perf", [("conditions[cfr][title]", "10"), ("conditions[cfr][part]", "435")]),
    ]
    keyword_terms = [
        ("kw_hydrofluorocarbon", "hydrofluorocarbon"),
        ("kw_refrigerant", "refrigerant"),
        ("kw_section_608", '"Section 608"'),
        ("kw_aim_act", '"American Innovation and Manufacturing"'),
        ("kw_comm_ac_hp", '"commercial package air conditioners"'),
        ("kw_comm_furnace", '"commercial warm air furnaces"'),
        ("kw_comm_boiler", '"commercial packaged boilers"'),
        ("kw_comm_water_heater", '"commercial water heaters"'),
        ("kw_walk_in_cooler", '"walk-in coolers"'),
        ("kw_comm_refrig_equip", '"commercial refrigeration equipment"'),
        ("kw_chiller", "chiller"),
        ("kw_ashrae_90_1", '"ASHRAE Standard 90.1"'),
        ("kw_energy_star_comm", '"ENERGY STAR" commercial'),
    ]
    for tag, term in keyword_terms:
        query_specs.append(
            (
                tag,
                [
                    ("conditions[agencies][]", "environmental-protection-agency"),
                    ("conditions[agencies][]", "energy-department"),
                    ("conditions[term]", term),
                ],
            )
        )

    docs_by_num: dict[str, dict[str, Any]] = {}
    tags_by_num: dict[str, set[str]] = {}
    sess = requests.Session()
    sess.headers.update({"User-Agent": BROWSER_UA})

    try:
        for tag, extra_params in query_specs:
            page = 1
            while page <= 10:
                params: list[tuple[str, str]] = [
                    ("per_page", "200"),
                    ("page", str(page)),
                    ("order", "newest"),
                    ("conditions[publication_date][gte]", "2018-01-01"),
                    ("conditions[type][]", "RULE"),
                    ("conditions[type][]", "PRORULE"),
                    ("conditions[type][]", "NOTICE"),
                ] + extra_params + [("fields[]", f) for f in fields]

                payload: dict[str, Any] | None = None
                last_exc: Exception | None = None
                for attempt in range(3):
                    try:
                        resp = sess.get(FEDERAL_REGISTER_API, params=params, timeout=45)
                        resp.raise_for_status()
                        payload = resp.json()
                        break
                    except Exception as exc:  # noqa: BLE001
                        last_exc = exc
                        time.sleep(2 * (attempt + 1))
                if payload is None:
                    raise RuntimeError(f"Federal Register query {tag} page {page} failed: {last_exc}")

                results = payload.get("results") or []
                for doc in results:
                    dnum = _clean_val(doc.get("document_number"))
                    if not dnum:
                        continue
                    docs_by_num.setdefault(dnum, doc)
                    tags_by_num.setdefault(dnum, set()).add(tag)

                total_pages = int(payload.get("total_pages") or 0)
                if page >= total_pages or not results:
                    break
                page += 1

        print(f"[federal_rules] collected {len(docs_by_num):,} unique Federal Register documents", flush=True)

        with open(fr_csv, "w", encoding="utf-8", newline="") as fh:
            w = csv.writer(fh)
            w.writerow(
                [
                    "document_number",
                    "citation",
                    "title",
                    "document_type",
                    "action",
                    "publication_date",
                    "effective_on",
                    "comments_close_on",
                    "dates_text",
                    "primary_agency_slug",
                    "agency_slugs",
                    "agency_names",
                    "cfr_citations",
                    "docket_ids",
                    "regulation_id_numbers",
                    "significant",
                    "topics",
                    "matched_query_tags",
                    "abstract",
                    "html_url",
                    "pdf_url",
                ]
            )
            for dnum, doc in docs_by_num.items():
                agencies = doc.get("agencies") or []
                slugs = [a.get("slug") for a in agencies if isinstance(a, dict) and a.get("slug")]
                names = [a.get("name") or a.get("raw_name") for a in agencies if isinstance(a, dict) and (a.get("name") or a.get("raw_name"))]
                primary_slug = next(
                    (s for s in slugs if s in ("environmental-protection-agency", "energy-department")),
                    slugs[0] if slugs else "",
                )
                cfrs = []
                for c in doc.get("cfr_references") or []:
                    if isinstance(c, dict) and c.get("title") and c.get("part"):
                        cfrs.append(f"{c['title']} CFR Part {c['part']}")
                cfr_str = "; ".join(dict.fromkeys(cfrs))
                dockets = "; ".join(str(x) for x in (doc.get("docket_ids") or []) if x)
                rins = "; ".join(str(x) for x in (doc.get("regulation_id_numbers") or []) if x)
                topics = "; ".join(str(x) for x in (doc.get("topics") or []) if x)
                matched = "; ".join(sorted(tags_by_num.get(dnum, set())))
                w.writerow(
                    [
                        dnum,
                        _clean_val(doc.get("citation")),
                        _clean_val(doc.get("title")),
                        _clean_val(doc.get("type")),
                        _clean_val(doc.get("action")),
                        _clean_val(doc.get("publication_date")),
                        _clean_val(doc.get("effective_on")),
                        _clean_val(doc.get("comments_close_on")),
                        _clean_val(doc.get("dates")),
                        primary_slug,
                        "; ".join(dict.fromkeys(slugs)),
                        "; ".join(dict.fromkeys(names)),
                        cfr_str,
                        dockets,
                        rins,
                        "" if doc.get("significant") is None else str(bool(doc.get("significant"))).lower(),
                        topics,
                        matched,
                        _clean_val(doc.get("abstract")),
                        _clean_val(doc.get("html_url")),
                        _clean_val(doc.get("pdf_url")),
                    ]
                )

        con.execute(
            f"""
            CREATE OR REPLACE TEMP TABLE t_fr_raw AS
            SELECT * FROM read_csv(
                '{fr_csv}',
                header=true,
                all_varchar=true,
                parallel=false,
                null_padding=true,
                ignore_errors=true
            )
            """
        )

        domain_regex = (
            r"(?i)(hydrofluorocarbon|\bhfc\b|\bhcfc\b|\bcfc\b|refriger|section 608|40 cfr part 82|40 cfr part 84|"
            r"american innovation and manufacturing|\baim act\b|stratospheric ozone|leak repair|"
            r"air condition|heat pump|\bhvac\b|chiller|furnace|boiler|water heater|walk-in cooler|walk-in freezer|"
            r"10 cfr part 431|10 cfr part 433|10 cfr part 434|10 cfr part 435|ashrae|building energy|energy star)"
        )

        sql = f"""
        WITH base AS (
            SELECT
                TRIM(document_number) AS document_number,
                NULLIF(TRIM(citation), '') AS citation,
                NULLIF(TRIM(title), '') AS title,
                NULLIF(TRIM(document_type), '') AS document_type,
                NULLIF(TRIM(action), '') AS action,
                TRY_CAST(NULLIF(TRIM(publication_date), '') AS DATE) AS publication_date,
                TRY_CAST(NULLIF(TRIM(effective_on), '') AS DATE) AS effective_on,
                TRY_CAST(NULLIF(TRIM(comments_close_on), '') AS DATE) AS comments_close_on,
                NULLIF(TRIM(dates_text), '') AS dates_text,
                NULLIF(TRIM(primary_agency_slug), '') AS primary_agency_slug,
                NULLIF(TRIM(agency_slugs), '') AS agency_slugs,
                NULLIF(TRIM(agency_names), '') AS agency_names,
                NULLIF(TRIM(cfr_citations), '') AS cfr_citations,
                NULLIF(TRIM(docket_ids), '') AS docket_ids,
                NULLIF(TRIM(regulation_id_numbers), '') AS regulation_id_numbers,
                CASE
                    WHEN LOWER(TRIM(significant)) = 'true' THEN TRUE
                    WHEN LOWER(TRIM(significant)) = 'false' THEN FALSE
                END AS is_significant,
                NULLIF(TRIM(topics), '') AS topics,
                NULLIF(TRIM(matched_query_tags), '') AS matched_query_tags,
                NULLIF(TRIM(abstract), '') AS abstract,
                NULLIF(TRIM(html_url), '') AS html_url,
                NULLIF(TRIM(pdf_url), '') AS pdf_url,
                COALESCE(title, '') || ' ' || COALESCE(abstract, '') || ' ' || COALESCE(cfr_citations, '') AS full_blob
            FROM t_fr_raw
            WHERE TRIM(COALESCE(document_number, '')) != ''
        ),
        filtered AS (
            SELECT
                *,
                regexp_matches(full_blob, '(?i)(40 cfr part 84|hydrofluorocarbon|\\bhfc\\b|\\bhfcs\\b|american innovation and manufacturing|\\baim act\\b)') AS covers_aim_act_hfc,
                regexp_matches(full_blob, '(?i)(40 cfr part 82|section 608|stratospheric ozone|leak repair|ozone-depleting|\\bhcfc\\b)') AS covers_section_608_leak_repair,
                regexp_matches(full_blob, '(?i)(commercial package air condition|air-cooled commercial|heat pump|\\bhvac\\b|chiller|warm air furnace|variable refrigerant|rooftop|computer room air condition|dedicated outdoor air)') AS covers_commercial_hvac_chiller,
                regexp_matches(full_blob, '(?i)(commercial packaged boiler|\\bboilers\\b|commercial water heater|hot water supply boiler|instantaneous water heater)') AS covers_commercial_boiler_water_heater,
                regexp_matches(full_blob, '(?i)(walk-in cooler|walk-in freezer|commercial refrigeration|automatic commercial ice maker|refrigerated bottled|reach-in)') AS covers_walk_in_commercial_refrigeration,
                regexp_matches(full_blob, '(?i)(10 cfr part 433|10 cfr part 434|10 cfr part 435|ashrae standard 90\\.1|building energy code|federal building energy)') AS covers_building_energy_codes,
                regexp_matches(full_blob, '(?i)(energy star)') AS covers_energy_star_commercial
            FROM base
            WHERE (
                COALESCE(agency_slugs, '') LIKE '%environmental-protection-agency%'
                OR COALESCE(agency_slugs, '') LIKE '%energy-department%'
                OR COALESCE(cfr_citations, '') LIKE '%40 CFR Part 82%'
                OR COALESCE(cfr_citations, '') LIKE '%40 CFR Part 84%'
                OR COALESCE(cfr_citations, '') LIKE '%10 CFR Part 431%'
            )
            AND regexp_matches(full_blob, '{domain_regex}')
        )
        SELECT
            document_number,
            citation,
            title,
            document_type,
            action,
            publication_date,
            CAST(EXTRACT(YEAR FROM publication_date) AS INTEGER) AS publication_year,
            effective_on,
            comments_close_on,
            dates_text,
            primary_agency_slug,
            agency_slugs,
            agency_names,
            cfr_citations,
            docket_ids,
            regulation_id_numbers,
            is_significant,
            CASE
                WHEN covers_aim_act_hfc THEN 'AIM Act / HFC Phasedown & Refrigerant Management'
                WHEN covers_section_608_leak_repair THEN 'CAA Section 608 / Stratospheric Ozone & Leak Repair'
                WHEN covers_walk_in_commercial_refrigeration THEN 'DOE Commercial Refrigeration & Walk-In Cooler Standards'
                WHEN covers_commercial_hvac_chiller THEN 'DOE Commercial HVAC, Chiller & Heat Pump Standards'
                WHEN covers_commercial_boiler_water_heater THEN 'DOE Commercial Boiler & Water Heater Standards'
                WHEN covers_building_energy_codes THEN 'Commercial Building Energy Codes & ASHRAE 90.1'
                WHEN covers_energy_star_commercial THEN 'ENERGY STAR Commercial Equipment'
                ELSE 'Commercial & Industrial Equipment Efficiency Standards'
            END AS regulatory_domain,
            covers_aim_act_hfc,
            covers_section_608_leak_repair,
            covers_commercial_hvac_chiller,
            covers_commercial_boiler_water_heater,
            covers_walk_in_commercial_refrigeration,
            covers_building_energy_codes,
            covers_energy_star_commercial,
            topics,
            matched_query_tags,
            abstract,
            html_url,
            pdf_url,
            '{wm}' AS snapshot_date,
            now() AS ingested_at
        FROM filtered
        ORDER BY publication_date DESC NULLS LAST, document_number
        """

        rows, idxs = publish_duckdb_query_to_lance(
            con,
            sql,
            uri,
            btree_cols=["document_number", "publication_date", "effective_on", "docket_ids"],
            bitmap_cols=[
                "document_type",
                "primary_agency_slug",
                "publication_year",
                "regulatory_domain",
                "covers_aim_act_hfc",
                "covers_section_608_leak_repair",
            ],
            stage_root=stage,
        )
        ledger_finish(
            LEDGER_TABLE,
            rid,
            feed=FEED,
            dataset=ds_name,
            dataset_uri=uri,
            status="success",
            rows_written=rows,
            indices_built=idxs,
            watermark=wm,
        )
        return rows
    except Exception as exc:
        ledger_finish(
            LEDGER_TABLE,
            rid,
            feed=FEED,
            dataset=ds_name,
            dataset_uri=uri,
            status="error",
            rows_written=0,
            indices_built=[],
            watermark=wm,
            error=f"{type(exc).__name__}: {exc}",
        )
        raise
    finally:
        sess.close()
        con.execute("DROP TABLE IF EXISTS t_fr_raw")
        if os.path.exists(fr_csv):
            os.unlink(fr_csv)


def _ingest_epa_stationary_refrigeration_enforcement(con, stage: str, wm: str) -> int:
    """Materialize companion EPA stationary refrigeration, AIM Act HFC, Section 608, and ammonia/chiller air enforcement dataset."""
    import lance

    ds_name = "epa_stationary_refrigeration_enforcement"
    uri = ACTIVE_BASE + ds_name + "/"
    rid = ledger_start(LEDGER_TABLE, FEED, ds_name, uri)
    so = r2_storage_options()

    try:
        enf_tbl = lance.dataset(ACTIVE_BASE + "epa_case_enforcements/", storage_options=so).to_table(
            columns=[
                "ACTIVITY_ID",
                "CASE_NUMBER",
                "CASE_NAME",
                "ACTIVITY_TYPE_CODE",
                "ACTIVITY_TYPE_DESC",
                "ACTIVITY_STATUS_DESC",
                "LEAD",
                "DOJ_DOCKET_NMBR",
                "ENF_OUTCOME_DESC",
                "HQ_DIVISION",
                "REGION_CODE",
                "STATE_CODE",
                "FISCAL_YEAR",
                "TOTAL_PENALTY_ASSESSED_AMT",
                "TOTAL_COST_RECOVERY_AMT",
                "TOTAL_COMP_ACTION_AMT",
                "ACTIVITY_STATUS_DATE",
                "CASE_STATUS_DATE",
                "ENF_SUMMARY_TEXT",
            ]
        )
        law_tbl = lance.dataset(ACTIVE_BASE + "epa_case_law_sections/", storage_options=so).to_table(
            columns=[
                "ACTIVITY_ID",
                "STATUTE_CODE",
                "LAW_SECTION_CODE",
                "LAW_SECTION_DESC",
                "ECHO_DESC",
            ]
        )
        fac_tbl = lance.dataset(ACTIVE_BASE + "epa_case_facilities/", storage_options=so).to_table(
            columns=[
                "ACTIVITY_ID",
                "REGISTRY_ID",
                "FACILITY_NAME",
                "LOCATION_ADDRESS",
                "CITY",
                "STATE_CODE",
                "ZIP",
                "PRIMARY_SIC_CODE",
                "PRIMARY_NAICS_CODE",
            ]
        )

        con.register("r2_epa_enf", enf_tbl)
        con.register("r2_epa_law", law_tbl)
        con.register("r2_epa_fac", fac_tbl)

        sql = f"""
        WITH law_agg AS (
            SELECT
                TRIM(ACTIVITY_ID) AS activity_id,
                string_agg(DISTINCT NULLIF(TRIM(STATUTE_CODE), ''), ', ' ORDER BY NULLIF(TRIM(STATUTE_CODE), '')) AS statute_codes,
                string_agg(DISTINCT NULLIF(TRIM(LAW_SECTION_CODE), ''), ', ' ORDER BY NULLIF(TRIM(LAW_SECTION_CODE), '')) AS law_section_codes,
                string_agg(DISTINCT NULLIF(TRIM(LAW_SECTION_DESC), ''), '; ' ORDER BY NULLIF(TRIM(LAW_SECTION_DESC), '')) AS law_section_descriptions,
                string_agg(DISTINCT NULLIF(TRIM(ECHO_DESC), ''), '; ' ORDER BY NULLIF(TRIM(ECHO_DESC), '')) AS echo_program_descriptions,
                bool_or(TRIM(STATUTE_CODE) = 'AIM' OR TRIM(LAW_SECTION_CODE) = 'PART84') AS is_aim_act_hfc,
                bool_or(TRIM(STATUTE_CODE) = 'CAA' AND TRIM(LAW_SECTION_CODE) = '608') AS is_section_608_stationary_refrig,
                bool_or(TRIM(STATUTE_CODE) = 'CAA' AND TRIM(LAW_SECTION_CODE) IN ('609', '612', 'TITLE6')) AS is_title_vi_ozone_snap,
                bool_or(TRIM(STATUTE_CODE) = 'CAA' AND TRIM(LAW_SECTION_CODE) LIKE '112R%') AS is_section_112r_rmp
            FROM r2_epa_law
            WHERE TRIM(COALESCE(ACTIVITY_ID, '')) != ''
            GROUP BY 1
        ),
        matched_cases AS (
            SELECT
                TRIM(e.ACTIVITY_ID) AS activity_id,
                NULLIF(TRIM(e.CASE_NUMBER), '') AS case_number,
                NULLIF(TRIM(e.DOJ_DOCKET_NMBR), '') AS doj_docket_number,
                NULLIF(TRIM(e.CASE_NAME), '') AS case_name,
                NULLIF(TRIM(e.ACTIVITY_TYPE_CODE), '') AS activity_type_code,
                NULLIF(TRIM(e.ACTIVITY_TYPE_DESC), '') AS activity_type_desc,
                NULLIF(TRIM(e.ACTIVITY_STATUS_DESC), '') AS activity_status_desc,
                NULLIF(TRIM(e.LEAD), '') AS enforcement_lead,
                NULLIF(TRIM(e.ENF_OUTCOME_DESC), '') AS enf_outcome_desc,
                NULLIF(TRIM(e.HQ_DIVISION), '') AS hq_division,
                NULLIF(TRIM(e.REGION_CODE), '') AS epa_region_code,
                NULLIF(TRIM(e.STATE_CODE), '') AS case_state_code,
                CAST(e.FISCAL_YEAR AS INTEGER) AS fiscal_year,
                CAST(e.CASE_STATUS_DATE AS DATE) AS case_status_date,
                CAST(e.ACTIVITY_STATUS_DATE AS DATE) AS activity_status_date,
                CAST(e.TOTAL_PENALTY_ASSESSED_AMT AS DOUBLE) AS total_penalty_assessed_usd,
                CAST(e.TOTAL_COMP_ACTION_AMT AS DOUBLE) AS total_complying_action_capex_usd,
                CAST(e.TOTAL_COST_RECOVERY_AMT AS DOUBLE) AS total_cost_recovery_usd,
                NULLIF(TRIM(e.ENF_SUMMARY_TEXT), '') AS enf_summary_text,
                l.statute_codes,
                l.law_section_codes,
                l.law_section_descriptions,
                l.echo_program_descriptions,
                COALESCE(l.is_aim_act_hfc, FALSE) AS is_aim_act_hfc,
                COALESCE(l.is_section_608_stationary_refrig, FALSE) AS is_section_608_stationary_refrig,
                COALESCE(l.is_title_vi_ozone_snap, FALSE) AS is_title_vi_ozone_snap,
                COALESCE(l.is_section_112r_rmp, FALSE) AS is_section_112r_rmp,
                regexp_matches(
                    COALESCE(e.ENF_SUMMARY_TEXT, '') || ' ' || COALESCE(e.CASE_NAME, ''),
                    '(?i)(anhydrous ammonia|ammonia refrigeration)'
                ) AS text_ammonia_refrig
            FROM r2_epa_enf e
            LEFT JOIN law_agg l ON TRIM(e.ACTIVITY_ID) = l.activity_id
            WHERE COALESCE(l.is_aim_act_hfc, FALSE)
               OR COALESCE(l.is_section_608_stationary_refrig, FALSE)
               OR COALESCE(l.is_title_vi_ozone_snap, FALSE)
               OR (
                   (COALESCE(l.statute_codes, '') LIKE '%CAA%' OR COALESCE(l.is_section_112r_rmp, FALSE))
                   AND regexp_matches(
                       COALESCE(e.ENF_SUMMARY_TEXT, '') || ' ' || COALESCE(e.CASE_NAME, ''),
                       '(?i)(refriger|anhydrous ammonia|ammonia refrigeration|cold storage|freon|chiller|hydrofluorocarbon|\\bhfc\\b|r-22|r-410a|40 cfr.*(82|84)|section 608|leak repair)'
                   )
               )
        ),
        fac_dedup AS (
            SELECT
                TRIM(ACTIVITY_ID) AS activity_id,
                NULLIF(TRIM(REGISTRY_ID), '') AS registry_id,
                NULLIF(TRIM(FACILITY_NAME), '') AS facility_name,
                NULLIF(TRIM(LOCATION_ADDRESS), '') AS facility_address,
                NULLIF(TRIM(CITY), '') AS facility_city,
                NULLIF(TRIM(STATE_CODE), '') AS fac_state,
                CASE
                    WHEN regexp_extract(TRIM(COALESCE(ZIP, '')), '^(\\d{{5}})', 1) != ''
                    THEN regexp_extract(TRIM(COALESCE(ZIP, '')), '^(\\d{{5}})', 1)
                END AS postal_code,
                NULLIF(TRIM(PRIMARY_SIC_CODE), '') AS primary_sic_code,
                NULLIF(TRIM(PRIMARY_NAICS_CODE), '') AS primary_naics_code,
                count(*) OVER (PARTITION BY TRIM(ACTIVITY_ID)) AS case_facility_count
            FROM (
                SELECT *
                FROM r2_epa_fac
                WHERE TRIM(COALESCE(ACTIVITY_ID, '')) != ''
                QUALIFY row_number() OVER (
                    PARTITION BY TRIM(ACTIVITY_ID), COALESCE(NULLIF(TRIM(REGISTRY_ID), ''), NULLIF(TRIM(FACILITY_NAME), ''), 'NA')
                    ORDER BY (PRIMARY_NAICS_CODE IS NOT NULL) DESC, (LOCATION_ADDRESS IS NOT NULL) DESC
                ) = 1
            )
        )
        SELECT
            mc.activity_id || ':' || COALESCE(f.registry_id, f.facility_name, 'CASE_ONLY') AS record_uid,
            mc.activity_id,
            mc.case_number,
            mc.doj_docket_number,
            mc.case_name,
            mc.activity_type_code,
            mc.activity_type_desc,
            mc.activity_status_desc,
            mc.enforcement_lead,
            mc.enf_outcome_desc,
            mc.hq_division,
            mc.epa_region_code,
            mc.fiscal_year,
            mc.case_status_date,
            mc.activity_status_date,
            f.registry_id,
            COALESCE(f.facility_name, mc.case_name) AS facility_name,
            f.facility_address,
            f.facility_city,
            UPPER(COALESCE(f.fac_state, mc.case_state_code)) AS facility_state,
            f.postal_code,
            f.primary_sic_code,
            f.primary_naics_code,
            CAST(COALESCE(f.case_facility_count, 1) AS INTEGER) AS case_facility_count,
            mc.statute_codes,
            mc.law_section_codes,
            mc.law_section_descriptions,
            mc.echo_program_descriptions,
            CASE
                WHEN mc.is_aim_act_hfc THEN 'AIM Act / 40 CFR Part 84 HFC Phasedown'
                WHEN mc.is_section_608_stationary_refrig THEN 'CAA Section 608 Stationary Refrigeration & Leak Repair'
                WHEN mc.is_title_vi_ozone_snap THEN 'CAA Title VI Stratospheric Ozone / SNAP / MVAC'
                WHEN mc.is_section_112r_rmp OR mc.text_ammonia_refrig THEN 'CAA Section 112(r) Ammonia / Industrial Refrigeration RMP'
                ELSE 'CAA Commercial / Industrial Refrigeration & Chiller Enforcement'
            END AS enforcement_program_category,
            mc.is_aim_act_hfc,
            mc.is_section_608_stationary_refrig,
            (mc.is_section_112r_rmp OR mc.text_ammonia_refrig) AS is_ammonia_or_rmp_refrig,
            mc.total_penalty_assessed_usd,
            mc.total_complying_action_capex_usd,
            mc.total_cost_recovery_usd,
            mc.enf_summary_text,
            '{wm}' AS snapshot_date,
            now() AS ingested_at
        FROM matched_cases mc
        LEFT JOIN fac_dedup f ON mc.activity_id = f.activity_id
        ORDER BY mc.fiscal_year DESC NULLS LAST, mc.total_penalty_assessed_usd DESC NULLS LAST, mc.activity_id
        """

        rows, idxs = publish_duckdb_query_to_lance(
            con,
            sql,
            uri,
            btree_cols=[
                "record_uid",
                "activity_id",
                "case_number",
                "registry_id",
                "facility_name",
                "postal_code",
                "primary_naics_code",
            ],
            bitmap_cols=[
                "facility_state",
                "fiscal_year",
                "enforcement_program_category",
                "is_aim_act_hfc",
                "is_section_608_stationary_refrig",
            ],
            stage_root=stage,
        )
        ledger_finish(
            LEDGER_TABLE,
            rid,
            feed=FEED,
            dataset=ds_name,
            dataset_uri=uri,
            status="success",
            rows_written=rows,
            indices_built=idxs,
            watermark=wm,
        )
        return rows
    except Exception as exc:
        ledger_finish(
            LEDGER_TABLE,
            rid,
            feed=FEED,
            dataset=ds_name,
            dataset_uri=uri,
            status="error",
            rows_written=0,
            indices_built=[],
            watermark=wm,
            error=f"{type(exc).__name__}: {exc}",
        )
        raise
    finally:
        for view_name in ("r2_epa_enf", "r2_epa_law", "r2_epa_fac"):
            try:
                con.unregister(view_name)
            except Exception:  # noqa: BLE001
                pass


def _ingest_cms_hospital_plant_deferred_maintenance(con, stage: str, wm: str) -> int:
    """Download CMS HCRIS Form CMS-2552-10 annual bulk ZIPs (FY2021-FY2026) + CMS Hospital General Info,
    and compute Physical Plant O&M cost, Plant Sq Ft, Spend/Sq Ft, Capital Assets, and Accounting Age of Plant in DuckDB SQL."""
    from curl_cffi import requests as creq

    ds_name = "cms_hospital_plant_deferred_maintenance"
    uri = ACTIVE_BASE + ds_name + "/"
    rid = ledger_start(LEDGER_TABLE, FEED, ds_name, uri)
    hcris_dir = os.path.join(stage, "hcris")
    os.makedirs(hcris_dir, exist_ok=True)

    try:
        # 1. Fetch official CMS Hospital General Information CSV via CMS Provider Data metastore
        hosp_info_csv = os.path.join(hcris_dir, "hospital_general_info.csv")
        has_hosp_info = False
        try:
            meta_resp = creq.get(CMS_HOSPITAL_META_URL, impersonate="chrome", timeout=30)
            if meta_resp.status_code >= 400:
                raise RuntimeError(f"HTTP {meta_resp.status_code} for {CMS_HOSPITAL_META_URL}")
            dist = meta_resp.json().get("distribution") or []
            if dist and dist[0].get("downloadURL"):
                curl_download_to_file(dist[0]["downloadURL"], hosp_info_csv, timeout=120)
                has_hosp_info = os.path.exists(hosp_info_csv) and os.path.getsize(hosp_info_csv) > 0
                print(f"[cms_hcris] downloaded Hospital General Information ({os.path.getsize(hosp_info_csv):,} bytes)", flush=True)
        except Exception as exc_meta:  # noqa: BLE001
            print(f"WARN [cms_hcris] Hospital General Info metadata fetch skipped: {exc_meta}", flush=True)

        if has_hosp_info:
            con.execute(
                f"""
                CREATE OR REPLACE TEMP TABLE t_cms_hosp_info AS
                SELECT
                    lpad(TRIM("Facility ID"), 6, '0') AS prvdr_num,
                    NULLIF(TRIM("Facility Name"), '') AS gi_hospital_name,
                    NULLIF(TRIM("Address"), '') AS gi_address,
                    NULLIF(TRIM("City/Town"), '') AS gi_city,
                    UPPER(NULLIF(TRIM("State"), '')) AS gi_state,
                    CASE
                        WHEN regexp_extract(TRIM(COALESCE("ZIP Code", '')), '^(\\d{{5}})', 1) != ''
                        THEN regexp_extract(TRIM(COALESCE("ZIP Code", '')), '^(\\d{{5}})', 1)
                    END AS gi_zip,
                    NULLIF(TRIM("County/Parish"), '') AS gi_county,
                    NULLIF(TRIM("Hospital Type"), '') AS hospital_type,
                    NULLIF(TRIM("Hospital Ownership"), '') AS hospital_ownership,
                    NULLIF(TRIM("Emergency Services"), '') AS emergency_services,
                    TRY_CAST(NULLIF(TRIM("Hospital overall rating"), '') AS INTEGER) AS cms_overall_rating
                FROM read_csv(
                    '{hosp_info_csv}',
                    header=true,
                    all_varchar=true,
                    parallel=false,
                    null_padding=true,
                    ignore_errors=true
                )
                WHERE TRIM(COALESCE("Facility ID", '')) != ''
                QUALIFY row_number() OVER (PARTITION BY lpad(TRIM("Facility ID"), 6, '0') ORDER BY "Facility Name") = 1
                """
            )
        else:
            con.execute(
                """
                CREATE OR REPLACE TEMP TABLE t_cms_hosp_info (
                    prvdr_num VARCHAR,
                    gi_hospital_name VARCHAR,
                    gi_address VARCHAR,
                    gi_city VARCHAR,
                    gi_state VARCHAR,
                    gi_zip VARCHAR,
                    gi_county VARCHAR,
                    hospital_type VARCHAR,
                    hospital_ownership VARCHAR,
                    emergency_services VARCHAR,
                    cms_overall_rating INTEGER
                )
                """
            )

        con.execute(
            """
            CREATE OR REPLACE TEMP TABLE t_hcris_yearly_rollups (
                fiscal_year INTEGER,
                rpt_rec_num VARCHAR,
                prvdr_ctrl_type_cd VARCHAR,
                prvdr_num VARCHAR,
                npi VARCHAR,
                rpt_stus_cd VARCHAR,
                fy_bgn_raw VARCHAR,
                fy_end_raw VARCHAR,
                proc_dt_raw VARCHAR,
                s2_hospital_name VARCHAR,
                s2_address VARCHAR,
                s2_city VARCHAR,
                s2_state VARCHAR,
                s2_zip VARCHAR,
                s2_county VARCHAR,
                op_plant_salaries_usd DOUBLE,
                op_plant_other_usd DOUBLE,
                op_plant_direct_usd DOUBLE,
                op_plant_net_usd DOUBLE,
                maint_repairs_direct_usd DOUBLE,
                maint_repairs_net_usd DOUBLE,
                cap_bldg_net_usd DOUBLE,
                cap_equip_net_usd DOUBLE,
                total_opex_direct_usd DOUBLE,
                total_opex_net_usd DOUBLE,
                op_plant_sqft DOUBLE,
                maint_repairs_sqft DOUBLE,
                cap_bldg_sqft DOUBLE,
                a7_depr_col9_usd DOUBLE,
                land_gross_usd DOUBLE,
                land_impr_gross_usd DOUBLE,
                buildings_gross_usd DOUBLE,
                leasehold_impr_gross_usd DOUBLE,
                fixed_equip_gross_usd DOUBLE,
                autos_gross_usd DOUBLE,
                major_movable_equip_gross_usd DOUBLE,
                minor_equip_gross_usd DOUBLE,
                hit_assets_gross_usd DOUBLE,
                buildings_accum_depr_usd DOUBLE,
                fixed_equip_accum_depr_usd DOUBLE,
                movable_equip_accum_depr_usd DOUBLE,
                total_accum_depr_usd DOUBLE,
                net_fixed_assets_usd DOUBLE,
                total_assets_usd DOUBLE
            )
            """
        )

        # 2. Download and process each CMS-2552-10 annual ZIP sequentially, freeing uncompressed CSVs immediately
        loaded_years: list[int] = []
        for fy in (2021, 2022, 2023, 2024, 2025, 2026):
            zip_url = f"{CMS_HCRIS_BASE}/HOSP10FY{fy}.ZIP"
            zp = os.path.join(hcris_dir, f"HOSP10FY{fy}.ZIP")
            fy_extract = os.path.join(hcris_dir, f"fy_{fy}")
            nbytes = download_to_file(zip_url, zp, timeout=(20, 360), allow_404=(fy >= 2025))
            if not nbytes:
                continue
            os.makedirs(fy_extract, exist_ok=True)
            try:
                with zipfile.ZipFile(zp) as zf:
                    zf.extractall(fy_extract)
                os.unlink(zp)

                members = os.listdir(fy_extract)
                rpt_f = os.path.join(fy_extract, next(m for m in members if "rpt" in m.lower() and m.lower().endswith(".csv")))
                nmrc_f = os.path.join(fy_extract, next(m for m in members if "nmrc" in m.lower() and m.lower().endswith(".csv")))
                alpha_f = os.path.join(fy_extract, next(m for m in members if "alpha" in m.lower() and m.lower().endswith(".csv")))

                con.execute(
                    f"""
                    INSERT INTO t_hcris_yearly_rollups
                    WITH rpt AS (
                        SELECT
                            TRIM(c0) AS rpt_rec_num,
                            NULLIF(TRIM(c1), '') AS prvdr_ctrl_type_cd,
                            lpad(TRIM(c2), 6, '0') AS prvdr_num,
                            NULLIF(TRIM(c3), '') AS npi,
                            NULLIF(TRIM(c4), '') AS rpt_stus_cd,
                            NULLIF(TRIM(c5), '') AS fy_bgn_raw,
                            NULLIF(TRIM(c6), '') AS fy_end_raw,
                            NULLIF(TRIM(c7), '') AS proc_dt_raw
                        FROM read_csv(
                            '{rpt_f}',
                            header=false,
                            all_varchar=true,
                            columns={{
                                'c0':'VARCHAR','c1':'VARCHAR','c2':'VARCHAR','c3':'VARCHAR','c4':'VARCHAR','c5':'VARCHAR',
                                'c6':'VARCHAR','c7':'VARCHAR','c8':'VARCHAR','c9':'VARCHAR','c10':'VARCHAR','c11':'VARCHAR',
                                'c12':'VARCHAR','c13':'VARCHAR','c14':'VARCHAR','c15':'VARCHAR','c16':'VARCHAR','c17':'VARCHAR'
                            }},
                            ignore_errors=true,
                            null_padding=true
                        )
                        WHERE TRIM(COALESCE(c0, '')) != '' AND TRIM(COALESCE(c2, '')) != ''
                    ),
                    s2 AS (
                        SELECT
                            TRIM(rpt_rec_num) AS rpt_rec_num,
                            MAX(CASE WHEN line_num = '00300' AND clmn_num = '00100' THEN NULLIF(TRIM(txt), '') END) AS s2_hospital_name,
                            MAX(CASE WHEN line_num = '00100' AND clmn_num = '00100' THEN NULLIF(TRIM(txt), '') END) AS s2_address,
                            MAX(CASE WHEN line_num = '00200' AND clmn_num = '00100' THEN NULLIF(TRIM(txt), '') END) AS s2_city,
                            MAX(CASE WHEN line_num = '00200' AND clmn_num = '00200' THEN UPPER(NULLIF(TRIM(txt), '')) END) AS s2_state,
                            MAX(CASE WHEN line_num = '00200' AND clmn_num = '00300' THEN NULLIF(TRIM(txt), '') END) AS s2_zip,
                            MAX(CASE WHEN line_num = '00200' AND clmn_num = '00400' THEN NULLIF(TRIM(txt), '') END) AS s2_county
                        FROM read_csv(
                            '{alpha_f}',
                            header=false,
                            columns={{'rpt_rec_num':'VARCHAR','wksht_cd':'VARCHAR','line_num':'VARCHAR','clmn_num':'VARCHAR','txt':'VARCHAR'}},
                            ignore_errors=true,
                            null_padding=true
                        )
                        WHERE wksht_cd = 'S200001'
                          AND line_num IN ('00100', '00200', '00300')
                        GROUP BY 1
                    ),
                    nm AS (
                        SELECT
                            TRIM(rpt_rec_num) AS rpt_rec_num,
                            -- Worksheet A: Operation of Plant (00700..00799), Maintenance & Repairs (00600..00699), Capital (001*, 002*), Total (20000)
                            SUM(val) FILTER (WHERE wksht_cd = 'A000000' AND line_num LIKE '007%' AND clmn_num = '00100') AS op_plant_salaries_usd,
                            SUM(val) FILTER (WHERE wksht_cd = 'A000000' AND line_num LIKE '007%' AND clmn_num = '00200') AS op_plant_other_usd,
                            SUM(val) FILTER (WHERE wksht_cd = 'A000000' AND line_num LIKE '007%' AND clmn_num = '00300') AS op_plant_direct_usd,
                            SUM(val) FILTER (WHERE wksht_cd = 'A000000' AND line_num LIKE '007%' AND clmn_num = '00700') AS op_plant_net_usd,
                            SUM(val) FILTER (WHERE wksht_cd = 'A000000' AND line_num LIKE '006%' AND clmn_num = '00300') AS maint_repairs_direct_usd,
                            SUM(val) FILTER (WHERE wksht_cd = 'A000000' AND line_num LIKE '006%' AND clmn_num = '00700') AS maint_repairs_net_usd,
                            SUM(val) FILTER (WHERE wksht_cd = 'A000000' AND line_num LIKE '001%' AND clmn_num = '00700') AS cap_bldg_net_usd,
                            SUM(val) FILTER (WHERE wksht_cd = 'A000000' AND line_num LIKE '002%' AND clmn_num = '00700') AS cap_equip_net_usd,
                            SUM(val) FILTER (WHERE wksht_cd = 'A000000' AND line_num = '20000' AND clmn_num = '00300') AS total_opex_direct_usd,
                            SUM(val) FILTER (WHERE wksht_cd = 'A000000' AND line_num = '20000' AND clmn_num = '00700') AS total_opex_net_usd,
                            -- Worksheet B-1: Statistical basis Square Feet (diagonal reconciliation cells)
                            SUM(val) FILTER (WHERE wksht_cd = 'B100000' AND line_num LIKE '007%' AND clmn_num LIKE '007%' AND line_num = clmn_num) AS op_plant_sqft,
                            SUM(val) FILTER (WHERE wksht_cd = 'B100000' AND line_num LIKE '006%' AND clmn_num LIKE '006%' AND line_num = clmn_num) AS maint_repairs_sqft,
                            SUM(val) FILTER (WHERE wksht_cd = 'B100000' AND line_num LIKE '001%' AND clmn_num LIKE '001%' AND line_num = clmn_num) AS cap_bldg_sqft,
                            -- Worksheet A-7 Part II: Annual Depreciation Expense (Line 00300 Total, Column 00900 Depreciation)
                            COALESCE(
                                NULLIF(SUM(val) FILTER (WHERE wksht_cd = 'A700002' AND line_num = '00300' AND clmn_num = '00900'), 0),
                                SUM(val) FILTER (WHERE wksht_cd = 'A700002' AND (line_num LIKE '001%' OR line_num LIKE '002%') AND clmn_num = '00900')
                            ) AS a7_depr_col9_usd,
                            -- Worksheet G: Balance Sheet Fixed Assets & Accumulated Depreciation across funds (00100..00400)
                            SUM(val) FILTER (WHERE wksht_cd = 'G000000' AND line_num = '01200' AND clmn_num IN ('00100','00200','00300','00400')) AS land_gross_usd,
                            SUM(val) FILTER (WHERE wksht_cd = 'G000000' AND line_num = '01300' AND clmn_num IN ('00100','00200','00300','00400')) AS land_impr_gross_usd,
                            SUM(val) FILTER (WHERE wksht_cd = 'G000000' AND line_num = '01500' AND clmn_num IN ('00100','00200','00300','00400')) AS buildings_gross_usd,
                            SUM(val) FILTER (WHERE wksht_cd = 'G000000' AND line_num = '01700' AND clmn_num IN ('00100','00200','00300','00400')) AS leasehold_impr_gross_usd,
                            SUM(val) FILTER (WHERE wksht_cd = 'G000000' AND line_num = '01900' AND clmn_num IN ('00100','00200','00300','00400')) AS fixed_equip_gross_usd,
                            SUM(val) FILTER (WHERE wksht_cd = 'G000000' AND line_num = '02100' AND clmn_num IN ('00100','00200','00300','00400')) AS autos_gross_usd,
                            SUM(val) FILTER (WHERE wksht_cd = 'G000000' AND line_num = '02300' AND clmn_num IN ('00100','00200','00300','00400')) AS major_movable_equip_gross_usd,
                            SUM(val) FILTER (WHERE wksht_cd = 'G000000' AND line_num IN ('02500','02900') AND clmn_num IN ('00100','00200','00300','00400')) AS minor_equip_gross_usd,
                            SUM(val) FILTER (WHERE wksht_cd = 'G000000' AND line_num = '02700' AND clmn_num IN ('00100','00200','00300','00400')) AS hit_assets_gross_usd,
                            SUM(ABS(val)) FILTER (WHERE wksht_cd = 'G000000' AND line_num = '01600' AND clmn_num IN ('00100','00200','00300','00400')) AS buildings_accum_depr_usd,
                            SUM(ABS(val)) FILTER (WHERE wksht_cd = 'G000000' AND line_num = '02000' AND clmn_num IN ('00100','00200','00300','00400')) AS fixed_equip_accum_depr_usd,
                            SUM(ABS(val)) FILTER (WHERE wksht_cd = 'G000000' AND line_num = '02400' AND clmn_num IN ('00100','00200','00300','00400')) AS movable_equip_accum_depr_usd,
                            SUM(ABS(val)) FILTER (WHERE wksht_cd = 'G000000' AND line_num IN ('01400','01600','01800','02000','02200','02400','02600','02800') AND clmn_num IN ('00100','00200','00300','00400')) AS total_accum_depr_usd,
                            SUM(val) FILTER (WHERE wksht_cd = 'G000000' AND line_num = '03000' AND clmn_num IN ('00100','00200','00300','00400')) AS net_fixed_assets_usd,
                            SUM(val) FILTER (WHERE wksht_cd = 'G000000' AND line_num = '03600' AND clmn_num IN ('00100','00200','00300','00400')) AS total_assets_usd
                        FROM read_csv(
                            '{nmrc_f}',
                            header=false,
                            columns={{'rpt_rec_num':'VARCHAR','wksht_cd':'VARCHAR','line_num':'VARCHAR','clmn_num':'VARCHAR','val':'DOUBLE'}},
                            ignore_errors=true,
                            null_padding=true
                        )
                        WHERE wksht_cd IN ('A000000', 'B100000', 'A700002', 'G000000')
                        GROUP BY 1
                    )
                    SELECT
                        {fy} AS fiscal_year,
                        r.rpt_rec_num,
                        r.prvdr_ctrl_type_cd,
                        r.prvdr_num,
                        r.npi,
                        r.rpt_stus_cd,
                        r.fy_bgn_raw,
                        r.fy_end_raw,
                        r.proc_dt_raw,
                        s2.s2_hospital_name,
                        s2.s2_address,
                        s2.s2_city,
                        s2.s2_state,
                        s2.s2_zip,
                        s2.s2_county,
                        nm.op_plant_salaries_usd,
                        nm.op_plant_other_usd,
                        nm.op_plant_direct_usd,
                        nm.op_plant_net_usd,
                        nm.maint_repairs_direct_usd,
                        nm.maint_repairs_net_usd,
                        nm.cap_bldg_net_usd,
                        nm.cap_equip_net_usd,
                        nm.total_opex_direct_usd,
                        nm.total_opex_net_usd,
                        nm.op_plant_sqft,
                        nm.maint_repairs_sqft,
                        nm.cap_bldg_sqft,
                        nm.a7_depr_col9_usd,
                        nm.land_gross_usd,
                        nm.land_impr_gross_usd,
                        nm.buildings_gross_usd,
                        nm.leasehold_impr_gross_usd,
                        nm.fixed_equip_gross_usd,
                        nm.autos_gross_usd,
                        nm.major_movable_equip_gross_usd,
                        nm.minor_equip_gross_usd,
                        nm.hit_assets_gross_usd,
                        nm.buildings_accum_depr_usd,
                        nm.fixed_equip_accum_depr_usd,
                        nm.movable_equip_accum_depr_usd,
                        nm.total_accum_depr_usd,
                        nm.net_fixed_assets_usd,
                        nm.total_assets_usd
                    FROM rpt r
                    LEFT JOIN s2 ON r.rpt_rec_num = s2.rpt_rec_num
                    LEFT JOIN nm ON r.rpt_rec_num = nm.rpt_rec_num
                    """
                )
                loaded_years.append(fy)
                yr_cnt = con.execute(f"SELECT count(*) FROM t_hcris_yearly_rollups WHERE fiscal_year = {fy}").fetchone()[0]
                print(f"[cms_hcris] FY{fy}: aggregated {yr_cnt:,} hospital cost reports", flush=True)
            finally:
                if os.path.exists(zp):
                    os.unlink(zp)
                shutil.rmtree(fy_extract, ignore_errors=True)

        if not loaded_years:
            raise RuntimeError("No CMS HCRIS fiscal year ZIPs loaded")

        sql = f"""
        WITH parsed AS (
            SELECT
                y.*,
                TRY_STRPTIME(y.fy_bgn_raw, '%m/%d/%Y')::DATE AS fy_begin_date,
                TRY_STRPTIME(y.fy_end_raw, '%m/%d/%Y')::DATE AS fy_end_date,
                TRY_STRPTIME(y.proc_dt_raw, '%m/%d/%Y')::DATE AS report_process_date
            FROM t_hcris_yearly_rollups y
        ),
        dedup AS (
            SELECT
                *,
                CASE
                    WHEN fy_begin_date IS NOT NULL AND fy_end_date IS NOT NULL AND fy_end_date >= fy_begin_date
                    THEN CAST(date_diff('day', fy_begin_date, fy_end_date) + 1 AS INTEGER)
                END AS fiscal_period_days
            FROM parsed
            QUALIFY row_number() OVER (
                PARTITION BY prvdr_num, fiscal_year
                ORDER BY
                    (COALESCE(date_diff('day', fy_begin_date, fy_end_date) + 1, 0)) DESC,
                    TRY_CAST(rpt_stus_cd AS INTEGER) DESC NULLS LAST,
                    report_process_date DESC NULLS LAST,
                    TRY_CAST(rpt_rec_num AS BIGINT) DESC NULLS LAST
            ) = 1
        ),
        metrics AS (
            SELECT
                d.prvdr_num || ':' || CAST(d.fiscal_year AS VARCHAR) AS record_uid,
                d.prvdr_num,
                d.npi,
                d.rpt_rec_num,
                COALESCE(gi.gi_hospital_name, d.s2_hospital_name) AS hospital_name,
                COALESCE(gi.gi_address, d.s2_address) AS street_address,
                COALESCE(gi.gi_city, d.s2_city) AS city,
                COALESCE(gi.gi_state, CASE WHEN length(d.s2_state) = 2 THEN d.s2_state END) AS state,
                COALESCE(
                    gi.gi_zip,
                    CASE
                        WHEN regexp_extract(COALESCE(d.s2_zip, ''), '^(\\d{{5}})', 1) != ''
                        THEN regexp_extract(COALESCE(d.s2_zip, ''), '^(\\d{{5}})', 1)
                    END
                ) AS postal_code,
                COALESCE(gi.gi_county, d.s2_county) AS county,
                gi.hospital_type,
                gi.hospital_ownership,
                d.prvdr_ctrl_type_cd AS control_type_code,
                CASE
                    WHEN TRY_CAST(d.prvdr_ctrl_type_cd AS INTEGER) IN (1, 2) THEN 'Voluntary Nonprofit'
                    WHEN TRY_CAST(d.prvdr_ctrl_type_cd AS INTEGER) IN (3, 4, 5, 6) THEN 'Proprietary / For-Profit'
                    WHEN TRY_CAST(d.prvdr_ctrl_type_cd AS INTEGER) BETWEEN 7 AND 13 THEN 'Governmental'
                    ELSE 'Other / Unspecified'
                END AS control_type_category,
                gi.emergency_services,
                gi.cms_overall_rating,
                d.fiscal_year,
                d.fy_begin_date,
                d.fy_end_date,
                d.fiscal_period_days,
                d.rpt_stus_cd AS report_status_code,
                (
                    row_number() OVER (
                        PARTITION BY d.prvdr_num
                        ORDER BY d.fiscal_year DESC, d.fy_end_date DESC NULLS LAST
                    ) = 1
                ) AS is_latest_hospital_report,
                CASE
                    WHEN d.fiscal_period_days BETWEEN 30 AND 450
                    THEN 365.0 / CAST(d.fiscal_period_days AS DOUBLE)
                    ELSE 1.0
                END AS annualization_factor,
                d.op_plant_salaries_usd AS operation_of_plant_salaries_usd,
                d.op_plant_other_usd AS operation_of_plant_other_usd,
                COALESCE(NULLIF(d.op_plant_net_usd, 0), d.op_plant_direct_usd) AS operation_of_plant_usd,
                COALESCE(NULLIF(d.maint_repairs_net_usd, 0), d.maint_repairs_direct_usd) AS maintenance_and_repairs_usd,
                CASE
                    WHEN COALESCE(NULLIF(d.op_plant_net_usd, 0), d.op_plant_direct_usd) IS NOT NULL
                         OR COALESCE(NULLIF(d.maint_repairs_net_usd, 0), d.maint_repairs_direct_usd) IS NOT NULL
                    THEN COALESCE(NULLIF(d.op_plant_net_usd, 0), d.op_plant_direct_usd, 0.0)
                         + COALESCE(NULLIF(d.maint_repairs_net_usd, 0), d.maint_repairs_direct_usd, 0.0)
                END AS plant_op_maint_usd,
                COALESCE(NULLIF(d.total_opex_net_usd, 0), d.total_opex_direct_usd) AS total_operating_expenses_usd,
                CASE WHEN d.op_plant_sqft > 0 THEN d.op_plant_sqft END AS operation_of_plant_sqft,
                CASE WHEN d.maint_repairs_sqft > 0 THEN d.maint_repairs_sqft END AS maintenance_and_repairs_sqft,
                CASE WHEN d.cap_bldg_sqft > 0 THEN d.cap_bldg_sqft END AS capital_buildings_sqft,
                COALESCE(
                    CASE WHEN d.op_plant_sqft > 0 THEN d.op_plant_sqft END,
                    CASE WHEN d.maint_repairs_sqft > 0 THEN d.maint_repairs_sqft END,
                    CASE WHEN d.cap_bldg_sqft > 0 THEN d.cap_bldg_sqft END
                ) AS plant_sqft,
                d.land_gross_usd,
                d.land_impr_gross_usd AS land_improvements_gross_usd,
                d.buildings_gross_usd,
                d.leasehold_impr_gross_usd AS leasehold_improvements_gross_usd,
                d.fixed_equip_gross_usd AS fixed_equipment_gross_usd,
                d.major_movable_equip_gross_usd AS major_movable_equipment_gross_usd,
                CASE
                    WHEN (
                        d.land_impr_gross_usd IS NOT NULL
                        OR d.buildings_gross_usd IS NOT NULL
                        OR d.leasehold_impr_gross_usd IS NOT NULL
                        OR d.fixed_equip_gross_usd IS NOT NULL
                        OR d.major_movable_equip_gross_usd IS NOT NULL
                    )
                    THEN (
                        GREATEST(COALESCE(d.land_impr_gross_usd, 0.0), 0.0)
                        + GREATEST(COALESCE(d.buildings_gross_usd, 0.0), 0.0)
                        + GREATEST(COALESCE(d.leasehold_impr_gross_usd, 0.0), 0.0)
                        + GREATEST(COALESCE(d.fixed_equip_gross_usd, 0.0), 0.0)
                        + GREATEST(COALESCE(d.autos_gross_usd, 0.0), 0.0)
                        + GREATEST(COALESCE(d.major_movable_equip_gross_usd, 0.0), 0.0)
                        + GREATEST(COALESCE(d.minor_equip_gross_usd, 0.0), 0.0)
                        + GREATEST(COALESCE(d.hit_assets_gross_usd, 0.0), 0.0)
                    )
                END AS total_gross_depreciable_plant_usd,
                d.buildings_accum_depr_usd AS buildings_accum_depreciation_usd,
                d.fixed_equip_accum_depr_usd AS fixed_equipment_accum_depreciation_usd,
                d.movable_equip_accum_depr_usd AS movable_equipment_accum_depreciation_usd,
                d.total_accum_depr_usd AS accumulated_depreciation_usd,
                d.net_fixed_assets_usd,
                d.total_assets_usd,
                COALESCE(
                    CASE WHEN d.a7_depr_col9_usd > 0 THEN d.a7_depr_col9_usd END,
                    CASE
                        WHEN (COALESCE(d.cap_bldg_net_usd, 0.0) + COALESCE(d.cap_equip_net_usd, 0.0)) > 0
                        THEN COALESCE(d.cap_bldg_net_usd, 0.0) + COALESCE(d.cap_equip_net_usd, 0.0)
                    END
                ) AS raw_depreciation_expense_usd
            FROM dedup d
            LEFT JOIN t_cms_hosp_info gi ON d.prvdr_num = gi.prvdr_num
        )
        SELECT
            record_uid,
            prvdr_num,
            npi,
            rpt_rec_num,
            hospital_name,
            street_address,
            city,
            state,
            postal_code,
            county,
            hospital_type,
            hospital_ownership,
            control_type_code,
            control_type_category,
            emergency_services,
            cms_overall_rating,
            fiscal_year,
            fy_begin_date,
            fy_end_date,
            fiscal_period_days,
            report_status_code,
            is_latest_hospital_report,
            operation_of_plant_salaries_usd,
            operation_of_plant_other_usd,
            operation_of_plant_usd,
            maintenance_and_repairs_usd,
            plant_op_maint_usd,
            CASE
                WHEN plant_op_maint_usd IS NOT NULL
                THEN ROUND(plant_op_maint_usd * annualization_factor, 2)
            END AS annualized_plant_op_maint_usd,
            total_operating_expenses_usd,
            CASE
                WHEN plant_op_maint_usd > 0 AND total_operating_expenses_usd > 0
                THEN ROUND(100.0 * plant_op_maint_usd / total_operating_expenses_usd, 2)
            END AS plant_share_of_total_opex_pct,
            operation_of_plant_sqft,
            maintenance_and_repairs_sqft,
            capital_buildings_sqft,
            plant_sqft,
            CASE
                WHEN plant_op_maint_usd > 0 AND plant_sqft > 0
                THEN ROUND((plant_op_maint_usd * annualization_factor) / plant_sqft, 2)
            END AS plant_maint_spend_per_sqft_usd,
            land_gross_usd,
            land_improvements_gross_usd,
            buildings_gross_usd,
            leasehold_improvements_gross_usd,
            fixed_equipment_gross_usd,
            major_movable_equipment_gross_usd,
            total_gross_depreciable_plant_usd,
            buildings_accum_depreciation_usd,
            fixed_equipment_accum_depreciation_usd,
            movable_equipment_accum_depreciation_usd,
            accumulated_depreciation_usd,
            net_fixed_assets_usd,
            total_assets_usd,
            CASE
                WHEN raw_depreciation_expense_usd > 0
                THEN ROUND(raw_depreciation_expense_usd * annualization_factor, 2)
            END AS annual_depreciation_expense_usd,
            CASE
                WHEN accumulated_depreciation_usd > 0
                     AND raw_depreciation_expense_usd > 0
                     AND (accumulated_depreciation_usd / (raw_depreciation_expense_usd * annualization_factor)) BETWEEN 0.1 AND 60.0
                THEN ROUND(accumulated_depreciation_usd / (raw_depreciation_expense_usd * annualization_factor), 2)
            END AS accounting_age_of_plant_years,
            CASE
                WHEN accumulated_depreciation_usd > 0
                     AND raw_depreciation_expense_usd > 0
                     AND (accumulated_depreciation_usd / (raw_depreciation_expense_usd * annualization_factor)) BETWEEN 14.0 AND 60.0
                THEN TRUE
                ELSE FALSE
            END AS high_deferred_maintenance_flag,
            '{wm}' AS snapshot_date,
            now() AS ingested_at
        FROM metrics
        ORDER BY fiscal_year DESC, prvdr_num
        """

        rows, idxs = publish_duckdb_query_to_lance(
            con,
            sql,
            uri,
            btree_cols=["record_uid", "prvdr_num", "npi", "hospital_name", "postal_code"],
            bitmap_cols=[
                "state",
                "fiscal_year",
                "control_type_category",
                "hospital_type",
                "high_deferred_maintenance_flag",
                "is_latest_hospital_report",
            ],
            stage_root=stage,
        )
        ledger_finish(
            LEDGER_TABLE,
            rid,
            feed=FEED,
            dataset=ds_name,
            dataset_uri=uri,
            status="success",
            rows_written=rows,
            indices_built=idxs,
            watermark=f"FY{max(loaded_years)}",
        )
        return rows
    except Exception as exc:
        ledger_finish(
            LEDGER_TABLE,
            rid,
            feed=FEED,
            dataset=ds_name,
            dataset_uri=uri,
            status="error",
            rows_written=0,
            indices_built=[],
            watermark=wm,
            error=f"{type(exc).__name__}: {exc}",
        )
        raise
    finally:
        con.execute("DROP TABLE IF EXISTS t_hcris_yearly_rollups")
        con.execute("DROP TABLE IF EXISTS t_cms_hosp_info")
        shutil.rmtree(hcris_dir, ignore_errors=True)


@app.function(
    secrets=MODAL_SECRETS,
    cpu=8,
    memory=32768,
    ephemeral_disk=524288,
    timeout=7200,
    retries=0,
)
def ingest_all(trigger_callback_url: str | None = None, only: str = "") -> dict:
    """Execute all facility compliance, BPS, refrigerant rules/enforcement, and CMS hospital plant capex ingestions."""
    import duckdb

    wanted = {x.strip() for x in only.split(",") if x.strip()}

    def _want(*aliases: str) -> bool:
        return not wanted or any(a in wanted for a in aliases)

    stage = tempfile.mkdtemp(prefix="fac_comp_capex_")
    wm = utc_watermark()
    con = duckdb.connect(":memory:")
    con.execute("PRAGMA threads=8;")
    con.execute(f"PRAGMA temp_directory='{stage}';")
    results: dict[str, int] = {}
    errors: dict[str, str] = {}

    jobs = [
        (
            "building_performance_standards_compliance",
            ("bps", "building_performance_standards_compliance"),
            _ingest_bps_compliance,
        ),
        (
            "federal_hvac_refrigerant_efficiency_rules",
            ("federal_rules", "federal_hvac_refrigerant_efficiency_rules"),
            _ingest_federal_hvac_refrigerant_rules,
        ),
        (
            "epa_stationary_refrigeration_enforcement",
            ("epa_enforcement", "epa_stationary_refrigeration_enforcement"),
            _ingest_epa_stationary_refrigeration_enforcement,
        ),
        (
            "cms_hospital_plant_deferred_maintenance",
            ("cms_hcris", "cms_hospital_plant_deferred_maintenance"),
            _ingest_cms_hospital_plant_deferred_maintenance,
        ),
    ]

    try:
        for ds_name, aliases, fn in jobs:
            if not _want(*aliases):
                continue
            t0 = time.monotonic()
            try:
                rows = fn(con, stage, wm)
                results[ds_name] = rows
                print(f"[facility_compliance_capex] {ds_name} OK rows={rows:,} ({time.monotonic() - t0:.1f}s)", flush=True)
            except Exception as exc:  # noqa: BLE001
                err_msg = f"{type(exc).__name__}: {exc}"
                errors[ds_name] = err_msg
                print(f"ERROR [{ds_name}]: {err_msg}", flush=True)

        status = "error" if errors else "success"
        payload = {
            "status": status,
            "feed": FEED,
            "rows": sum(results.values()),
            "datasets": results,
            "errors": errors,
        }
        if errors:
            raise RuntimeError(f"facility_compliance_capex errors: {errors}")
        return payload
    finally:
        post_trigger_callback(trigger_callback_url, {
            "status": "error" if errors else "success",
            "feed": FEED,
            "rows": sum(results.values()),
            "datasets": results,
            "errors": errors,
        })
        con.close()
        shutil.rmtree(stage, ignore_errors=True)
