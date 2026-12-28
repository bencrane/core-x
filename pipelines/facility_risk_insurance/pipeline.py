"""Facility physical risk, degree-day climate anomalies, commercial flood/building damage, and insurance/equipment cost indices.

Modal app: ``facility-risk-insurance-pipelines``
Ledger: ``ops.facility_risk_insurance_runs``
Outputs (Gen-3 Lance v2.1 on Cloudflare R2):
  1. ``s3://data-sink/active/noaa_storm_property_damage_events/``
  2. ``s3://data-sink/active/noaa_degree_days_and_climate_anomalies/``
  3. ``s3://data-sink/active/openfema_commercial_flood_and_facility_damage/``
  4. ``s3://data-sink/active/commercial_insurance_and_facility_cost_indices/``
"""

from __future__ import annotations

import concurrent.futures
import csv
import io
import os
import re
import shutil
import tempfile
from typing import Any

import modal

from pipelines._shared.public_ingest_common import (
    ACTIVE_BASE,
    BROWSER_UA,
    MODAL_SECRETS,
    build_ingest_image,
    curl_download_to_file,
    download_to_file,
    ledger_finish,
    ledger_start,
    post_trigger_callback,
    publish_duckdb_query_to_lance,
    utc_watermark,
)

FEED = "facility_risk_insurance"
LEDGER_TABLE = "facility_risk_insurance_runs"

DS_NOAA_STORM = "noaa_storm_property_damage_events"
DS_NOAA_CLIMATE = "noaa_degree_days_and_climate_anomalies"
DS_OPENFEMA = "openfema_commercial_flood_and_facility_damage"
DS_COST_INDICES = "commercial_insurance_and_facility_cost_indices"

NOAA_STORMEVENTS_DIR_URL = "https://www.ncei.noaa.gov/pub/data/swdi/stormevents/csvfiles/"
NOAA_NCLIMDIV_DIR_URL = "https://www.ncei.noaa.gov/pub/data/cirs/climdiv/"
OPENFEMA_NFIP_CLAIMS_PARQUET_URL = "https://www.fema.gov/about/reports-and-data/openfema/v3/NfipClaimsV3.parquet"
OPENFEMA_PA_PROJECTS_PARQUET_URL = "https://www.fema.gov/api/open/v2/PublicAssistanceFundedProjectsDetails.parquet"
OPENFEMA_PA_PROJECTS_CSV_URL = "https://www.fema.gov/api/open/v2/PublicAssistanceFundedProjectsDetails.csv"
BLS_API_UA = "CoreXDataResearch/1.0 (ops@core-x.io)"
BLS_PC_SERIES_URL = "https://download.bls.gov/pub/time.series/pc/pc.series"
BLS_WP_SERIES_URL = "https://download.bls.gov/pub/time.series/wp/wp.series"
BLS_PPI_DATA_URLS: tuple[str, ...] = (
    "https://download.bls.gov/pub/time.series/pc/pc.data.58.InsuranceCarriers",
    "https://download.bls.gov/pub/time.series/pc/pc.data.13.PetroleumCoalProducts",
    "https://download.bls.gov/pub/time.series/pc/pc.data.14.Chemicals",
    "https://download.bls.gov/pub/time.series/pc/pc.data.18.FabricatedMetalProduct",
    "https://download.bls.gov/pub/time.series/pc/pc.data.19.Machinery",
    "https://download.bls.gov/pub/time.series/pc/pc.data.21.ElectricalMachinery",
    "https://download.bls.gov/pub/time.series/pc/pc.data.67.AdministrativeandSupportServ",
    "https://download.bls.gov/pub/time.series/wp/wp.data.12b.Machinery114-116",
    "https://download.bls.gov/pub/time.series/wp/wp.data.7.Chemicals",
)

# Official NOAA nClimDiv state code (01..50) -> (state_abbr, state_name, Census 2-digit state_fips).
# Per NOAA county-readme.txt & state-readme.txt, nClimDiv assigns 01..48 alphabetically across CONUS
# states plus 49=Hawaii and 50=Alaska (distinct from Census FIPS!).
NCLIMDIV_STATE_ROWS: tuple[tuple[str, str, str, str], ...] = (
    ("01", "AL", "Alabama", "01"),
    ("02", "AZ", "Arizona", "04"),
    ("03", "AR", "Arkansas", "05"),
    ("04", "CA", "California", "06"),
    ("05", "CO", "Colorado", "08"),
    ("06", "CT", "Connecticut", "09"),
    ("07", "DE", "Delaware", "10"),
    ("08", "FL", "Florida", "12"),
    ("09", "GA", "Georgia", "13"),
    ("10", "ID", "Idaho", "16"),
    ("11", "IL", "Illinois", "17"),
    ("12", "IN", "Indiana", "18"),
    ("13", "IA", "Iowa", "19"),
    ("14", "KS", "Kansas", "20"),
    ("15", "KY", "Kentucky", "21"),
    ("16", "LA", "Louisiana", "22"),
    ("17", "ME", "Maine", "23"),
    ("18", "MD", "Maryland", "24"),
    ("19", "MA", "Massachusetts", "25"),
    ("20", "MI", "Michigan", "26"),
    ("21", "MN", "Minnesota", "27"),
    ("22", "MS", "Mississippi", "28"),
    ("23", "MO", "Missouri", "29"),
    ("24", "MT", "Montana", "30"),
    ("25", "NE", "Nebraska", "31"),
    ("26", "NV", "Nevada", "32"),
    ("27", "NH", "New Hampshire", "33"),
    ("28", "NJ", "New Jersey", "34"),
    ("29", "NM", "New Mexico", "35"),
    ("30", "NY", "New York", "36"),
    ("31", "NC", "North Carolina", "37"),
    ("32", "ND", "North Dakota", "38"),
    ("33", "OH", "Ohio", "39"),
    ("34", "OK", "Oklahoma", "40"),
    ("35", "OR", "Oregon", "41"),
    ("36", "PA", "Pennsylvania", "42"),
    ("37", "RI", "Rhode Island", "44"),
    ("38", "SC", "South Carolina", "45"),
    ("39", "SD", "South Dakota", "46"),
    ("40", "TN", "Tennessee", "47"),
    ("41", "TX", "Texas", "48"),
    ("42", "UT", "Utah", "49"),
    ("43", "VT", "Vermont", "50"),
    ("44", "VA", "Virginia", "51"),
    ("45", "WA", "Washington", "53"),
    ("46", "WV", "West Virginia", "54"),
    ("47", "WI", "Wisconsin", "55"),
    ("48", "WY", "Wyoming", "56"),
    ("49", "HI", "Hawaii", "15"),
    ("50", "AK", "Alaska", "02"),
)

# Census 2-digit state/territory FIPS -> USPS 2-letter code for NOAA StormEvents enrichment.
CENSUS_FIPS_TO_ABBR: tuple[tuple[str, str], ...] = (
    *[(fips, abbr) for (_nc, abbr, _nm, fips) in NCLIMDIV_STATE_ROWS],
    ("11", "DC"),
    ("60", "AS"),
    ("66", "GU"),
    ("69", "MP"),
    ("72", "PR"),
    ("78", "VI"),
)

# nClimDiv file stems: (prefix, geo_level, metric_code, metric_name, unit, min_valid_threshold)
NCLIMDIV_SERIES_SPECS: tuple[tuple[str, str, str, str, str, float], ...] = (
    ("climdiv-hddcst-", "state", "hdd", "Heating Degree Days", "degree_days_f", 0.0),
    ("climdiv-hddccy-", "county", "hdd", "Heating Degree Days", "degree_days_f", 0.0),
    ("climdiv-cddcst-", "state", "cdd", "Cooling Degree Days", "degree_days_f", 0.0),
    ("climdiv-cddccy-", "county", "cdd", "Cooling Degree Days", "degree_days_f", 0.0),
    ("climdiv-pcpnst-", "state", "pcpn", "Precipitation", "inches", 0.0),
    ("climdiv-pcpncy-", "county", "pcpn", "Precipitation", "inches", 0.0),
    ("climdiv-tmaxst-", "state", "tmax", "Maximum Temperature", "deg_f", -90.0),
    ("climdiv-tmaxcy-", "county", "tmax", "Maximum Temperature", "deg_f", -90.0),
    ("climdiv-tminst-", "state", "tmin", "Minimum Temperature", "deg_f", -90.0),
    ("climdiv-tmincy-", "county", "tmin", "Minimum Temperature", "deg_f", -90.0),
    ("climdiv-pdsist-", "state", "pdsi", "Palmer Drought Severity Index", "pdsi_index", -90.0),
    ("climdiv-pdsicy-", "county", "pdsi", "Palmer Drought Severity Index", "pdsi_index", -90.0),
)

# 20 HTTP-200 verified monthly FRED / BLS PPI commercial insurance, facility equipment, and maintenance series.
COST_INDEX_SERIES: tuple[tuple[str, str, str, str, str], ...] = (
    (
        "PCU524126524126",
        "commercial_insurance",
        "PPI_PC",
        "Direct Property and Casualty Insurers",
        "199806",
    ),
    (
        "PCU5241265241265",
        "commercial_insurance",
        "PPI_PC",
        "Direct Property and Casualty Insurers: Commercial Multiple Peril Insurance",
        "199806",
    ),
    (
        "PCU5241265241264",
        "commercial_insurance",
        "PPI_PC",
        "Direct Property and Casualty Insurers: Non-Auto Liability Insurance",
        "199806",
    ),
    (
        "PCU5241265241263",
        "commercial_insurance",
        "PPI_PC",
        "Direct Property and Casualty Insurers: Commercial Auto Insurance",
        "199806",
    ),
    (
        "PCU5241265241266",
        "commercial_insurance",
        "PPI_PC",
        "Direct Property and Casualty Insurers: Workers Compensation Insurance",
        "199806",
    ),
    (
        "PCU524210524210",
        "commercial_insurance",
        "PPI_PC",
        "Insurance Agencies and Brokerages",
        "200212",
    ),
    (
        "PCU524210524210102",
        "commercial_insurance",
        "PPI_PC",
        "Insurance Agencies and Brokerages: Sale of Commercial Property and Casualty Insurance",
        "200212",
    ),
    (
        "PCU333415333415",
        "hvac_refrigeration",
        "PPI_PC",
        "Air-Conditioning, Refrigeration, and Forced Air Heating Equipment Manufacturing",
        "198212",
    ),
    (
        "WPU1148",
        "hvac_refrigeration",
        "PPI_WP",
        "Machinery and Equipment: Air Conditioning and Refrigeration Equipment",
        "198200",
    ),
    (
        "PCU333921333921",
        "elevators_conveyance",
        "PPI_PC",
        "Elevator and Moving Stairway Manufacturing",
        "198106",
    ),
    (
        "WPU114402",
        "elevators_conveyance",
        "PPI_WP",
        "Machinery and Equipment: Conveying Equipment",
        "198200",
    ),
    (
        "PCU325120325120",
        "refrigerants_chemicals",
        "PPI_PC",
        "Industrial Gas Manufacturing",
        "200312",
    ),
    (
        "WPU061",
        "refrigerants_chemicals",
        "PPI_WP",
        "Chemicals and Allied Products: Industrial Chemicals",
        "198200",
    ),
    (
        "PCU335313335313",
        "electrical_power_equipment",
        "PPI_PC",
        "Switchgear and Switchboard Apparatus Manufacturing",
        "198506",
    ),
    (
        "PCU335311335311",
        "electrical_power_equipment",
        "PPI_PC",
        "Electric Power and Specialty Transformer Manufacturing",
        "198106",
    ),
    (
        "PCU335312335312",
        "electrical_power_equipment",
        "PPI_PC",
        "Motor and Generator Manufacturing",
        "198306",
    ),
    (
        "PCU324122324122",
        "building_envelope_plumbing",
        "PPI_PC",
        "Asphalt Shingle and Coating Materials Manufacturing",
        "198406",
    ),
    (
        "PCU332322332322",
        "building_envelope_plumbing",
        "PPI_PC",
        "Sheet Metal Work Manufacturing",
        "198212",
    ),
    (
        "PCU561720561720",
        "facility_maintenance_services",
        "PPI_PC",
        "Janitorial Services",
        "199412",
    ),
    (
        "PCU56172056172051",
        "facility_maintenance_services",
        "PPI_PC",
        "Janitorial Services: Nonresidential Cleaning Services",
        "200312",
    ),
)

image = build_ingest_image(local_packages=("pipelines.facility_risk_insurance",))
app = modal.App("facility-risk-insurance-pipelines", image=image)


def _sql_str(val: str) -> str:
    return "'" + val.replace("'", "''") + "'"


def _ingest_noaa_storm_events(con, stage: str, wm: str) -> tuple[int, list[str], str]:
    """Scrape NOAA NCEI StormEvents details (2018..2026 latest compilation per year) and transform in DuckDB."""
    import requests

    storm_dir = os.path.join(stage, "noaa_storm")
    os.makedirs(storm_dir, exist_ok=True)
    resp = requests.get(NOAA_STORMEVENTS_DIR_URL, headers={"User-Agent": BROWSER_UA}, timeout=45)
    resp.raise_for_status()

    matches = re.findall(
        r"(StormEvents_details-ftp_v1\.0_d(20(?:1[89]|2[0-9]))_c(\d{8})\.csv\.gz)",
        resp.text,
    )
    if not matches:
        raise RuntimeError(f"No StormEvents details files (2018+) found at {NOAA_STORMEVENTS_DIR_URL}")

    latest_by_year: dict[int, tuple[str, str]] = {}
    for fname, yr_s, comp_s in matches:
        yr = int(yr_s)
        if 2018 <= yr <= 2026:
            prev = latest_by_year.get(yr)
            if prev is None or comp_s > prev[0]:
                latest_by_year[yr] = (comp_s, fname)

    if len(latest_by_year) < 8:
        raise RuntimeError(f"Expected >=8 StormEvents annual files (2018-2026), found: {sorted(latest_by_year)}")

    def _dl_year(item: tuple[int, tuple[str, str]]) -> str:
        yr, (_comp, fname) = item
        dest = os.path.join(storm_dir, f"details_{yr}.csv.gz")
        download_to_file(NOAA_STORMEVENTS_DIR_URL + fname, dest, timeout=(20, 300))
        return dest

    with concurrent.futures.ThreadPoolExecutor(max_workers=6) as ex:
        local_files = sorted(ex.map(_dl_year, sorted(latest_by_year.items())))

    max_comp = max(comp for comp, _fn in latest_by_year.values())
    print(
        f"[noaa_storm] Downloaded {len(local_files)} annual files "
        f"({min(latest_by_year)}-{max(latest_by_year)}, latest_compile={max_comp})",
        flush=True,
    )

    fips_values = ", ".join(f"({_sql_str(f)}, {_sql_str(a)})" for f, a in CENSUS_FIPS_TO_ABBR)
    con.execute(f"CREATE OR REPLACE TEMP TABLE t_fips_abbr AS SELECT * FROM (VALUES {fips_values}) AS v(state_fips, state_abbr)")

    files_sql = "[" + ", ".join(_sql_str(p) for p in local_files) + "]"
    con.execute(
        f"""
        CREATE OR REPLACE TEMP TABLE t_storm_raw AS
        SELECT *
        FROM read_csv(
            {files_sql},
            header=true,
            all_varchar=true,
            quote='"',
            escape='"',
            strict_mode=false,
            null_padding=true,
            ignore_errors=true,
            parallel=false,
            union_by_name=true
        )
        WHERE NULLIF(TRIM(EVENT_ID), '') IS NOT NULL
        """
    )

    def _dmg_usd_expr(col: str) -> str:
        c = f"UPPER(TRIM(COALESCE({col}, '')))"
        return f"""
        CASE
            WHEN {c} = '' THEN NULL
            WHEN REGEXP_MATCHES({c}, '^[0-9]*\\.?[0-9]+\\s*[KMBHT]?$') THEN
                TRY_CAST(REGEXP_EXTRACT({c}, '^([0-9]*\\.?[0-9]+)', 1) AS DOUBLE) *
                CASE REGEXP_EXTRACT({c}, '([KMBHT])$', 1)
                    WHEN 'H' THEN 1e2
                    WHEN 'K' THEN 1e3
                    WHEN 'M' THEN 1e6
                    WHEN 'B' THEN 1e9
                    WHEN 'T' THEN 1e12
                    ELSE 1.0
                END
            WHEN {c} IN ('H', 'K', 'M', 'B', 'T') THEN NULL
            ELSE TRY_CAST(REPLACE(REPLACE({c}, '$', ''), ',', '') AS DOUBLE)
        END
        """

    sql = f"""
    WITH cleaned AS (
        SELECT
            TRIM(r.EVENT_ID) AS event_id,
            NULLIF(TRIM(r.EPISODE_ID), '') AS episode_id,
            TRY_CAST(TRIM(r.YEAR) AS INTEGER) AS year,
            NULLIF(TRIM(r.MONTH_NAME), '') AS month_name,
            NULLIF(UPPER(TRIM(r.STATE)), '') AS state,
            CASE
                WHEN TRY_CAST(TRIM(r.STATE_FIPS) AS INTEGER) IS NOT NULL
                THEN LPAD(CAST(TRY_CAST(TRIM(r.STATE_FIPS) AS INTEGER) AS VARCHAR), 2, '0')
                ELSE NULL
            END AS state_fips,
            NULLIF(UPPER(TRIM(r.CZ_TYPE)), '') AS cz_type,
            NULLIF(TRIM(r.CZ_NAME), '') AS cz_name,
            CASE
                WHEN UPPER(TRIM(r.CZ_TYPE)) = 'C'
                 AND TRY_CAST(TRIM(r.STATE_FIPS) AS INTEGER) BETWEEN 1 AND 78
                 AND TRY_CAST(TRIM(r.CZ_FIPS) AS INTEGER) BETWEEN 1 AND 999
                THEN LPAD(CAST(TRY_CAST(TRIM(r.STATE_FIPS) AS INTEGER) AS VARCHAR), 2, '0')
                  || LPAD(CAST(TRY_CAST(TRIM(r.CZ_FIPS) AS INTEGER) AS VARCHAR), 3, '0')
                ELSE NULL
            END AS county_fips,
            NULLIF(TRIM(r.EVENT_TYPE), '') AS event_type,
            CASE
                WHEN TRIM(r.EVENT_TYPE) IN ('Hail', 'Marine Hail')
                    THEN 'hail_roof_hvac'
                WHEN TRIM(r.EVENT_TYPE) IN (
                    'High Wind', 'Strong Wind', 'Thunderstorm Wind', 'Tornado',
                    'Hurricane', 'Hurricane (Typhoon)', 'Tropical Storm', 'Tropical Depression',
                    'Funnel Cloud', 'Dust Storm', 'Dust Devil', 'Waterspout',
                    'Marine High Wind', 'Marine Strong Wind', 'Marine Thunderstorm Wind',
                    'Marine Tropical Storm', 'Marine Tropical Depression', 'Marine Hurricane/Typhoon'
                )
                    THEN 'wind_tornado_hurricane'
                WHEN TRIM(r.EVENT_TYPE) IN (
                    'Winter Storm', 'Winter Weather', 'Heavy Snow', 'Ice Storm',
                    'Blizzard', 'Lake-Effect Snow', 'Sleet', 'Frost/Freeze',
                    'Freezing Fog', 'Avalanche'
                )
                    THEN 'winter_freeze_snow_ice'
                WHEN TRIM(r.EVENT_TYPE) IN (
                    'Flood', 'Flash Flood', 'Coastal Flood', 'Lakeshore Flood',
                    'Heavy Rain', 'Storm Surge/Tide', 'Debris Flow', 'Tsunami',
                    'Seiche', 'High Surf', 'Sneakerwave'
                )
                    THEN 'flood_water'
                WHEN TRIM(r.EVENT_TYPE) IN (
                    'Excessive Heat', 'Heat', 'Extreme Cold/Wind Chill',
                    'Cold/Wind Chill', 'Drought'
                )
                    THEN 'extreme_heat_cold'
                WHEN TRIM(r.EVENT_TYPE) IN (
                    'Lightning', 'Marine Lightning', 'Wildfire', 'Dense Smoke'
                )
                    THEN 'lightning_fire_power'
                ELSE 'other'
            END AS facility_hazard_category,
            CASE
                WHEN LENGTH(TRIM(COALESCE(r.BEGIN_YEARMONTH, ''))) = 6
                 AND TRY_CAST(TRIM(r.BEGIN_DAY) AS INTEGER) BETWEEN 1 AND 31
                THEN TRY_CAST(
                    SUBSTR(TRIM(r.BEGIN_YEARMONTH), 1, 4) || '-' ||
                    SUBSTR(TRIM(r.BEGIN_YEARMONTH), 5, 2) || '-' ||
                    LPAD(CAST(TRY_CAST(TRIM(r.BEGIN_DAY) AS INTEGER) AS VARCHAR), 2, '0')
                    AS DATE
                )
                ELSE NULL
            END AS begin_date,
            NULLIF(TRIM(r.BEGIN_DATE_TIME), '') AS begin_date_time,
            NULLIF(TRIM(r.END_DATE_TIME), '') AS end_date_time,
            NULLIF(TRIM(r.DAMAGE_PROPERTY), '') AS damage_property_raw,
            {_dmg_usd_expr('r.DAMAGE_PROPERTY')} AS damage_property_usd,
            {_dmg_usd_expr('r.DAMAGE_CROPS')} AS damage_crops_usd,
            TRY_CAST(TRIM(r.INJURIES_DIRECT) AS INTEGER) AS injuries_direct,
            TRY_CAST(TRIM(r.DEATHS_DIRECT) AS INTEGER) AS deaths_direct,
            TRY_CAST(TRIM(r.MAGNITUDE) AS DOUBLE) AS magnitude,
            NULLIF(TRIM(r.MAGNITUDE_TYPE), '') AS magnitude_type,
            TRY_CAST(TRIM(r.BEGIN_LAT) AS DOUBLE) AS begin_lat,
            TRY_CAST(TRIM(r.BEGIN_LON) AS DOUBLE) AS begin_lon,
            NULLIF(TRIM(r.EPISODE_NARRATIVE), '') AS episode_narrative,
            NULLIF(TRIM(r.EVENT_NARRATIVE), '') AS event_narrative
        FROM t_storm_raw r
        QUALIFY row_number() OVER (PARTITION BY TRIM(r.EVENT_ID) ORDER BY TRY_CAST(TRIM(r.YEAR) AS INTEGER) DESC NULLS LAST) = 1
    )
    SELECT
        c.event_id,
        c.episode_id,
        c.year,
        c.month_name,
        c.state,
        fa.state_abbr,
        c.state_fips,
        c.cz_type,
        c.cz_name,
        c.county_fips,
        c.event_type,
        c.facility_hazard_category,
        c.begin_date,
        c.begin_date_time,
        c.end_date_time,
        c.damage_property_raw,
        c.damage_property_usd,
        c.damage_crops_usd,
        c.injuries_direct,
        c.deaths_direct,
        c.magnitude,
        c.magnitude_type,
        c.begin_lat,
        c.begin_lon,
        c.episode_narrative,
        c.event_narrative,
        {_sql_str(wm)} AS ingested_at_utc
    FROM cleaned c
    LEFT JOIN t_fips_abbr fa ON fa.state_fips = c.state_fips
    ORDER BY c.year, c.state_fips NULLS LAST, c.county_fips NULLS LAST, c.event_id
    """

    uri = ACTIVE_BASE + DS_NOAA_STORM + "/"
    rows, idxs = publish_duckdb_query_to_lance(
        con,
        sql,
        uri,
        btree_cols=["event_id", "episode_id", "county_fips", "begin_date"],
        bitmap_cols=["year", "state", "state_abbr", "state_fips", "cz_type", "event_type", "facility_hazard_category"],
        stage_root=stage,
    )
    con.execute("DROP TABLE IF EXISTS t_storm_raw")
    shutil.rmtree(storm_dir, ignore_errors=True)
    return rows, idxs, f"{wm}:compile_{max_comp}"


def _ingest_noaa_nclimdiv(con, stage: str, wm: str) -> tuple[int, list[str], str]:
    """Download NOAA NCEI nClimDiv state & county monthly climate series, unpivot 2010-2026,
    and compute trailing 10-year monthly normals and anomalies in DuckDB SQL."""
    import requests

    clim_dir = os.path.join(stage, "noaa_nclimdiv")
    os.makedirs(clim_dir, exist_ok=True)
    resp = requests.get(NOAA_NCLIMDIV_DIR_URL, headers={"User-Agent": BROWSER_UA}, timeout=45)
    resp.raise_for_status()
    all_hrefs = re.findall(r'href=["\']([^"\']+)["\']', resp.text)

    resolved: list[tuple[str, str, str, str, str, float, str]] = []
    vintages: set[str] = set()
    for prefix, geo_level, mcode, mname, unit, min_valid in NCLIMDIV_SERIES_SPECS:
        candidates = sorted(h for h in all_hrefs if h.startswith(prefix) and not h.endswith(".txt"))
        if not candidates:
            raise RuntimeError(f"Missing nClimDiv file for prefix {prefix} at {NOAA_NCLIMDIV_DIR_URL}")
        chosen = candidates[-1]
        m_v = re.search(r"(\d{8})$", chosen)
        if m_v:
            vintages.add(m_v.group(1))
        resolved.append((prefix, geo_level, mcode, mname, unit, min_valid, chosen))

    def _dl_clim(spec: tuple[str, str, str, str, str, float, str]) -> tuple[str, str, str, str, float, str]:
        _prefix, geo_level, mcode, mname, unit, min_valid, fname = spec
        dest = os.path.join(clim_dir, f"{geo_level}_{mcode}.txt")
        download_to_file(NOAA_NCLIMDIV_DIR_URL + fname, dest, timeout=(20, 300))
        return geo_level, mcode, mname, unit, min_valid, dest

    with concurrent.futures.ThreadPoolExecutor(max_workers=6) as ex:
        downloaded = list(ex.map(_dl_clim, resolved))

    vintage_tag = max(vintages) if vintages else wm
    print(f"[noaa_climate] Downloaded {len(downloaded)} nClimDiv bulk files (vintage={vintage_tag})", flush=True)

    st_map_vals = ", ".join(
        f"({_sql_str(nc)}, {_sql_str(ab)}, {_sql_str(nm)}, {_sql_str(fp)})"
        for nc, ab, nm, fp in NCLIMDIV_STATE_ROWS
    )
    con.execute(
        f"""
        CREATE OR REPLACE TEMP TABLE t_nclimdiv_states AS
        SELECT * FROM (VALUES {st_map_vals}) AS v(nclimdiv_state_code, state, state_name, state_fips)
        """
    )

    # Parse fixed-width nClimDiv records >= year 2000 so 2010..2026 rows have full 10-year trailing history.
    wide_selects: list[str] = []
    for geo_level, mcode, mname, unit, min_valid, fpath in downloaded:
        if geo_level == "state":
            # Positions 1-3: 3-digit nClimDiv state code (001..050), 4: div '0', 5-6: element, 7-10: year, 11..94: 12 x 7-char values
            month_cols = ",\n                ".join(
                f"TRY_CAST(TRIM(SUBSTR(line, {11 + (m - 1) * 7}, 7)) AS DOUBLE) AS m{m}"
                for m in range(1, 13)
            )
            wide_selects.append(
                f"""
                SELECT
                    'state' AS geo_level,
                    SUBSTR(line, 2, 2) AS nclimdiv_state_code,
                    CAST(NULL AS VARCHAR) AS county_3d,
                    TRY_CAST(SUBSTR(line, 7, 4) AS INTEGER) AS year,
                    {_sql_str(mcode)} AS metric_code,
                    {_sql_str(mname)} AS metric_name,
                    {_sql_str(unit)} AS unit,
                    CAST({min_valid} AS DOUBLE) AS min_valid,
                    {month_cols}
                FROM read_csv(
                    {_sql_str(fpath)},
                    sep='\x1f',
                    quote='',
                    header=false,
                    columns={{'line': 'VARCHAR'}},
                    parallel=false
                )
                WHERE LENGTH(line) >= 88
                  AND SUBSTR(line, 1, 1) = '0'
                  AND SUBSTR(line, 4, 1) = '0'
                  AND TRY_CAST(SUBSTR(line, 2, 2) AS INTEGER) BETWEEN 1 AND 50
                  AND TRY_CAST(SUBSTR(line, 7, 4) AS INTEGER) BETWEEN 2000 AND 2026
                """
            )
        else:
            # Positions 1-2: 2-digit nClimDiv state code (01..50), 3-5: 3-digit county FIPS, 6-7: element, 8-11: year, 12..95: 12 x 7-char values
            month_cols = ",\n                ".join(
                f"TRY_CAST(TRIM(SUBSTR(line, {12 + (m - 1) * 7}, 7)) AS DOUBLE) AS m{m}"
                for m in range(1, 13)
            )
            wide_selects.append(
                f"""
                SELECT
                    'county' AS geo_level,
                    SUBSTR(line, 1, 2) AS nclimdiv_state_code,
                    SUBSTR(line, 3, 3) AS county_3d,
                    TRY_CAST(SUBSTR(line, 8, 4) AS INTEGER) AS year,
                    {_sql_str(mcode)} AS metric_code,
                    {_sql_str(mname)} AS metric_name,
                    {_sql_str(unit)} AS unit,
                    CAST({min_valid} AS DOUBLE) AS min_valid,
                    {month_cols}
                FROM read_csv(
                    {_sql_str(fpath)},
                    sep='\x1f',
                    quote='',
                    header=false,
                    columns={{'line': 'VARCHAR'}},
                    parallel=false
                )
                WHERE LENGTH(line) >= 89
                  AND TRY_CAST(SUBSTR(line, 1, 2) AS INTEGER) BETWEEN 1 AND 50
                  AND TRY_CAST(SUBSTR(line, 3, 3) AS INTEGER) BETWEEN 1 AND 999
                  AND TRY_CAST(SUBSTR(line, 8, 4) AS INTEGER) BETWEEN 2000 AND 2026
                """
            )

    union_wide_sql = "\nUNION ALL\n".join(wide_selects)
    con.execute(f"CREATE OR REPLACE TEMP TABLE t_clim_wide AS {union_wide_sql}")

    sql = f"""
    WITH unpivoted AS (
        UNPIVOT t_clim_wide
        ON m1, m2, m3, m4, m5, m6, m7, m8, m9, m10, m11, m12
        INTO NAME month_col VALUE raw_value
    ),
    mapped AS (
        SELECT
            u.geo_level,
            CASE
                WHEN u.geo_level = 'county' THEN sm.state_fips || u.county_3d
                ELSE sm.state_fips
            END AS geo_id,
            sm.state,
            sm.state_name,
            sm.state_fips,
            CASE
                WHEN u.geo_level = 'county' THEN sm.state_fips || u.county_3d
                ELSE NULL
            END AS county_fips,
            u.nclimdiv_state_code,
            u.year,
            CAST(SUBSTR(u.month_col, 2) AS INTEGER) AS month,
            u.metric_code,
            u.metric_name,
            u.unit,
            u.raw_value AS value
        FROM unpivoted u
        INNER JOIN t_nclimdiv_states sm
            ON sm.nclimdiv_state_code = u.nclimdiv_state_code
        WHERE u.raw_value IS NOT NULL
          AND u.raw_value >= u.min_valid
    ),
    windowed AS (
        SELECT
            m.*,
            AVG(m.value) OVER (
                PARTITION BY m.geo_level, m.geo_id, m.metric_code, m.month
                ORDER BY m.year
                RANGE BETWEEN 10 PRECEDING AND 1 PRECEDING
            ) AS normal_10yr_mean,
            STDDEV_SAMP(m.value) OVER (
                PARTITION BY m.geo_level, m.geo_id, m.metric_code, m.month
                ORDER BY m.year
                RANGE BETWEEN 10 PRECEDING AND 1 PRECEDING
            ) AS normal_10yr_stddev
        FROM mapped m
    )
    SELECT
        geo_level,
        geo_id,
        state,
        state_name,
        state_fips,
        county_fips,
        nclimdiv_state_code,
        year,
        month,
        CASE month
            WHEN 1 THEN 'JAN' WHEN 2 THEN 'FEB' WHEN 3 THEN 'MAR' WHEN 4 THEN 'APR'
            WHEN 5 THEN 'MAY' WHEN 6 THEN 'JUN' WHEN 7 THEN 'JUL' WHEN 8 THEN 'AUG'
            WHEN 9 THEN 'SEP' WHEN 10 THEN 'OCT' WHEN 11 THEN 'NOV' WHEN 12 THEN 'DEC'
        END AS month_abbr,
        TRY_CAST(
            CAST(year AS VARCHAR) || '-' || LPAD(CAST(month AS VARCHAR), 2, '0') || '-01'
            AS DATE
        ) AS period_date,
        metric_code,
        metric_name,
        unit,
        ROUND(value, 3) AS value,
        ROUND(normal_10yr_mean, 3) AS normal_10yr_mean,
        ROUND(normal_10yr_stddev, 3) AS normal_10yr_stddev,
        ROUND(value - normal_10yr_mean, 3) AS anomaly_vs_10yr_mean,
        CASE
            WHEN metric_code IN ('hdd', 'cdd', 'pcpn') AND ABS(normal_10yr_mean) >= 1.0
            THEN ROUND(100.0 * (value - normal_10yr_mean) / normal_10yr_mean, 2)
            ELSE NULL
        END AS anomaly_pct_vs_10yr_mean,
        CASE
            WHEN normal_10yr_stddev > 0.0001
            THEN ROUND((value - normal_10yr_mean) / normal_10yr_stddev, 3)
            ELSE NULL
        END AS anomaly_zscore_10yr,
        CASE
            WHEN metric_code = 'cdd' AND value >= 300.0
                 AND normal_10yr_stddev > 0.0001
                 AND ((value - normal_10yr_mean) / normal_10yr_stddev) >= 1.5
                THEN 'extreme_cooling_load'
            WHEN metric_code = 'hdd' AND value >= 500.0
                 AND normal_10yr_stddev > 0.0001
                 AND ((value - normal_10yr_mean) / normal_10yr_stddev) >= 1.5
                THEN 'extreme_heating_freeze_load'
            WHEN metric_code = 'tmax' AND value >= 90.0 AND (value - normal_10yr_mean) >= 3.0
                THEN 'severe_heat_extreme'
            WHEN metric_code = 'tmin' AND value <= 25.0 AND (value - normal_10yr_mean) <= -3.0
                THEN 'severe_freeze_extreme'
            WHEN metric_code = 'pcpn'
                 AND normal_10yr_stddev > 0.0001
                 AND ((value - normal_10yr_mean) / normal_10yr_stddev) >= 2.0
                THEN 'extreme_wet_precipitation'
            WHEN metric_code = 'pdsi' AND value <= -3.0
                THEN 'severe_drought'
            ELSE 'normal_range'
        END AS facility_stress_signal,
        {_sql_str(wm)} AS ingested_at_utc
    FROM windowed
    WHERE year BETWEEN 2010 AND 2026
    ORDER BY geo_level, state_fips, geo_id, metric_code, year, month
    """

    uri = ACTIVE_BASE + DS_NOAA_CLIMATE + "/"
    rows, idxs = publish_duckdb_query_to_lance(
        con,
        sql,
        uri,
        btree_cols=["geo_id", "county_fips", "period_date"],
        bitmap_cols=["geo_level", "state", "state_fips", "year", "month", "metric_code", "facility_stress_signal"],
        stage_root=stage,
    )
    con.execute("DROP TABLE IF EXISTS t_clim_wide")
    shutil.rmtree(clim_dir, ignore_errors=True)
    return rows, idxs, f"{wm}:nclimdiv_{vintage_tag}"


def _assert_parquet_magic(path: str, label: str) -> None:
    with open(path, "rb") as fh:
        head = fh.read(4)
    if head != b"PAR1":
        raise RuntimeError(f"{label} download is not valid Parquet (magic={head!r})")


def _ingest_openfema_commercial_flood_and_pa(con, stage: str, wm: str) -> tuple[int, list[str], str]:
    """Download OpenFEMA NfipClaimsV3.parquet and PublicAssistanceFundedProjectsDetails.parquet,
    filtering to commercial, non-profit, multi-unit NFIP flood claims and Category E/F public facility repairs."""
    fema_dir = os.path.join(stage, "openfema")
    os.makedirs(fema_dir, exist_ok=True)
    nfip_pq = os.path.join(fema_dir, "NfipClaimsV3.parquet")
    pa_pq = os.path.join(fema_dir, "PublicAssistanceFundedProjectsDetails.parquet")
    pa_csv = os.path.join(fema_dir, "PublicAssistanceFundedProjectsDetails.csv")

    print(f"[openfema] Downloading {OPENFEMA_NFIP_CLAIMS_PARQUET_URL}", flush=True)
    curl_download_to_file(OPENFEMA_NFIP_CLAIMS_PARQUET_URL, nfip_pq, timeout=600)
    _assert_parquet_magic(nfip_pq, "NfipClaimsV3.parquet")

    pa_source_expr = ""
    try:
        print(f"[openfema] Downloading {OPENFEMA_PA_PROJECTS_PARQUET_URL}", flush=True)
        curl_download_to_file(OPENFEMA_PA_PROJECTS_PARQUET_URL, pa_pq, timeout=600)
        _assert_parquet_magic(pa_pq, "PublicAssistanceFundedProjectsDetails.parquet")
        pa_source_expr = f"read_parquet({_sql_str(pa_pq)})"
    except Exception as exc:  # noqa: BLE001
        print(f"WARN [openfema] PA parquet fallback to CSV due to: {exc}", flush=True)
        curl_download_to_file(OPENFEMA_PA_PROJECTS_CSV_URL, pa_csv, timeout=600)
        pa_source_expr = (
            f"read_csv({_sql_str(pa_csv)}, header=true, all_varchar=true, "
            "strict_mode=false, null_padding=true, ignore_errors=true, parallel=false)"
        )

    sql = f"""
    WITH nfip_filtered AS (
        SELECT
            'nfip_commercial_flood_claim' AS record_source,
            'nfip:' || TRIM(CAST(id AS VARCHAR)) AS record_uid,
            NULLIF(UPPER(TRIM(CAST(state AS VARCHAR))), '') AS state,
            NULLIF(TRIM(CAST(countyCode AS VARCHAR)), '') AS county_code,
            CASE
                WHEN REGEXP_MATCHES(TRIM(COALESCE(CAST(countyCode AS VARCHAR), '')), '^[0-9]{{4,5}}$')
                THEN LPAD(TRIM(CAST(countyCode AS VARCHAR)), 5, '0')
                ELSE NULL
            END AS county_fips,
            NULLIF(TRIM(CAST(reportedZipCode AS VARCHAR)), '') AS zip,
            NULLIF(TRIM(CAST(censusGeoid AS VARCHAR)), '') AS census_geoid,
            NULLIF(TRIM(CAST(reportedCity AS VARCHAR)), '') AS locality_name,
            TRY_CAST(yearOfLoss AS INTEGER) AS year_of_loss,
            TRY_CAST(SUBSTR(TRIM(CAST(dateOfLoss AS VARCHAR)), 1, 10) AS DATE) AS date_of_loss,
            TRY_CAST(occupancyType AS INTEGER) AS occupancy_type,
            CASE
                WHEN TRY_CAST(occupancyType AS INTEGER) IN (4, 6, 17, 18, 19)
                  OR COALESCE(TRY_CAST(smallBusinessIndicatorBuilding AS BOOLEAN), FALSE)
                    THEN 'commercial_non_residential'
                WHEN COALESCE(TRY_CAST(nonProfitIndicator AS BOOLEAN), FALSE)
                  OR COALESCE(TRY_CAST(houseWorship AS BOOLEAN), FALSE)
                  OR COALESCE(TRY_CAST(stateOwnedIndicator AS BOOLEAN), FALSE)
                    THEN 'institutional_non_profit_public'
                WHEN TRY_CAST(occupancyType AS INTEGER) IN (3, 13, 15)
                    THEN 'multifamily_5plus_or_condo_assoc'
                WHEN TRY_CAST(occupancyType AS INTEGER) IN (2, 12)
                    THEN 'multifamily_2_to_4_unit'
                WHEN COALESCE(TRY_CAST(agricultureStructureIndicator AS BOOLEAN), FALSE)
                    THEN 'agricultural_structure'
                ELSE 'other_non_sfr'
            END AS facility_occupancy_category,
            COALESCE(TRY_CAST(primaryResidenceIndicator AS BOOLEAN), FALSE) AS primary_residence_indicator,
            COALESCE(TRY_CAST(nonProfitIndicator AS BOOLEAN), FALSE) AS non_profit_indicator,
            COALESCE(TRY_CAST(smallBusinessIndicatorBuilding AS BOOLEAN), FALSE) AS small_business_indicator,
            TRY_CAST(numberOfUnits AS INTEGER) AS number_of_units,
            TRY_CAST(numberOfFloorsInTheInsuredBuilding AS INTEGER) AS number_of_floors,
            COALESCE(
                NULLIF(TRIM(CAST(floodZoneCurrent AS VARCHAR)), ''),
                NULLIF(TRIM(CAST(ratedFloodZone AS VARCHAR)), '')
            ) AS flood_zone,
            NULLIF(TRIM(CAST(floodEvent AS VARCHAR)), '') AS event_or_incident_name,
            CAST(NULL AS INTEGER) AS disaster_number,
            CAST(NULL AS VARCHAR) AS damage_category_code,
            CAST(NULL AS VARCHAR) AS damage_category_description,
            CAST(NULL AS VARCHAR) AS pa_application_title,
            CAST(NULL AS VARCHAR) AS pa_applicant_id,
            CAST(NULL AS VARCHAR) AS pa_project_size,
            CAST(NULL AS VARCHAR) AS pa_project_status,
            TRY_CAST(waterDepth AS DOUBLE) AS water_depth_ft,
            TRY_CAST(buildingDamageAmount AS DOUBLE) AS building_damage_amount,
            TRY_CAST(amountPaidOnBuildingClaim AS DOUBLE) AS amount_paid_on_building_claim,
            TRY_CAST(amountPaidOnContentsClaim AS DOUBLE) AS amount_paid_on_contents_claim,
            TRY_CAST(amountPaidOnIncreasedCostOfComplianceClaim AS DOUBLE) AS amount_paid_on_icc_claim,
            TRY_CAST(totalBuildingInsuranceCoverage AS DOUBLE) AS total_building_insurance_coverage,
            TRY_CAST(totalContentsInsuranceCoverage AS DOUBLE) AS total_contents_insurance_coverage,
            TRY_CAST(buildingReplacementCost AS DOUBLE) AS building_replacement_cost,
            CAST(NULL AS DOUBLE) AS pa_project_amount,
            CAST(NULL AS DOUBLE) AS pa_federal_share_obligated,
            CAST(NULL AS DOUBLE) AS pa_total_obligated,
            CAST(NULL AS DOUBLE) AS pa_mitigation_amount,
            COALESCE(TRY_CAST(buildingDamageAmount AS DOUBLE), 0.0)
                + COALESCE(TRY_CAST(contentsDamageAmount AS DOUBLE), 0.0) AS total_reported_damage_or_project_usd,
            COALESCE(TRY_CAST(amountPaidOnBuildingClaim AS DOUBLE), 0.0)
                + COALESCE(TRY_CAST(amountPaidOnContentsClaim AS DOUBLE), 0.0)
                + COALESCE(TRY_CAST(amountPaidOnIncreasedCostOfComplianceClaim AS DOUBLE), 0.0) AS total_claim_paid_or_obligated_usd,
            TRY_CAST(latitude AS DOUBLE) AS latitude,
            TRY_CAST(longitude AS DOUBLE) AS longitude
        FROM read_parquet({_sql_str(nfip_pq)})
        WHERE TRY_CAST(occupancyType AS INTEGER) IN (2, 3, 4, 6, 12, 13, 15, 17, 18, 19)
           OR COALESCE(TRY_CAST(nonProfitIndicator AS BOOLEAN), FALSE)
           OR COALESCE(TRY_CAST(smallBusinessIndicatorBuilding AS BOOLEAN), FALSE)
           OR COALESCE(TRY_CAST(houseWorship AS BOOLEAN), FALSE)
           OR COALESCE(TRY_CAST(stateOwnedIndicator AS BOOLEAN), FALSE)
           OR COALESCE(TRY_CAST(agricultureStructureIndicator AS BOOLEAN), FALSE)
        QUALIFY row_number() OVER (PARTITION BY TRIM(CAST(id AS VARCHAR)) ORDER BY asOfDate DESC NULLS LAST) = 1
    ),
    pa_filtered AS (
        SELECT
            'fema_pa_facility_project' AS record_source,
            'pa:' || COALESCE(
                NULLIF(TRIM(CAST(hash AS VARCHAR)), ''),
                TRIM(CAST(disasterNumber AS VARCHAR)) || '-' || TRIM(CAST(pwNumber AS VARCHAR)) || '-' || TRIM(CAST(gmProjectId AS VARCHAR))
            ) AS record_uid,
            NULLIF(UPPER(TRIM(CAST(stateAbbreviation AS VARCHAR))), '') AS state,
            NULLIF(TRIM(CAST(countyCode AS VARCHAR)), '') AS county_code,
            CASE
                WHEN TRY_CAST(TRIM(CAST(stateNumberCode AS VARCHAR)) AS INTEGER) BETWEEN 1 AND 78
                 AND TRY_CAST(TRIM(CAST(countyCode AS VARCHAR)) AS INTEGER) BETWEEN 1 AND 999
                THEN LPAD(CAST(TRY_CAST(TRIM(CAST(stateNumberCode AS VARCHAR)) AS INTEGER) AS VARCHAR), 2, '0')
                  || LPAD(CAST(TRY_CAST(TRIM(CAST(countyCode AS VARCHAR)) AS INTEGER) AS VARCHAR), 3, '0')
                ELSE NULL
            END AS county_fips,
            CAST(NULL AS VARCHAR) AS zip,
            CAST(NULL AS VARCHAR) AS census_geoid,
            NULLIF(TRIM(CAST(county AS VARCHAR)), '') AS locality_name,
            CAST(EXTRACT(YEAR FROM TRY_CAST(SUBSTR(TRIM(CAST(declarationDate AS VARCHAR)), 1, 10) AS DATE)) AS INTEGER) AS year_of_loss,
            TRY_CAST(SUBSTR(TRIM(CAST(declarationDate AS VARCHAR)), 1, 10) AS DATE) AS date_of_loss,
            CAST(NULL AS INTEGER) AS occupancy_type,
            CASE
                WHEN UPPER(TRIM(CAST(damageCategoryCode AS VARCHAR))) = 'E' THEN 'public_buildings_and_equipment'
                WHEN UPPER(TRIM(CAST(damageCategoryCode AS VARCHAR))) = 'F' THEN 'public_utilities_infrastructure'
                ELSE 'public_facility_other'
            END AS facility_occupancy_category,
            FALSE AS primary_residence_indicator,
            CAST(NULL AS BOOLEAN) AS non_profit_indicator,
            FALSE AS small_business_indicator,
            CAST(NULL AS INTEGER) AS number_of_units,
            CAST(NULL AS INTEGER) AS number_of_floors,
            CAST(NULL AS VARCHAR) AS flood_zone,
            NULLIF(TRIM(CAST(incidentType AS VARCHAR)), '') AS event_or_incident_name,
            TRY_CAST(disasterNumber AS INTEGER) AS disaster_number,
            NULLIF(UPPER(TRIM(CAST(damageCategoryCode AS VARCHAR))), '') AS damage_category_code,
            NULLIF(TRIM(CAST(damageCategoryDescrip AS VARCHAR)), '') AS damage_category_description,
            NULLIF(TRIM(CAST(applicationTitle AS VARCHAR)), '') AS pa_application_title,
            NULLIF(TRIM(CAST(applicantId AS VARCHAR)), '') AS pa_applicant_id,
            NULLIF(TRIM(CAST(projectSize AS VARCHAR)), '') AS pa_project_size,
            NULLIF(TRIM(CAST(projectStatus AS VARCHAR)), '') AS pa_project_status,
            CAST(NULL AS DOUBLE) AS water_depth_ft,
            TRY_CAST(projectAmount AS DOUBLE) AS building_damage_amount,
            CAST(NULL AS DOUBLE) AS amount_paid_on_building_claim,
            CAST(NULL AS DOUBLE) AS amount_paid_on_contents_claim,
            CAST(NULL AS DOUBLE) AS amount_paid_on_icc_claim,
            CAST(NULL AS DOUBLE) AS total_building_insurance_coverage,
            CAST(NULL AS DOUBLE) AS total_contents_insurance_coverage,
            CAST(NULL AS DOUBLE) AS building_replacement_cost,
            TRY_CAST(projectAmount AS DOUBLE) AS pa_project_amount,
            TRY_CAST(federalShareObligated AS DOUBLE) AS pa_federal_share_obligated,
            TRY_CAST(totalObligated AS DOUBLE) AS pa_total_obligated,
            TRY_CAST(mitigationAmount AS DOUBLE) AS pa_mitigation_amount,
            COALESCE(TRY_CAST(projectAmount AS DOUBLE), 0.0) AS total_reported_damage_or_project_usd,
            COALESCE(TRY_CAST(totalObligated AS DOUBLE), TRY_CAST(federalShareObligated AS DOUBLE), 0.0) AS total_claim_paid_or_obligated_usd,
            CAST(NULL AS DOUBLE) AS latitude,
            CAST(NULL AS DOUBLE) AS longitude
        FROM {pa_source_expr}
        WHERE UPPER(TRIM(CAST(damageCategoryCode AS VARCHAR))) IN ('E', 'F')
        QUALIFY row_number() OVER (
            PARTITION BY COALESCE(
                NULLIF(TRIM(CAST(hash AS VARCHAR)), ''),
                TRIM(CAST(disasterNumber AS VARCHAR)) || '-' || TRIM(CAST(pwNumber AS VARCHAR)) || '-' || TRIM(CAST(gmProjectId AS VARCHAR))
            )
            ORDER BY lastRefresh DESC NULLS LAST
        ) = 1
    )
    SELECT
        u.*,
        {_sql_str(wm)} AS ingested_at_utc
    FROM (
        SELECT * FROM nfip_filtered
        UNION ALL
        SELECT * FROM pa_filtered
    ) u
    ORDER BY u.record_source, u.state NULLS LAST, u.county_fips NULLS LAST, u.year_of_loss DESC NULLS LAST, u.record_uid
    """

    uri = ACTIVE_BASE + DS_OPENFEMA + "/"
    rows, idxs = publish_duckdb_query_to_lance(
        con,
        sql,
        uri,
        btree_cols=["record_uid", "county_fips", "zip", "date_of_loss", "disaster_number"],
        bitmap_cols=[
            "record_source",
            "state",
            "year_of_loss",
            "facility_occupancy_category",
            "damage_category_code",
            "flood_zone",
        ],
        stage_root=stage,
    )
    shutil.rmtree(fema_dir, ignore_errors=True)
    return rows, idxs, wm


def _fetch_bls_series_metadata() -> dict[str, tuple[str, str]]:
    """Fetch official BLS PPI series titles & base dates from download.bls.gov (stripping TSV header whitespace)."""
    import requests

    wanted = {sid for sid, *_rest in COST_INDEX_SERIES}
    meta: dict[str, tuple[str, str]] = {}
    hdrs = {"User-Agent": BLS_API_UA}
    for url in (BLS_PC_SERIES_URL, BLS_WP_SERIES_URL):
        try:
            r = requests.get(url, headers=hdrs, timeout=30)
            if r.status_code != 200:
                print(f"  WARN [cost_indices] BLS metadata {url} HTTP {r.status_code}; using fallback titles", flush=True)
                continue
            rdr = csv.DictReader(io.StringIO(r.text), delimiter="\t")
            if rdr.fieldnames:
                rdr.fieldnames = [h.strip() for h in rdr.fieldnames]
            for row in rdr:
                sid = (row.get("series_id") or "").strip()
                if sid in wanted:
                    title = (row.get("series_title") or "").strip()
                    bdate = (row.get("base_date") or "").strip()
                    if title:
                        meta[sid] = (title, bdate)
        except Exception as exc:  # noqa: BLE001
            print(f"  WARN [cost_indices] BLS metadata fetch skipped for {url}: {exc}", flush=True)
    return meta


def _ingest_cost_indices(con, stage: str, wm: str) -> tuple[int, list[str], str]:
    """Pull 20 verified official BLS PPI (pc/ & wp/) monthly commercial insurance, facility equipment,
    and janitorial cost series (2010-present) and compute YoY and cumulative post-2020 % changes in DuckDB SQL."""
    cost_dir = os.path.join(stage, "cost_indices")
    os.makedirs(cost_dir, exist_ok=True)
    bls_meta = _fetch_bls_series_metadata()
    wanted_sids = {sid for sid, *_rest in COST_INDEX_SERIES}
    hdrs = {"User-Agent": BLS_API_UA}

    def _dl_bls_tsv(idx_url: tuple[int, str]) -> str:
        idx, url = idx_url
        dest = os.path.join(cost_dir, f"bls_{idx:02d}_{os.path.basename(url)}.tsv")
        download_to_file(url, dest, headers=hdrs, timeout=(15, 120))
        return dest

    with concurrent.futures.ThreadPoolExecutor(max_workers=5) as ex:
        tsv_paths = list(ex.map(_dl_bls_tsv, enumerate(BLS_PPI_DATA_URLS)))

    # Strip BLS TSV header & cell whitespace into a uniform staging CSV for DuckDB SQL transformation.
    staged_csv = os.path.join(cost_dir, "bls_staged_obs.csv")
    seen_sids: set[str] = set()
    staged_rows = 0
    with open(staged_csv, "w", encoding="utf-8", newline="") as out_fh:
        writer = csv.writer(out_fh)
        writer.writerow(["series_id", "year_raw", "period_raw", "value_raw"])
        for tpath in tsv_paths:
            with open(tpath, encoding="utf-8", errors="replace", newline="") as in_fh:
                rdr = csv.DictReader(in_fh, delimiter="\t")
                if rdr.fieldnames:
                    rdr.fieldnames = [h.strip() for h in rdr.fieldnames]
                for row in rdr:
                    sid = (row.get("series_id") or "").strip()
                    if sid not in wanted_sids:
                        continue
                    seen_sids.add(sid)
                    writer.writerow(
                        [
                            sid,
                            (row.get("year") or "").strip(),
                            (row.get("period") or "").strip(),
                            (row.get("value") or "").strip(),
                        ]
                    )
                    staged_rows += 1

    print(
        f"[cost_indices] Extracted {staged_rows:,} raw BLS observations across "
        f"{len(seen_sids)}/{len(wanted_sids)} series from {len(tsv_paths)} official BLS PPI bulk TSVs",
        flush=True,
    )
    if len(seen_sids) < 12:
        raise RuntimeError(f"Expected >=12 BLS PPI series, found {len(seen_sids)}: {sorted(seen_sids)}")

    meta_values: list[str] = []
    for sid, cat, survey, fallback_title, fallback_base in COST_INDEX_SERIES:
        official_title, official_base = bls_meta.get(sid, ("", ""))
        title = official_title or fallback_title
        base_date = official_base or fallback_base
        meta_values.append(
            f"({_sql_str(sid)}, {_sql_str(cat)}, {_sql_str(survey)}, {_sql_str(title)}, {_sql_str(base_date)})"
        )

    con.execute(
        f"""
        CREATE OR REPLACE TEMP TABLE t_cost_meta AS
        SELECT * FROM (VALUES {", ".join(meta_values)})
        AS v(series_id, cost_category, source_survey, series_title, base_period)
        """
    )
    con.execute(
        f"""
        CREATE OR REPLACE TEMP TABLE t_cost_obs AS
        SELECT
            TRIM(series_id) AS series_id,
            TRY_CAST(
                TRIM(year_raw) || '-' || SUBSTR(UPPER(TRIM(period_raw)), 2, 2) || '-01'
                AS DATE
            ) AS period_date,
            TRY_CAST(NULLIF(NULLIF(TRIM(value_raw), ''), '-') AS DOUBLE) AS index_value
        FROM read_csv(
            {_sql_str(staged_csv)},
            header=true,
            all_varchar=true,
            parallel=false
        )
        WHERE REGEXP_MATCHES(UPPER(TRIM(period_raw)), '^M(0[1-9]|1[0-2])$')
          AND TRY_CAST(TRIM(year_raw) AS INTEGER) >= 2008
          AND TRY_CAST(NULLIF(NULLIF(TRIM(value_raw), ''), '-') AS DOUBLE) IS NOT NULL
        """
    )

    max_dt_row = con.execute("SELECT CAST(MAX(period_date) AS VARCHAR) FROM t_cost_obs").fetchone()
    max_obs_date = (max_dt_row[0] if max_dt_row and max_dt_row[0] else wm)

    sql = f"""
    WITH dedup AS (
        SELECT
            series_id,
            period_date,
            index_value
        FROM t_cost_obs
        QUALIFY row_number() OVER (PARTITION BY series_id, period_date ORDER BY index_value DESC) = 1
    ),
    base_2020 AS (
        SELECT
            series_id,
            COALESCE(
                MAX(index_value) FILTER (WHERE period_date = DATE '2020-01-01'),
                AVG(index_value) FILTER (WHERE EXTRACT(YEAR FROM period_date) = 2020)
            ) AS base_2020_value
        FROM dedup
        GROUP BY series_id
    )
    SELECT
        cur.series_id,
        m.series_title,
        m.cost_category,
        m.source_survey,
        m.base_period,
        cur.period_date,
        CAST(EXTRACT(YEAR FROM cur.period_date) AS INTEGER) AS year,
        CAST(EXTRACT(MONTH FROM cur.period_date) AS INTEGER) AS month,
        STRFTIME(cur.period_date, '%Y-%m') AS period_ym,
        ROUND(cur.index_value, 4) AS index_value,
        ROUND(prev1.index_value, 4) AS prior_month_value,
        ROUND(prev12.index_value, 4) AS prior_year_value,
        ROUND(b20.base_2020_value, 4) AS base_2020_jan_value,
        CASE
            WHEN prev1.index_value > 0
            THEN ROUND(100.0 * (cur.index_value - prev1.index_value) / prev1.index_value, 3)
            ELSE NULL
        END AS mom_pct_change,
        CASE
            WHEN prev12.index_value > 0
            THEN ROUND(100.0 * (cur.index_value - prev12.index_value) / prev12.index_value, 3)
            ELSE NULL
        END AS yoy_pct_change,
        CASE
            WHEN b20.base_2020_value > 0
            THEN ROUND(100.0 * (cur.index_value - b20.base_2020_value) / b20.base_2020_value, 3)
            ELSE NULL
        END AS cumulative_change_since_2020_pct,
        {_sql_str(wm)} AS ingested_at_utc
    FROM dedup cur
    INNER JOIN t_cost_meta m
        ON m.series_id = cur.series_id
    LEFT JOIN dedup prev1
        ON prev1.series_id = cur.series_id
       AND prev1.period_date = CAST(cur.period_date - INTERVAL 1 MONTH AS DATE)
    LEFT JOIN dedup prev12
        ON prev12.series_id = cur.series_id
       AND prev12.period_date = CAST(cur.period_date - INTERVAL 12 MONTH AS DATE)
    LEFT JOIN base_2020 b20
        ON b20.series_id = cur.series_id
    WHERE cur.period_date >= DATE '2010-01-01'
    ORDER BY m.cost_category, cur.series_id, cur.period_date
    """

    uri = ACTIVE_BASE + DS_COST_INDICES + "/"
    rows, idxs = publish_duckdb_query_to_lance(
        con,
        sql,
        uri,
        btree_cols=["series_id", "period_date", "period_ym"],
        bitmap_cols=["cost_category", "source_survey", "year"],
        stage_root=stage,
    )
    con.execute("DROP TABLE IF EXISTS t_cost_obs")
    shutil.rmtree(cost_dir, ignore_errors=True)
    return rows, idxs, f"{wm}:max_period_{max_obs_date}"


@app.function(
    secrets=MODAL_SECRETS,
    cpu=8,
    memory=32768,
    ephemeral_disk=524288,
    timeout=5400,
    retries=0,
)
def ingest_all(trigger_callback_url: str | None = None, only: str = "") -> dict[str, Any]:
    """Ingest all 4 facility physical risk, climate anomaly, disaster damage, and insurance/equipment cost marts."""
    import duckdb

    wanted = {x.strip().lower() for x in only.split(",") if x.strip()}

    def _want(*aliases: str) -> bool:
        return not wanted or any(a.lower() in wanted for a in aliases)

    stage = tempfile.mkdtemp(prefix="facility_risk_ins_")
    wm = utc_watermark()
    con = duckdb.connect(":memory:")
    con.execute("PRAGMA threads=8;")
    con.execute(f"PRAGMA temp_directory={_sql_str(stage)};")

    results: dict[str, int] = {}
    indices_by_ds: dict[str, list[str]] = {}
    watermarks_by_ds: dict[str, str] = {}
    errors: dict[str, str] = {}
    payload: dict[str, Any] = {"status": "error", "feed": FEED, "rows": 0, "datasets": results, "errors": errors}

    jobs = [
        (DS_NOAA_STORM, ("noaa_storm", DS_NOAA_STORM), _ingest_noaa_storm_events),
        (DS_NOAA_CLIMATE, ("noaa_climate", DS_NOAA_CLIMATE), _ingest_noaa_nclimdiv),
        (DS_OPENFEMA, ("openfema", DS_OPENFEMA), _ingest_openfema_commercial_flood_and_pa),
        (DS_COST_INDICES, ("cost_indices", DS_COST_INDICES), _ingest_cost_indices),
    ]

    try:
        for ds_name, aliases, runner in jobs:
            if not _want(*aliases):
                continue
            uri = ACTIVE_BASE + ds_name + "/"
            rid = ledger_start(LEDGER_TABLE, FEED, ds_name, uri)
            try:
                rows, idxs, ds_wm = runner(con, stage, wm)
                if rows <= 0:
                    raise RuntimeError(f"{ds_name} produced 0 rows")
                results[ds_name] = rows
                indices_by_ds[ds_name] = idxs
                watermarks_by_ds[ds_name] = ds_wm
                ledger_finish(
                    LEDGER_TABLE,
                    rid,
                    feed=FEED,
                    dataset=ds_name,
                    dataset_uri=uri,
                    status="success",
                    rows_written=rows,
                    indices_built=idxs,
                    watermark=ds_wm,
                )
            except Exception as exc:  # noqa: BLE001
                err_s = f"{type(exc).__name__}: {exc}"
                errors[ds_name] = err_s
                print(f"ERROR [{ds_name}]: {err_s}", flush=True)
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
                    error=err_s,
                )

        status = "error" if errors else "success"
        payload = {
            "status": status,
            "feed": FEED,
            "rows": sum(results.values()),
            "datasets": results,
            "indices": indices_by_ds,
            "watermarks": watermarks_by_ds,
            "errors": errors,
        }
        if errors:
            raise RuntimeError(f"{FEED} ingestion errors: {errors}")
        return payload
    finally:
        post_trigger_callback(trigger_callback_url, payload)
        con.close()
        shutil.rmtree(stage, ignore_errors=True)
