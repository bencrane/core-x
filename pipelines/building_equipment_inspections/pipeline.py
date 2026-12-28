"""Building mechanical equipment, statutory safety inspections, facade/scaffold
compliance, and multi-metro commercial MEP permits -> Gen-3 R2 Lance v2.1.

Modal app: ``building-equipment-inspections-pipelines``
Ops ledger: ``ops.building_equipment_inspections_runs`` (feed: ``building_equipment_inspections``)

Datasets published under ``s3://data-sink/active/``:
  1. ``tx_tdlr_boilers_and_elevators``
  2. ``nyc_building_mechanical_equipment``
  3. ``exterior_facade_and_scaffold_inspections``
  4. ``metro_commercial_mep_permits``
"""

from __future__ import annotations

import concurrent.futures
import os
import re
import shutil
import tempfile
import time
import urllib.parse

import modal

from core.name_norm import name_norm
from pipelines._shared.public_ingest_common import (
    ACTIVE_BASE,
    BROWSER_UA,
    MODAL_SECRETS,
    build_ingest_image,
    download_socrata_soda_parallel_csv,
    ledger_finish,
    ledger_start,
    post_trigger_callback,
    publish_duckdb_query_to_lance,
    utc_watermark,
)

FEED = "building_equipment_inspections"
LEDGER_TABLE = "building_equipment_inspections_runs"

ALL_DATASETS = (
    "tx_tdlr_boilers_and_elevators",
    "nyc_building_mechanical_equipment",
    "exterior_facade_and_scaffold_inspections",
    "metro_commercial_mep_permits",
)

image = build_ingest_image(local_packages=("pipelines.building_equipment_inspections",))
app = modal.App("building-equipment-inspections-pipelines", image=image)


# ---------------------------------------------------------------------------
# DuckDB SQL & CSV Helpers
# ---------------------------------------------------------------------------


def _trim_null(col_expr: str) -> str:
    return f"NULLIF(TRIM(CAST({col_expr} AS VARCHAR)), '')"


def _zip5_sql(col_expr: str) -> str:
    return f"NULLIF(regexp_extract(COALESCE(TRIM(CAST({col_expr} AS VARCHAR)), ''), '([0-9]{{5}})', 1), '')"


def _iso_date_sql(col_expr: str) -> str:
    s = f"NULLIF(TRIM(CAST({col_expr} AS VARCHAR)), '')"
    return f"""
    CAST(
        COALESCE(
            TRY_CAST(SUBSTR({s}, 1, 10) AS DATE),
            CAST(TRY_STRPTIME(SPLIT_PART({s}, ' ', 1), '%m/%d/%Y') AS DATE),
            CAST(TRY_STRPTIME({s}, '%Y%m%d') AS DATE)
        ) AS VARCHAR
    )
    """


def _nyc_borough_sql(boro_expr: str, bin_or_bbl_expr: str = "NULL") -> str:
    b = f"UPPER(COALESCE(TRIM(CAST({boro_expr} AS VARCHAR)), ''))"
    d = f"SUBSTR(COALESCE(TRIM(CAST({bin_or_bbl_expr} AS VARCHAR)), ''), 1, 1)"
    return f"""
    CASE
        WHEN {b} IN ('1', 'MANHATTAN', 'MN', 'NEW YORK') THEN 'Manhattan'
        WHEN {b} IN ('2', 'BRONX', 'BX') THEN 'Bronx'
        WHEN {b} IN ('3', 'BROOKLYN', 'BK', 'KINGS') THEN 'Brooklyn'
        WHEN {b} IN ('4', 'QUEENS', 'QN') THEN 'Queens'
        WHEN {b} IN ('5', 'STATEN ISLAND', 'SI', 'RICHMOND') THEN 'Staten Island'
        WHEN {d} = '1' THEN 'Manhattan'
        WHEN {d} = '2' THEN 'Bronx'
        WHEN {d} = '3' THEN 'Brooklyn'
        WHEN {d} = '4' THEN 'Queens'
        WHEN {d} = '5' THEN 'Staten Island'
        ELSE NULLIF(TRIM(CAST({boro_expr} AS VARCHAR)), '')
    END
    """


def _nyc_bbl_sql(boro_expr: str, block_expr: str, lot_expr: str, raw_bbl_expr: str = "NULL") -> str:
    b = f"UPPER(COALESCE(TRIM(CAST({boro_expr} AS VARCHAR)), ''))"
    boro_code = f"""
    CASE
        WHEN {b} IN ('1', 'MANHATTAN', 'MN', 'NEW YORK') THEN '1'
        WHEN {b} IN ('2', 'BRONX', 'BX') THEN '2'
        WHEN {b} IN ('3', 'BROOKLYN', 'BK', 'KINGS') THEN '3'
        WHEN {b} IN ('4', 'QUEENS', 'QN') THEN 'Queens_4'
        WHEN {b} IN ('5', 'STATEN ISLAND', 'SI', 'RICHMOND') THEN '5'
        ELSE NULL
    END
    """.replace("'Queens_4'", "'4'")
    clean_raw = f"NULLIF(regexp_replace(SPLIT_PART(COALESCE(TRIM(CAST({raw_bbl_expr} AS VARCHAR)), ''), '.', 1), '[^0-9]', '', 'g'), '')"
    return f"""
    CASE
        WHEN LENGTH({clean_raw}) = 10 THEN {clean_raw}
        WHEN ({boro_code}) IS NOT NULL
             AND TRY_CAST(TRIM(CAST({block_expr} AS VARCHAR)) AS INTEGER) > 0
             AND TRY_CAST(TRIM(CAST({lot_expr} AS VARCHAR)) AS INTEGER) >= 0
        THEN ({boro_code})
             || LPAD(CAST(TRY_CAST(TRIM(CAST({block_expr} AS VARCHAR)) AS INTEGER) AS VARCHAR), 5, '0')
             || LPAD(CAST(TRY_CAST(TRIM(CAST({lot_expr} AS VARCHAR)) AS INTEGER) AS VARCHAR), 4, '0')
        ELSE NULL
    END
    """


def _load_csv_utf8(con, csv_path: str, table_name: str) -> list[str]:
    con.execute(
        f"""
        CREATE OR REPLACE TEMP TABLE {table_name} AS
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
            parallel=false,
            sample_size=-1
        )
        """
    )
    return [r[0] for r in con.execute(f"DESCRIBE {table_name}").fetchall()]


# ---------------------------------------------------------------------------
# 1. Texas TDLR Statewide Boilers & Elevators
# ---------------------------------------------------------------------------


def _download_tdlr_elevator_csv(dest_utf8: str) -> int:
    import requests

    url = "https://www.tdlr.texas.gov/ElevatorSearch/Elevator/ExportCsv"
    hdrs = {"User-Agent": BROWSER_UA}
    last_exc: Exception | None = None
    for attempt in range(3):
        try:
            with requests.get(url, headers=hdrs, stream=True, timeout=(30, 360)) as resp:
                resp.raise_for_status()
                n_lines = 0
                with open(dest_utf8, "w", encoding="utf-8", newline="\n") as out_fh:
                    for raw_line in resp.iter_lines():
                        if not raw_line:
                            continue
                        out_fh.write(raw_line.decode("latin-1", errors="replace") + "\n")
                        n_lines += 1
                if n_lines <= 1:
                    raise RuntimeError(f"TDLR Elevator ExportCsv returned {n_lines} lines")
                print(f"[tx_tdlr] elevator CSV downloaded: {n_lines - 1:,} rows", flush=True)
                return n_lines - 1
        except Exception as exc:  # noqa: BLE001
            last_exc = exc
            print(f"WARN [tx_tdlr] elevator CSV retry {attempt + 1}/3: {exc}", flush=True)
            time.sleep(4 * (attempt + 1))
    raise RuntimeError(f"TDLR elevator download failed: {last_exc}")


def _download_tdlr_boiler_csv(dest_utf8: str, *, include_inactive: bool) -> int:
    import requests

    base = "https://www.tdlr.texas.gov/boilerdata/"
    search_url = urllib.parse.urljoin(base, "SearchResultsListBrowse.asp?from=search")
    last_exc: Exception | None = None

    for attempt in range(3):
        try:
            sess = requests.Session()
            sess.headers.update({"User-Agent": BROWSER_UA})
            sess.get(base, timeout=30).raise_for_status()

            form = {
                "tx_blr_no": "",
                "national_bd_no": "",
                "insp_org": "All",
                "exp_dt": "",
                "Manufacturer": "",
                "loc_name": "",
                "owner_name": "",
                "loc_addr": "",
                "owner_addr": "",
                "loc_city": "",
                "loc_county": "",
                "owner_zip": "",
                "loc_zip": "",
                "B1": "Search",
            }
            if include_inactive:
                form["includeInactive"] = "on"

            r_search = sess.post(search_url, data=form, timeout=90)
            r_search.raise_for_status()
            m_cnt = re.search(r"DownloadDirection\.asp\?rsCount=(\d+)", r_search.text, flags=re.IGNORECASE)
            if not m_cnt:
                raise RuntimeError("Could not locate DownloadDirection.asp?rsCount=... on TDLR Boiler search response")
            rs_count = int(m_cnt.group(1))

            dl_page_url = urllib.parse.urljoin(base, f"DownloadResults.asp?rsCount={rs_count}")
            r_dl = sess.get(dl_page_url, timeout=240)
            r_dl.raise_for_status()

            m_csv = re.search(r'href=["\']([^"\']*Boiler_\d+\.csv)["\']', r_dl.text, flags=re.IGNORECASE)
            if m_csv:
                csv_url = urllib.parse.urljoin(dl_page_url, m_csv.group(1))
                n_lines = 0
                with sess.get(csv_url, stream=True, timeout=(30, 360)) as rc:
                    rc.raise_for_status()
                    with open(dest_utf8, "w", encoding="utf-8", newline="\n") as out_fh:
                        for raw_line in rc.iter_lines():
                            if not raw_line:
                                continue
                            out_fh.write(raw_line.decode("latin-1", errors="replace") + "\n")
                            n_lines += 1
            else:
                # Direct CSV payload for smaller result sets
                lines = [ln for ln in r_dl.content.splitlines() if ln.strip()]
                n_lines = len(lines)
                with open(dest_utf8, "w", encoding="utf-8", newline="\n") as out_fh:
                    for raw_line in lines:
                        out_fh.write(raw_line.decode("latin-1", errors="replace") + "\n")

            if n_lines <= 1:
                raise RuntimeError(f"TDLR Boiler CSV empty (n_lines={n_lines}, expected~{rs_count})")
            tag = "all" if include_inactive else "active"
            print(f"[tx_tdlr] boiler ({tag}) CSV downloaded: {n_lines - 1:,} rows (reported {rs_count:,})", flush=True)
            return n_lines - 1
        except Exception as exc:  # noqa: BLE001
            last_exc = exc
            print(f"WARN [tx_tdlr] boiler (inactive={include_inactive}) retry {attempt + 1}/3: {exc}", flush=True)
            time.sleep(5 * (attempt + 1))
    raise RuntimeError(f"TDLR boiler download failed (inactive={include_inactive}): {last_exc}")


def _build_tx_tdlr_boilers_and_elevators(con, stage_root: str, wm: str) -> dict:
    ds_name = "tx_tdlr_boilers_and_elevators"
    uri = ACTIVE_BASE + ds_name + "/"
    rid = ledger_start(LEDGER_TABLE, FEED, ds_name, uri)
    ds_stage = tempfile.mkdtemp(prefix="tx_tdlr_", dir=stage_root)

    elev_csv = os.path.join(ds_stage, "tdlr_elevators.csv")
    boiler_all_csv = os.path.join(ds_stage, "tdlr_boilers_all.csv")
    boiler_act_csv = os.path.join(ds_stage, "tdlr_boilers_active.csv")
    socrata_lic_csv = os.path.join(ds_stage, "tdlr_socrata_licenses.csv")

    source_counts: dict[str, str] = {}
    union_parts: list[str] = []

    try:
        # Parallel download of TDLR Elevators, TDLR All Boilers, TDLR Active Boilers, and data.texas.gov TDLR Licenses
        with concurrent.futures.ThreadPoolExecutor(max_workers=4) as ex:
            fut_elev = ex.submit(_download_tdlr_elevator_csv, elev_csv)
            fut_blr_all = ex.submit(_download_tdlr_boiler_csv, boiler_all_csv, include_inactive=True)
            fut_blr_act = ex.submit(_download_tdlr_boiler_csv, boiler_act_csv, include_inactive=False)
            fut_lic = ex.submit(
                download_socrata_soda_parallel_csv,
                "data.texas.gov",
                "7358-krk7",
                socrata_lic_csv,
                page_size=50_000,
                workers=2,
                where="upper(license_type) like '%BOIL%' OR upper(license_type) like '%ELEV%'",
            )

            # Socrata TDLR Boiler/Elevator license lookup (optional enrichment)
            has_lic_lookup = False
            try:
                lic_rows, _ = fut_lic.result()
                source_counts["socrata_tdlr_licenses_7358_krk7"] = str(lic_rows)
                if lic_rows > 0 and os.path.getsize(socrata_lic_csv) > 0:
                    _load_csv_utf8(con, socrata_lic_csv, "t_tx_lic_raw")
                    con.execute(
                        f"""
                        CREATE OR REPLACE TEMP TABLE t_tx_lic_lookup AS
                        SELECT
                            norm_name,
                            ANY_VALUE(lic_no) AS tdlr_license_number
                        FROM (
                            SELECT
                                {name_norm("COALESCE(NULLIF(TRIM(business_name), ''), NULLIF(TRIM(owner_name), ''))")} AS norm_name,
                                NULLIF(TRIM(license_number), '') AS lic_no
                            FROM t_tx_lic_raw
                            WHERE license_type IN (
                                'Elevator Responsible Party',
                                'Elevator Contractor',
                                'Boiler Authorized Inspection Agency'
                            )
                        )
                        WHERE norm_name IS NOT NULL AND norm_name <> '' AND lic_no IS NOT NULL
                        GROUP BY norm_name
                        """
                    )
                    has_lic_lookup = True
            except Exception as exc:  # noqa: BLE001
                print(f"WARN [tx_tdlr] Socrata license lookup failed: {exc}", flush=True)
                source_counts["socrata_tdlr_licenses_7358_krk7"] = f"ERR:{type(exc).__name__}"

            if not has_lic_lookup:
                con.execute(
                    "CREATE OR REPLACE TEMP TABLE t_tx_lic_lookup (norm_name VARCHAR, tdlr_license_number VARCHAR)"
                )

            # Active boilers lookup
            has_act_set = False
            try:
                n_act = fut_blr_act.result()
                source_counts["tdlr_boilers_active"] = str(n_act)
                _load_csv_utf8(con, boiler_act_csv, "t_tx_blr_act_raw")
                con.execute(
                    """
                    CREATE OR REPLACE TEMP TABLE t_tx_blr_active_ids AS
                    SELECT DISTINCT
                        COALESCE(NULLIF(TRIM(tx_boiler), ''), '') || '|' ||
                        COALESCE(NULLIF(TRIM(nat_bd), ''), '') || '|' ||
                        COALESCE(NULLIF(TRIM(serial_no), ''), '') AS active_key
                    FROM t_tx_blr_act_raw
                    """
                )
                has_act_set = True
            except Exception as exc:  # noqa: BLE001
                print(f"WARN [tx_tdlr] active boiler set failed: {exc}", flush=True)
                source_counts["tdlr_boilers_active"] = f"ERR:{type(exc).__name__}"
                con.execute("CREATE OR REPLACE TEMP TABLE t_tx_blr_active_ids (active_key VARCHAR)")

            # All statewide boilers
            try:
                n_blr = fut_blr_all.result()
                source_counts["tdlr_boilers_all"] = str(n_blr)
                _load_csv_utf8(con, boiler_all_csv, "t_tx_blr_raw")
                yr_expr = (
                    "CASE WHEN TRY_CAST(TRIM(year_built) AS INTEGER) BETWEEN 1850 AND 2027 "
                    "THEN TRY_CAST(TRIM(year_built) AS INTEGER) ELSE NULL END"
                )
                exp_iso = _iso_date_sql("exp_date")
                insp_iso = _iso_date_sql("last_insp_date")
                owner_clean = _trim_null("owner_name")
                norm_owner = name_norm(owner_clean)
                con.execute(
                    f"""
                    CREATE OR REPLACE TEMP TABLE p_tx_boilers AS
                    WITH base AS (
                        SELECT
                            {_trim_null("tx_boiler")} AS blr_id,
                            {_trim_null("nat_bd")} AS nat_bd_id,
                            {_trim_null("serial_no")} AS serial_id,
                            {_trim_null("manufacturer")} AS manufacturer,
                            {yr_expr} AS install_year,
                            {_trim_null('"interval"')} AS insp_interval,
                            {_trim_null("blr_type")} AS blr_type,
                            {_trim_null("blr_use")} AS blr_use,
                            {_trim_null("feul_desc")} AS fuel_desc,
                            {_trim_null("btu_input")} AS btu_input,
                            {_trim_null("stamped_mawp")} AS stamped_mawp,
                            {_trim_null("loc_name")} AS facility_name,
                            NULLIF(TRIM(CONCAT_WS(' ', {_trim_null("loc_addr1")}, NULLIF({_trim_null("loc_addr2")}, '0'))), '') AS address,
                            UPPER({_trim_null("loc_city")}) AS city,
                            UPPER({_trim_null("loc_county")}) AS county,
                            {_zip5_sql("loc_zip")} AS postal_code,
                            {owner_clean} AS owner_name,
                            {norm_owner} AS normalized_owner_name,
                            {_trim_null("insp_org")} AS insp_org,
                            {insp_iso} AS last_inspection_date,
                            {exp_iso} AS expiration_date,
                            COALESCE(NULLIF(TRIM(tx_boiler), ''), '') || '|' ||
                            COALESCE(NULLIF(TRIM(nat_bd), ''), '') || '|' ||
                            COALESCE(NULLIF(TRIM(serial_no), ''), '') AS active_key
                        FROM t_tx_blr_raw
                    )
                    SELECT
                        'tx_boiler:' || CASE
                            WHEN b.blr_id IS NOT NULL AND UPPER(b.blr_id) <> 'W'
                                 AND count(*) OVER (PARTITION BY b.blr_id) = 1
                            THEN b.blr_id
                            ELSE COALESCE(b.blr_id, 'NA') || ':' || SUBSTR(md5(
                                COALESCE(b.blr_id, '') || '|' || COALESCE(b.nat_bd_id, '') || '|' ||
                                COALESCE(b.serial_id, '') || '|' || COALESCE(b.facility_name, '') || '|' ||
                                COALESCE(b.address, '') || '|' || CAST(row_number() OVER () AS VARCHAR)
                            ), 1, 12)
                        END AS equipment_uid,
                        'boiler' AS equipment_type,
                        NULLIF(TRIM(CONCAT_WS(' - ', b.blr_type, b.blr_use)), '') AS equipment_subtype,
                        b.blr_id AS equipment_id,
                        b.nat_bd_id AS secondary_device_id,
                        b.serial_id AS building_or_serial_id,
                        b.facility_name,
                        b.address,
                        b.city,
                        b.county,
                        'TX' AS state,
                        b.postal_code,
                        b.install_year AS install_or_manufacture_year,
                        CASE
                            WHEN b.install_year IS NOT NULL
                            THEN GREATEST(0, CAST(EXTRACT(YEAR FROM current_date) AS INTEGER) - b.install_year)
                            ELSE NULL
                        END AS equipment_age_years,
                        b.manufacturer,
                        b.fuel_desc AS drive_or_fuel_type,
                        NULLIF(TRIM(CONCAT_WS(' | ',
                            CASE WHEN b.btu_input IS NOT NULL AND b.btu_input <> '0' THEN 'BTU:' || b.btu_input END,
                            CASE WHEN b.stamped_mawp IS NOT NULL AND b.stamped_mawp <> '0' THEN 'MAWP_PSI:' || b.stamped_mawp END
                        )), '') AS floors_or_capacity,
                        CASE
                            WHEN {("a.active_key IS NOT NULL" if has_act_set else "FALSE")} THEN
                                CASE
                                    WHEN TRY_CAST(b.expiration_date AS DATE) < current_date THEN 'active_expired_cert'
                                    ELSE 'active'
                                END
                            WHEN TRY_CAST(b.expiration_date AS DATE) >= current_date THEN 'active'
                            ELSE 'inactive'
                        END AS status,
                        b.last_inspection_date,
                        b.expiration_date,
                        CASE
                            WHEN b.insp_interval = '1' THEN 'annual'
                            WHEN b.insp_interval = '2' THEN 'biennial'
                            WHEN b.insp_interval = '3' THEN 'triennial'
                            ELSE b.insp_interval
                        END AS inspection_interval_or_5yr_date,
                        b.owner_name,
                        b.normalized_owner_name,
                        b.insp_org AS operator_or_inspection_org,
                        lic.tdlr_license_number,
                        'https://www.tdlr.texas.gov/boilerdata/' AS source_url,
                        now() AS ingested_at_utc
                    FROM base b
                    LEFT JOIN t_tx_blr_active_ids a ON b.active_key = a.active_key
                    LEFT JOIN t_tx_lic_lookup lic ON b.normalized_owner_name = lic.norm_name
                    """
                )
                union_parts.append("SELECT * FROM p_tx_boilers")
            except Exception as exc:  # noqa: BLE001
                print(f"WARN [tx_tdlr] boilers processing failed: {exc}", flush=True)
                source_counts["tdlr_boilers_all"] = f"ERR:{type(exc).__name__}"

            # Statewide elevators
            try:
                n_elev = fut_elev.result()
                source_counts["tdlr_elevators"] = str(n_elev)
                _load_csv_utf8(con, elev_csv, "t_tx_elev_raw")
                yr_e = (
                    "CASE WHEN TRY_CAST(TRIM(yearinstalled) AS INTEGER) BETWEEN 1850 AND 2027 "
                    "THEN TRY_CAST(TRIM(yearinstalled) AS INTEGER) ELSE NULL END"
                )
                owner_e = _trim_null("ownername")
                norm_owner_e = name_norm(owner_e)
                exp_e = _iso_date_sql("expiration")
                insp_e = _iso_date_sql("mostrecentinspection")
                five_yr_e = _iso_date_sql("elevator5year")
                con.execute(
                    f"""
                    CREATE OR REPLACE TEMP TABLE p_tx_elevators AS
                    WITH base AS (
                        SELECT
                            {_trim_null("elevatornumber")} AS elev_id,
                            {_trim_null("sublicensenumber")} AS decal_no,
                            {_trim_null("licensenumber")} AS building_elbi_no,
                            NULLIF(TRIM(CONCAT_WS(' - ', {_trim_null("buildingname")}, {_trim_null("buildingname2")})), '') AS facility_name,
                            NULLIF(TRIM(CONCAT_WS(' ', {_trim_null("buildingaddress")}, {_trim_null("buildingaddress2")})), '') AS address,
                            UPPER({_trim_null("buildingcity")}) AS city,
                            UPPER({_trim_null("buildingcounty")}) AS county,
                            COALESCE(UPPER({_trim_null("buildingstate")}), 'TX') AS state,
                            {_zip5_sql("buildingzip")} AS postal_code,
                            {yr_e} AS install_year,
                            {_trim_null("equipmenttype")} AS equip_sub,
                            {_trim_null("drivetype")} AS drive_type,
                            {_trim_null("floors")} AS floors,
                            {insp_e} AS last_inspection_date,
                            {exp_e} AS expiration_date,
                            {five_yr_e} AS five_yr_date,
                            {owner_e} AS owner_name,
                            {norm_owner_e} AS normalized_owner_name,
                            {_trim_null("contactname")} AS contact_name,
                            CAST(row_number() OVER () AS VARCHAR) AS rn
                        FROM t_tx_elev_raw
                    ),
                    projected AS (
                        SELECT
                            'tx_elevator:' || COALESCE(e.decal_no, e.elev_id, 'NA') || ':' || COALESCE(e.elev_id, e.rn) AS equipment_uid,
                            'elevator' AS equipment_type,
                            NULLIF(TRIM(CONCAT_WS(' - ', e.equip_sub, e.drive_type)), '') AS equipment_subtype,
                            COALESCE(e.decal_no, e.elev_id) AS equipment_id,
                            e.elev_id AS secondary_device_id,
                            e.building_elbi_no AS building_or_serial_id,
                            e.facility_name,
                            e.address,
                            e.city,
                            e.county,
                            e.state,
                            e.postal_code,
                            e.install_year AS install_or_manufacture_year,
                            CASE
                                WHEN e.install_year IS NOT NULL
                                THEN GREATEST(0, CAST(EXTRACT(YEAR FROM current_date) AS INTEGER) - e.install_year)
                                ELSE NULL
                            END AS equipment_age_years,
                            NULL::VARCHAR AS manufacturer,
                            e.drive_type AS drive_or_fuel_type,
                            CASE WHEN e.floors IS NOT NULL THEN 'FLOORS:' || e.floors ELSE NULL END AS floors_or_capacity,
                            CASE
                                WHEN TRY_CAST(e.expiration_date AS DATE) >= current_date THEN 'active'
                                WHEN TRY_CAST(e.expiration_date AS DATE) < current_date THEN 'expired'
                                ELSE 'registered'
                            END AS status,
                            e.last_inspection_date,
                            e.expiration_date,
                            e.five_yr_date AS inspection_interval_or_5yr_date,
                            e.owner_name,
                            e.normalized_owner_name,
                            e.contact_name AS operator_or_inspection_org,
                            lic.tdlr_license_number,
                            'https://www.tdlr.texas.gov/ElevatorSearch/Elevator/ExportCsv' AS source_url,
                            now() AS ingested_at_utc
                        FROM base e
                        LEFT JOIN t_tx_lic_lookup lic ON e.normalized_owner_name = lic.norm_name
                    )
                    SELECT * FROM projected
                    QUALIFY row_number() OVER (
                        PARTITION BY equipment_uid
                        ORDER BY last_inspection_date DESC NULLS LAST
                    ) = 1
                    """
                )
                union_parts.append("SELECT * FROM p_tx_elevators")
            except Exception as exc:  # noqa: BLE001
                print(f"WARN [tx_tdlr] elevators processing failed: {exc}", flush=True)
                source_counts["tdlr_elevators"] = f"ERR:{type(exc).__name__}"

        if len(union_parts) < 2:
            raise RuntimeError(f"tx_tdlr_boilers_and_elevators requires both boilers and elevators; got {source_counts}")

        rows, idxs = publish_duckdb_query_to_lance(
            con,
            " UNION ALL ".join(union_parts),
            uri,
            btree_cols=[
                "equipment_uid",
                "equipment_id",
                "postal_code",
                "city",
                "normalized_owner_name",
                "install_or_manufacture_year",
                "manufacturer",
                "last_inspection_date",
                "expiration_date",
            ],
            bitmap_cols=["equipment_type", "status", "county"],
            stage_root=ds_stage,
        )
        wm_str = f"{wm} sources={source_counts}"
        ledger_finish(
            LEDGER_TABLE,
            rid,
            feed=FEED,
            dataset=ds_name,
            dataset_uri=uri,
            status="success",
            rows_written=rows,
            indices_built=idxs,
            watermark=wm_str[:500],
        )
        return {"dataset": ds_name, "uri": uri, "rows": rows, "indices": idxs, "sources": source_counts}
    except Exception as exc:
        err_msg = f"{type(exc).__name__}: {exc}"
        ledger_finish(
            LEDGER_TABLE,
            rid,
            feed=FEED,
            dataset=ds_name,
            dataset_uri=uri,
            status="failed",
            rows_written=0,
            indices_built=[],
            watermark=wm,
            error=err_msg,
        )
        raise
    finally:
        for t in (
            "t_tx_lic_raw",
            "t_tx_lic_lookup",
            "t_tx_blr_act_raw",
            "t_tx_blr_active_ids",
            "t_tx_blr_raw",
            "p_tx_boilers",
            "t_tx_elev_raw",
            "p_tx_elevators",
        ):
            con.execute(f"DROP TABLE IF EXISTS {t}")
        shutil.rmtree(ds_stage, ignore_errors=True)


# ---------------------------------------------------------------------------
# 2. NYC Statutory Building Mechanical Equipment (Elevators, Boilers, Cooling Towers)
# ---------------------------------------------------------------------------


def _build_nyc_building_mechanical_equipment(con, stage_root: str, wm: str) -> dict:
    ds_name = "nyc_building_mechanical_equipment"
    uri = ACTIVE_BASE + ds_name + "/"
    rid = ledger_start(LEDGER_TABLE, FEED, ds_name, uri)
    ds_stage = tempfile.mkdtemp(prefix="nyc_mech_", dir=stage_root)
    source_counts: dict[str, str] = {}
    union_parts: list[str] = []

    views = {
        "elev_comp": ("e5aq-a4j2", None),
        "elev_dev": ("juyv-2jek", None),
        "boiler": ("52dp-yji6", None),
        "ct_reg": ("y4fw-iqfr", None),
        "ct_insp": ("f9wb-g8mb", None),
        "safety_viol": ("855j-jady", "device_type in ('Boiler','Elevators')"),
    }

    try:
        paths: dict[str, str] = {}
        for key, (vid, wh) in views.items():
            cp = os.path.join(ds_stage, f"{key}_{vid}.csv")
            try:
                nr, _ = download_socrata_soda_parallel_csv(
                    "data.cityofnewyork.us",
                    vid,
                    cp,
                    page_size=100_000,
                    workers=6,
                    where=wh,
                )
                source_counts[f"{key}:{vid}"] = str(nr)
                if nr > 0 and os.path.getsize(cp) > 0:
                    paths[key] = cp
            except Exception as exc:  # noqa: BLE001
                print(f"WARN [nyc_mech] {key} ({vid}) download failed: {exc}", flush=True)
                source_counts[f"{key}:{vid}"] = f"ERR:{type(exc).__name__}"

        # Load safety violations to enrich BIN->address/BBL and open violation counts
        if "safety_viol" in paths:
            _load_csv_utf8(con, paths["safety_viol"], "t_nyc_viol")
            con.execute(
                f"""
                CREATE OR REPLACE TEMP TABLE t_nyc_viol_by_bin AS
                SELECT
                    NULLIF(TRIM(bin), '') AS bin,
                    ANY_VALUE({_nyc_bbl_sql("borough", "block", "lot", "bbl")}) AS bbl,
                    ANY_VALUE({_nyc_borough_sql("borough", "bin")}) AS borough,
                    ANY_VALUE(NULLIF(TRIM(CONCAT_WS(' ', NULLIF(TRIM(house_number), ''), NULLIF(TRIM(street), ''))), '')) AS address,
                    ANY_VALUE({_zip5_sql("zip")}) AS postal_code,
                    COUNT(*) FILTER (WHERE UPPER(COALESCE(device_type, '')) = 'BOILER' AND UPPER(COALESCE(violation_status, '')) NOT LIKE '%DISMISS%' AND UPPER(COALESCE(violation_status, '')) NOT LIKE '%RESOLV%' AND UPPER(COALESCE(violation_status, '')) NOT LIKE '%PAID%') AS open_boiler_viols,
                    COUNT(*) FILTER (WHERE UPPER(COALESCE(device_type, '')) LIKE 'ELEV%' AND UPPER(COALESCE(violation_status, '')) NOT LIKE '%DISMISS%' AND UPPER(COALESCE(violation_status, '')) NOT LIKE '%RESOLV%' AND UPPER(COALESCE(violation_status, '')) NOT LIKE '%PAID%') AS open_elev_viols
                FROM t_nyc_viol
                WHERE NULLIF(TRIM(bin), '') IS NOT NULL
                GROUP BY 1
                """
            )
            con.execute("DROP TABLE IF EXISTS t_nyc_viol")
        else:
            con.execute(
                """
                CREATE OR REPLACE TEMP TABLE t_nyc_viol_by_bin (
                    bin VARCHAR, bbl VARCHAR, borough VARCHAR, address VARCHAR,
                    postal_code VARCHAR, open_boiler_viols BIGINT, open_elev_viols BIGINT
                )
                """
            )

        # A. Elevators: Compliance (e5aq-a4j2) enriched with Device Details (juyv-2jek) + Device-only rows
        has_dev = "elev_dev" in paths
        if has_dev:
            _load_csv_utf8(con, paths["elev_dev"], "t_nyc_elev_dev_raw")
            con.execute(
                f"""
                CREATE OR REPLACE TEMP TABLE t_nyc_elev_dev AS
                SELECT
                    COALESCE({_trim_null("device_id")}, {_trim_null("bis_nyc_device_id")}) AS dev_key,
                    {_trim_null("job_filing_number")} AS job_filing_number,
                    {_trim_null("device_status")} AS dev_status,
                    {_trim_null("elevator_type")} AS elevator_type,
                    {_trim_null("elevator_sub_type")} AS elevator_sub_type,
                    {_trim_null("physical_address")} AS physical_address,
                    COALESCE({_trim_null("elevator_manufacturer")}, {_trim_null("machine_manufacturer")}, {_trim_null("controller_manufacturer")}) AS manufacturer,
                    {_trim_null("number_of_stops")} AS number_of_stops,
                    {_trim_null("elevator_capacity_lbs")} AS capacity_lbs,
                    {_trim_null("elevator_speed_fpm")} AS speed_fpm
                FROM t_nyc_elev_dev_raw
                WHERE COALESCE({_trim_null("device_id")}, {_trim_null("bis_nyc_device_id")}) IS NOT NULL
                QUALIFY row_number() OVER (
                    PARTITION BY COALESCE({_trim_null("device_id")}, {_trim_null("bis_nyc_device_id")})
                    ORDER BY job_filing_number DESC NULLS LAST
                ) = 1
                """
            )
            con.execute("DROP TABLE IF EXISTS t_nyc_elev_dev_raw")
        else:
            con.execute(
                """
                CREATE OR REPLACE TEMP TABLE t_nyc_elev_dev (
                    dev_key VARCHAR, job_filing_number VARCHAR, dev_status VARCHAR,
                    elevator_type VARCHAR, elevator_sub_type VARCHAR, physical_address VARCHAR,
                    manufacturer VARCHAR, number_of_stops VARCHAR, capacity_lbs VARCHAR, speed_fpm VARCHAR
                )
                """
            )

        if "elev_comp" in paths:
            _load_csv_utf8(con, paths["elev_comp"], "t_nyc_elev_comp")
            con.execute(
                f"""
                CREATE OR REPLACE TEMP TABLE p_nyc_elevators AS
                SELECT * FROM (
                    SELECT
                        'nyc_elevator:' || COALESCE({_trim_null("c.device_number")}, CAST(row_number() OVER () AS VARCHAR)) AS record_uid,
                        'elevator' AS equipment_category,
                        'elevator_compliance' AS record_subtype,
                        'e5aq-a4j2' AS source_view_id,
                        {_trim_null("c.device_number")} AS device_id,
                        {_trim_null("c.bin")} AS bin,
                        COALESCE({_nyc_bbl_sql("c.borough", "c.block", "c.lot", "c.bbl")}, v.bbl) AS bbl,
                        COALESCE({_nyc_borough_sql("c.borough", "c.bin")}, v.borough) AS borough,
                        COALESCE(
                            NULLIF(TRIM(CONCAT_WS(' ', {_trim_null("c.house_number")}, {_trim_null("c.street_name")})), ''),
                            d.physical_address,
                            v.address
                        ) AS address,
                        COALESCE({_zip5_sql("c.zip_code")}, v.postal_code) AS postal_code,
                        COALESCE({_trim_null("c.device_status")}, d.dev_status) AS device_status,
                        NULLIF(TRIM(CONCAT_WS(' | ',
                            COALESCE({_trim_null("c.equipment_type")}, d.elevator_type, {_trim_null("c.device_type")}),
                            d.manufacturer
                        )), '') AS equipment_subtype_or_make,
                        NULLIF(TRIM(CONCAT_WS(' | ',
                            CASE WHEN d.number_of_stops IS NOT NULL THEN 'STOPS:' || d.number_of_stops END,
                            CASE WHEN d.capacity_lbs IS NOT NULL THEN 'CAP_LBS:' || d.capacity_lbs END,
                            CASE WHEN d.speed_fpm IS NOT NULL THEN 'FPM:' || d.speed_fpm END
                        )), '') AS equipment_model_or_spec,
                        (COALESCE(v.open_elev_viols, 0) > 0) AS has_defect_or_violation,
                        CASE
                            WHEN COALESCE(v.open_elev_viols, 0) > 0
                            THEN 'OPEN_DOB_ELEVATOR_VIOLATIONS:' || CAST(v.open_elev_viols AS VARCHAR)
                            ELSE NULL
                        END AS defect_or_violation_summary,
                        CAST(COALESCE(v.open_elev_viols, 0) AS INTEGER) AS open_safety_violation_count,
                        COALESCE({_iso_date_sql("c.periodic_latest_inspection")}, {_iso_date_sql("c.cat1_latest_report_filed")}) AS inspection_date,
                        {_iso_date_sql("c.cat5_latest_report_filed")} AS secondary_inspection_or_reg_date,
                        NULL::VARCHAR AS owner_name,
                        d.job_filing_number AS filing_or_maintenance_entity,
                        NULL::VARCHAR AS filing_license_number,
                        now() AS ingested_at_utc
                    FROM t_nyc_elev_comp c
                    LEFT JOIN t_nyc_elev_dev d ON {_trim_null("c.device_number")} = d.dev_key
                    LEFT JOIN t_nyc_viol_by_bin v ON {_trim_null("c.bin")} = v.bin
                ) sub
                QUALIFY row_number() OVER (
                    PARTITION BY record_uid
                    ORDER BY inspection_date DESC NULLS LAST
                ) = 1
                """
            )
            union_parts.append("SELECT * FROM p_nyc_elevators")

            if has_dev:
                con.execute(
                    """
                    CREATE OR REPLACE TEMP TABLE p_nyc_elevators_dev_only AS
                    SELECT
                        'nyc_elevator_build:' || d.dev_key AS record_uid,
                        'elevator' AS equipment_category,
                        'elevator_device_detail' AS record_subtype,
                        'juyv-2jek' AS source_view_id,
                        d.dev_key AS device_id,
                        NULL::VARCHAR AS bin,
                        NULL::VARCHAR AS bbl,
                        CASE
                            WHEN SUBSTR(d.dev_key, 1, 1) = '1' THEN 'Manhattan'
                            WHEN SUBSTR(d.dev_key, 1, 1) = '2' THEN 'Bronx'
                            WHEN SUBSTR(d.dev_key, 1, 1) = '3' THEN 'Brooklyn'
                            WHEN SUBSTR(d.dev_key, 1, 1) = '4' THEN 'Queens'
                            WHEN SUBSTR(d.dev_key, 1, 1) = '5' THEN 'Staten Island'
                            ELSE NULL
                        END AS borough,
                        d.physical_address AS address,
                        NULL::VARCHAR AS postal_code,
                        d.dev_status AS device_status,
                        NULLIF(TRIM(CONCAT_WS(' | ', d.elevator_type, d.manufacturer)), '') AS equipment_subtype_or_make,
                        NULLIF(TRIM(CONCAT_WS(' | ',
                            CASE WHEN d.number_of_stops IS NOT NULL THEN 'STOPS:' || d.number_of_stops END,
                            CASE WHEN d.capacity_lbs IS NOT NULL THEN 'CAP_LBS:' || d.capacity_lbs END,
                            CASE WHEN d.speed_fpm IS NOT NULL THEN 'FPM:' || d.speed_fpm END
                        )), '') AS equipment_model_or_spec,
                        FALSE AS has_defect_or_violation,
                        NULL::VARCHAR AS defect_or_violation_summary,
                        0 AS open_safety_violation_count,
                        NULL::VARCHAR AS inspection_date,
                        NULL::VARCHAR AS secondary_inspection_or_reg_date,
                        NULL::VARCHAR AS owner_name,
                        d.job_filing_number AS filing_or_maintenance_entity,
                        NULL::VARCHAR AS filing_license_number,
                        now() AS ingested_at_utc
                    FROM t_nyc_elev_dev d
                    LEFT JOIN t_nyc_elev_comp c ON d.dev_key = NULLIF(TRIM(c.device_number), '')
                    WHERE c.device_number IS NULL
                    """
                )
                union_parts.append("SELECT * FROM p_nyc_elevators_dev_only")

        # Build BIN address lookup combining compliance elevators + cooling towers + violations for Boiler BIN enrichment
        if "ct_reg" in paths:
            _load_csv_utf8(con, paths["ct_reg"], "t_nyc_ct_reg")
        else:
            con.execute(
                """
                CREATE OR REPLACE TEMP TABLE t_nyc_ct_reg (
                    bin VARCHAR, system_id VARCHAR, date_registered VARCHAR, number VARCHAR,
                    street VARCHAR, borough VARCHAR, zip VARCHAR, sampledates VARCHAR,
                    activeequipment VARCHAR, bbl VARCHAR
                )
                """
            )

        con.execute(
            f"""
            CREATE OR REPLACE TEMP TABLE t_nyc_bin_geo AS
            SELECT
                bin,
                ANY_VALUE(bbl) FILTER (WHERE bbl IS NOT NULL) AS bbl,
                ANY_VALUE(borough) FILTER (WHERE borough IS NOT NULL) AS borough,
                ANY_VALUE(address) FILTER (WHERE address IS NOT NULL) AS address,
                ANY_VALUE(postal_code) FILTER (WHERE postal_code IS NOT NULL) AS postal_code
            FROM (
                SELECT bin, bbl, borough, address, postal_code FROM t_nyc_viol_by_bin
                UNION ALL
                SELECT
                    {_trim_null("bin")} AS bin,
                    {_nyc_bbl_sql("borough", "NULL", "NULL", "bbl")} AS bbl,
                    {_nyc_borough_sql("borough", "bin")} AS borough,
                    NULLIF(TRIM(CONCAT_WS(' ', {_trim_null("number")}, {_trim_null("street")})), '') AS address,
                    {_zip5_sql("zip")} AS postal_code
                FROM t_nyc_ct_reg
                WHERE {_trim_null("bin")} IS NOT NULL
                {("UNION ALL SELECT bin, bbl, borough, address, postal_code FROM p_nyc_elevators WHERE bin IS NOT NULL" if "elev_comp" in paths else "")}
            )
            WHERE bin IS NOT NULL
            GROUP BY bin
            """
        )

        # B. Boilers: DOB NOW Safety Boiler (52dp-yji6, Local Law 62)
        if "boiler" in paths:
            _load_csv_utf8(con, paths["boiler"], "t_nyc_boiler")
            con.execute(
                f"""
                CREATE OR REPLACE TEMP TABLE p_nyc_boilers AS
                SELECT * FROM (
                    SELECT
                        'nyc_boiler:' || COALESCE({_trim_null("b.tracking_number")}, {_trim_null("b.boiler_id")}, CAST(row_number() OVER () AS VARCHAR)) AS record_uid,
                        'boiler' AS equipment_category,
                        'boiler_ll62_inspection' AS record_subtype,
                        '52dp-yji6' AS source_view_id,
                        {_trim_null("b.boiler_id")} AS device_id,
                        {_trim_null("b.bin_number")} AS bin,
                        g.bbl AS bbl,
                        COALESCE(g.borough, {_nyc_borough_sql("NULL", "b.bin_number")}) AS borough,
                        g.address AS address,
                        g.postal_code AS postal_code,
                        {_trim_null("b.report_status")} AS device_status,
                        {_trim_null("b.boiler_make")} AS equipment_subtype_or_make,
                        NULLIF(TRIM(CONCAT_WS(' | ',
                            {_trim_null("b.boiler_model")},
                            {_trim_null("b.pressure_type")},
                            {_trim_null("b.inspection_type")}
                        )), '') AS equipment_model_or_spec,
                        (
                            UPPER(COALESCE(TRIM(b.defects_exist), '')) IN ('YES', 'Y', 'TRUE', '1')
                            OR COALESCE(v.open_boiler_viols, 0) > 0
                        ) AS has_defect_or_violation,
                        NULLIF(TRIM(CONCAT_WS(' | ',
                            CASE WHEN UPPER(COALESCE(TRIM(b.defects_exist), '')) IN ('YES', 'Y', 'TRUE', '1') THEN 'DEFECTS_REPORTED' END,
                            CASE WHEN COALESCE(v.open_boiler_viols, 0) > 0 THEN 'OPEN_DOB_BOILER_VIOLATIONS:' || CAST(v.open_boiler_viols AS VARCHAR) END
                        )), '') AS defect_or_violation_summary,
                        CAST(COALESCE(v.open_boiler_viols, 0) AS INTEGER) AS open_safety_violation_count,
                        {_iso_date_sql("b.inspection_date")} AS inspection_date,
                        NULL::VARCHAR AS secondary_inspection_or_reg_date,
                        NULLIF(TRIM(CONCAT_WS(' ', {_trim_null("b.owner_first_name")}, {_trim_null("b.owner_last_name")})), '') AS owner_name,
                        NULLIF(TRIM(CONCAT_WS(' ', {_trim_null("b.applicantfirst_name")}, {_trim_null("b.applicant_last_name")})), '') AS filing_or_maintenance_entity,
                        NULLIF(TRIM(CONCAT_WS(':', {_trim_null("b.applicant_license_type")}, {_trim_null("b.applicant_license_number")})), '') AS filing_license_number,
                        now() AS ingested_at_utc
                    FROM t_nyc_boiler b
                    LEFT JOIN t_nyc_bin_geo g ON {_trim_null("b.bin_number")} = g.bin
                    LEFT JOIN t_nyc_viol_by_bin v ON {_trim_null("b.bin_number")} = v.bin
                ) sub
                QUALIFY row_number() OVER (
                    PARTITION BY record_uid
                    ORDER BY inspection_date DESC NULLS LAST
                ) = 1
                """
            )
            union_parts.append("SELECT * FROM p_nyc_boilers")
            con.execute("DROP TABLE IF EXISTS t_nyc_boiler")

        # C. Cooling Towers: Registrations (y4fw-iqfr) + Inspections (f9wb-g8mb)
        if "ct_reg" in paths:
            con.execute(
                f"""
                CREATE OR REPLACE TEMP TABLE p_nyc_ct_reg AS
                SELECT * FROM (
                    SELECT
                        'nyc_cooling_tower_reg:' || COALESCE({_trim_null("system_id")}, CAST(row_number() OVER () AS VARCHAR)) AS record_uid,
                        'cooling_tower' AS equipment_category,
                        'cooling_tower_registration' AS record_subtype,
                        'y4fw-iqfr' AS source_view_id,
                        {_trim_null("system_id")} AS device_id,
                        {_trim_null("bin")} AS bin,
                        {_nyc_bbl_sql("borough", "NULL", "NULL", "bbl")} AS bbl,
                        {_nyc_borough_sql("borough", "bin")} AS borough,
                        NULLIF(TRIM(CONCAT_WS(' ', {_trim_null("number")}, {_trim_null("street")})), '') AS address,
                        {_zip5_sql("zip")} AS postal_code,
                        CASE
                            WHEN TRY_CAST(TRIM(activeequipment) AS INTEGER) > 0 THEN 'Active'
                            ELSE 'Inactive'
                        END AS device_status,
                        'DOHMH Cooling Tower System' AS equipment_subtype_or_make,
                        CASE
                            WHEN {_trim_null("activeequipment")} IS NOT NULL
                            THEN 'ACTIVE_UNITS:' || {_trim_null("activeequipment")}
                            ELSE NULL
                        END AS equipment_model_or_spec,
                        FALSE AS has_defect_or_violation,
                        NULL::VARCHAR AS defect_or_violation_summary,
                        0 AS open_safety_violation_count,
                        {_iso_date_sql("sampledates")} AS inspection_date,
                        {_iso_date_sql("date_registered")} AS secondary_inspection_or_reg_date,
                        NULL::VARCHAR AS owner_name,
                        'NYC DOHMH Registry' AS filing_or_maintenance_entity,
                        NULL::VARCHAR AS filing_license_number,
                        now() AS ingested_at_utc
                    FROM t_nyc_ct_reg
                ) sub
                QUALIFY row_number() OVER (
                    PARTITION BY record_uid
                    ORDER BY inspection_date DESC NULLS LAST
                ) = 1
                """
            )
            union_parts.append("SELECT * FROM p_nyc_ct_reg")

        if "ct_insp" in paths:
            _load_csv_utf8(con, paths["ct_insp"], "t_nyc_ct_insp")
            con.execute(
                f"""
                CREATE OR REPLACE TEMP TABLE p_nyc_ct_insp AS
                SELECT * FROM (
                    SELECT
                        'nyc_cooling_tower_insp:' || COALESCE({_trim_null("i.system_id")}, 'NA') || ':'
                            || COALESCE({_iso_date_sql("i.inspection_date")}, 'NA') || ':'
                            || COALESCE({_trim_null("i.summons_number")}, {_trim_null("i.violation_code")}, CAST(row_number() OVER () AS VARCHAR)) AS record_uid,
                        'cooling_tower' AS equipment_category,
                        'cooling_tower_inspection' AS record_subtype,
                        'f9wb-g8mb' AS source_view_id,
                        {_trim_null("i.system_id")} AS device_id,
                        COALESCE({_trim_null("i.bin")}, {_trim_null("r.bin")}) AS bin,
                        COALESCE({_nyc_bbl_sql("i.borough", "NULL", "NULL", "i.bbl")}, {_nyc_bbl_sql("r.borough", "NULL", "NULL", "r.bbl")}) AS bbl,
                        {_nyc_borough_sql("i.borough", "i.bin")} AS borough,
                        COALESCE({_trim_null("i.address")}, NULLIF(TRIM(CONCAT_WS(' ', {_trim_null("r.number")}, {_trim_null("r.street")})), '')) AS address,
                        COALESCE({_zip5_sql("i.zip_code")}, {_zip5_sql("r.zip")}) AS postal_code,
                        {_trim_null("i.status")} AS device_status,
                        COALESCE({_trim_null("i.inspection_type")}, 'DOHMH Cooling Tower Inspection') AS equipment_subtype_or_make,
                        CASE
                            WHEN {_trim_null("i.active_equip")} IS NOT NULL
                            THEN 'ACTIVE_UNITS:' || {_trim_null("i.active_equip")}
                            ELSE NULL
                        END AS equipment_model_or_spec,
                        (
                            {_trim_null("i.violation_code")} IS NOT NULL
                            OR {_trim_null("i.summons_number")} IS NOT NULL
                        ) AS has_defect_or_violation,
                        NULLIF(TRIM(CONCAT_WS(' | ',
                            {_trim_null("i.violation_code")},
                            {_trim_null("i.law_section")},
                            SUBSTR(COALESCE({_trim_null("i.violation_text")}, ''), 1, 300)
                        )), '') AS defect_or_violation_summary,
                        CASE WHEN {_trim_null("i.summons_number")} IS NOT NULL THEN 1 ELSE 0 END AS open_safety_violation_count,
                        {_iso_date_sql("i.inspection_date")} AS inspection_date,
                        {_iso_date_sql("r.date_registered")} AS secondary_inspection_or_reg_date,
                        NULL::VARCHAR AS owner_name,
                        {_trim_null("i.summons_number")} AS filing_or_maintenance_entity,
                        NULL::VARCHAR AS filing_license_number,
                        now() AS ingested_at_utc
                    FROM t_nyc_ct_insp i
                    LEFT JOIN (
                        SELECT * FROM t_nyc_ct_reg
                        QUALIFY row_number() OVER (PARTITION BY NULLIF(TRIM(system_id), '') ORDER BY date_registered DESC NULLS LAST) = 1
                    ) r ON {_trim_null("i.system_id")} = {_trim_null("r.system_id")}
                ) sub
                QUALIFY row_number() OVER (PARTITION BY record_uid ORDER BY inspection_date DESC NULLS LAST) = 1
                """
            )
            union_parts.append("SELECT * FROM p_nyc_ct_insp")
            con.execute("DROP TABLE IF EXISTS t_nyc_ct_insp")

        if not union_parts:
            raise RuntimeError(f"No NYC mechanical equipment datasets succeeded: {source_counts}")

        rows, idxs = publish_duckdb_query_to_lance(
            con,
            " UNION ALL ".join(union_parts),
            uri,
            btree_cols=[
                "record_uid",
                "bin",
                "bbl",
                "device_id",
                "postal_code",
                "inspection_date",
            ],
            bitmap_cols=[
                "equipment_category",
                "record_subtype",
                "borough",
                "device_status",
                "has_defect_or_violation",
            ],
            stage_root=ds_stage,
        )
        wm_str = f"{wm} sources={source_counts}"
        ledger_finish(
            LEDGER_TABLE,
            rid,
            feed=FEED,
            dataset=ds_name,
            dataset_uri=uri,
            status="success",
            rows_written=rows,
            indices_built=idxs,
            watermark=wm_str[:500],
        )
        return {"dataset": ds_name, "uri": uri, "rows": rows, "indices": idxs, "sources": source_counts}
    except Exception as exc:
        err_msg = f"{type(exc).__name__}: {exc}"
        ledger_finish(
            LEDGER_TABLE,
            rid,
            feed=FEED,
            dataset=ds_name,
            dataset_uri=uri,
            status="failed",
            rows_written=0,
            indices_built=[],
            watermark=wm,
            error=err_msg,
        )
        raise
    finally:
        for t in (
            "t_nyc_viol_by_bin",
            "t_nyc_elev_dev",
            "t_nyc_elev_comp",
            "p_nyc_elevators",
            "p_nyc_elevators_dev_only",
            "t_nyc_ct_reg",
            "t_nyc_bin_geo",
            "p_nyc_boilers",
            "p_nyc_ct_reg",
            "p_nyc_ct_insp",
        ):
            con.execute(f"DROP TABLE IF EXISTS {t}")
        shutil.rmtree(ds_stage, ignore_errors=True)


# ---------------------------------------------------------------------------
# 3. Exterior Facade, Sidewalk Shed & Scaffold Inspections + Chicago Violations
# ---------------------------------------------------------------------------


def _build_exterior_facade_and_scaffold_inspections(con, stage_root: str, wm: str) -> dict:
    ds_name = "exterior_facade_and_scaffold_inspections"
    uri = ACTIVE_BASE + ds_name + "/"
    rid = ledger_start(LEDGER_TABLE, FEED, ds_name, uri)
    ds_stage = tempfile.mkdtemp(prefix="facade_scaf_", dir=stage_root)
    source_counts: dict[str, str] = {}
    union_parts: list[str] = []

    soda_specs = [
        ("nyc_fisp", "data.cityofnewyork.us", "xubg-57si", None),
        ("nyc_pluto", "data.cityofnewyork.us", "64uk-42ks", "numfloors >= 4"),
        (
            "nyc_sheds_scaffolds",
            "data.cityofnewyork.us",
            "rbx6-tga4",
            "work_type in ('Sidewalk Shed','Supported Scaffold','Suspended Scaffold')",
        ),
        ("nyc_facade_viol", "data.cityofnewyork.us", "855j-jady", "device_type = 'Facades'"),
        (
            "chi_bureaus_viol",
            "data.cityofchicago.org",
            "22u3-xenr",
            "department_bureau in ('ELEVATOR','BOILER','IRON','SPECIAL INSPECTION PROGRAM','CONSTRUCTION EQUIPMENT')",
        ),
        (
            "chi_facade_kw_viol",
            "data.cityofchicago.org",
            "22u3-xenr",
            (
                "violation_date >= '2018-01-01T00:00:00' AND ("
                "upper(violation_description) like '%EXTERIOR WALL%' OR "
                "upper(violation_description) like '%FACADE%' OR "
                "upper(violation_description) like '%PARAPET%' OR "
                "upper(violation_description) like '%CORNICE%' OR "
                "upper(violation_description) like '%LINTEL%' OR "
                "upper(violation_description) like '%SCAFFOLD%'"
                ")"
            ),
        ),
        ("chi_scaffolds", "data.cityofchicago.org", "ydr8-5enu", "permit_type = 'PERMIT - SCAFFOLDING'"),
    ]

    try:
        paths: dict[str, str] = {}
        for key, dom, vid, wh in soda_specs:
            cp = os.path.join(ds_stage, f"{key}_{vid}.csv")
            try:
                nr, _ = download_socrata_soda_parallel_csv(
                    dom,
                    vid,
                    cp,
                    page_size=100_000,
                    workers=6,
                    where=wh,
                )
                source_counts[f"{key}:{vid}"] = str(nr)
                if nr > 0 and os.path.getsize(cp) > 0:
                    paths[key] = cp
            except Exception as exc:  # noqa: BLE001
                print(f"WARN [facade_scaf] {key} ({dom}/{vid}) failed: {exc}", flush=True)
                source_counts[f"{key}:{vid}"] = f"ERR:{type(exc).__name__}"

        # Load NYC PLUTO (>= 4 floors) for BBL -> story_count (numfloors) + ownername + zipcode enrichment
        if "nyc_pluto" in paths:
            _load_csv_utf8(con, paths["nyc_pluto"], "t_pluto_raw")
            con.execute(
                f"""
                CREATE OR REPLACE TEMP TABLE t_pluto_stories AS
                SELECT
                    {_nyc_bbl_sql("NULL", "NULL", "NULL", "bbl")} AS bbl,
                    ANY_VALUE(TRY_CAST(TRIM(numfloors) AS DOUBLE)) AS story_count,
                    ANY_VALUE({_zip5_sql("zipcode")}) AS postal_code,
                    ANY_VALUE({_trim_null("ownername")}) AS pluto_owner,
                    ANY_VALUE(TRY_CAST(TRIM(latitude) AS DOUBLE)) AS lat,
                    ANY_VALUE(TRY_CAST(TRIM(longitude) AS DOUBLE)) AS lon
                FROM t_pluto_raw
                WHERE {_nyc_bbl_sql("NULL", "NULL", "NULL", "bbl")} IS NOT NULL
                GROUP BY 1
                """
            )
            con.execute("DROP TABLE IF EXISTS t_pluto_raw")
        else:
            con.execute(
                """
                CREATE OR REPLACE TEMP TABLE t_pluto_stories (
                    bbl VARCHAR, story_count DOUBLE, postal_code VARCHAR,
                    pluto_owner VARCHAR, lat DOUBLE, lon DOUBLE
                )
                """
            )

        # 1. NYC DOB NOW: Safety - Facades Compliance Filings (Local Law 11 / FISP, xubg-57si)
        if "nyc_fisp" in paths:
            _load_csv_utf8(con, paths["nyc_fisp"], "t_nyc_fisp")
            bbl_fisp = _nyc_bbl_sql("f.borough", "f.block", "f.lot", "NULL")
            owner_fisp = "COALESCE(NULLIF(TRIM(f.owner_bus_name), ''), NULLIF(TRIM(f.owner_name), ''), p.pluto_owner)"
            con.execute(
                f"""
                CREATE OR REPLACE TEMP TABLE p_nyc_fisp AS
                SELECT * FROM (
                    SELECT
                        'nyc_fisp:' || COALESCE({_trim_null("f.tr6_no")}, {_trim_null("f.control_no")}, '') || ':'
                            || COALESCE({_trim_null("f.sequence_no")}, CAST(row_number() OVER () AS VARCHAR)) AS record_uid,
                        'New York City' AS metro,
                        'NY' AS state,
                        'fisp_facade_report' AS record_category,
                        'xubg-57si' AS source_view_id,
                        COALESCE({_trim_null("f.tr6_no")}, {_trim_null("f.control_no")}) AS source_record_id,
                        {_trim_null("f.bin")} AS bin,
                        {bbl_fisp} AS bbl_or_parcel_id,
                        {_nyc_borough_sql("f.borough", "f.bin")} AS borough_or_area,
                        NULLIF(TRIM(CONCAT_WS(' ', {_trim_null("f.house_no")}, {_trim_null("f.street_name")})), '') AS address,
                        p.postal_code AS postal_code,
                        COALESCE(UPPER({_trim_null("f.current_status")}), 'UNKNOWN') AS facade_or_record_status,
                        (UPPER(COALESCE(TRIM(f.current_status), '')) IN ('UNSAFE', 'SWARMP', 'NO REPORT FILED')) AS is_active_or_open,
                        {_trim_null("f._cycle")} AS filing_cycle,
                        p.story_count AS story_count,
                        NULLIF(TRIM(CONCAT_WS(' | ', {_trim_null("f.exterior_wall_material_s_")}, {_trim_null("f.exterior_wall_type_s_")})), '') AS exterior_material_or_code,
                        COALESCE({_iso_date_sql("f.field_inspection_completed_date")}, {_iso_date_sql("f.filing_date")}, {_iso_date_sql("f.submitted_on")}) AS inspection_or_issue_date,
                        {_iso_date_sql("f.submitted_on")} AS expiration_or_status_date,
                        NULLIF(TRIM(CONCAT_WS(' | ', {_trim_null("f.qewi_bus_name")}, {_trim_null("f.qewi_name")})), '') AS qewi_or_contractor_name,
                        {_trim_null("f.qewi_nys_lic_no")} AS qewi_or_contractor_license,
                        {owner_fisp} AS owner_name,
                        {name_norm(owner_fisp)} AS normalized_owner_name,
                        SUBSTR(NULLIF(TRIM(CONCAT_WS(' | ', {_trim_null("f.filing_type")}, {_trim_null("f.filing_status")}, {_trim_null("f._comments")})), ''), 1, 1000) AS description_or_comments,
                        p.lat AS latitude,
                        p.lon AS longitude,
                        now() AS ingested_at_utc
                    FROM t_nyc_fisp f
                    LEFT JOIN t_pluto_stories p ON ({bbl_fisp}) = p.bbl
                ) sub
                QUALIFY row_number() OVER (
                    PARTITION BY record_uid
                    ORDER BY inspection_or_issue_date DESC NULLS LAST
                ) = 1
                """
            )
            union_parts.append("SELECT * FROM p_nyc_fisp")
            con.execute("DROP TABLE IF EXISTS t_nyc_fisp")

        # 2. NYC DOB Sidewalk Sheds, Supported Scaffolds & Suspended Scaffolds (rbx6-tga4)
        if "nyc_sheds_scaffolds" in paths:
            _load_csv_utf8(con, paths["nyc_sheds_scaffolds"], "t_nyc_sheds")
            bbl_shed = _nyc_bbl_sql("s.borough", "s.block", "s.lot", "s.bbl")
            owner_shed = "COALESCE(NULLIF(TRIM(s.owner_business_name), ''), NULLIF(TRIM(s.owner_name), ''), p.pluto_owner)"
            exp_shed = _iso_date_sql("s.expired_date")
            con.execute(
                f"""
                CREATE OR REPLACE TEMP TABLE p_nyc_sheds AS
                SELECT * FROM (
                    SELECT
                        'nyc_shed_scaffold:' || COALESCE({_trim_null("s.work_permit")}, {_trim_null("s.tracking_number")}, {_trim_null("s.job_filing_number")})
                            || ':' || COALESCE({_trim_null("s.sequence_number")}, CAST(row_number() OVER () AS VARCHAR)) AS record_uid,
                        'New York City' AS metro,
                        'NY' AS state,
                        CASE
                            WHEN UPPER(COALESCE(s.work_type, '')) LIKE '%SUSPENDED%' THEN 'suspended_scaffold_permit'
                            WHEN UPPER(COALESCE(s.work_type, '')) LIKE '%SUPPORTED%' THEN 'supported_scaffold_permit'
                            ELSE 'sidewalk_shed_permit'
                        END AS record_category,
                        'rbx6-tga4' AS source_view_id,
                        COALESCE({_trim_null("s.work_permit")}, {_trim_null("s.job_filing_number")}) AS source_record_id,
                        {_trim_null("s.bin")} AS bin,
                        {bbl_shed} AS bbl_or_parcel_id,
                        {_nyc_borough_sql("s.borough", "s.bin")} AS borough_or_area,
                        NULLIF(TRIM(CONCAT_WS(' ', {_trim_null("s.house_no")}, {_trim_null("s.street_name")})), '') AS address,
                        COALESCE({_zip5_sql("s.zip_code")}, p.postal_code) AS postal_code,
                        COALESCE({_trim_null("s.permit_status")}, 'Permit Issued') AS facade_or_record_status,
                        (
                            UPPER(COALESCE(TRIM(s.permit_status), '')) LIKE '%ISSUED%'
                            AND (TRY_CAST({exp_shed} AS DATE) IS NULL OR TRY_CAST({exp_shed} AS DATE) >= current_date)
                        ) AS is_active_or_open,
                        NULL::VARCHAR AS filing_cycle,
                        p.story_count AS story_count,
                        {_trim_null("s.work_type")} AS exterior_material_or_code,
                        COALESCE({_iso_date_sql("s.issued_date")}, {_iso_date_sql("s.approved_date")}) AS inspection_or_issue_date,
                        {exp_shed} AS expiration_or_status_date,
                        COALESCE(
                            {_trim_null("s.applicant_business_name")},
                            NULLIF(TRIM(CONCAT_WS(' ', {_trim_null("s.applicant_first_name")}, {_trim_null("s.applicant_last_name")})), '')
                        ) AS qewi_or_contractor_name,
                        NULLIF(TRIM(CONCAT_WS(':', {_trim_null("s.permittee_s_license_type")}, {_trim_null("s.applicant_license")})), '') AS qewi_or_contractor_license,
                        {owner_shed} AS owner_name,
                        {name_norm(owner_shed)} AS normalized_owner_name,
                        SUBSTR(COALESCE({_trim_null("s.job_description")}, {_trim_null("s.work_on_floor")}), 1, 1000) AS description_or_comments,
                        COALESCE(TRY_CAST(TRIM(s.latitude) AS DOUBLE), p.lat) AS latitude,
                        COALESCE(TRY_CAST(TRIM(s.longitude) AS DOUBLE), p.lon) AS longitude,
                        now() AS ingested_at_utc
                    FROM t_nyc_sheds s
                    LEFT JOIN t_pluto_stories p ON ({bbl_shed}) = p.bbl
                ) sub
                QUALIFY row_number() OVER (
                    PARTITION BY record_uid
                    ORDER BY inspection_or_issue_date DESC NULLS LAST
                ) = 1
                """
            )
            union_parts.append("SELECT * FROM p_nyc_sheds")
            con.execute("DROP TABLE IF EXISTS t_nyc_sheds")

        # 3. NYC DOB Safety Violations for Facades (855j-jady)
        if "nyc_facade_viol" in paths:
            _load_csv_utf8(con, paths["nyc_facade_viol"], "t_nyc_fviol")
            bbl_fv = _nyc_bbl_sql("v.borough", "v.block", "v.lot", "v.bbl")
            con.execute(
                f"""
                CREATE OR REPLACE TEMP TABLE p_nyc_fviol AS
                SELECT * FROM (
                    SELECT
                        'nyc_facade_viol:' || COALESCE({_trim_null("v.violation_number")}, CAST(row_number() OVER () AS VARCHAR)) AS record_uid,
                        'New York City' AS metro,
                        'NY' AS state,
                        'nyc_facade_violation' AS record_category,
                        '855j-jady' AS source_view_id,
                        {_trim_null("v.violation_number")} AS source_record_id,
                        {_trim_null("v.bin")} AS bin,
                        {bbl_fv} AS bbl_or_parcel_id,
                        {_nyc_borough_sql("v.borough", "v.bin")} AS borough_or_area,
                        NULLIF(TRIM(CONCAT_WS(' ', {_trim_null("v.house_number")}, {_trim_null("v.street")})), '') AS address,
                        COALESCE({_zip5_sql("v.zip")}, p.postal_code) AS postal_code,
                        COALESCE({_trim_null("v.violation_status")}, 'OPEN') AS facade_or_record_status,
                        (
                            UPPER(COALESCE(TRIM(v.violation_status), '')) NOT LIKE '%DISMISS%'
                            AND UPPER(COALESCE(TRIM(v.violation_status), '')) NOT LIKE '%RESOLV%'
                            AND UPPER(COALESCE(TRIM(v.violation_status), '')) NOT LIKE '%PAID%'
                        ) AS is_active_or_open,
                        NULL::VARCHAR AS filing_cycle,
                        p.story_count AS story_count,
                        {_trim_null("v.violation_type")} AS exterior_material_or_code,
                        {_iso_date_sql("v.violation_issue_date")} AS inspection_or_issue_date,
                        NULL::VARCHAR AS expiration_or_status_date,
                        NULL::VARCHAR AS qewi_or_contractor_name,
                        NULL::VARCHAR AS qewi_or_contractor_license,
                        p.pluto_owner AS owner_name,
                        {name_norm("p.pluto_owner")} AS normalized_owner_name,
                        SUBSTR({_trim_null("v.violation_remarks")}, 1, 1000) AS description_or_comments,
                        COALESCE(TRY_CAST(TRIM(v.latitude) AS DOUBLE), p.lat) AS latitude,
                        COALESCE(TRY_CAST(TRIM(v.longitude) AS DOUBLE), p.lon) AS longitude,
                        now() AS ingested_at_utc
                    FROM t_nyc_fviol v
                    LEFT JOIN t_pluto_stories p ON ({bbl_fv}) = p.bbl
                ) sub
                QUALIFY row_number() OVER (
                    PARTITION BY record_uid
                    ORDER BY inspection_or_issue_date DESC NULLS LAST
                ) = 1
                """
            )
            union_parts.append("SELECT * FROM p_nyc_fviol")
            con.execute("DROP TABLE IF EXISTS t_nyc_fviol")

        # 4. Chicago Exterior/Facade, Elevator & Boiler Violations (22u3-xenr)
        chi_viol_tables: list[str] = []
        for idx_k, k in enumerate(("chi_bureaus_viol", "chi_facade_kw_viol")):
            if k in paths:
                tn = f"t_chi_v_{idx_k}"
                _load_csv_utf8(con, paths[k], tn)
                chi_viol_tables.append(f"SELECT * FROM {tn}")

        if chi_viol_tables:
            con.execute(
                f"""
                CREATE OR REPLACE TEMP TABLE p_chi_violations AS
                WITH merged AS (
                    {" UNION ALL ".join(chi_viol_tables)}
                )
                SELECT * FROM (
                    SELECT
                        'chicago_violation:' || COALESCE({_trim_null("id")}, CAST(row_number() OVER () AS VARCHAR)) AS record_uid,
                        'Chicago' AS metro,
                        'IL' AS state,
                        CASE
                            WHEN UPPER(COALESCE(department_bureau, '')) = 'ELEVATOR' THEN 'chicago_elevator_violation'
                            WHEN UPPER(COALESCE(department_bureau, '')) = 'BOILER' THEN 'chicago_boiler_violation'
                            ELSE 'chicago_exterior_facade_violation'
                        END AS record_category,
                        '22u3-xenr' AS source_view_id,
                        {_trim_null("id")} AS source_record_id,
                        {_trim_null("inspection_number")} AS bin,
                        {_trim_null("property_group")} AS bbl_or_parcel_id,
                        {_trim_null("department_bureau")} AS borough_or_area,
                        {_trim_null("address")} AS address,
                        NULL::VARCHAR AS postal_code,
                        COALESCE(UPPER({_trim_null("violation_status")}), 'OPEN') AS facade_or_record_status,
                        (UPPER(COALESCE(TRIM(violation_status), '')) = 'OPEN') AS is_active_or_open,
                        NULL::VARCHAR AS filing_cycle,
                        NULL::DOUBLE AS story_count,
                        {_trim_null("violation_code")} AS exterior_material_or_code,
                        {_iso_date_sql("violation_date")} AS inspection_or_issue_date,
                        {_iso_date_sql("violation_last_modified_date")} AS expiration_or_status_date,
                        {_trim_null("inspector_id")} AS qewi_or_contractor_name,
                        NULL::VARCHAR AS qewi_or_contractor_license,
                        NULL::VARCHAR AS owner_name,
                        NULL::VARCHAR AS normalized_owner_name,
                        SUBSTR(NULLIF(TRIM(CONCAT_WS(' | ',
                            {_trim_null("violation_description")},
                            {_trim_null("violation_location")},
                            {_trim_null("violation_inspector_comments")}
                        )), ''), 1, 1000) AS description_or_comments,
                        TRY_CAST(TRIM(latitude) AS DOUBLE) AS latitude,
                        TRY_CAST(TRIM(longitude) AS DOUBLE) AS longitude,
                        now() AS ingested_at_utc
                    FROM merged
                ) sub
                QUALIFY row_number() OVER (
                    PARTITION BY record_uid
                    ORDER BY inspection_or_issue_date DESC NULLS LAST
                ) = 1
                """
            )
            union_parts.append("SELECT * FROM p_chi_violations")

        # 5. Chicago Scaffolding Permits (ydr8-5enu)
        if "chi_scaffolds" in paths:
            _load_csv_utf8(con, paths["chi_scaffolds"], "t_chi_scaf")
            con.execute(
                f"""
                CREATE OR REPLACE TEMP TABLE p_chi_scaffolds AS
                SELECT * FROM (
                    SELECT
                        'chicago_scaffold:' || COALESCE({_trim_null("permit_")}, {_trim_null("id")}, CAST(row_number() OVER () AS VARCHAR)) AS record_uid,
                        'Chicago' AS metro,
                        'IL' AS state,
                        'chicago_scaffolding_permit' AS record_category,
                        'ydr8-5enu' AS source_view_id,
                        COALESCE({_trim_null("permit_")}, {_trim_null("id")}) AS source_record_id,
                        NULL::VARCHAR AS bin,
                        {_trim_null("pin_list")} AS bbl_or_parcel_id,
                        {_trim_null("community_area")} AS borough_or_area,
                        NULLIF(TRIM(CONCAT_WS(' ', {_trim_null("street_number")}, {_trim_null("street_direction")}, {_trim_null("street_name")})), '') AS address,
                        NULL::VARCHAR AS postal_code,
                        COALESCE({_trim_null("permit_status")}, 'ISSUED') AS facade_or_record_status,
                        (UPPER(COALESCE(TRIM(permit_status), '')) IN ('ACTIVE', 'ISSUED', 'COMPLETE')) AS is_active_or_open,
                        NULL::VARCHAR AS filing_cycle,
                        NULL::DOUBLE AS story_count,
                        'PERMIT - SCAFFOLDING' AS exterior_material_or_code,
                        {_iso_date_sql("issue_date")} AS inspection_or_issue_date,
                        {_iso_date_sql("application_start_date")} AS expiration_or_status_date,
                        {_trim_null("contact_1_name")} AS qewi_or_contractor_name,
                        {_trim_null("contact_1_type")} AS qewi_or_contractor_license,
                        NULL::VARCHAR AS owner_name,
                        NULL::VARCHAR AS normalized_owner_name,
                        SUBSTR({_trim_null("work_description")}, 1, 1000) AS description_or_comments,
                        TRY_CAST(TRIM(latitude) AS DOUBLE) AS latitude,
                        TRY_CAST(TRIM(longitude) AS DOUBLE) AS longitude,
                        now() AS ingested_at_utc
                    FROM t_chi_scaf
                ) sub
                QUALIFY row_number() OVER (
                    PARTITION BY record_uid
                    ORDER BY inspection_or_issue_date DESC NULLS LAST
                ) = 1
                """
            )
            union_parts.append("SELECT * FROM p_chi_scaffolds")

        if not union_parts:
            raise RuntimeError(f"No facade/scaffold sources succeeded: {source_counts}")

        rows, idxs = publish_duckdb_query_to_lance(
            con,
            " UNION ALL ".join(union_parts),
            uri,
            btree_cols=[
                "record_uid",
                "source_record_id",
                "bin",
                "bbl_or_parcel_id",
                "postal_code",
                "inspection_or_issue_date",
                "normalized_owner_name",
            ],
            bitmap_cols=[
                "metro",
                "state",
                "record_category",
                "facade_or_record_status",
                "is_active_or_open",
                "filing_cycle",
                "borough_or_area",
            ],
            stage_root=ds_stage,
        )
        wm_str = f"{wm} sources={source_counts}"
        ledger_finish(
            LEDGER_TABLE,
            rid,
            feed=FEED,
            dataset=ds_name,
            dataset_uri=uri,
            status="success",
            rows_written=rows,
            indices_built=idxs,
            watermark=wm_str[:500],
        )
        return {"dataset": ds_name, "uri": uri, "rows": rows, "indices": idxs, "sources": source_counts}
    except Exception as exc:
        err_msg = f"{type(exc).__name__}: {exc}"
        ledger_finish(
            LEDGER_TABLE,
            rid,
            feed=FEED,
            dataset=ds_name,
            dataset_uri=uri,
            status="failed",
            rows_written=0,
            indices_built=[],
            watermark=wm,
            error=err_msg,
        )
        raise
    finally:
        for t in (
            "t_pluto_stories",
            "p_nyc_fisp",
            "p_nyc_sheds",
            "p_nyc_fviol",
            "t_chi_v_0",
            "t_chi_v_1",
            "p_chi_violations",
            "t_chi_scaf",
            "p_chi_scaffolds",
        ):
            con.execute(f"DROP TABLE IF EXISTS {t}")
        shutil.rmtree(ds_stage, ignore_errors=True)


# ---------------------------------------------------------------------------
# 4. Multi-Metro Commercial MEP Permits (>= 2022)
# ---------------------------------------------------------------------------


def _mep_trade_from_text_sql(text_expr: str, default_sql: str = "NULL") -> str:
    low = f"LOWER(COALESCE({text_expr}, ''))"
    return f"""
    CASE
        WHEN regexp_matches({low}, '\\b(elevator|escalator|dumbwaiter|wheelchair lift|vertical platform lift|conveyance)\\b')
            THEN 'elevator'
        WHEN regexp_matches({low}, '\\b(fire sprinkler|fire alarm|fire suppression|standpipe|fire pump|ansul|hood suppression|smoke detector)\\b')
            THEN 'fire_life_safety'
        WHEN regexp_matches({low}, '\\b(boiler|steam boiler|hot water heater|water heater|plumbing|backflow|medgas|medical gas|pressure vessel|hydronic)\\b')
            THEN 'plumbing_boiler'
        WHEN regexp_matches({low}, '\\b(hvac|chiller|cooling tower|rooftop unit|rtu|air handler|ahu|vav|heat pump|furnace|ductwork|ventilation|refrigeration|mechanical system)\\b')
            THEN 'hvac_mechanical'
        WHEN regexp_matches({low}, '\\b(electrical|switchgear|panelboard|transformer|generator|subpanel|busway|high voltage|low voltage|amp service)\\b')
            THEN 'electrical'
        ELSE {default_sql}
    END
    """


def _build_metro_commercial_mep_permits(con, stage_root: str, wm: str) -> dict:
    ds_name = "metro_commercial_mep_permits"
    uri = ACTIVE_BASE + ds_name + "/"
    rid = ledger_start(LEDGER_TABLE, FEED, ds_name, uri)
    ds_stage = tempfile.mkdtemp(prefix="metro_mep_", dir=stage_root)
    source_counts: dict[str, str] = {}
    union_parts: list[str] = []
    metros_ok: set[str] = set()

    soda_specs = [
        (
            "austin",
            "data.austintexas.gov",
            "3syk-w9eu",
            "calendar_year_issued >= 2022 AND permit_class_mapped = 'Commercial'",
        ),
        (
            "seattle_elec",
            "data.seattle.gov",
            "c4tj-daue",
            "issueddate >= '2022-01-01' AND permitclassmapped = 'Non-Residential'",
        ),
        (
            "seattle_bldg",
            "data.seattle.gov",
            "76t5-zqzr",
            "issueddate >= '2022-01-01' AND permitclassmapped = 'Non-Residential'",
        ),
        (
            "chicago",
            "data.cityofchicago.org",
            "ydr8-5enu",
            "issue_date >= '2022-01-01T00:00:00'",
        ),
        ("sf_permitsf", "data.sf.gov", "tyz3-vt28", None),
        ("sf_elec", "data.sf.gov", "ftty-kx6y", "issued_date >= '2022-01-01T00:00:00'"),
        ("sf_elec_contacts", "data.sf.gov", "fdm7-jqqf", "permit_number >= 'E2022' AND company_name IS NOT NULL"),
        ("sf_plumb", "data.sf.gov", "a6aw-rudh", "issued_date >= '2022-01-01T00:00:00'"),
        (
            "sf_bldg",
            "data.sf.gov",
            "i98e-djp9",
            (
                "issued_date >= '2022-01-01T00:00:00' AND ("
                "fire_only_permit = 'Y' OR "
                "upper(description) like '%ELEVATOR%' OR "
                "upper(description) like '%HVAC%' OR "
                "upper(description) like '%BOILER%' OR "
                "upper(description) like '%CHILLER%' OR "
                "upper(description) like '%SPRINKLER%' OR "
                "upper(description) like '%FIRE ALARM%'"
                ")"
            ),
        ),
        (
            "la_mech",
            "data.lacity.org",
            "67is-svtd",
            "issue_date >= '2022-01-01T00:00:00' AND permit_sub_type in ('Commercial','Apartment')",
        ),
        (
            "la_elec",
            "data.lacity.org",
            "ysqd-apz7",
            "issue_date >= '2022-01-01T00:00:00' AND permit_sub_type in ('Commercial','Apartment','Public Safety Only','Special Equipment')",
        ),
        (
            "la_bldg",
            "data.lacity.org",
            "pi9x-tg5x",
            "issue_date >= '2022-01-01T00:00:00' AND permit_sub_type = 'Commercial'",
        ),
    ]

    try:
        paths: dict[str, str] = {}
        for key, dom, vid, wh in soda_specs:
            cp = os.path.join(ds_stage, f"{key}_{vid}.csv")
            try:
                nr, _ = download_socrata_soda_parallel_csv(
                    dom,
                    vid,
                    cp,
                    page_size=100_000,
                    workers=6,
                    where=wh,
                )
                source_counts[f"{key}:{vid}"] = str(nr)
                if nr > 0 and os.path.getsize(cp) > 0:
                    paths[key] = cp
            except Exception as exc:  # noqa: BLE001
                print(f"WARN [metro_mep] {key} ({dom}/{vid}) failed: {exc}", flush=True)
                source_counts[f"{key}:{vid}"] = f"ERR:{type(exc).__name__}"

        # 1. Austin, TX (3syk-w9eu)
        if "austin" in paths:
            _load_csv_utf8(con, paths["austin"], "t_aus")
            aus_trade = f"""
            CASE
                WHEN UPPER(COALESCE(permittype, '')) = 'EP' THEN 'electrical'
                WHEN UPPER(COALESCE(permittype, '')) = 'MP' THEN 'hvac_mechanical'
                WHEN UPPER(COALESCE(permittype, '')) = 'PP' THEN
                    CASE
                        WHEN regexp_matches(LOWER(COALESCE(description, '') || ' ' || COALESCE(work_class, '')), '(fire sprinkler|fire suppression|standpipe|fire line)')
                        THEN 'fire_life_safety'
                        ELSE 'plumbing_boiler'
                    END
                ELSE {_mep_trade_from_text_sql("COALESCE(description, '') || ' ' || COALESCE(work_class, '')", "NULL")}
            END
            """
            con.execute(
                f"""
                CREATE OR REPLACE TEMP TABLE p_mep_austin AS
                SELECT * FROM (
                    SELECT
                        'austin:' || COALESCE({_trim_null("permit_number")}, CAST(row_number() OVER () AS VARCHAR)) AS permit_uid,
                        'Austin' AS metro,
                        'TX' AS state,
                        {_trim_null("permit_number")} AS permit_number,
                        ({aus_trade}) AS trade_category,
                        COALESCE({_trim_null("work_class")}, {_trim_null("permit_class")}) AS work_class,
                        {_iso_date_sql("issue_date")} AS issue_date,
                        {_trim_null("status_current")} AS status,
                        COALESCE(
                            NULLIF(TRY_CAST(TRIM(total_job_valuation) AS DOUBLE), 0),
                            NULLIF(TRY_CAST(TRIM(electrical_valuation) AS DOUBLE), 0),
                            NULLIF(TRY_CAST(TRIM(mechanical_valuation) AS DOUBLE), 0),
                            NULLIF(TRY_CAST(TRIM(plumbing_valuation) AS DOUBLE), 0),
                            TRY_CAST(TRIM(total_valuation_remodel) AS DOUBLE)
                        ) AS declared_valuation_usd,
                        COALESCE({_trim_null("original_address1")}, {_trim_null("permit_location")}) AS address,
                        {_zip5_sql("original_zip")} AS postal_code,
                        COALESCE({_trim_null("contractor_company_name")}, {_trim_null("contractor_full_name")}, {_trim_null("applicant_org")}) AS contractor_name,
                        SUBSTR({_trim_null("description")}, 1, 1000) AS description,
                        now() AS ingested_at_utc
                    FROM t_aus
                    WHERE ({aus_trade}) IS NOT NULL
                      AND COALESCE({_iso_date_sql("issue_date")}, '2022-01-01') >= '2022-01-01'
                ) sub
                QUALIFY row_number() OVER (PARTITION BY permit_uid ORDER BY issue_date DESC NULLS LAST) = 1
                """
            )
            union_parts.append("SELECT * FROM p_mep_austin")
            metros_ok.add("Austin")
            con.execute("DROP TABLE IF EXISTS t_aus")

        # 2. Seattle, WA (c4tj-daue + 76t5-zqzr)
        if "seattle_elec" in paths:
            _load_csv_utf8(con, paths["seattle_elec"], "t_sea_el")
            sea_el_trade = """
            CASE
                WHEN regexp_matches(LOWER(COALESCE(description, '')), '(fire alarm|smoke detector|life safety)') THEN 'fire_life_safety'
                WHEN regexp_matches(LOWER(COALESCE(description, '')), '\\b(elevator|escalator)\\b') THEN 'elevator'
                ELSE 'electrical'
            END
            """
            con.execute(
                f"""
                CREATE OR REPLACE TEMP TABLE p_mep_sea_el AS
                SELECT * FROM (
                    SELECT
                        'seattle_elec:' || COALESCE({_trim_null("permitnum")}, CAST(row_number() OVER () AS VARCHAR)) AS permit_uid,
                        'Seattle' AS metro,
                        'WA' AS state,
                        {_trim_null("permitnum")} AS permit_number,
                        ({sea_el_trade}) AS trade_category,
                        {_trim_null("permitclass")} AS work_class,
                        {_iso_date_sql("issueddate")} AS issue_date,
                        {_trim_null("statuscurrent")} AS status,
                        TRY_CAST(TRIM(estprojectcost) AS DOUBLE) AS declared_valuation_usd,
                        {_trim_null("originaladdress1")} AS address,
                        {_zip5_sql("originalzip")} AS postal_code,
                        {_trim_null("contractorcompanyname")} AS contractor_name,
                        SUBSTR({_trim_null("description")}, 1, 1000) AS description,
                        now() AS ingested_at_utc
                    FROM t_sea_el
                    WHERE COALESCE({_iso_date_sql("issueddate")}, '') >= '2022-01-01'
                ) sub
                QUALIFY row_number() OVER (PARTITION BY permit_uid ORDER BY issue_date DESC NULLS LAST) = 1
                """
            )
            union_parts.append("SELECT * FROM p_mep_sea_el")
            metros_ok.add("Seattle")
            con.execute("DROP TABLE IF EXISTS t_sea_el")

        if "seattle_bldg" in paths:
            _load_csv_utf8(con, paths["seattle_bldg"], "t_sea_bl")
            sea_bl_trade = _mep_trade_from_text_sql("description", "NULL")
            con.execute(
                f"""
                CREATE OR REPLACE TEMP TABLE p_mep_sea_bl AS
                SELECT * FROM (
                    SELECT
                        'seattle_bldg:' || COALESCE({_trim_null("permitnum")}, CAST(row_number() OVER () AS VARCHAR)) AS permit_uid,
                        'Seattle' AS metro,
                        'WA' AS state,
                        {_trim_null("permitnum")} AS permit_number,
                        ({sea_bl_trade}) AS trade_category,
                        COALESCE({_trim_null("permittypedesc")}, {_trim_null("permitclass")}) AS work_class,
                        {_iso_date_sql("issueddate")} AS issue_date,
                        {_trim_null("statuscurrent")} AS status,
                        TRY_CAST(TRIM(estprojectcost) AS DOUBLE) AS declared_valuation_usd,
                        {_trim_null("originaladdress1")} AS address,
                        {_zip5_sql("originalzip")} AS postal_code,
                        {_trim_null("contractorcompanyname")} AS contractor_name,
                        SUBSTR({_trim_null("description")}, 1, 1000) AS description,
                        now() AS ingested_at_utc
                    FROM t_sea_bl
                    WHERE ({sea_bl_trade}) IS NOT NULL
                      AND COALESCE({_iso_date_sql("issueddate")}, '') >= '2022-01-01'
                ) sub
                QUALIFY row_number() OVER (PARTITION BY permit_uid ORDER BY issue_date DESC NULLS LAST) = 1
                """
            )
            union_parts.append("SELECT * FROM p_mep_sea_bl")
            metros_ok.add("Seattle")
            con.execute("DROP TABLE IF EXISTS t_sea_bl")

        # 3. Chicago, IL (ydr8-5enu)
        if "chicago" in paths:
            _load_csv_utf8(con, paths["chicago"], "t_chi_p")
            chi_trade = f"""
            CASE
                WHEN UPPER(COALESCE(permit_type, '')) = 'PERMIT - ELEVATOR EQUIPMENT' THEN 'elevator'
                ELSE {_mep_trade_from_text_sql("work_description", "NULL")}
            END
            """
            chi_contractor = f"""
            COALESCE(
                CASE WHEN UPPER(COALESCE(contact_1_type, '')) LIKE '%CONTRACTOR%' THEN {_trim_null("contact_1_name")} END,
                CASE WHEN UPPER(COALESCE(contact_2_type, '')) LIKE '%CONTRACTOR%' THEN {_trim_null("contact_2_name")} END,
                CASE WHEN UPPER(COALESCE(contact_3_type, '')) LIKE '%CONTRACTOR%' THEN {_trim_null("contact_3_name")} END,
                CASE WHEN UPPER(COALESCE(contact_4_type, '')) LIKE '%CONTRACTOR%' THEN {_trim_null("contact_4_name")} END,
                CASE WHEN UPPER(COALESCE(contact_5_type, '')) LIKE '%CONTRACTOR%' THEN {_trim_null("contact_5_name")} END,
                {_trim_null("contact_1_name")}
            )
            """
            con.execute(
                f"""
                CREATE OR REPLACE TEMP TABLE p_mep_chicago AS
                SELECT * FROM (
                    SELECT
                        'chicago:' || COALESCE({_trim_null("permit_")}, {_trim_null("id")}, CAST(row_number() OVER () AS VARCHAR)) AS permit_uid,
                        'Chicago' AS metro,
                        'IL' AS state,
                        COALESCE({_trim_null("permit_")}, {_trim_null("id")}) AS permit_number,
                        ({chi_trade}) AS trade_category,
                        {_trim_null("permit_type")} AS work_class,
                        {_iso_date_sql("issue_date")} AS issue_date,
                        {_trim_null("permit_status")} AS status,
                        TRY_CAST(TRIM(reported_cost) AS DOUBLE) AS declared_valuation_usd,
                        NULLIF(TRIM(CONCAT_WS(' ', {_trim_null("street_number")}, {_trim_null("street_direction")}, {_trim_null("street_name")})), '') AS address,
                        NULL::VARCHAR AS postal_code,
                        ({chi_contractor}) AS contractor_name,
                        SUBSTR({_trim_null("work_description")}, 1, 1000) AS description,
                        now() AS ingested_at_utc
                    FROM t_chi_p
                    WHERE ({chi_trade}) IS NOT NULL
                      AND COALESCE({_iso_date_sql("issue_date")}, '') >= '2022-01-01'
                      AND NOT regexp_matches(LOWER(COALESCE(work_description, '')), '\\b(single family|1-family|one family)\\b')
                ) sub
                QUALIFY row_number() OVER (PARTITION BY permit_uid ORDER BY issue_date DESC NULLS LAST) = 1
                """
            )
            union_parts.append("SELECT * FROM p_mep_chicago")
            metros_ok.add("Chicago")
            con.execute("DROP TABLE IF EXISTS t_chi_p")

        # 4. San Francisco, CA (tyz3-vt28 + ftty-kx6y + a6aw-rudh + i98e-djp9)
        if "sf_permitsf" in paths:
            _load_csv_utf8(con, paths["sf_permitsf"], "t_sf_psf")
            sf_psf_trade = f"""
            CASE
                WHEN UPPER(COALESCE(application_type, '')) = 'FIRE PERMIT' THEN 'fire_life_safety'
                WHEN UPPER(COALESCE(application_type, '')) = 'ELECTRICAL PERMIT' THEN 'electrical'
                WHEN UPPER(COALESCE(application_type, '')) = 'PLUMBING PERMIT' THEN
                    CASE
                        WHEN regexp_matches(LOWER(COALESCE(description, '')), '(hvac|furnace|heat pump|air handler|cooling|duct|chiller)')
                        THEN 'hvac_mechanical'
                        ELSE 'plumbing_boiler'
                    END
                ELSE {_mep_trade_from_text_sql("description", "NULL")}
            END
            """
            sf_psf_dt = f"COALESCE({_iso_date_sql('permit_issued_date')}, {_iso_date_sql('submitted_date')})"
            con.execute(
                f"""
                CREATE OR REPLACE TEMP TABLE p_mep_sf_psf AS
                SELECT * FROM (
                    SELECT
                        'sf_permitsf:' || COALESCE({_trim_null("recordno")}, {_trim_null("recordid")}, CAST(row_number() OVER () AS VARCHAR)) AS permit_uid,
                        'San Francisco' AS metro,
                        'CA' AS state,
                        COALESCE({_trim_null("recordno")}, {_trim_null("recordid")}) AS permit_number,
                        ({sf_psf_trade}) AS trade_category,
                        COALESCE({_trim_null("recordtype")}, {_trim_null("application_type")}) AS work_class,
                        ({sf_psf_dt}) AS issue_date,
                        {_trim_null("status_detail")} AS status,
                        TRY_CAST(TRIM(valuation) AS DOUBLE) AS declared_valuation_usd,
                        NULLIF(TRIM(CONCAT_WS(' ', {_trim_null("streetno")}, {_trim_null("streetname")})), '') AS address,
                        {_zip5_sql("postalcode")} AS postal_code,
                        NULL::VARCHAR AS contractor_name,
                        SUBSTR({_trim_null("description")}, 1, 1000) AS description,
                        now() AS ingested_at_utc
                    FROM t_sf_psf
                    WHERE ({sf_psf_trade}) IS NOT NULL
                      AND COALESCE({sf_psf_dt}, '') >= '2022-01-01'
                ) sub
                QUALIFY row_number() OVER (PARTITION BY permit_uid ORDER BY issue_date DESC NULLS LAST) = 1
                """
            )
            union_parts.append("SELECT * FROM p_mep_sf_psf")
            metros_ok.add("San Francisco")
            con.execute("DROP TABLE IF EXISTS t_sf_psf")

        if "sf_elec" in paths:
            _load_csv_utf8(con, paths["sf_elec"], "t_sf_el")
            if "sf_elec_contacts" in paths:
                _load_csv_utf8(con, paths["sf_elec_contacts"], "t_sf_el_c_raw")
                con.execute(
                    """
                    CREATE OR REPLACE TEMP TABLE t_sf_el_c AS
                    SELECT
                        NULLIF(TRIM(permit_number), '') AS pno,
                        ANY_VALUE(NULLIF(TRIM(company_name), '')) AS contractor_name
                    FROM t_sf_el_c_raw
                    WHERE NULLIF(TRIM(permit_number), '') IS NOT NULL
                      AND NULLIF(TRIM(company_name), '') IS NOT NULL
                    GROUP BY 1
                    """
                )
                con.execute("DROP TABLE IF EXISTS t_sf_el_c_raw")
            else:
                con.execute("CREATE OR REPLACE TEMP TABLE t_sf_el_c (pno VARCHAR, contractor_name VARCHAR)")
            con.execute(
                f"""
                CREATE OR REPLACE TEMP TABLE p_mep_sf_el AS
                SELECT * FROM (
                    SELECT
                        'sf_elec:' || COALESCE({_trim_null("e.permit_number")}, CAST(row_number() OVER () AS VARCHAR)) AS permit_uid,
                        'San Francisco' AS metro,
                        'CA' AS state,
                        {_trim_null("e.permit_number")} AS permit_number,
                        CASE
                            WHEN regexp_matches(LOWER(COALESCE(e.description, '')), '(fire alarm|smoke detector|life safety)') THEN 'fire_life_safety'
                            ELSE 'electrical'
                        END AS trade_category,
                        'Electrical Permit' AS work_class,
                        {_iso_date_sql("e.issued_date")} AS issue_date,
                        {_trim_null("e.status")} AS status,
                        TRY_CAST(TRIM(e.permit_valuation) AS DOUBLE) AS declared_valuation_usd,
                        NULLIF(TRIM(CONCAT_WS(' ', {_trim_null("e.street_number")}, {_trim_null("e.street_name")}, {_trim_null("e.street_suffix")})), '') AS address,
                        {_zip5_sql("e.zip_code")} AS postal_code,
                        c.contractor_name AS contractor_name,
                        SUBSTR({_trim_null("e.description")}, 1, 1000) AS description,
                        now() AS ingested_at_utc
                    FROM t_sf_el e
                    LEFT JOIN t_sf_el_c c ON {_trim_null("e.permit_number")} = c.pno
                    WHERE COALESCE({_iso_date_sql("e.issued_date")}, '') >= '2022-01-01'
                ) sub
                QUALIFY row_number() OVER (PARTITION BY permit_uid ORDER BY issue_date DESC NULLS LAST) = 1
                """
            )
            union_parts.append("SELECT * FROM p_mep_sf_el")
            metros_ok.add("San Francisco")
            con.execute("DROP TABLE IF EXISTS t_sf_el")
            con.execute("DROP TABLE IF EXISTS t_sf_el_c")

        if "sf_plumb" in paths:
            _load_csv_utf8(con, paths["sf_plumb"], "t_sf_pl")
            con.execute(
                f"""
                CREATE OR REPLACE TEMP TABLE p_mep_sf_pl AS
                SELECT * FROM (
                    SELECT
                        'sf_plumb:' || COALESCE({_trim_null("permit_number")}, CAST(row_number() OVER () AS VARCHAR)) AS permit_uid,
                        'San Francisco' AS metro,
                        'CA' AS state,
                        {_trim_null("permit_number")} AS permit_number,
                        CASE
                            WHEN regexp_matches(LOWER(COALESCE(description, '')), '(fire sprinkler|fire suppression|standpipe)') THEN 'fire_life_safety'
                            WHEN regexp_matches(LOWER(COALESCE(description, '')), '(hvac|furnace|heat pump|air handler|cooling tower|chiller|mechanical)') THEN 'hvac_mechanical'
                            ELSE 'plumbing_boiler'
                        END AS trade_category,
                        'Plumbing & Mechanical Permit' AS work_class,
                        {_iso_date_sql("issued_date")} AS issue_date,
                        {_trim_null("status")} AS status,
                        TRY_CAST(TRIM(valuation) AS DOUBLE) AS declared_valuation_usd,
                        NULLIF(TRIM(CONCAT_WS(' ', {_trim_null("street_number")}, {_trim_null("street_name")}, {_trim_null("street_suffix")})), '') AS address,
                        {_zip5_sql("zipcode")} AS postal_code,
                        NULL::VARCHAR AS contractor_name,
                        SUBSTR({_trim_null("description")}, 1, 1000) AS description,
                        now() AS ingested_at_utc
                    FROM t_sf_pl
                    WHERE COALESCE({_iso_date_sql("issued_date")}, '') >= '2022-01-01'
                ) sub
                QUALIFY row_number() OVER (PARTITION BY permit_uid ORDER BY issue_date DESC NULLS LAST) = 1
                """
            )
            union_parts.append("SELECT * FROM p_mep_sf_pl")
            metros_ok.add("San Francisco")
            con.execute("DROP TABLE IF EXISTS t_sf_pl")

        if "sf_bldg" in paths:
            _load_csv_utf8(con, paths["sf_bldg"], "t_sf_bl")
            sf_bl_trade = f"""
            CASE
                WHEN UPPER(COALESCE(fire_only_permit, '')) = 'Y' THEN 'fire_life_safety'
                ELSE {_mep_trade_from_text_sql("description", "'fire_life_safety'")}
            END
            """
            con.execute(
                f"""
                CREATE OR REPLACE TEMP TABLE p_mep_sf_bl AS
                SELECT * FROM (
                    SELECT
                        'sf_bldg:' || COALESCE({_trim_null("permit_number")}, CAST(row_number() OVER () AS VARCHAR)) AS permit_uid,
                        'San Francisco' AS metro,
                        'CA' AS state,
                        {_trim_null("permit_number")} AS permit_number,
                        ({sf_bl_trade}) AS trade_category,
                        COALESCE({_trim_null("permit_type_definition")}, {_trim_null("existing_use")}) AS work_class,
                        {_iso_date_sql("issued_date")} AS issue_date,
                        {_trim_null("status")} AS status,
                        COALESCE(TRY_CAST(TRIM(revised_cost) AS DOUBLE), TRY_CAST(TRIM(estimated_cost) AS DOUBLE)) AS declared_valuation_usd,
                        NULLIF(TRIM(CONCAT_WS(' ', {_trim_null("street_number")}, {_trim_null("street_name")}, {_trim_null("street_suffix")})), '') AS address,
                        {_zip5_sql("zipcode")} AS postal_code,
                        NULL::VARCHAR AS contractor_name,
                        SUBSTR({_trim_null("description")}, 1, 1000) AS description,
                        now() AS ingested_at_utc
                    FROM t_sf_bl
                    WHERE COALESCE({_iso_date_sql("issued_date")}, '') >= '2022-01-01'
                ) sub
                QUALIFY row_number() OVER (PARTITION BY permit_uid ORDER BY issue_date DESC NULLS LAST) = 1
                """
            )
            union_parts.append("SELECT * FROM p_mep_sf_bl")
            metros_ok.add("San Francisco")
            con.execute("DROP TABLE IF EXISTS t_sf_bl")

        # 5. Los Angeles, CA (67is-svtd + ysqd-apz7 + pi9x-tg5x)
        if "la_mech" in paths:
            _load_csv_utf8(con, paths["la_mech"], "t_la_me")
            con.execute(
                f"""
                CREATE OR REPLACE TEMP TABLE p_mep_la_mech AS
                SELECT * FROM (
                    SELECT
                        'la_mech:' || COALESCE({_trim_null("permit_nbr")}, CAST(row_number() OVER () AS VARCHAR)) AS permit_uid,
                        'Los Angeles' AS metro,
                        'CA' AS state,
                        {_trim_null("permit_nbr")} AS permit_number,
                        CASE
                            WHEN UPPER(COALESCE(permit_type, '')) = 'ELEVATOR' THEN 'elevator'
                            WHEN UPPER(COALESCE(permit_type, '')) = 'FIRE SPRINKLER' THEN 'fire_life_safety'
                            WHEN UPPER(COALESCE(permit_type, '')) = 'HVAC' THEN 'hvac_mechanical'
                            WHEN UPPER(COALESCE(permit_type, '')) IN ('PLUMBING', 'PRESSURE VESSEL') THEN 'plumbing_boiler'
                            ELSE {_mep_trade_from_text_sql("work_desc", "'hvac_mechanical'")}
                        END AS trade_category,
                        NULLIF(TRIM(CONCAT_WS(' - ', {_trim_null("permit_sub_type")}, {_trim_null("permit_type")})), '') AS work_class,
                        {_iso_date_sql("issue_date")} AS issue_date,
                        {_trim_null("status_desc")} AS status,
                        NULL::DOUBLE AS declared_valuation_usd,
                        {_trim_null("primary_address")} AS address,
                        {_zip5_sql("zip_code")} AS postal_code,
                        NULL::VARCHAR AS contractor_name,
                        SUBSTR(COALESCE({_trim_null("work_desc")}, {_trim_null("use_desc")}), 1, 1000) AS description,
                        now() AS ingested_at_utc
                    FROM t_la_me
                    WHERE COALESCE({_iso_date_sql("issue_date")}, '') >= '2022-01-01'
                ) sub
                QUALIFY row_number() OVER (PARTITION BY permit_uid ORDER BY issue_date DESC NULLS LAST) = 1
                """
            )
            union_parts.append("SELECT * FROM p_mep_la_mech")
            metros_ok.add("Los Angeles")
            con.execute("DROP TABLE IF EXISTS t_la_me")

        if "la_elec" in paths:
            _load_csv_utf8(con, paths["la_elec"], "t_la_el")
            con.execute(
                f"""
                CREATE OR REPLACE TEMP TABLE p_mep_la_elec AS
                SELECT * FROM (
                    SELECT
                        'la_elec:' || COALESCE({_trim_null("permit_nbr")}, CAST(row_number() OVER () AS VARCHAR)) AS permit_uid,
                        'Los Angeles' AS metro,
                        'CA' AS state,
                        {_trim_null("permit_nbr")} AS permit_number,
                        CASE
                            WHEN regexp_matches(LOWER(COALESCE(work_desc, '')), '(fire alarm|smoke detector|life safety)') THEN 'fire_life_safety'
                            ELSE 'electrical'
                        END AS trade_category,
                        NULLIF(TRIM(CONCAT_WS(' - ', {_trim_null("permit_sub_type")}, {_trim_null("permit_type")})), '') AS work_class,
                        {_iso_date_sql("issue_date")} AS issue_date,
                        {_trim_null("status_desc")} AS status,
                        NULL::DOUBLE AS declared_valuation_usd,
                        {_trim_null("primary_address")} AS address,
                        {_zip5_sql("zip_code")} AS postal_code,
                        NULL::VARCHAR AS contractor_name,
                        SUBSTR(COALESCE({_trim_null("work_desc")}, {_trim_null("use_desc")}), 1, 1000) AS description,
                        now() AS ingested_at_utc
                    FROM t_la_el
                    WHERE COALESCE({_iso_date_sql("issue_date")}, '') >= '2022-01-01'
                ) sub
                QUALIFY row_number() OVER (PARTITION BY permit_uid ORDER BY issue_date DESC NULLS LAST) = 1
                """
            )
            union_parts.append("SELECT * FROM p_mep_la_elec")
            metros_ok.add("Los Angeles")
            con.execute("DROP TABLE IF EXISTS t_la_el")

        if "la_bldg" in paths:
            _load_csv_utf8(con, paths["la_bldg"], "t_la_bl")
            la_bl_trade = _mep_trade_from_text_sql("work_desc", "NULL")
            con.execute(
                f"""
                CREATE OR REPLACE TEMP TABLE p_mep_la_bldg AS
                SELECT * FROM (
                    SELECT
                        'la_bldg:' || COALESCE({_trim_null("permit_nbr")}, CAST(row_number() OVER () AS VARCHAR)) AS permit_uid,
                        'Los Angeles' AS metro,
                        'CA' AS state,
                        {_trim_null("permit_nbr")} AS permit_number,
                        ({la_bl_trade}) AS trade_category,
                        NULLIF(TRIM(CONCAT_WS(' - ', {_trim_null("permit_sub_type")}, {_trim_null("permit_type")})), '') AS work_class,
                        {_iso_date_sql("issue_date")} AS issue_date,
                        {_trim_null("status_desc")} AS status,
                        TRY_CAST(TRIM(valuation) AS DOUBLE) AS declared_valuation_usd,
                        {_trim_null("primary_address")} AS address,
                        {_zip5_sql("zip_code")} AS postal_code,
                        NULL::VARCHAR AS contractor_name,
                        SUBSTR(COALESCE({_trim_null("work_desc")}, {_trim_null("use_desc")}), 1, 1000) AS description,
                        now() AS ingested_at_utc
                    FROM t_la_bl
                    WHERE ({la_bl_trade}) IS NOT NULL
                      AND COALESCE({_iso_date_sql("issue_date")}, '') >= '2022-01-01'
                ) sub
                QUALIFY row_number() OVER (PARTITION BY permit_uid ORDER BY issue_date DESC NULLS LAST) = 1
                """
            )
            union_parts.append("SELECT * FROM p_mep_la_bldg")
            metros_ok.add("Los Angeles")
            con.execute("DROP TABLE IF EXISTS t_la_bl")

        if len(metros_ok) < 4:
            raise RuntimeError(f"Expected >= 4 metros in metro_commercial_mep_permits; got {metros_ok} ({source_counts})")

        rows, idxs = publish_duckdb_query_to_lance(
            con,
            " UNION ALL ".join(union_parts),
            uri,
            btree_cols=[
                "permit_uid",
                "permit_number",
                "issue_date",
                "postal_code",
                "contractor_name",
            ],
            bitmap_cols=[
                "metro",
                "state",
                "trade_category",
                "status",
            ],
            stage_root=ds_stage,
        )
        wm_str = f"{wm} metros={sorted(metros_ok)} sources={source_counts}"
        ledger_finish(
            LEDGER_TABLE,
            rid,
            feed=FEED,
            dataset=ds_name,
            dataset_uri=uri,
            status="success",
            rows_written=rows,
            indices_built=idxs,
            watermark=wm_str[:500],
        )
        return {"dataset": ds_name, "uri": uri, "rows": rows, "indices": idxs, "metros": sorted(metros_ok), "sources": source_counts}
    except Exception as exc:
        err_msg = f"{type(exc).__name__}: {exc}"
        ledger_finish(
            LEDGER_TABLE,
            rid,
            feed=FEED,
            dataset=ds_name,
            dataset_uri=uri,
            status="failed",
            rows_written=0,
            indices_built=[],
            watermark=wm,
            error=err_msg,
        )
        raise
    finally:
        for t in (
            "p_mep_austin",
            "p_mep_sea_el",
            "p_mep_sea_bl",
            "p_mep_chicago",
            "p_mep_sf_psf",
            "p_mep_sf_el",
            "p_mep_sf_pl",
            "p_mep_sf_bl",
            "p_mep_la_mech",
            "p_mep_la_elec",
            "p_mep_la_bldg",
        ):
            con.execute(f"DROP TABLE IF EXISTS {t}")
        shutil.rmtree(ds_stage, ignore_errors=True)


# ---------------------------------------------------------------------------
# Modal Worker Entrypoint
# ---------------------------------------------------------------------------


@app.function(
    secrets=MODAL_SECRETS,
    cpu=8,
    memory=32768,
    ephemeral_disk=524288,
    timeout=7200,
    retries=0,
)
def ingest_all(trigger_callback_url: str | None = None, only: str = "") -> dict:
    """Build and publish all 4 building mechanical equipment, facade/scaffold, and
    multi-metro commercial MEP permit datasets to Cloudflare R2 Lance v2.1.
    """
    import duckdb

    wanted = {x.strip() for x in only.split(",") if x.strip()}
    unknown = wanted - set(ALL_DATASETS)
    if unknown:
        raise ValueError(f"Unknown dataset filter(s) in only={only!r}: {sorted(unknown)}")

    def _want(name: str) -> bool:
        return not wanted or name in wanted

    stage = tempfile.mkdtemp(prefix="bldg_equip_insp_")
    spill_dir = os.path.join(stage, "duckdb_spill")
    os.makedirs(spill_dir, exist_ok=True)
    wm = utc_watermark()

    con = duckdb.connect(":memory:")
    con.execute("PRAGMA threads=8;")
    con.execute(f"PRAGMA temp_directory='{spill_dir}';")

    datasets_summary: dict[str, dict] = {}
    errors: dict[str, str] = {}
    builders = [
        ("tx_tdlr_boilers_and_elevators", _build_tx_tdlr_boilers_and_elevators),
        ("nyc_building_mechanical_equipment", _build_nyc_building_mechanical_equipment),
        ("exterior_facade_and_scaffold_inspections", _build_exterior_facade_and_scaffold_inspections),
        ("metro_commercial_mep_permits", _build_metro_commercial_mep_permits),
    ]

    try:
        for ds_name, fn in builders:
            if not _want(ds_name):
                continue
            t0 = time.monotonic()
            print(f"\n========== [START] {ds_name} ==========", flush=True)
            try:
                res = fn(con, stage, wm)
                res["elapsed_sec"] = round(time.monotonic() - t0, 1)
                datasets_summary[ds_name] = res
                print(
                    f"========== [DONE] {ds_name}: rows={res['rows']:,} in {res['elapsed_sec']}s ==========",
                    flush=True,
                )
            except Exception as exc:  # noqa: BLE001
                err_s = f"{type(exc).__name__}: {exc}"
                errors[ds_name] = err_s
                print(f"========== [ERROR] {ds_name}: {err_s} ==========", flush=True)

        total_rows = sum(d.get("rows", 0) for d in datasets_summary.values())
        payload = {
            "status": "success" if not errors else "failed",
            "feed": FEED,
            "ledger_table": LEDGER_TABLE,
            "total_rows": total_rows,
            "datasets": datasets_summary,
            "errors": errors,
        }
        if errors:
            raise RuntimeError(f"building_equipment_inspections failed datasets: {errors}")
        return payload
    finally:
        post_trigger_callback(
            trigger_callback_url,
            {
                "status": "success" if (datasets_summary and not errors) else "failed",
                "feed": FEED,
                "total_rows": sum(d.get("rows", 0) for d in datasets_summary.values()),
                "datasets": {k: v.get("rows", 0) for k, v in datasets_summary.items()},
                "errors": errors,
            },
        )
        con.close()
        shutil.rmtree(stage, ignore_errors=True)
