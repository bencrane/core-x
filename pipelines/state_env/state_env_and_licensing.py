"""Modal pipeline — State spill incident databases, state remediation/brownfield/UST registries,
and unified environmental, abatement, demolition, and hazmat contractor licensing registry (state boards + CSLB + SAM + FMCSA).
"""

from __future__ import annotations

import os
import shutil
import tempfile

import modal

from core.name_norm import name_norm
from pipelines._shared.public_ingest_common import (
    ACTIVE_BASE,
    MODAL_SECRETS,
    build_ingest_image,
    download_socrata_soda_csv,
    fetch_arcgis_layer_jsonl,
    ledger_finish,
    ledger_start,
    post_trigger_callback,
    publish_duckdb_query_to_lance,
    r2_storage_options,
    sql_ident,
    utc_watermark,
)

FEED = "state_env"
LEDGER_TABLE = "state_env_runs"

app = modal.App("state-env-pipelines", image=build_ingest_image(local_packages=("pipelines.state_env",)))


def _pick_expr(cols: list[str], *candidates: str) -> str:
    lower_map = {c.lower(): c for c in cols}
    for cand in candidates:
        actual = lower_map.get(cand.lower())
        if actual:
            return f"NULLIF(TRIM(CAST({sql_ident(actual)} AS VARCHAR)), '')"
    # Fuzzy substring fallback
    for cand in candidates:
        cl = cand.lower()
        for c in cols:
            if cl in c.lower():
                return f"NULLIF(TRIM(CAST({sql_ident(c)} AS VARCHAR)), '')"
    return "NULL::VARCHAR"


def _download_socrata_csv(domain: str, view_id: str, dest: str, *, where: str | None = None, max_rows: int = 1_000_000) -> int:
    return download_socrata_soda_csv(domain, view_id, dest, where=where, max_rows=max_rows)


def _load_source_to_temp(con, path: str, tbl: str, is_json: bool = False) -> list[str]:
    if is_json:
        con.execute(
            f"CREATE OR REPLACE TEMP TABLE _jtmp AS "
            f"SELECT * FROM read_json_auto('{path}', sample_size=-1, maximum_object_size=67108864)"
        )
        cols = [r[0] for r in con.execute("DESCRIBE _jtmp").fetchall()]
        casts = ", ".join(f"CAST({sql_ident(c)} AS VARCHAR) AS {sql_ident(c)}" for c in cols)
        con.execute(f"CREATE OR REPLACE TEMP TABLE {tbl} AS SELECT {casts} FROM _jtmp")
        con.execute("DROP TABLE IF EXISTS _jtmp")
        return cols
    con.execute(
        f"CREATE OR REPLACE TEMP TABLE {tbl} AS "
        f"SELECT * FROM read_csv('{path}', all_varchar=true, header=true, "
        f"quote='\"', escape='\"', strict_mode=false, ignore_errors=true)"
    )
    return [r[0] for r in con.execute(f"DESCRIBE {tbl}").fetchall()]


def _raw_json_expr(cols: list[str]) -> str:
    if not cols:
        return "NULL::VARCHAR"
    # DuckDB struct_pack with up to 60 columns for lossless audit trail
    keep = cols[:60]
    pairs = ", ".join(f"{sql_ident(c)} := {sql_ident(c)}" for c in keep)
    return f"CAST(to_json(struct_pack({pairs})) AS VARCHAR)"


@app.function(
    secrets=MODAL_SECRETS,
    cpu=6,
    memory=24576,
    ephemeral_disk=524288,
    timeout=2700,
    retries=0,
)
def ingest_state_spills(trigger_callback_url: str | None = None) -> dict:
    import duckdb

    ds_name = "state_spill_incidents"
    uri = ACTIVE_BASE + ds_name + "/"
    rid = ledger_start(LEDGER_TABLE, FEED, ds_name, uri)
    stage = tempfile.mkdtemp(prefix="state_spills_")
    wm = utc_watermark()
    status = "error"
    err_msg: str | None = None
    rows = 0

    sources = [
        ("NY", "ny_dec_spills", "data.ny.gov", "u44d-k5fk"),
        ("TX", "tx_tceq_spills", "data.texas.gov", "xagr-a3x2"),
        ("CT", "ct_spills_1996_2022", "data.ct.gov", "wr2a-rnsg"),
        ("CT", "ct_spills_2022_present", "data.ct.gov", "ffju-s5c5"),
        ("CT", "ct_ust_releases", "data.ct.gov", "yc6z-jrb5"),
        ("CO", "co_ops_petroleum_releases", "data.colorado.gov", "iimu-7683"),
    ]

    try:
        con = duckdb.connect(":memory:")
        con.execute("PRAGMA threads=6;")
        os.makedirs(os.path.join(stage, "spill"), exist_ok=True)
        con.execute(f"PRAGMA temp_directory='{os.path.join(stage, 'spill')}';")

        union_queries: list[str] = []
        counts_by_src: dict[str, str] = {}
        for st_code, src_tag, domain, view_id in sources:
            csv_path = os.path.join(stage, f"{src_tag}.csv")
            try:
                nb = _download_socrata_csv(domain, view_id, csv_path)
                print(f"[spills] {src_tag} ({domain}/{view_id}): {nb / 1e6:.2f} MB", flush=True)
                cols = _load_source_to_temp(con, csv_path, f"t_{src_tag}", is_json=False)
                n_src = con.execute(f"SELECT count(*) FROM t_{src_tag}").fetchone()[0]
                counts_by_src[src_tag] = str(n_src)
                if n_src == 0:
                    continue

                spill_no = _pick_expr(cols, "Spill Number", "incident_number", "Case Number", "Release Number", "Event ID", "id")
                spill_dt = _pick_expr(cols, "Spill Date", "Date Reported", "Incident Date", "Release Date", "Date")
                rep_dt = _pick_expr(cols, "Received Date", "Reported Date", "Date Reported", "Report Date")
                close_dt = _pick_expr(cols, "Close Date", "Closed Date", "Closure Date", "NFA Date")
                status_col = _pick_expr(cols, "Status", "Case Status", "Release Status")
                ent_expr = _pick_expr(cols, "Spill Name", "Site Name", "Facility Name", "Responsible Party", "Reported By", "Business Name", "Entity")
                addr_expr = _pick_expr(cols, "Street 1", "Address", "Location", "Street Address", "Incident Location")
                city_expr = _pick_expr(cols, "Locality", "City", "Town", "Municipality")
                county_expr = _pick_expr(cols, "County")
                zip_expr = _pick_expr(cols, "ZIP Code", "Zip", "Postal Code")
                mat_expr = _pick_expr(cols, "Material Name", "Material", "Product", "Substance", "Chemical", "Contaminant")
                qty_expr = _pick_expr(cols, "Quantity", "Amount", "Volume", "Estimated Amount")
                unit_expr = _pick_expr(cols, "Units", "Unit")
                cause_expr = _pick_expr(cols, "Contributing Factor", "Cause", "Source", "Release Source")
                lat_expr = _pick_expr(cols, "Latitude", "Lat")
                lon_expr = _pick_expr(cols, "Longitude", "Lon", "Lng")
                is_open_expr = (
                    f"CASE WHEN {close_dt} IS NOT NULL THEN 'N' "
                    f"WHEN regexp_matches(UPPER(COALESCE({status_col}, '')), '(CLOSED|NFA|COMPLETE|RESOLVED)') THEN 'N' "
                    f"ELSE 'Y' END"
                )
                norm_ent = name_norm(ent_expr)
                proj_tbl = f"p_{src_tag}"
                con.execute(
                    f"""
                    CREATE OR REPLACE TEMP TABLE {proj_tbl} AS
                    SELECT
                        '{src_tag}:' || COALESCE({spill_no}, CAST(row_number() OVER () AS VARCHAR)) AS spill_uid,
                        '{st_code}' AS source_state,
                        '{src_tag}' AS source_dataset,
                        {spill_no} AS spill_number,
                        {spill_dt} AS spill_date,
                        {rep_dt} AS reported_date,
                        {close_dt} AS close_date,
                        {is_open_expr} AS is_open,
                        {ent_expr} AS entity_or_site_name,
                        {norm_ent} AS normalized_entity_name,
                        {addr_expr} AS street_address,
                        {city_expr} AS city,
                        {county_expr} AS county,
                        {zip_expr} AS zip_code,
                        {mat_expr} AS material_spilled,
                        {qty_expr} AS quantity,
                        {unit_expr} AS units,
                        {cause_expr} AS spill_cause,
                        {lat_expr} AS latitude,
                        {lon_expr} AS longitude,
                        {_raw_json_expr(cols)} AS raw_json
                    FROM t_{src_tag}
                    """
                )
                union_queries.append(f"SELECT * FROM {proj_tbl}")
            except Exception as exc:  # noqa: BLE001 — keep partial state feeds rather than aborting all states
                print(f"WARN [spills] {src_tag} failed: {type(exc).__name__}: {exc}", flush=True)
                counts_by_src[src_tag] = f"ERR:{type(exc).__name__}"

        if not union_queries:
            raise RuntimeError("No state spill datasets succeeded")

        rows, idxs = publish_duckdb_query_to_lance(
            con,
            " UNION ALL ".join(union_queries),
            uri,
            btree_cols=["spill_uid", "spill_number", "normalized_entity_name", "spill_date", "zip_code"],
            bitmap_cols=["source_state", "is_open"],
            stage_root=stage,
        )
        ledger_finish(LEDGER_TABLE, rid, feed=FEED, dataset=ds_name, dataset_uri=uri, status="success", rows_written=rows, indices_built=idxs, watermark=f"{wm} {counts_by_src}"[:200])
        status = "success"
        return {"status": "success", "dataset": ds_name, "rows": rows, "sources": counts_by_src}
    except Exception as exc:
        err_msg = f"{type(exc).__name__}: {exc}"
        ledger_finish(LEDGER_TABLE, rid, feed=FEED, dataset=ds_name, dataset_uri=uri, status="error", rows_written=0, indices_built=[], watermark=wm, error=err_msg)
        raise
    finally:
        shutil.rmtree(stage, ignore_errors=True)
        post_trigger_callback(trigger_callback_url, {"status": status, "feed": ds_name, "rows": rows, "error": err_msg})


@app.function(
    secrets=MODAL_SECRETS,
    cpu=6,
    memory=24576,
    ephemeral_disk=524288,
    timeout=2700,
    retries=0,
)
def ingest_state_remediation_sites(trigger_callback_url: str | None = None) -> dict:
    import duckdb

    ds_name = "state_remediation_sites"
    uri = ACTIVE_BASE + ds_name + "/"
    rid = ledger_start(LEDGER_TABLE, FEED, ds_name, uri)
    stage = tempfile.mkdtemp(prefix="state_rem_")
    wm = utc_watermark()
    status = "error"
    err_msg: str | None = None
    rows = 0

    socrata_sources = [
        ("NY", "remediation", "ny_env_remediation", "data.ny.gov", "c6ci-rzpg"),
        ("NY", "bulk_storage", "ny_bulk_storage", "data.ny.gov", "pteg-c78n"),
        ("NY", "brownfield", "ny_brownfield_certs", "data.ny.gov", "ir93-7qzi"),
        ("NY", "oer_cleanup", "nyc_oer_cleanup", "data.cityofnewyork.us", "3279-pp7v"),
        ("TX", "hazwaste_nor", "tx_tceq_nor", "data.texas.gov", "7q9q-nnv7"),
        ("CT", "contaminated_site", "ct_contaminated", "data.ct.gov", "xcxg-6jqp"),
        ("CT", "ust", "ct_ust_details", "data.ct.gov", "utni-rddb"),
        ("CT", "ust_enforcement", "ct_ust_enf", "data.ct.gov", "sfgx-68fy"),
        ("CO", "storage_tank", "co_ops_tanks", "data.colorado.gov", "qszy-xfii"),
        ("DE", "brownfield", "de_brownfields", "data.delaware.gov", "2y82-4pak"),
        ("DE", "ust", "de_usts", "data.delaware.gov", "jaq4-q4vs"),
        ("OR", "brownfield", "or_brownfields", "data.oregon.gov", "9xcp-qgv6"),
    ]
    arcgis_sources = [
        ("FL", "cleanup", "fl_fdep_cleanup_sp", "https://ca.dep.state.fl.us/arcgis/rest/services/OpenData/CLEANUP_SP/MapServer/0"),
        ("FL", "brownfield", "fl_fdep_brownfields", "https://ca.dep.state.fl.us/arcgis/rest/services/OpenData/BROWNFIELD_AREAS/MapServer/0"),
        ("FL", "hazwaste", "fl_fdep_chaz", "https://ca.dep.state.fl.us/arcgis/rest/services/OpenData/CHAZ/MapServer/0"),
    ]

    try:
        con = duckdb.connect(":memory:")
        con.execute("PRAGMA threads=6;")
        os.makedirs(os.path.join(stage, "spill"), exist_ok=True)
        con.execute(f"PRAGMA temp_directory='{os.path.join(stage, 'spill')}';")

        union_queries: list[str] = []
        counts_by_src: dict[str, str] = {}

        def _project_rem(st_code: str, ptype: str, tag: str, cols: list[str]):
            site_code = _pick_expr(cols, "Site Code", "Facility ID", "DEP_ID", "EPA ID", "Site ID", "Program ID", "Project Number", "ObjectID", "id")
            site_name = _pick_expr(cols, "Site Name", "Facility Name", "Project Name", "Area Name", "Name", "Business Name")
            addr = _pick_expr(cols, "Address", "Address1", "Street Address", "Location", "Street")
            city = _pick_expr(cols, "City", "Locality", "Town", "Municipality")
            county = _pick_expr(cols, "County")
            zip_c = _pick_expr(cols, "ZIP Code", "ZIP", "Postal Code")
            st_val = _pick_expr(cols, "Site Class", "Status", "Cleanup Status", "Program Status", "Facility Status", "Remediation Status")
            contam = _pick_expr(cols, "Contaminants", "Program Type", "Program", "Waste Type", "Substance", "Class", "Hazard")
            lat = _pick_expr(cols, "_geom_lat", "Latitude", "Lat")
            lon = _pick_expr(cols, "_geom_lon", "Longitude", "Lon", "Lng")
            proj_tbl = f"p_{tag}"
            con.execute(
                f"""
                CREATE OR REPLACE TEMP TABLE {proj_tbl} AS
                SELECT
                    '{tag}:' || COALESCE({site_code}, CAST(row_number() OVER () AS VARCHAR)) AS site_uid,
                    '{st_code}' AS source_state,
                    '{ptype}' AS program_type,
                    {site_code} AS site_code,
                    {site_name} AS site_name,
                    {name_norm(site_name)} AS normalized_site_name,
                    {addr} AS street_address,
                    {city} AS city,
                    {county} AS county,
                    {zip_c} AS zip_code,
                    {st_val} AS status,
                    {contam} AS contaminants_or_class,
                    {lat} AS latitude,
                    {lon} AS longitude,
                    {_raw_json_expr(cols)} AS raw_json
                FROM t_{tag}
                """
            )
            union_queries.append(f"SELECT * FROM {proj_tbl}")

        for st_code, ptype, tag, domain, view_id in socrata_sources:
            csv_path = os.path.join(stage, f"{tag}.csv")
            try:
                nb = _download_socrata_csv(domain, view_id, csv_path)
                print(f"[remediation] {tag}: {nb / 1e6:.2f} MB", flush=True)
                cols = _load_source_to_temp(con, csv_path, f"t_{tag}", is_json=False)
                n_src = con.execute(f"SELECT count(*) FROM t_{tag}").fetchone()[0]
                counts_by_src[tag] = str(n_src)
                if n_src > 0:
                    _project_rem(st_code, ptype, tag, cols)
            except Exception as exc:  # noqa: BLE001
                print(f"WARN [remediation] {tag} failed: {type(exc).__name__}: {exc}", flush=True)
                counts_by_src[tag] = f"ERR:{type(exc).__name__}"

        for st_code, ptype, tag, layer_url in arcgis_sources:
            jp = os.path.join(stage, f"{tag}.jsonl")
            try:
                fetch_arcgis_layer_jsonl(layer_url, jp, workers=10, batch_size=1000)
                cols = _load_source_to_temp(con, jp, f"t_{tag}", is_json=True)
                n_src = con.execute(f"SELECT count(*) FROM t_{tag}").fetchone()[0]
                counts_by_src[tag] = str(n_src)
                if n_src > 0:
                    _project_rem(st_code, ptype, tag, cols)
            except Exception as exc:  # noqa: BLE001
                print(f"WARN [remediation] {tag} failed: {type(exc).__name__}: {exc}", flush=True)
                counts_by_src[tag] = f"ERR:{type(exc).__name__}"

        if not union_queries:
            raise RuntimeError("No state remediation site datasets succeeded")

        rows, idxs = publish_duckdb_query_to_lance(
            con,
            " UNION ALL ".join(union_queries),
            uri,
            btree_cols=["site_uid", "site_code", "normalized_site_name", "zip_code"],
            bitmap_cols=["source_state", "program_type"],
            stage_root=stage,
        )
        ledger_finish(LEDGER_TABLE, rid, feed=FEED, dataset=ds_name, dataset_uri=uri, status="success", rows_written=rows, indices_built=idxs, watermark=f"{wm} ok={sum(1 for v in counts_by_src.values() if not v.startswith('ERR'))}/{len(counts_by_src)}")
        status = "success"
        return {"status": "success", "dataset": ds_name, "rows": rows, "sources": counts_by_src}
    except Exception as exc:
        err_msg = f"{type(exc).__name__}: {exc}"
        ledger_finish(LEDGER_TABLE, rid, feed=FEED, dataset=ds_name, dataset_uri=uri, status="error", rows_written=0, indices_built=[], watermark=wm, error=err_msg)
        raise
    finally:
        shutil.rmtree(stage, ignore_errors=True)
        post_trigger_callback(trigger_callback_url, {"status": status, "feed": ds_name, "rows": rows, "error": err_msg})


@app.function(
    secrets=MODAL_SECRETS,
    cpu=6,
    memory=24576,
    ephemeral_disk=524288,
    timeout=2700,
    retries=0,
)
def ingest_remediation_contractors(trigger_callback_url: str | None = None) -> dict:
    import duckdb
    import lance

    ds_name = "remediation_contractors_registry"
    uri = ACTIVE_BASE + ds_name + "/"
    rid = ledger_start(LEDGER_TABLE, FEED, ds_name, uri)
    stage = tempfile.mkdtemp(prefix="rem_contractors_")
    wm = utc_watermark()
    status = "error"
    err_msg: str | None = None
    rows = 0

    try:
        so = r2_storage_options()
        con = duckdb.connect(":memory:")
        con.execute("PRAGMA threads=6;")
        os.makedirs(os.path.join(stage, "spill"), exist_ok=True)
        con.execute(f"PRAGMA temp_directory='{os.path.join(stage, 'spill')}';")

        union_queries: list[str] = []
        counts: dict[str, str] = {}

        # A. State Socrata specialty contractor boards
        nyc_bic_where = "export_date IS NOT NULL"
        try:
            import requests

            resp = requests.get(
                "https://data.cityofnewyork.us/resource/cspg-yi7g.json?$select=max(export_date)%20as%20max_dt",
                timeout=20,
            )
            if resp.ok:
                payload = resp.json()
                max_dt = (payload[0].get("max_dt") if payload else None) or ""
                if max_dt:
                    nyc_bic_where = f"export_date = '{max_dt}'"
        except Exception as exc:  # noqa: BLE001
            print(f"WARN [contractors] nyc_bic max(export_date) lookup failed: {exc}", flush=True)
        print(f"[contractors] nyc_demolition_registrants filter: {nyc_bic_where}", flush=True)

        board_specs = [
            ("tx_tdlr", "TX", "mold_asbestos_env", "data.texas.gov", "7358-krk7",
             "upper(license_type) like '%MOLD%' OR upper(license_type) like '%ASBESTOS%' OR upper(license_type) like '%LEAD%' OR upper(license_type) like '%ENVIRON%' OR upper(license_type) like '%WATER WELL%'",
             None),
            ("ny_mold_contractors", "NY", "mold_contractor", "data.ny.gov", "ikqx-ispy", None, None),
            ("ny_mold_individuals", "NY", "mold_individual", "data.ny.gov", "h6jr-vxqt", None, None),
            ("nyc_demolition_registrants", "NY", "demolition", "data.cityofnewyork.us", "cspg-yi7g", nyc_bic_where, None),
            ("nyc_asbestos_investigators", "NY", "asbestos", "data.cityofnewyork.us", "m64p-r9hk", None, None),
            ("il_idph_asbestos", "IL", "asbestos", "illinois-edp.data.socrata.com", "kt5u-9dcu", None, None),
            ("il_idph_lead", "IL", "lead", "illinois-edp.data.socrata.com", "vpwp-h7xr", None, None),
            ("de_asbestos_vendors", "DE", "asbestos", "data.delaware.gov", "f677-ahd9", None, None),
            ("wa_lni_specialty", "WA", "abatement_demo_env", "data.wa.gov", "m8qx-ubtq",
             "upper(businessname) like '%ASBESTOS%' OR upper(businessname) like '%ABATEMENT%' OR upper(businessname) like '%DEMOLIT%' OR upper(businessname) like '%HAZMAT%' OR upper(businessname) like '%REMEDIAT%' OR upper(businessname) like '%TANK%' OR upper(businessname) like '%ENVIRON%'",
             None),
        ]
        for tag, st_code, cat, domain, view_id, soda_where, where_tpl in board_specs:
            cp = os.path.join(stage, f"{tag}.csv")
            try:
                nr = _download_socrata_csv(domain, view_id, cp, where=soda_where, max_rows=500_000)
                print(f"[contractors] {tag}: {nr:,} rows via SODA", flush=True)
                cols = _load_source_to_temp(con, cp, f"t_{tag}", is_json=False)
                lic_c = _pick_expr(
                    cols,
                    "license_number", "License Number", "bic_number",
                    "certification_number", "Certification Number", "Registration Number",
                    "contractor_id_numb", "contractoridno", "certno",
                    "contractorlicensenumber", "ID",
                )
                bn_c = _pick_expr(
                    cols,
                    "business_name", "Business Name", "businessname", "account_name",
                    "contractor_name", "contractorname", "Company Name", "COMPANY",
                    "Contractor Name", "Firm Name", "name", "Name",
                )
                if bn_c == "NULL::VARCHAR":
                    fn_c = _pick_expr(cols, "first_name", "First Name")
                    ln_c = _pick_expr(cols, "last_name", "Last Name")
                    if fn_c != "NULL::VARCHAR" or ln_c != "NULL::VARCHAR":
                        bn_c = f"NULLIF(TRIM(CONCAT_WS(' ', {fn_c}, {ln_c})), '')"
                else:
                    own_c = _pick_expr(cols, "owner_name", "Owner Name", "primaryprincipalname")
                    if own_c != "NULL::VARCHAR":
                        bn_c = f"COALESCE({bn_c}, {own_c})"
                dba_c = _pick_expr(cols, "dba_name", "DBA Name", "DBA", "Doing Business As", "trade_name")
                lt_c = _pick_expr(
                    cols,
                    "license_type", "License Type", "specialtycode1desc",
                    "contractorlicensetypecodedesc", "application_type", "certtype",
                    "Specialty", "Primary Specialty", "Category", "Classification", "Type",
                )
                st_c = _pick_expr(cols, "license_status", "contractorlicensestatus", "Status", "License Status", "Primary Status")
                addr_c = _pick_expr(cols, "business_address_line1", "address", "address1", "Business Address", "Address", "Street Address", "Mailing Address", "Address 1")
                city_c = _pick_expr(cols, "city", "City", "Business City")
                state_c = _pick_expr(cols, "state", "State", "Business State")
                zip_c = _pick_expr(cols, "zip_code", "zipcode", "zip", "postcode", "ZIP Code", "Zip", "Business Zip", "Postal Code")
                ph_c = _pick_expr(cols, "business_telephone", "phone", "phone1", "phonenumber", "telephone", "Phone", "Telephone", "Business Phone")
                em_c = _pick_expr(cols, "email", "Email", "Website", "URL")
                exp_c = _pick_expr(
                    cols,
                    "expiration_date", "license_expiration_date_mmddccyy",
                    "cert_expiration_date", "cepxiredate", "expdate",
                    "licenseexpirationdate", "Expiration Date", "License Expiration", "Expires",
                )

                where_sql = ""
                if where_tpl:
                    where_sql = "WHERE " + where_tpl.format(lt=lt_c, bn=bn_c)

                pt = f"p_{tag}"
                con.execute(
                    f"""
                    CREATE OR REPLACE TEMP TABLE {pt} AS
                    WITH base AS (
                        SELECT
                            row_number() OVER () AS rn_fallback,
                            {lic_c} AS license_or_reg_id,
                            {bn_c} AS business_name,
                            {dba_c} AS dba_name,
                            {st_c} AS status,
                            {addr_c} AS street_address,
                            {city_c} AS city,
                            COALESCE({state_c}, '{st_code}') AS state,
                            {zip_c} AS zip_code,
                            {ph_c} AS phone,
                            {em_c} AS email_or_url,
                            {exp_c} AS expiration_date,
                            {lt_c} AS insurance_or_fleet_meta
                        FROM t_{tag}
                        {where_sql}
                    ),
                    normed AS (
                        SELECT
                            *,
                            {name_norm('business_name')} AS normalized_business_name
                        FROM base
                    )
                    SELECT
                        '{tag}:' || COALESCE(license_or_reg_id, CAST(rn_fallback AS VARCHAR)) AS contractor_uid,
                        '{tag}' AS source_system,
                        '{cat}' AS specialty_category,
                        license_or_reg_id,
                        business_name,
                        normalized_business_name,
                        dba_name,
                        status,
                        street_address,
                        city,
                        state,
                        zip_code,
                        phone,
                        email_or_url,
                        expiration_date,
                        insurance_or_fleet_meta
                    FROM normed
                    QUALIFY row_number() OVER (
                        PARTITION BY COALESCE(license_or_reg_id, normalized_business_name, CAST(rn_fallback AS VARCHAR))
                        ORDER BY expiration_date DESC NULLS LAST
                    ) = 1
                    """
                )
                n_s = con.execute(f"SELECT count(*) FROM {pt}").fetchone()[0]
                counts[tag] = str(n_s)
                if n_s > 0:
                    union_queries.append(f"SELECT * FROM {pt}")
            except Exception as exc:  # noqa: BLE001
                print(f"WARN [contractors] {tag} failed: {type(exc).__name__}: {exc}", flush=True)
                counts[tag] = f"ERR:{type(exc).__name__}"

        # B. 50-state R2 Lance licensing anchors: CA CSLB, SAM.gov active remediation firms, FMCSA hazmat carriers
        try:
            ds = lance.dataset("s3://data-sink/active/cslb_licenses/", storage_options=so)
            t = ds.scanner(
                columns=[
                    "license_number", "business_name", "business_name_2", "mailing_address",
                    "city", "state", "zip_code", "business_phone", "expiration_date",
                    "primary_status", "classifications_raw", "asbestos_registration",
                    "wc_insurance_company", "wc_expiration_date",
                ]
            ).to_table()
            con.register("r_cslb", t)
            con.execute(
                f"""
                CREATE OR REPLACE TEMP TABLE p_ca_cslb AS
                SELECT
                    'ca_cslb:' || COALESCE(CAST(license_number AS VARCHAR), '') AS contractor_uid,
                    'ca_cslb' AS source_system,
                    CASE
                        WHEN COALESCE(TRIM(asbestos_registration), '') <> '' OR regexp_matches(UPPER(COALESCE(classifications_raw, '')), '\\bASB\\b') THEN 'asbestos'
                        WHEN regexp_matches(UPPER(COALESCE(classifications_raw, '')), '\\b(HAZ|C-21|C21)\\b') THEN 'hazmat_demolition'
                        ELSE 'asbestos_demolition'
                    END AS specialty_category,
                    CAST(license_number AS VARCHAR) AS license_or_reg_id,
                    CAST(business_name AS VARCHAR) AS business_name,
                    {name_norm('business_name')} AS normalized_business_name,
                    CAST(business_name_2 AS VARCHAR) AS dba_name,
                    CAST(primary_status AS VARCHAR) AS status,
                    CAST(mailing_address AS VARCHAR) AS street_address,
                    CAST(city AS VARCHAR) AS city,
                    COALESCE(NULLIF(TRIM(CAST(state AS VARCHAR)), ''), 'CA') AS state,
                    CAST(zip_code AS VARCHAR) AS zip_code,
                    CAST(business_phone AS VARCHAR) AS phone,
                    NULL::VARCHAR AS email_or_url,
                    CAST(expiration_date AS VARCHAR) AS expiration_date,
                    'class=' || COALESCE(classifications_raw, '') || ';asb=' || COALESCE(asbestos_registration, '') || ';wc=' || COALESCE(wc_insurance_company, '') AS insurance_or_fleet_meta
                FROM r_cslb
                WHERE COALESCE(TRIM(asbestos_registration), '') <> ''
                   OR regexp_matches(UPPER(COALESCE(classifications_raw, '')), '\\b(ASB|C-22|C22|HAZ|C-21|C21)\\b')
                """
            )
            counts["ca_cslb"] = str(con.execute("SELECT count(*) FROM p_ca_cslb").fetchone()[0])
            union_queries.append("SELECT * FROM p_ca_cslb")
        except Exception as exc:  # noqa: BLE001
            print(f"WARN [contractors] ca_cslb failed: {exc}", flush=True)
            counts["ca_cslb"] = f"ERR:{type(exc).__name__}"

        try:
            ds = lance.dataset("s3://data-sink/active/sam_master_entities/", storage_options=so)
            t = ds.scanner(
                columns=[
                    "uei", "legal_business_name", "dba_name", "registration_expiration_date",
                    "physical_address_line_1", "physical_address_city", "physical_address_province_or_state",
                    "physical_address_zip_postal_code", "entity_url", "primary_naics", "naics_code_string",
                ]
            ).to_table()
            con.register("r_sam", t)
            con.execute(
                f"""
                CREATE OR REPLACE TEMP TABLE p_sam AS
                SELECT
                    'sam_gov:' || COALESCE(CAST(uei AS VARCHAR), '') AS contractor_uid,
                    'sam_gov' AS source_system,
                    'federal_remediation_hazmat' AS specialty_category,
                    CAST(uei AS VARCHAR) AS license_or_reg_id,
                    CAST(legal_business_name AS VARCHAR) AS business_name,
                    {name_norm('legal_business_name')} AS normalized_business_name,
                    CAST(dba_name AS VARCHAR) AS dba_name,
                    'ACTIVE' AS status,
                    CAST(physical_address_line_1 AS VARCHAR) AS street_address,
                    CAST(physical_address_city AS VARCHAR) AS city,
                    CAST(physical_address_province_or_state AS VARCHAR) AS state,
                    CAST(physical_address_zip_postal_code AS VARCHAR) AS zip_code,
                    NULL::VARCHAR AS phone,
                    CAST(entity_url AS VARCHAR) AS email_or_url,
                    CAST(registration_expiration_date AS VARCHAR) AS expiration_date,
                    'primary_naics=' || COALESCE(CAST(primary_naics AS VARCHAR), '') || ';naics=' || COALESCE(CAST(naics_code_string AS VARCHAR), '') AS insurance_or_fleet_meta
                FROM r_sam
                WHERE regexp_matches(COALESCE(CAST(naics_code_string AS VARCHAR), '') || ' ' || COALESCE(CAST(primary_naics AS VARCHAR), ''), '(562910|562112|562211|562998|238910)')
                """
            )
            counts["sam_gov"] = str(con.execute("SELECT count(*) FROM p_sam").fetchone()[0])
            union_queries.append("SELECT * FROM p_sam")
        except Exception as exc:  # noqa: BLE001
            print(f"WARN [contractors] sam_gov failed: {exc}", flush=True)
            counts["sam_gov"] = f"ERR:{type(exc).__name__}"

        try:
            ds = lance.dataset("s3://data-sink/active/fmcsa/census/", storage_options=so)
            t = ds.scanner(
                columns=[
                    "dot_number", "legal_name", "dba_name", "status_code", "hm_ind",
                    "phy_city", "phy_state", "phy_zip", "phone", "email_address", "power_units",
                ],
                filter="hm_ind = 'Y'",
            ).to_table()
            con.register("r_fmcsa", t)
            con.execute(
                f"""
                CREATE OR REPLACE TEMP TABLE p_fmcsa AS
                SELECT
                    'fmcsa_hm:' || COALESCE(CAST(dot_number AS VARCHAR), '') AS contractor_uid,
                    'fmcsa_hm' AS source_system,
                    'hazmat_transport' AS specialty_category,
                    CAST(dot_number AS VARCHAR) AS license_or_reg_id,
                    CAST(legal_name AS VARCHAR) AS business_name,
                    {name_norm('legal_name')} AS normalized_business_name,
                    CAST(dba_name AS VARCHAR) AS dba_name,
                    CAST(status_code AS VARCHAR) AS status,
                    NULL::VARCHAR AS street_address,
                    CAST(phy_city AS VARCHAR) AS city,
                    CAST(phy_state AS VARCHAR) AS state,
                    CAST(phy_zip AS VARCHAR) AS zip_code,
                    CAST(phone AS VARCHAR) AS phone,
                    CAST(email_address AS VARCHAR) AS email_or_url,
                    NULL::VARCHAR AS expiration_date,
                    'power_units=' || COALESCE(CAST(power_units AS VARCHAR), '') AS insurance_or_fleet_meta
                FROM r_fmcsa
                WHERE UPPER(TRIM(COALESCE(CAST(hm_ind AS VARCHAR), ''))) = 'Y'
                  AND UPPER(TRIM(COALESCE(CAST(status_code AS VARCHAR), ''))) = 'A'
                """
            )
            counts["fmcsa_hm"] = str(con.execute("SELECT count(*) FROM p_fmcsa").fetchone()[0])
            union_queries.append("SELECT * FROM p_fmcsa")
        except Exception as exc:  # noqa: BLE001
            print(f"WARN [contractors] fmcsa_hm failed: {exc}", flush=True)
            counts["fmcsa_hm"] = f"ERR:{type(exc).__name__}"

        if not union_queries:
            raise RuntimeError("No contractor licensing datasets succeeded")

        rows, idxs = publish_duckdb_query_to_lance(
            con,
            " UNION ALL ".join(union_queries),
            uri,
            btree_cols=["contractor_uid", "normalized_business_name", "license_or_reg_id", "zip_code"],
            bitmap_cols=["state", "specialty_category", "source_system"],
            stage_root=stage,
        )
        ledger_finish(LEDGER_TABLE, rid, feed=FEED, dataset=ds_name, dataset_uri=uri, status="success", rows_written=rows, indices_built=idxs, watermark=f"{wm} ok={sum(1 for v in counts.values() if not v.startswith('ERR'))}/{len(counts)}")
        status = "success"
        return {"status": "success", "dataset": ds_name, "rows": rows, "sources": counts}
    except Exception as exc:
        err_msg = f"{type(exc).__name__}: {exc}"
        ledger_finish(LEDGER_TABLE, rid, feed=FEED, dataset=ds_name, dataset_uri=uri, status="error", rows_written=0, indices_built=[], watermark=wm, error=err_msg)
        raise
    finally:
        shutil.rmtree(stage, ignore_errors=True)
        post_trigger_callback(trigger_callback_url, {"status": status, "feed": ds_name, "rows": rows, "error": err_msg})
