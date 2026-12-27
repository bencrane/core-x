"""Phase 7 — Cross-Spine SLED Vendor & Client-Acquisition Graph (`sled_vendor_profiles`).

Materializes the 7th canonical brand-neutral R2 Lance v2.1 dataset:
  `s3://data-sink/active/sled_vendor_profiles/`

Combines two complementary workstreams in 100% bounded DuckDB SQL (streaming projected
RecordBatchReaders from Cloudflare R2 Lance v2.1 with `SEMI JOIN` pushdown):

  Workstream 7.1 — Multi-Vertical SLED Vendor & Prospect Roll-Up:
    - Aggregates every observed SLED planholder, bid-tabulation bidder, runner-up (`bid_rank IN (2, 3)`),
      awardee (`sled_bidders_and_awards`), and active/expiring term-contract incumbent
      (`sled_active_and_expiring_contracts`) by `(normalized_company_name, primary_state)`.
    - Joins `sled_solicitations` to attach exact solicitation `broad_sector` and buyer portal context.

  Workstream 7.2 — Cross-Spine Corporate, Federal, Small-Business, Fleet & Regulatory Graph:
    - Left-joins SLED vendors onto `core-x` entity spines using canonical `core.name_norm` and
      `core.legal_name_base` keys:
        1. `gtm_sam_entities` + `entity_profile_gold` + `gtm_sam_person_contactability`
           (SAM UEI, CAGE, NAICS, federal award obligations, corporate domain, verified POC email/phone/LinkedIn)
        2. `crosswalk_sos_sam` + `sos_normalized_master` (Secretary of State corporate formation ID & active status)
        3. `sba_dsbs_certified_firms` + `sba_7a` + `sba_504` (8(a), SDVOSB, WOSB, HUBZone certs & SBA growth loans)
        4. `bridge_sam_fmcsa_domain` + `fmcsa/census_mail_ready` (USDOT number, fleet power units, carrier officer)
        5. `osha_inspections` + `osha_daily_triggers` (inspection count & recent enforcement penalty history)
    - Appends the `federal_sam_not_in_sled_bridge` expansion cohort: active, proven federal SAM/DSBS
      firms in high-margin non-civil sectors (`it_telecom`, `professional_services`, `healthcare_medical`,
      `facilities_trades`, `environmental_waste`, `general_supplies`) not yet observed in SLED in their
      home state, linked directly to live `open` SLED solicitations matching their state and sector/NAICS.
"""

from __future__ import annotations

import os
import shutil
import tempfile
from typing import Any

from core.name_norm import legal_name_base, name_norm
from pipelines._shared.public_ingest_common import (
    publish_duckdb_query_to_lance,
    r2_storage_options,
)
from pipelines.sled_procurement.schemas import (
    BIDDERS_URI,
    CONTRACTS_URI,
    PORTALS_URI,
    SOLICITATIONS_URI,
    VENDOR_PROFILES_BITMAP_COLS,
    VENDOR_PROFILES_BTREE_COLS,
    VENDOR_PROFILES_URI,
)

# Canonical R2 Lance v2.1 Spine URIs
GTM_SAM_ENTITIES_URI = "s3://data-sink/active/gtm_sam_entities/"
ENTITY_PROFILE_GOLD_URI = "s3://data-sink/active/entity_profile_gold/"
SAM_CONTACTABILITY_URI = "s3://data-sink/active/gtm_sam_person_contactability/"
CROSSWALK_SOS_SAM_URI = "s3://data-sink/active/crosswalk_sos_sam/"
SOS_MASTER_URI = "s3://data-sink/active/sos_normalized_master/"
SBA_DSBS_URI = "s3://data-sink/active/sba_dsbs_certified_firms/"
SBA_7A_URI = "s3://data-sink/active/sba_7a/"
SBA_504_URI = "s3://data-sink/active/sba_504/"
BRIDGE_SAM_FMCSA_URI = "s3://data-sink/active/bridge_sam_fmcsa_domain/"
FMCSA_MAIL_READY_URI = "s3://data-sink/active/fmcsa/census_mail_ready/"
OSHA_INSPECTIONS_URI = "s3://data-sink/active/osha_inspections/"
OSHA_TRIGGERS_URI = "s3://data-sink/active/osha_daily_triggers/"

HIGH_MARGIN_SECTORS_SQL = (
    "('it_telecom', 'professional_services', 'healthcare_medical', "
    "'facilities_trades', 'environmental_waste', 'general_supplies', 'fleet_equipment')"
)


def naics_to_sector_sql(col: str) -> str:
    """Deterministic SQL CASE mapping a 6-digit NAICS code to the 9 canonical `broad_sector` values."""
    return f"""
    CASE
        WHEN {col} IS NULL OR TRIM({col}) = '' THEN NULL
        WHEN {col} LIKE '5415%' OR {col} LIKE '51%' OR {col} LIKE '334%'
             OR {col} IN ('423430', '811212') THEN 'it_telecom'
        WHEN {col} LIKE '621%' OR {col} LIKE '622%' OR {col} LIKE '623%'
             OR {col} LIKE '3254%' OR {col} LIKE '3391%'
             OR {col} IN ('423450', '424210') THEN 'healthcare_medical'
        WHEN {col} LIKE '562%' OR {col} = '541620' THEN 'environmental_waste'
        WHEN {col} LIKE '5612%' OR {col} LIKE '5616%' OR {col} LIKE '5617%'
             OR {col} LIKE '238%' OR {col} LIKE '2362%' OR {col} LIKE '8113%' THEN 'facilities_trades'
        WHEN {col} LIKE '541%' OR {col} LIKE '5611%' OR {col} LIKE '5613%'
             OR {col} LIKE '5614%' OR {col} LIKE '52%' OR {col} LIKE '611%' THEN 'professional_services'
        WHEN {col} LIKE '237%' OR {col} LIKE '2361%' OR {col} LIKE '2123%'
             OR {col} IN ('324121', '327320', '327390') THEN 'construction_civil'
        WHEN {col} LIKE '333%' OR {col} LIKE '336%' OR {col} LIKE '484%'
             OR {col} LIKE '5324%'
             OR {col} IN ('423810', '423820', '423830', '423110', '532120') THEN 'fleet_equipment'
        WHEN {col} LIKE '423%' OR {col} LIKE '424%' OR {col} LIKE '31%'
             OR {col} LIKE '32%' OR {col} LIKE '33%' OR {col} LIKE '44%'
             OR {col} LIKE '45%' THEN 'general_supplies'
        ELSE NULL
    END
    """


def company_name_sector_fallback_sql(col: str) -> str:
    """Keyword fallback classifying company legal names when native SLED sector is 'other'."""
    return f"""
    CASE
        WHEN regexp_matches({col}, '\\b(PAVING|ASPHALT|EXCAVAT|HIGHWAY|BRIDGE|EARTHWORK|DREDG|ROADWAY|CIVIL|CONCRETE|GRADING|PIPELINE)\\b')
            THEN 'construction_civil'
        WHEN regexp_matches({col}, '\\b(SOFTWARE|TECH|TECHNOLOGY|TECHNOLOGIES|CYBER|TELECOM|CLOUD|SYSTEMS|DATA|NETWORK|IT |DIGITAL)\\b')
            THEN 'it_telecom'
        WHEN regexp_matches({col}, '\\b(MEDICAL|HEALTH|HEALTHCARE|PHARMA|CLINICAL|HOSPITAL|DENTAL|LABS|LABORATORY|DIAGNOSTIC|NURSING)\\b')
            THEN 'healthcare_medical'
        WHEN regexp_matches({col}, '\\b(ENVIRONMENTAL|WASTE|RECYCLING|REMEDIATION|ABATEMENT|HAZMAT|DISPOSAL|SANITATION)\\b')
            THEN 'environmental_waste'
        WHEN regexp_matches({col}, '\\b(HVAC|ROOFING|PLUMBING|ELECTRICAL|ELEVATOR|JANITORIAL|CUSTODIAL|LANDSCAP|SECURITY|FIRE|FACILITY|FACILITIES|MECHANICAL)\\b')
            THEN 'facilities_trades'
        WHEN regexp_matches({col}, '\\b(EQUIPMENT|RENTAL|FLEET|TRUCK|TRACTOR|MACHINERY|MOTORS|TRAILER|CRANE)\\b')
            THEN 'fleet_equipment'
        WHEN regexp_matches({col}, '\\b(CONSULTING|ADVISORS|ADVISORY|STAFFING|LEGAL|AUDIT|ACCOUNTING|ENGINEERING|ARCHITECT|SURVEYING|MARKETING)\\b')
            THEN 'professional_services'
        WHEN regexp_matches({col}, '\\b(SUPPLY|SUPPLIES|FOODS|UNIFORM|CHEMICAL|OFFICE|FURNITURE|PAPER|APPAREL|PACKAGING)\\b')
            THEN 'general_supplies'
        ELSE 'other'
    END
    """


def materialize_sled_vendor_profiles(
    *,
    stage_root: str = "/tmp",
    duckdb_memory_limit: str = "11GB",
    duckdb_threads: int = 4,
) -> tuple[int, list[str], dict[str, Any]]:
    """Build and publish `s3://data-sink/active/sled_vendor_profiles/` Lance v2.1 from R2 spines."""
    import duckdb
    import lance

    so = r2_storage_options()
    work_dir = tempfile.mkdtemp(prefix="sled_phase7_", dir=stage_root)
    spill_dir = os.path.join(work_dir, "duck_spill")
    os.makedirs(spill_dir, exist_ok=True)

    def rdr(uri: str, columns: list[str], flt: str | None = None):
        return lance.dataset(uri, storage_options=so).scanner(columns=columns, filter=flt).to_reader()

    con = duckdb.connect(":memory:")
    con.execute(f"SET memory_limit='{duckdb_memory_limit}';")
    con.execute(f"SET threads TO {duckdb_threads};")
    con.execute(f"SET temp_directory='{spill_dir}';")
    con.execute("SET preserve_insertion_order=false;")

    try:
        # -------------------------------------------------------------------
        # Step 1: Load SLED Solicitations, Portals, Bidders/Awards & Term Contracts
        # -------------------------------------------------------------------
        con.register(
            "portals_rdr",
            rdr(PORTALS_URI, ["source_uid", "state", "is_enabled"]),
        )
        con.execute(
            """
            CREATE TEMP TABLE state_portal_counts AS
            SELECT UPPER(TRIM(state)) AS state, count(DISTINCT source_uid) AS portals_in_state
            FROM portals_rdr
            WHERE is_enabled = true AND state IS NOT NULL AND TRIM(state) <> ''
            GROUP BY 1
            """
        )
        con.unregister("portals_rdr")

        con.register(
            "sol_rdr",
            rdr(
                SOLICITATIONS_URI,
                ["solicitation_uid", "source_uid", "state", "broad_sector", "naics_code", "status", "title"],
            ),
        )
        con.execute(
            """
            CREATE TEMP TABLE sol_dim AS
            SELECT
                solicitation_uid,
                source_uid,
                NULLIF(UPPER(TRIM(state)), '') AS state,
                COALESCE(NULLIF(TRIM(broad_sector), ''), 'other') AS broad_sector,
                NULLIF(TRIM(naics_code), '') AS naics_code,
                LOWER(TRIM(COALESCE(status, ''))) AS status,
                title
            FROM sol_rdr
            """
        )
        con.unregister("sol_rdr")

        # Live open SLED solicitations aggregated by (state, broad_sector) for federal->SLED bridge matching
        con.execute(
            """
            CREATE TEMP TABLE open_sled_by_state_sector AS
            SELECT
                state,
                broad_sector,
                CAST(count(*) AS INTEGER) AS open_sol_cnt,
                arg_max(solicitation_uid, solicitation_uid) AS sample_sol_uid,
                SUBSTR(arg_max(title, solicitation_uid), 1, 300) AS sample_sol_title
            FROM sol_dim
            WHERE status = 'open'
              AND state IS NOT NULL
              AND length(state) = 2
              AND broad_sector <> 'other'
            GROUP BY 1, 2
            """
        )

        # 1a. Aggregate SLED Bidders, Planholders, Runners-Up & Awardees
        con.register(
            "bidders_rdr",
            rdr(
                BIDDERS_URI,
                [
                    "solicitation_uid",
                    "source_uid",
                    "state",
                    "record_kind",
                    "company_name",
                    "normalized_company_name",
                    "dbe_or_cert_flag",
                    "company_city",
                    "company_state",
                    "company_phone",
                    "contact_name",
                    "contact_email",
                    "bid_amount",
                    "bid_rank",
                    "is_apparent_low_or_winner",
                    "event_date",
                ],
            ),
        )
        con.register(
            "contracts_rdr",
            rdr(
                CONTRACTS_URI,
                [
                    "contract_uid",
                    "source_uid",
                    "state",
                    "broad_sector",
                    "incumbent_vendor_name",
                    "normalized_incumbent_name",
                    "award_or_ceiling_amount",
                    "spend_to_date_amount",
                    "effective_date",
                    "expiration_date",
                    "recompete_window_bucket",
                ],
            ),
        )

        con.execute(
            """
            CREATE TEMP TABLE sled_events AS
            SELECT
                b.normalized_company_name AS norm_name,
                COALESCE(
                    CASE WHEN length(TRIM(COALESCE(b.company_state, ''))) = 2 THEN UPPER(TRIM(b.company_state)) END,
                    CASE WHEN length(TRIM(COALESCE(b.state, ''))) = 2 THEN UPPER(TRIM(b.state)) END,
                    'NA'
                ) AS primary_state,
                CASE WHEN length(TRIM(COALESCE(b.state, ''))) = 2 THEN UPPER(TRIM(b.state)) END AS buyer_state,
                b.company_name AS display_name,
                NULLIF(TRIM(b.company_city), '') AS city,
                NULLIF(TRIM(b.company_phone), '') AS phone,
                NULLIF(TRIM(b.contact_name), '') AS contact_name,
                NULLIF(TRIM(b.contact_email), '') AS contact_email,
                NULLIF(TRIM(b.dbe_or_cert_flag), '') AS dbe_flag,
                b.source_uid,
                COALESCE(s.broad_sector, 'other') AS broad_sector,
                b.record_kind,
                b.bid_rank,
                COALESCE(b.is_apparent_low_or_winner, false) AS is_winner,
                CASE
                    WHEN b.record_kind = 'awardee' OR COALESCE(b.is_apparent_low_or_winner, false)
                        THEN b.bid_amount
                    ELSE NULL
                END AS won_value_usd,
                b.event_date AS event_dt,
                CAST(NULL AS DATE) AS expiration_dt,
                CAST(NULL AS VARCHAR) AS recompete_bucket,
                0 AS is_term_contract
            FROM bidders_rdr b
            LEFT JOIN sol_dim s ON s.solicitation_uid = b.solicitation_uid
            WHERE b.normalized_company_name IS NOT NULL
              AND TRIM(b.normalized_company_name) <> ''
              AND length(TRIM(b.normalized_company_name)) >= 2

            UNION ALL

            SELECT
                c.normalized_incumbent_name AS norm_name,
                COALESCE(
                    CASE WHEN length(TRIM(COALESCE(c.state, ''))) = 2 THEN UPPER(TRIM(c.state)) END,
                    'NA'
                ) AS primary_state,
                CASE WHEN length(TRIM(COALESCE(c.state, ''))) = 2 THEN UPPER(TRIM(c.state)) END AS buyer_state,
                c.incumbent_vendor_name AS display_name,
                CAST(NULL AS VARCHAR) AS city,
                CAST(NULL AS VARCHAR) AS phone,
                CAST(NULL AS VARCHAR) AS contact_name,
                CAST(NULL AS VARCHAR) AS contact_email,
                CAST(NULL AS VARCHAR) AS dbe_flag,
                c.source_uid,
                COALESCE(NULLIF(TRIM(c.broad_sector), ''), 'other') AS broad_sector,
                'active_contract' AS record_kind,
                1 AS bid_rank,
                true AS is_winner,
                COALESCE(c.award_or_ceiling_amount, c.spend_to_date_amount) AS won_value_usd,
                COALESCE(c.effective_date, c.expiration_date) AS event_dt,
                c.expiration_date AS expiration_dt,
                c.recompete_window_bucket AS recompete_bucket,
                1 AS is_term_contract
            FROM contracts_rdr c
            WHERE c.normalized_incumbent_name IS NOT NULL
              AND TRIM(c.normalized_incumbent_name) <> ''
              AND length(TRIM(c.normalized_incumbent_name)) >= 2
            """
        )
        con.unregister("bidders_rdr")
        con.unregister("contracts_rdr")
        con.execute("DROP TABLE sol_dim;")

        # Sector mode per SLED vendor (preferring non-'other' sector with highest count)
        con.execute(
            """
            CREATE TEMP TABLE sled_vendor_top_sector AS
            SELECT norm_name, primary_state, broad_sector AS top_sled_sector
            FROM (
                SELECT
                    norm_name,
                    primary_state,
                    broad_sector,
                    count(*) AS cnt,
                    row_number() OVER (
                        PARTITION BY norm_name, primary_state
                        ORDER BY (CASE WHEN broad_sector = 'other' THEN 0 ELSE 1 END) DESC, count(*) DESC, broad_sector ASC
                    ) AS rn
                FROM sled_events
                GROUP BY 1, 2, 3
            )
            WHERE rn = 1
            """
        )

        con.execute(
            f"""
            CREATE TEMP TABLE sled_vendors_agg AS
            SELECT
                e.norm_name AS normalized_company_name,
                COALESCE({legal_name_base("e.norm_name")}, e.norm_name) AS legal_name_base,
                e.primary_state,
                any_value(e.display_name) FILTER (WHERE e.display_name IS NOT NULL) AS company_display_name,
                any_value(e.city) FILTER (WHERE e.city IS NOT NULL) AS sled_city,
                any_value(e.phone) FILTER (WHERE e.phone IS NOT NULL) AS sled_phone,
                any_value(e.contact_name) FILTER (WHERE e.contact_name IS NOT NULL) AS sled_contact_name,
                any_value(e.contact_email) FILTER (WHERE e.contact_email IS NOT NULL) AS sled_contact_email,
                any_value(e.dbe_flag) FILTER (WHERE e.dbe_flag IS NOT NULL) AS sled_dbe_flag,
                CAST(count(*) FILTER (WHERE e.record_kind = 'planholder') AS INTEGER) AS sled_planholder_count,
                CAST(count(*) FILTER (WHERE e.record_kind = 'bid_tab_bidder') AS INTEGER) AS sled_bid_tab_count,
                CAST(count(*) FILTER (WHERE e.bid_rank IN (2, 3)) AS INTEGER) AS sled_runner_up_2nd_3rd_count,
                CAST(count(*) FILTER (WHERE e.record_kind = 'awardee' OR e.is_winner) AS INTEGER) AS sled_awards_won_count,
                CAST(count(*) FILTER (WHERE e.is_term_contract = 1) AS INTEGER) AS sled_active_term_contracts_count,
                CAST(count(*) FILTER (WHERE e.recompete_bucket = 'expiring_0_90d') AS INTEGER) AS sled_expiring_0_90d_contracts_count,
                CAST(count(*) FILTER (WHERE e.recompete_bucket = 'expiring_91_180d') AS INTEGER) AS sled_expiring_91_180d_contracts_count,
                CAST(count(*) FILTER (WHERE e.recompete_bucket IN ('expiring_0_90d', 'expiring_91_180d')) AS INTEGER) AS sled_expiring_0_180d_contracts_count,
                CAST(count(DISTINCT e.source_uid) AS INTEGER) AS sled_distinct_portals_count,
                CAST(count(DISTINCT e.buyer_state) FILTER (WHERE e.buyer_state IS NOT NULL) AS INTEGER) AS sled_distinct_buyer_states_count,
                CAST(
                    count(*) FILTER (
                        WHERE (e.record_kind = 'awardee' OR e.is_winner OR e.is_term_contract = 1)
                          AND e.broad_sector IN {HIGH_MARGIN_SECTORS_SQL}
                    ) AS INTEGER
                ) AS high_margin_wins_count,
                ROUND(COALESCE(sum(e.won_value_usd) FILTER (WHERE e.won_value_usd > 0), 0.0), 2) AS sled_total_award_and_contract_value_usd,
                ROUND(max(e.won_value_usd) FILTER (WHERE e.won_value_usd > 0), 2) AS sled_max_single_contract_value_usd,
                min(e.event_dt) AS sled_earliest_event_date,
                max(e.event_dt) AS sled_latest_event_date,
                min(e.expiration_dt) FILTER (WHERE e.recompete_bucket IN ('expiring_0_90d', 'expiring_91_180d', 'expiring_181_365d', 'multi_year_active')) AS sled_nearest_contract_expiration_date,
                COALESCE(ts.top_sled_sector, 'other') AS sled_top_sector,
                SUBSTR(string_agg(DISTINCT CASE WHEN e.broad_sector <> 'other' THEN e.broad_sector END, ', ' ORDER BY CASE WHEN e.broad_sector <> 'other' THEN e.broad_sector END), 1, 240) AS sectors_active_csv,
                SUBSTR(string_agg(DISTINCT e.source_uid, ', ' ORDER BY e.source_uid), 1, 320) AS sled_sample_portals_csv
            FROM sled_events e
            LEFT JOIN sled_vendor_top_sector ts
              ON ts.norm_name = e.norm_name AND ts.primary_state = e.primary_state
            GROUP BY e.norm_name, e.primary_state, ts.top_sled_sector
            """
        )
        con.execute("DROP TABLE sled_events;")
        con.execute("DROP TABLE sled_vendor_top_sector;")
        sled_obs_cnt = con.execute("SELECT count(*) FROM sled_vendors_agg").fetchone()[0]
        print(f"[phase7] aggregated SLED-observed vendor profiles: {sled_obs_cnt:,}", flush=True)

        # -------------------------------------------------------------------
        # Step 2: Load SAM Spine (`gtm_sam_entities`) -> Match SLED Vendors + Extract Non-SLED Bridge Cohort
        # -------------------------------------------------------------------
        con.register(
            "sam_rdr",
            rdr(
                GTM_SAM_ENTITIES_URI,
                [
                    "uei",
                    "cage_code",
                    "legal_business_name",
                    "normalized_legal_name",
                    "legal_name_base",
                    "sam_is_active",
                    "in_dsbs",
                    "is_subawardee",
                    "is_prime_recipient",
                    "primary_naics",
                    "physical_city",
                    "physical_state",
                    "physical_zip",
                    "normalized_domain",
                ],
            ),
        )
        con.execute(
            f"""
            CREATE TEMP TABLE sam_clean AS
            SELECT
                NULLIF(TRIM(uei), '') AS uei,
                NULLIF(TRIM(cage_code), '') AS cage_code,
                NULLIF(TRIM(legal_business_name), '') AS legal_business_name,
                normalized_legal_name,
                COALESCE(NULLIF(TRIM(legal_name_base), ''), normalized_legal_name) AS legal_name_base,
                COALESCE(sam_is_active, false) AS sam_is_active,
                COALESCE(in_dsbs, false) AS in_dsbs,
                COALESCE(is_subawardee, false) AS is_subawardee,
                COALESCE(is_prime_recipient, false) AS is_prime_recipient,
                NULLIF(TRIM(primary_naics), '') AS primary_naics,
                {naics_to_sector_sql("primary_naics")} AS naics_sector,
                NULLIF(TRIM(physical_city), '') AS physical_city,
                NULLIF(UPPER(TRIM(physical_state)), '') AS physical_state,
                SUBSTR(NULLIF(TRIM(physical_zip), ''), 1, 10) AS physical_zip,
                NULLIF(TRIM(normalized_domain), '') AS normalized_domain
            FROM sam_rdr
            WHERE uei IS NOT NULL AND TRIM(uei) <> ''
              AND normalized_legal_name IS NOT NULL AND TRIM(normalized_legal_name) <> ''
            """
        )
        con.unregister("sam_rdr")

        # Deduplicated SAM lookup tables for 3-tier matching onto SLED-observed vendors
        con.execute(
            """
            CREATE TEMP TABLE sam_by_exact_state AS
            SELECT * FROM sam_clean
            WHERE physical_state IS NOT NULL
            QUALIFY row_number() OVER (
                PARTITION BY normalized_legal_name, physical_state
                ORDER BY sam_is_active DESC, is_prime_recipient DESC, in_dsbs DESC, uei ASC
            ) = 1;

            CREATE TEMP TABLE sam_by_base_state AS
            SELECT * FROM sam_clean
            WHERE physical_state IS NOT NULL AND length(legal_name_base) >= 6
            QUALIFY row_number() OVER (
                PARTITION BY legal_name_base, physical_state
                ORDER BY sam_is_active DESC, is_prime_recipient DESC, in_dsbs DESC, uei ASC
            ) = 1;

            CREATE TEMP TABLE sam_by_exact_nat AS
            SELECT * FROM sam_clean
            WHERE length(normalized_legal_name) >= 10
            QUALIFY row_number() OVER (
                PARTITION BY normalized_legal_name
                ORDER BY sam_is_active DESC, is_prime_recipient DESC, in_dsbs DESC, uei ASC
            ) = 1;
            """
        )

        con.execute(
            """
            CREATE TEMP TABLE sled_with_sam AS
            SELECT
                v.*,
                CASE
                    WHEN s1.uei IS NOT NULL THEN 'exact_state'
                    WHEN s2.uei IS NOT NULL THEN 'base_state'
                    WHEN s3.uei IS NOT NULL THEN 'exact_national'
                    ELSE 'unmatched'
                END AS sam_match_tier,
                COALESCE(s1.uei, s2.uei, s3.uei) AS sam_uei,
                COALESCE(s1.cage_code, s2.cage_code, s3.cage_code) AS sam_cage_code,
                COALESCE(s1.sam_is_active, s2.sam_is_active, s3.sam_is_active) AS sam_is_active,
                COALESCE(s1.in_dsbs, s2.in_dsbs, s3.in_dsbs, false) AS sam_in_dsbs,
                COALESCE(s1.primary_naics, s2.primary_naics, s3.primary_naics) AS sam_primary_naics,
                COALESCE(s1.naics_sector, s2.naics_sector, s3.naics_sector) AS sam_naics_sector,
                COALESCE(s1.physical_city, s2.physical_city, s3.physical_city) AS sam_city,
                COALESCE(s1.physical_zip, s2.physical_zip, s3.physical_zip) AS sam_zip,
                COALESCE(s1.normalized_domain, s2.normalized_domain, s3.normalized_domain) AS sam_domain
            FROM sled_vendors_agg v
            LEFT JOIN sam_by_exact_state s1
              ON s1.normalized_legal_name = v.normalized_company_name
             AND s1.physical_state = v.primary_state
            LEFT JOIN sam_by_base_state s2
              ON s1.uei IS NULL
             AND s2.legal_name_base = v.legal_name_base
             AND s2.physical_state = v.primary_state
             AND length(v.legal_name_base) >= 6
            LEFT JOIN sam_by_exact_nat s3
              ON s1.uei IS NULL AND s2.uei IS NULL
             AND s3.normalized_legal_name = v.normalized_company_name
             AND length(v.normalized_company_name) >= 10
            """
        )
        con.execute("DROP TABLE sam_by_exact_state; DROP TABLE sam_by_base_state; DROP TABLE sam_by_exact_nat; DROP TABLE sled_vendors_agg;")

        # Build Cohort B: Active proven Federal SAM/DSBS High-Margin Firms NOT yet observed in SLED
        con.execute(
            f"""
            CREATE TEMP TABLE sam_bridge_prospects AS
            SELECT
                s.normalized_legal_name AS normalized_company_name,
                s.legal_name_base,
                s.physical_state AS primary_state,
                s.legal_business_name AS company_display_name,
                s.uei AS sam_uei,
                s.cage_code AS sam_cage_code,
                s.sam_is_active,
                s.in_dsbs AS sam_in_dsbs,
                s.primary_naics AS sam_primary_naics,
                s.naics_sector AS sam_naics_sector,
                s.physical_city AS sam_city,
                s.physical_zip AS sam_zip,
                s.normalized_domain AS sam_domain
            FROM sam_clean s
            INNER JOIN open_sled_by_state_sector os
              ON os.state = s.physical_state
             AND os.broad_sector = s.naics_sector
            LEFT JOIN sled_with_sam obs_u
              ON obs_u.sam_uei = s.uei
            LEFT JOIN sled_with_sam obs_n
              ON obs_n.primary_state = s.physical_state
             AND (obs_n.normalized_company_name = s.normalized_legal_name OR obs_n.legal_name_base = s.legal_name_base)
            WHERE s.sam_is_active = true
              AND length(COALESCE(s.physical_state, '')) = 2
              AND s.naics_sector IN {HIGH_MARGIN_SECTORS_SQL}
              AND (s.in_dsbs OR s.is_prime_recipient OR s.is_subawardee)
              AND obs_u.normalized_company_name IS NULL
              AND obs_n.normalized_company_name IS NULL
            QUALIFY row_number() OVER (
                PARTITION BY s.normalized_legal_name, s.physical_state
                ORDER BY s.in_dsbs DESC, s.is_prime_recipient DESC, (s.normalized_domain IS NOT NULL) DESC, s.uei ASC
            ) = 1
            """
        )
        con.execute("DROP TABLE sam_clean;")
        bridge_cnt = con.execute("SELECT count(*) FROM sam_bridge_prospects").fetchone()[0]
        print(f"[phase7] built Federal-SAM-Not-In-SLED high-margin bridge cohort: {bridge_cnt:,}", flush=True)

        # Combine Cohort A (SLED-Observed) + Cohort B (Federal-SAM-Not-In-SLED Bridge)
        con.execute(
            f"""
            CREATE TEMP TABLE unified_vendors_base AS
            SELECT
                v.primary_state || ':' || v.normalized_company_name AS vendor_uid,
                v.normalized_company_name,
                v.legal_name_base,
                COALESCE(v.company_display_name, v.normalized_company_name) AS company_display_name,
                v.primary_state,
                COALESCE(v.sled_city, v.sam_city) AS primary_city,
                v.sam_zip AS primary_zip,
                CASE
                    WHEN v.sam_uei IS NOT NULL THEN 'sled_and_federal_sam'
                    ELSE 'sled_only_regional'
                END AS vendor_origin,
                CASE
                    WHEN v.sled_top_sector <> 'other' THEN v.sled_top_sector
                    WHEN v.sam_naics_sector IS NOT NULL THEN v.sam_naics_sector
                    ELSE {company_name_sector_fallback_sql("v.normalized_company_name")}
                END AS primary_sector,
                v.sectors_active_csv,
                true AS in_sled_observed,
                v.sled_planholder_count,
                v.sled_bid_tab_count,
                v.sled_runner_up_2nd_3rd_count,
                v.sled_awards_won_count,
                v.sled_active_term_contracts_count,
                v.sled_expiring_0_90d_contracts_count,
                v.sled_expiring_91_180d_contracts_count,
                v.sled_expiring_0_180d_contracts_count,
                v.sled_distinct_portals_count,
                v.sled_distinct_buyer_states_count,
                v.high_margin_wins_count,
                v.sled_total_award_and_contract_value_usd,
                v.sled_max_single_contract_value_usd,
                v.sled_earliest_event_date,
                v.sled_latest_event_date,
                v.sled_nearest_contract_expiration_date,
                v.sled_sample_portals_csv,
                v.sled_contact_name,
                v.sled_contact_email,
                v.sled_phone,
                v.sled_dbe_flag,
                v.sam_match_tier,
                v.sam_uei,
                v.sam_cage_code,
                v.sam_is_active,
                v.sam_in_dsbs,
                v.sam_primary_naics,
                v.sam_domain
            FROM sled_with_sam v

            UNION ALL

            SELECT
                b.primary_state || ':' || b.normalized_company_name AS vendor_uid,
                b.normalized_company_name,
                b.legal_name_base,
                COALESCE(b.company_display_name, b.normalized_company_name) AS company_display_name,
                b.primary_state,
                b.sam_city AS primary_city,
                b.sam_zip AS primary_zip,
                'federal_sam_expansion_prospect' AS vendor_origin,
                b.sam_naics_sector AS primary_sector,
                b.sam_naics_sector AS sectors_active_csv,
                false AS in_sled_observed,
                0 AS sled_planholder_count,
                0 AS sled_bid_tab_count,
                0 AS sled_runner_up_2nd_3rd_count,
                0 AS sled_awards_won_count,
                0 AS sled_active_term_contracts_count,
                0 AS sled_expiring_0_90d_contracts_count,
                0 AS sled_expiring_91_180d_contracts_count,
                0 AS sled_expiring_0_180d_contracts_count,
                0 AS sled_distinct_portals_count,
                0 AS sled_distinct_buyer_states_count,
                0 AS high_margin_wins_count,
                0.0 AS sled_total_award_and_contract_value_usd,
                CAST(NULL AS DOUBLE) AS sled_max_single_contract_value_usd,
                CAST(NULL AS DATE) AS sled_earliest_event_date,
                CAST(NULL AS DATE) AS sled_latest_event_date,
                CAST(NULL AS DATE) AS sled_nearest_contract_expiration_date,
                CAST(NULL AS VARCHAR) AS sled_sample_portals_csv,
                CAST(NULL AS VARCHAR) AS sled_contact_name,
                CAST(NULL AS VARCHAR) AS sled_contact_email,
                CAST(NULL AS VARCHAR) AS sled_phone,
                CAST(NULL AS VARCHAR) AS sled_dbe_flag,
                'native_sam_bridge' AS sam_match_tier,
                b.sam_uei,
                b.sam_cage_code,
                b.sam_is_active,
                b.sam_in_dsbs,
                b.sam_primary_naics,
                b.sam_domain
            FROM sam_bridge_prospects b
            """
        )
        con.execute("DROP TABLE sled_with_sam; DROP TABLE sam_bridge_prospects;")

        # Small distinct hash-filter tables for fast SEMI JOIN pushdown against multi-million-row R2 spines
        con.execute(
            """
            CREATE TEMP TABLE cand_ueis AS
            SELECT DISTINCT sam_uei AS uei FROM unified_vendors_base WHERE sam_uei IS NOT NULL;

            CREATE TEMP TABLE cand_bases AS
            SELECT DISTINCT legal_name_base FROM unified_vendors_base
            WHERE legal_name_base IS NOT NULL AND length(legal_name_base) >= 4;
            """
        )

        # -------------------------------------------------------------------
        # Step 3: Enrich from SAM Gold Profile (`entity_profile_gold`) & Verified Contactability
        # -------------------------------------------------------------------
        con.register(
            "gold_rdr",
            rdr(
                ENTITY_PROFILE_GOLD_URI,
                ["uei", "total_lifetime_obligations", "award_count", "pocs"],
            ),
        )
        con.execute(
            """
            CREATE TEMP TABLE sam_gold_matched AS
            SELECT
                g.uei,
                g.award_count AS sam_federal_award_count,
                ROUND(g.total_lifetime_obligations, 2) AS sam_federal_lifetime_obligations_usd,
                CASE WHEN len(g.pocs) >= 1 THEN NULLIF(TRIM(g.pocs[1].full_name), '') END AS sam_poc_name,
                CASE WHEN len(g.pocs) >= 1 THEN NULLIF(TRIM(g.pocs[1].title), '') END AS sam_poc_title
            FROM gold_rdr g
            SEMI JOIN cand_ueis cu ON g.uei = cu.uei
            QUALIFY row_number() OVER (PARTITION BY g.uei ORDER BY g.award_count DESC NULLS LAST) = 1
            """
        )
        con.unregister("gold_rdr")

        con.register(
            "contact_rdr",
            rdr(
                SAM_CONTACTABILITY_URI,
                ["uei", "person_linkedin_url_norm", "phone", "email", "email_verification_status"],
            ),
        )
        con.execute(
            """
            CREATE TEMP TABLE sam_contact_matched AS
            SELECT
                c.uei,
                NULLIF(TRIM(c.email), '') AS verified_email,
                NULLIF(TRIM(c.phone), '') AS verified_phone,
                NULLIF(TRIM(c.person_linkedin_url_norm), '') AS linkedin_url
            FROM contact_rdr c
            SEMI JOIN cand_ueis cu ON c.uei = cu.uei
            QUALIFY row_number() OVER (
                PARTITION BY c.uei
                ORDER BY (c.email IS NOT NULL) DESC, (c.person_linkedin_url_norm IS NOT NULL) DESC
            ) = 1
            """
        )
        con.unregister("contact_rdr")
        print("[phase7] joined entity_profile_gold + gtm_sam_person_contactability", flush=True)

        # -------------------------------------------------------------------
        # Step 4: Join Secretary of State Corporate Formation (`crosswalk_sos_sam` + `sos_normalized_master`)
        # -------------------------------------------------------------------
        con.register(
            "xw_sos_rdr",
            rdr(
                CROSSWALK_SOS_SAM_URI,
                ["uei", "sos_source_state", "sos_original_entity_id", "sos_entity_status", "status_is_active", "is_canonical"],
            ),
        )
        con.execute(
            """
            CREATE TEMP TABLE sos_by_uei AS
            SELECT
                x.uei,
                x.sos_source_state,
                x.sos_original_entity_id,
                x.sos_entity_status
            FROM xw_sos_rdr x
            SEMI JOIN cand_ueis cu ON x.uei = cu.uei
            QUALIFY row_number() OVER (
                PARTITION BY x.uei
                ORDER BY COALESCE(x.is_canonical, false) DESC, COALESCE(x.status_is_active, false) DESC
            ) = 1
            """
        )
        con.unregister("xw_sos_rdr")

        # Direct SoS name+state join for non-SAM regional SLED contractors (streaming SEMI JOIN over 17.9M rows)
        con.register(
            "sos_rdr",
            rdr(
                SOS_MASTER_URI,
                ["source_state", "original_entity_id", "normalized_legal_name", "legal_name_base", "entity_status", "city", "zip_code"],
            ),
        )
        con.execute(
            """
            CREATE TEMP TABLE sos_by_base_state AS
            SELECT
                NULLIF(UPPER(TRIM(s.source_state)), '') AS sos_state,
                s.legal_name_base,
                s.normalized_legal_name,
                NULLIF(TRIM(s.original_entity_id), '') AS sos_entity_id,
                NULLIF(TRIM(s.entity_status), '') AS sos_entity_status,
                NULLIF(TRIM(s.city), '') AS sos_city,
                SUBSTR(NULLIF(TRIM(s.zip_code), ''), 1, 10) AS sos_zip
            FROM sos_rdr s
            SEMI JOIN cand_bases cb ON s.legal_name_base = cb.legal_name_base
            WHERE s.source_state IS NOT NULL
            QUALIFY row_number() OVER (
                PARTITION BY UPPER(TRIM(s.source_state)), s.legal_name_base
                ORDER BY (UPPER(COALESCE(s.entity_status, '')) LIKE 'ACT%') DESC, s.original_entity_id DESC
            ) = 1
            """
        )
        con.unregister("sos_rdr")
        print("[phase7] joined sos_normalized_master + crosswalk_sos_sam", flush=True)

        # -------------------------------------------------------------------
        # Step 5: Join SBA DSBS Certifications & SBA 7(a)/504 Growth Loans
        # -------------------------------------------------------------------
        con.register(
            "dsbs_rdr",
            rdr(
                SBA_DSBS_URI,
                [
                    "uei",
                    "legal_business_name",
                    "state",
                    "contact_person",
                    "email",
                    "phone",
                    "website",
                    "cert_programs",
                    "active_8a_boolean",
                    "active_hz_boolean",
                    "active_sdvosb_boolean",
                    "active_wosb_boolean",
                    "active_edwosb_boolean",
                ],
            ),
        )
        con.execute(
            f"""
            CREATE TEMP TABLE dsbs_clean AS
            SELECT
                NULLIF(TRIM(uei), '') AS uei,
                {legal_name_base(name_norm("legal_business_name"))} AS legal_name_base,
                NULLIF(UPPER(TRIM(state)), '') AS state,
                NULLIF(TRIM(contact_person), '') AS dsbs_contact_name,
                NULLIF(TRIM(email), '') AS dsbs_email,
                NULLIF(TRIM(phone), '') AS dsbs_phone,
                NULLIF(TRIM(website), '') AS dsbs_website,
                NULLIF(TRIM(cert_programs), '') AS cert_programs,
                COALESCE(active_8a_boolean, false) AS active_8a,
                COALESCE(active_hz_boolean, false) AS active_hz,
                COALESCE(active_sdvosb_boolean, false) AS active_sdvosb,
                (COALESCE(active_wosb_boolean, false) OR COALESCE(active_edwosb_boolean, false)) AS active_wosb
            FROM dsbs_rdr
            """
        )
        con.unregister("dsbs_rdr")

        con.execute(
            """
            CREATE TEMP TABLE dsbs_by_uei AS
            SELECT * FROM dsbs_clean
            WHERE uei IS NOT NULL
            QUALIFY row_number() OVER (PARTITION BY uei ORDER BY (cert_programs IS NOT NULL) DESC) = 1;

            CREATE TEMP TABLE dsbs_by_base_state AS
            SELECT * FROM dsbs_clean
            WHERE legal_name_base IS NOT NULL AND state IS NOT NULL AND length(legal_name_base) >= 6
            QUALIFY row_number() OVER (PARTITION BY legal_name_base, state ORDER BY (cert_programs IS NOT NULL) DESC) = 1;

            DROP TABLE dsbs_clean;
            """
        )

        con.register("sba7a_rdr", rdr(SBA_7A_URI, ["borr_name", "borr_state", "gross_approval"]))
        con.register("sba504_rdr", rdr(SBA_504_URI, ["borr_name", "borr_state", "gross_approval"]))
        con.execute(
            f"""
            CREATE TEMP TABLE sba_loans_by_base_state AS
            WITH raw_loans AS (
                SELECT {legal_name_base(name_norm("borr_name"))} AS legal_name_base,
                       NULLIF(UPPER(TRIM(borr_state)), '') AS state,
                       CAST(gross_approval AS DOUBLE) AS amt
                FROM sba7a_rdr
                UNION ALL
                SELECT {legal_name_base(name_norm("borr_name"))} AS legal_name_base,
                       NULLIF(UPPER(TRIM(borr_state)), '') AS state,
                       CAST(gross_approval AS DOUBLE) AS amt
                FROM sba504_rdr
            )
            SELECT
                l.legal_name_base,
                l.state,
                CAST(count(*) AS INTEGER) AS sba_loan_count,
                ROUND(COALESCE(sum(l.amt), 0.0), 2) AS sba_total_approved_usd
            FROM raw_loans l
            SEMI JOIN cand_bases cb ON l.legal_name_base = cb.legal_name_base
            WHERE l.state IS NOT NULL AND length(l.legal_name_base) >= 6
            GROUP BY 1, 2
            """
        )
        con.unregister("sba7a_rdr")
        con.unregister("sba504_rdr")
        print("[phase7] joined sba_dsbs_certified_firms + sba_7a + sba_504", flush=True)

        # -------------------------------------------------------------------
        # Step 6: Join FMCSA Carrier & Fleet Power Units (`bridge_sam_fmcsa_domain` + `fmcsa/census_mail_ready`)
        # -------------------------------------------------------------------
        con.register("fm_bridge_rdr", rdr(BRIDGE_SAM_FMCSA_URI, ["uei", "dot_number"]))
        con.execute(
            """
            CREATE TEMP TABLE fmcsa_uei_bridge AS
            SELECT b.uei, NULLIF(TRIM(b.dot_number), '') AS dot_number
            FROM fm_bridge_rdr b
            SEMI JOIN cand_ueis cu ON b.uei = cu.uei
            WHERE b.dot_number IS NOT NULL AND TRIM(b.dot_number) <> ''
            QUALIFY row_number() OVER (PARTITION BY b.uei ORDER BY b.dot_number ASC) = 1
            """
        )
        con.unregister("fm_bridge_rdr")

        con.register(
            "fm_rdr",
            rdr(
                FMCSA_MAIL_READY_URI,
                ["carrier_dot", "legal_name", "phy_state", "power_units", "company_officer_1", "email_address", "phone"],
            ),
        )
        con.execute(
            f"""
            CREATE TEMP TABLE fmcsa_filtered AS
            WITH base_fm AS (
                SELECT
                    NULLIF(TRIM(carrier_dot), '') AS dot_number,
                    {legal_name_base(name_norm("legal_name"))} AS legal_name_base,
                    NULLIF(UPPER(TRIM(phy_state)), '') AS phy_state,
                    COALESCE(TRY_CAST(power_units AS INTEGER), 0) AS power_units,
                    NULLIF(TRIM(company_officer_1), '') AS officer_name,
                    NULLIF(TRIM(email_address), '') AS fmcsa_email,
                    NULLIF(TRIM(phone), '') AS fmcsa_phone
                FROM fm_rdr
            )
            SELECT * FROM base_fm f
            WHERE f.dot_number IN (SELECT dot_number FROM fmcsa_uei_bridge)
               OR f.legal_name_base IN (SELECT legal_name_base FROM cand_bases)
            """
        )
        con.unregister("fm_rdr")

        con.execute(
            """
            CREATE TEMP TABLE fmcsa_by_dot AS
            SELECT * FROM fmcsa_filtered
            WHERE dot_number IS NOT NULL
            QUALIFY row_number() OVER (PARTITION BY dot_number ORDER BY power_units DESC) = 1;

            CREATE TEMP TABLE fmcsa_by_base_state AS
            SELECT * FROM fmcsa_filtered
            WHERE legal_name_base IS NOT NULL AND phy_state IS NOT NULL AND length(legal_name_base) >= 6
            QUALIFY row_number() OVER (PARTITION BY legal_name_base, phy_state ORDER BY power_units DESC) = 1;

            DROP TABLE fmcsa_filtered;
            """
        )
        print("[phase7] joined fmcsa/census_mail_ready + bridge_sam_fmcsa_domain", flush=True)

        # -------------------------------------------------------------------
        # Step 7: Join OSHA Inspection & Enforcement History (`osha_inspections` + `osha_daily_triggers`)
        # -------------------------------------------------------------------
        con.register(
            "osha_insp_rdr",
            rdr(OSHA_INSPECTIONS_URI, ["SITE_STATE", "normalized_estab_name"]),
        )
        con.execute(
            f"""
            CREATE TEMP TABLE osha_insp_by_base_state AS
            WITH oi AS (
                SELECT
                    {legal_name_base("normalized_estab_name")} AS legal_name_base,
                    NULLIF(UPPER(TRIM(SITE_STATE)), '') AS state
                FROM osha_insp_rdr
                WHERE normalized_estab_name IS NOT NULL
            )
            SELECT o.legal_name_base, o.state, CAST(count(*) AS INTEGER) AS osha_inspection_count
            FROM oi o
            SEMI JOIN cand_bases cb ON o.legal_name_base = cb.legal_name_base
            WHERE o.state IS NOT NULL AND length(o.legal_name_base) >= 6
            GROUP BY 1, 2
            """
        )
        con.unregister("osha_insp_rdr")

        con.register(
            "osha_trig_rdr",
            rdr(OSHA_TRIGGERS_URI, ["site_state", "normalized_legal_name", "current_penalty"]),
        )
        con.execute(
            f"""
            CREATE TEMP TABLE osha_pen_by_base_state AS
            WITH ot AS (
                SELECT
                    {legal_name_base("normalized_legal_name")} AS legal_name_base,
                    NULLIF(UPPER(TRIM(site_state)), '') AS state,
                    COALESCE(current_penalty, 0.0) AS pen
                FROM osha_trig_rdr
                WHERE normalized_legal_name IS NOT NULL
            )
            SELECT t.legal_name_base, t.state, ROUND(sum(t.pen), 2) AS osha_recent_penalty_usd
            FROM ot t
            SEMI JOIN cand_bases cb ON t.legal_name_base = cb.legal_name_base
            WHERE t.state IS NOT NULL AND length(t.legal_name_base) >= 6
            GROUP BY 1, 2
            """
        )
        con.unregister("osha_trig_rdr")
        print("[phase7] joined osha_inspections + osha_daily_triggers", flush=True)

        # -------------------------------------------------------------------
        # Step 8: Final Unified Cross-Spine Projection & GTM Flag Computation
        # -------------------------------------------------------------------
        final_sql = f"""
        SELECT
            CAST(v.vendor_uid AS VARCHAR)                           AS vendor_uid,
            CAST(v.normalized_company_name AS VARCHAR)              AS normalized_company_name,
            CAST(v.legal_name_base AS VARCHAR)                      AS legal_name_base,
            CAST(v.company_display_name AS VARCHAR)                 AS company_display_name,
            CAST(v.primary_state AS VARCHAR)                        AS primary_state,
            COALESCE(v.primary_city, sos_bs.sos_city)               AS primary_city,
            COALESCE(v.primary_zip, sos_bs.sos_zip)                 AS primary_zip,
            CAST(v.vendor_origin AS VARCHAR)                        AS vendor_origin,
            CAST(v.primary_sector AS VARCHAR)                       AS primary_sector,
            COALESCE(v.sectors_active_csv, v.primary_sector)        AS sectors_active_csv,

            CAST(v.in_sled_observed AS BOOLEAN)                     AS in_sled_observed,
            CAST(v.sled_planholder_count AS INTEGER)                AS sled_planholder_count,
            CAST(v.sled_bid_tab_count AS INTEGER)                   AS sled_bid_tab_count,
            CAST(v.sled_runner_up_2nd_3rd_count AS INTEGER)         AS sled_runner_up_2nd_3rd_count,
            CAST(v.sled_awards_won_count AS INTEGER)                AS sled_awards_won_count,
            CAST(v.sled_active_term_contracts_count AS INTEGER)     AS sled_active_term_contracts_count,
            CAST(v.sled_expiring_0_90d_contracts_count AS INTEGER)  AS sled_expiring_0_90d_contracts_count,
            CAST(v.sled_expiring_91_180d_contracts_count AS INTEGER) AS sled_expiring_91_180d_contracts_count,
            CAST(v.sled_expiring_0_180d_contracts_count AS INTEGER) AS sled_expiring_0_180d_contracts_count,
            CAST(v.sled_distinct_portals_count AS INTEGER)          AS sled_distinct_portals_count,
            CAST(v.sled_distinct_buyer_states_count AS INTEGER)     AS sled_distinct_buyer_states_count,
            CAST(v.sled_total_award_and_contract_value_usd AS DOUBLE) AS sled_total_award_and_contract_value_usd,
            CAST(v.sled_max_single_contract_value_usd AS DOUBLE)    AS sled_max_single_contract_value_usd,
            CAST(v.sled_earliest_event_date AS DATE)                AS sled_earliest_event_date,
            CAST(v.sled_latest_event_date AS DATE)                  AS sled_latest_event_date,
            CAST(v.sled_nearest_contract_expiration_date AS DATE)   AS sled_nearest_contract_expiration_date,
            CAST(v.sled_sample_portals_csv AS VARCHAR)              AS sled_sample_portals_csv,

            -- Phase 7 Canonical GTM Segmentation Flags
            CAST((v.sled_runner_up_2nd_3rd_count >= 2) AS BOOLEAN)  AS frequent_runner_up_flag,
            CAST(
                (
                    v.in_sled_observed
                    AND v.sled_distinct_portals_count = 1
                    AND (
                        v.high_margin_wins_count >= 1
                        OR (
                            v.sled_awards_won_count >= 1
                            AND v.primary_sector IN {HIGH_MARGIN_SECTORS_SQL}
                        )
                    )
                    AND COALESCE(spc.portals_in_state, 0) >= 2
                ) AS BOOLEAN
            )                                                       AS single_portal_winner_flag,
            CAST((v.sled_expiring_0_180d_contracts_count >= 1) AS BOOLEAN) AS expiring_incumbent_flag,
            CAST((NOT v.in_sled_observed AND COALESCE(os.open_sol_cnt, 0) >= 1) AS BOOLEAN) AS federal_sam_not_in_sled_bridge,
            CAST(COALESCE(os.open_sol_cnt, 0) AS INTEGER)           AS matched_open_sled_solicitations_count,
            CAST(os.sample_sol_uid AS VARCHAR)                      AS sample_open_sled_solicitation_uid,
            CAST(os.sample_sol_title AS VARCHAR)                    AS sample_open_sled_solicitation_title,

            -- Federal SAM.gov Spine
            CAST((v.sam_uei IS NOT NULL) AS BOOLEAN)                AS in_sam_flag,
            CAST(v.sam_match_tier AS VARCHAR)                       AS sam_match_tier,
            CAST(v.sam_uei AS VARCHAR)                              AS sam_uei,
            CAST(v.sam_cage_code AS VARCHAR)                        AS sam_cage_code,
            CAST(v.sam_is_active AS BOOLEAN)                        AS sam_is_active,
            CAST(v.sam_primary_naics AS VARCHAR)                    AS sam_primary_naics,
            CAST(COALESCE(sg.sam_federal_award_count, 0) AS BIGINT) AS sam_federal_award_count,
            CAST(COALESCE(sg.sam_federal_lifetime_obligations_usd, 0.0) AS DOUBLE) AS sam_federal_lifetime_obligations_usd,
            COALESCE(v.sam_domain, du.dsbs_website, dbs.dsbs_website) AS company_domain,

            -- Secretary of State Corporate Formation Spine
            CAST((COALESCE(sos_u.sos_original_entity_id, sos_bs.sos_entity_id) IS NOT NULL) AS BOOLEAN) AS in_sos_flag,
            COALESCE(sos_u.sos_source_state, sos_bs.sos_state)      AS sos_jurisdiction_state,
            COALESCE(sos_u.sos_original_entity_id, sos_bs.sos_entity_id) AS sos_entity_id,
            COALESCE(sos_u.sos_entity_status, sos_bs.sos_entity_status) AS sos_entity_status,

            -- SBA DSBS Certifications & 7(a)/504 Growth Financing Spine
            CAST((v.sam_in_dsbs OR du.uei IS NOT NULL OR dbs.legal_name_base IS NOT NULL) AS BOOLEAN) AS in_sba_dsbs_flag,
            COALESCE(du.cert_programs, dbs.cert_programs, v.sled_dbe_flag) AS sba_cert_programs,
            CAST(COALESCE(du.active_8a, dbs.active_8a, false) AS BOOLEAN) AS sba_active_8a_flag,
            CAST(COALESCE(du.active_sdvosb, dbs.active_sdvosb, false) AS BOOLEAN) AS sba_active_sdvosb_flag,
            CAST(COALESCE(du.active_wosb, dbs.active_wosb, false) AS BOOLEAN) AS sba_active_wosb_flag,
            CAST(COALESCE(du.active_hz, dbs.active_hz, false) AS BOOLEAN) AS sba_active_hubzone_flag,
            CAST(COALESCE(sbal.sba_loan_count, 0) AS INTEGER)       AS sba_7a_504_loan_count,
            CAST(COALESCE(sbal.sba_total_approved_usd, 0.0) AS DOUBLE) AS sba_7a_504_total_approved_usd,

            -- FMCSA Fleet Spine
            CAST((COALESCE(fmd.dot_number, fmbs.dot_number) IS NOT NULL) AS BOOLEAN) AS in_fmcsa_flag,
            COALESCE(fmd.dot_number, fmbs.dot_number)               AS fmcsa_dot_number,
            CAST(COALESCE(fmd.power_units, fmbs.power_units, 0) AS INTEGER) AS fmcsa_power_units,

            -- OSHA Regulatory & Safety Spine
            CAST((COALESCE(oi.osha_inspection_count, 0) > 0 OR COALESCE(op.osha_recent_penalty_usd, 0.0) > 0) AS BOOLEAN) AS has_osha_history_flag,
            CAST(COALESCE(oi.osha_inspection_count, 0) AS INTEGER)  AS osha_inspection_count,
            CAST(COALESCE(op.osha_recent_penalty_usd, 0.0) AS DOUBLE) AS osha_recent_penalty_usd,

            -- Unified Outbound Decision-Maker Contact Waterfall
            COALESCE(
                v.sled_contact_name,
                du.dsbs_contact_name,
                dbs.dsbs_contact_name,
                sg.sam_poc_name,
                fmd.officer_name,
                fmbs.officer_name
            )                                                       AS best_contact_name,
            sg.sam_poc_title                                        AS best_contact_title,
            COALESCE(
                v.sled_contact_email,
                sc.verified_email,
                du.dsbs_email,
                dbs.dsbs_email,
                fmd.fmcsa_email,
                fmbs.fmcsa_email
            )                                                       AS best_contact_email,
            COALESCE(
                v.sled_phone,
                sc.verified_phone,
                du.dsbs_phone,
                dbs.dsbs_phone,
                fmd.fmcsa_phone,
                fmbs.fmcsa_phone
            )                                                       AS best_contact_phone,
            sc.linkedin_url                                         AS best_contact_linkedin_url,
            current_timestamp                                       AS ingested_at
        FROM unified_vendors_base v
        LEFT JOIN state_portal_counts spc
          ON spc.state = v.primary_state
        LEFT JOIN open_sled_by_state_sector os
          ON os.state = v.primary_state
         AND os.broad_sector = v.primary_sector
        LEFT JOIN sam_gold_matched sg
          ON sg.uei = v.sam_uei
        LEFT JOIN sam_contact_matched sc
          ON sc.uei = v.sam_uei
        LEFT JOIN sos_by_uei sos_u
          ON sos_u.uei = v.sam_uei
        LEFT JOIN sos_by_base_state sos_bs
          ON sos_u.uei IS NULL
         AND sos_bs.sos_state = v.primary_state
         AND sos_bs.legal_name_base = v.legal_name_base
         AND length(v.legal_name_base) >= 6
        LEFT JOIN dsbs_by_uei du
          ON du.uei = v.sam_uei
        LEFT JOIN dsbs_by_base_state dbs
          ON du.uei IS NULL
         AND dbs.state = v.primary_state
         AND dbs.legal_name_base = v.legal_name_base
        LEFT JOIN sba_loans_by_base_state sbal
          ON sbal.state = v.primary_state
         AND sbal.legal_name_base = v.legal_name_base
        LEFT JOIN fmcsa_uei_bridge fmb
          ON fmb.uei = v.sam_uei
        LEFT JOIN fmcsa_by_dot fmd
          ON fmd.dot_number = fmb.dot_number
        LEFT JOIN fmcsa_by_base_state fmbs
          ON fmd.dot_number IS NULL
         AND fmbs.phy_state = v.primary_state
         AND fmbs.legal_name_base = v.legal_name_base
        LEFT JOIN osha_insp_by_base_state oi
          ON oi.state = v.primary_state
         AND oi.legal_name_base = v.legal_name_base
        LEFT JOIN osha_pen_by_base_state op
          ON op.state = v.primary_state
         AND op.legal_name_base = v.legal_name_base
        QUALIFY row_number() OVER (
            PARTITION BY v.vendor_uid
            ORDER BY v.in_sled_observed DESC, (v.sam_uei IS NOT NULL) DESC, v.sled_awards_won_count DESC
        ) = 1
        """

        con.execute(f"CREATE TEMP TABLE final_profiles AS {final_sql}")
        for tmp_tbl in (
            "unified_vendors_base",
            "cand_ueis",
            "cand_bases",
            "state_portal_counts",
            "open_sled_by_state_sector",
            "sam_gold_matched",
            "sam_contact_matched",
            "sos_by_uei",
            "sos_by_base_state",
            "dsbs_by_uei",
            "dsbs_by_base_state",
            "sba_loans_by_base_state",
            "fmcsa_uei_bridge",
            "fmcsa_by_dot",
            "fmcsa_by_base_state",
            "osha_insp_by_base_state",
            "osha_pen_by_base_state",
        ):
            con.execute(f"DROP TABLE IF EXISTS {tmp_tbl};")

        metrics_row = con.execute(
            """
            SELECT
                count(*) AS total_rows,
                count(*) FILTER (WHERE in_sled_observed) AS sled_observed_rows,
                count(*) FILTER (WHERE in_sled_observed AND in_sam_flag) AS sled_matched_sam,
                count(*) FILTER (WHERE in_sled_observed AND in_sos_flag) AS sled_matched_sos,
                count(*) FILTER (WHERE in_sled_observed AND in_sba_dsbs_flag) AS sled_matched_dsbs,
                count(*) FILTER (WHERE in_sled_observed AND sba_7a_504_loan_count > 0) AS sled_matched_sba_loans,
                count(*) FILTER (WHERE in_sled_observed AND in_fmcsa_flag) AS sled_matched_fmcsa,
                count(*) FILTER (WHERE in_sled_observed AND has_osha_history_flag) AS sled_matched_osha,
                count(*) FILTER (WHERE frequent_runner_up_flag) AS frequent_runners_up,
                count(*) FILTER (WHERE single_portal_winner_flag) AS single_portal_winners,
                count(*) FILTER (WHERE expiring_incumbent_flag) AS expiring_incumbents,
                count(*) FILTER (WHERE federal_sam_not_in_sled_bridge) AS federal_sam_bridge_rows,
                count(*) FILTER (WHERE best_contact_email IS NOT NULL OR best_contact_phone IS NOT NULL) AS contactable_rows
            FROM final_profiles
            """
        ).fetchone()

        metrics = {
            "total_rows": int(metrics_row[0]),
            "sled_observed_rows": int(metrics_row[1]),
            "sled_matched_sam": int(metrics_row[2]),
            "sled_matched_sos": int(metrics_row[3]),
            "sled_matched_dsbs": int(metrics_row[4]),
            "sled_matched_sba_loans": int(metrics_row[5]),
            "sled_matched_fmcsa": int(metrics_row[6]),
            "sled_matched_osha": int(metrics_row[7]),
            "frequent_runners_up": int(metrics_row[8]),
            "single_portal_winners": int(metrics_row[9]),
            "expiring_incumbents": int(metrics_row[10]),
            "federal_sam_bridge_rows": int(metrics_row[11]),
            "contactable_rows": int(metrics_row[12]),
        }
        print(f"[phase7] vendor graph metrics: {metrics}", flush=True)

        rows_written, built_indices = publish_duckdb_query_to_lance(
            con,
            "SELECT * FROM final_profiles",
            VENDOR_PROFILES_URI,
            btree_cols=list(VENDOR_PROFILES_BTREE_COLS),
            bitmap_cols=list(VENDOR_PROFILES_BITMAP_COLS),
            stage_root=work_dir,
        )
        return rows_written, built_indices, metrics
    finally:
        try:
            con.close()
        except Exception:  # noqa: BLE001
            pass
        shutil.rmtree(work_dir, ignore_errors=True)
