"""Phase 8 — All-Vertical SLED Opportunity Intelligence, Imputed Valuation & Winnability Mart.

Materializes the 8th canonical brand-neutral R2 Lance v2.1 dataset:
  `s3://data-sink/active/sled_opportunity_intelligence/`

Covers 100% of currently `open` solicitations across all 51 US jurisdictions (50 States + DC)
and all 9 canonical commodity sectors (`it_telecom`, `professional_services`, `healthcare_medical`,
`facilities_trades`, `environmental_waste`, `general_supplies`, `fleet_equipment`,
`construction_civil`, and `other`), combining two workstreams in DuckDB SQL:

  Workstream 8.1 — Historical Comparable Award Valuation & Bidder-Density Calibration:
    - Calibrates empirical `p25`, `median` (`p50`), and `p75` dollar distributions across 109K+
      priced historical awards (`sled_bidders_and_awards`) and active/expiring term contracts
      (`sled_active_and_expiring_contracts`) at exact buyer-sector, state-jurisdiction-sector-commodity,
      state-jurisdiction-sector, and national sector fallback levels.
    - Calibrates empirical bidder competition counts (`count(DISTINCT normalized_company_name)` per
      solicitation across `bid_tab_bidder` and `planholder` rows) across buyer, state-jurisdiction-sector,
      and national sector levels.

  Workstream 8.2 — Open Opportunity Capture, Incumbent Link & Winnability Projection:
    - Projects `stated_or_imputed_value_usd`, `valuation_source` (`stated_estimate`,
      `imputed_agency_sector_median`, `imputed_national_sector_median`), and `value_tier`
      (`micro_under_50k`, `mid_50k_250k`, `major_250k_1m`, `enterprise_over_1m`).
    - Classifies `contract_duration_type` (`multi_year_term`, `annual_term`, `idiq_master`,
      `one_time_project`, `spot_order`), recurring multi-year LTV, and `is_remote_deliverable`.
    - Projects `expected_bidder_density_bucket` (`low_1_2_bidders`, `moderate_3_5_bidders`,
      `high_6_plus_bidders`).
    - Links expiring/recently-expired incumbents within +/-180 days (`matched_expiring_incumbent_name`,
      `prior_incumbent_amount_usd`) from `sled_active_and_expiring_contracts`, plus harvested RFP/pricing
      documents (`sled_solicitation_documents`), itemized pay-item counts (`state_dot_pay_items`), and
      eligible pre-profiled vendor supply (`sled_vendor_profiles`).
    - Computes `packet_completeness_score` (`0`–`100`), `winnability_score` (`0`–`100`), and
      `capture_priority_tier` (`tier_1_immediate_capture`, `tier_2_qualified_pipeline`, `tier_3_monitor`).
"""

from __future__ import annotations

import os
import shutil
import tempfile
from typing import Any

from pipelines._shared.public_ingest_common import (
    publish_duckdb_query_to_lance,
    r2_storage_options,
)
from pipelines.sled_procurement.schemas import (
    BIDDERS_URI,
    CONTRACTS_URI,
    DOCS_URI,
    OPPORTUNITY_INTEL_BITMAP_COLS,
    OPPORTUNITY_INTEL_BTREE_COLS,
    OPPORTUNITY_INTEL_URI,
    PAY_ITEMS_URI,
    SOLICITATIONS_URI,
    VENDOR_PROFILES_URI,
)
from pipelines.sled_procurement.vendor_profiles import (
    HIGH_MARGIN_SECTORS_SQL,
    naics_to_sector_sql,
)


def _nigp_prefix_to_sector_sql(prefix_col: str) -> str:
    """Deterministic mapping from 3-digit NIGP class prefix to canonical 9-sector taxonomy
    when native solicitation `broad_sector` was left as `'other'`."""
    return f"""
    CASE
        WHEN {prefix_col} IN ('204', '205', '206', '207', '208', '209', '838', '880', '915', '920', '939')
            THEN 'it_telecom'
        WHEN {prefix_col} IN ('260', '269', '465', '475', '948')
            THEN 'healthcare_medical'
        WHEN {prefix_col} IN ('918', '946', '952', '953', '956', '961', '962', '925', '906', '907')
            THEN 'professional_services'
        WHEN {prefix_col} IN ('909', '910', '914', '934', '936', '988', '990', '031', '330')
            THEN 'facilities_trades'
        WHEN {prefix_col} IN ('926', '958', '885')
            THEN 'environmental_waste'
        WHEN {prefix_col} IN ('060', '065', '070', '071', '072', '073', '515', '545', '760', '765', '928', '929', '975')
            THEN 'fleet_equipment'
        WHEN {prefix_col} IN ('912', '913', '959', '968', '745', '750', '210')
            THEN 'construction_civil'
        WHEN {prefix_col} IN ('165', '200', '375', '385', '393', '405', '420', '425', '485', '615', '620', '640', '645')
            THEN 'general_supplies'
        ELSE NULL
    END
    """


def materialize_sled_opportunity_intelligence(
    *,
    stage_root: str = "/tmp",
    duckdb_memory_limit: str = "10GB",
    duckdb_threads: int = 4,
) -> tuple[int, list[str], dict[str, Any]]:
    """Build and publish `s3://data-sink/active/sled_opportunity_intelligence/` Lance v2.1."""
    import duckdb
    import lance

    so = r2_storage_options()
    work_dir = tempfile.mkdtemp(prefix="sled_phase8_", dir=stage_root)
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
        # Step 1: Load All Solicitations (for historical joins + open cohort)
        # -------------------------------------------------------------------
        con.register(
            "sol_rdr",
            rdr(
                SOLICITATIONS_URI,
                [
                    "solicitation_uid",
                    "dedup_cluster_key",
                    "source_uid",
                    "adapter_family",
                    "solicitation_number",
                    "source_url",
                    "buyer_name",
                    "normalized_buyer_name",
                    "jurisdiction_level",
                    "authority_type",
                    "state",
                    "county",
                    "city",
                    "status",
                    "notice_type",
                    "posted_date",
                    "response_deadline",
                    "letting_date",
                    "pre_bid_mandatory",
                    "naics_code",
                    "nigp_codes",
                    "unspsc_codes",
                    "native_category_raw",
                    "broad_sector",
                    "title",
                    "description_excerpt",
                    "estimate_min",
                    "estimate_max",
                    "working_days_or_duration",
                    "contact_name",
                    "contact_email",
                    "contact_phone",
                ],
            ),
        )
        con.execute(
            f"""
            CREATE TEMP TABLE all_sols AS
            WITH raw_s AS (
                SELECT
                    *,
                    NULLIF(SUBSTR(REGEXP_REPLACE(COALESCE(naics_code, ''), '[^0-9]', '', 'g'), 1, 6), '') AS clean_naics,
                    NULLIF(SUBSTR(REGEXP_REPLACE(COALESCE(nigp_codes, ''), '[^0-9]', '', 'g'), 1, 3), '') AS clean_nigp3,
                    NULLIF(SUBSTR(REGEXP_REPLACE(COALESCE(unspsc_codes, ''), '[^0-9]', '', 'g'), 1, 3), '') AS clean_unspsc3
                FROM sol_rdr
            )
            SELECT
                solicitation_uid,
                dedup_cluster_key,
                source_uid,
                adapter_family,
                solicitation_number,
                source_url,
                buyer_name,
                normalized_buyer_name,
                jurisdiction_level,
                authority_type,
                NULLIF(UPPER(TRIM(state)), '') AS state,
                county,
                city,
                LOWER(TRIM(COALESCE(status, 'open'))) AS status,
                notice_type,
                posted_date,
                response_deadline,
                letting_date,
                COALESCE(pre_bid_mandatory, false) AS pre_bid_mandatory,
                naics_code,
                nigp_codes,
                unspsc_codes,
                native_category_raw,
                COALESCE(
                    CASE WHEN broad_sector IS NOT NULL AND broad_sector <> 'other' THEN broad_sector END,
                    {naics_to_sector_sql("clean_naics")},
                    {_nigp_prefix_to_sector_sql("clean_nigp3")},
                    'other'
                ) AS broad_sector,
                COALESCE(
                    NULLIF(SUBSTR(clean_naics, 1, 3), ''),
                    clean_nigp3,
                    clean_unspsc3
                ) AS commodity_prefix,
                title,
                description_excerpt,
                estimate_min,
                estimate_max,
                working_days_or_duration,
                contact_name,
                contact_email,
                contact_phone
            FROM raw_s
            """
        )
        con.unregister("sol_rdr")

        # -------------------------------------------------------------------
        # Step 2 (Workstream 8.1): Empirical Comparable Award Valuation Calibration
        # -------------------------------------------------------------------
        con.register(
            "bidders_rdr",
            rdr(
                BIDDERS_URI,
                [
                    "solicitation_uid",
                    "state",
                    "record_kind",
                    "normalized_company_name",
                    "bid_amount",
                    "is_apparent_low_or_winner",
                ],
            ),
        )
        con.register(
            "contracts_rdr",
            rdr(
                CONTRACTS_URI,
                [
                    "contract_uid",
                    "normalized_buyer_name",
                    "buyer_name",
                    "jurisdiction_level",
                    "state",
                    "broad_sector",
                    "commodity_code",
                    "title",
                    "incumbent_vendor_name",
                    "normalized_incumbent_name",
                    "award_or_ceiling_amount",
                    "spend_to_date_amount",
                    "expiration_date",
                    "days_until_expiration",
                    "recompete_window_bucket",
                ],
            ),
        )

        con.execute(
            """
            CREATE TEMP TABLE bidders_src AS SELECT * FROM bidders_rdr;
            CREATE TEMP TABLE contracts_src AS SELECT * FROM contracts_rdr;
            """
        )
        con.unregister("bidders_rdr")
        con.unregister("contracts_rdr")

        con.execute(
            """
            CREATE TEMP TABLE hist_awards AS
            SELECT
                COALESCE(s.state, NULLIF(UPPER(TRIM(b.state)), '')) AS state,
                COALESCE(s.jurisdiction_level, 'state_agency') AS jurisdiction_level,
                s.normalized_buyer_name,
                COALESCE(s.broad_sector, 'other') AS broad_sector,
                s.commodity_prefix,
                b.bid_amount AS amount_usd
            FROM bidders_src b
            LEFT JOIN all_sols s ON s.solicitation_uid = b.solicitation_uid
            WHERE (b.record_kind = 'awardee' OR COALESCE(b.is_apparent_low_or_winner, false))
              AND b.bid_amount >= 500.0
              AND b.bid_amount <= 2000000000.0

            UNION ALL

            SELECT
                NULLIF(UPPER(TRIM(c.state)), '') AS state,
                COALESCE(c.jurisdiction_level, 'state_agency') AS jurisdiction_level,
                c.normalized_buyer_name,
                COALESCE(NULLIF(TRIM(c.broad_sector), ''), 'other') AS broad_sector,
                NULLIF(SUBSTR(REGEXP_REPLACE(COALESCE(c.commodity_code, ''), '[^0-9]', '', 'g'), 1, 3), '') AS commodity_prefix,
                COALESCE(c.award_or_ceiling_amount, c.spend_to_date_amount) AS amount_usd
            FROM contracts_src c
            WHERE COALESCE(c.award_or_ceiling_amount, c.spend_to_date_amount, 0.0) >= 500.0
              AND COALESCE(c.award_or_ceiling_amount, c.spend_to_date_amount, 0.0) <= 2000000000.0
            """
        )

        # Level A1: Exact Buyer Agency x Sector (`n >= 3`)
        # Level A2: State x Jurisdiction x Sector x Commodity Prefix (`n >= 3`)
        # Level A3: State x Jurisdiction x Sector (`n >= 4`)
        # Level N1: National Jurisdiction x Sector (`n >= 5`)
        # Level N2: National Sector Fallback (`n >= 1`)
        con.execute(
            """
            CREATE TEMP TABLE val_buyer_sector AS
            SELECT normalized_buyer_name, broad_sector,
                   CAST(count(*) AS INTEGER) AS n,
                   ROUND(quantile_cont(amount_usd, 0.25), 2) AS p25,
                   ROUND(median(amount_usd), 2) AS p50,
                   ROUND(quantile_cont(amount_usd, 0.75), 2) AS p75
            FROM hist_awards
            WHERE normalized_buyer_name IS NOT NULL
            GROUP BY 1, 2
            HAVING count(*) >= 3;

            CREATE TEMP TABLE val_state_jur_sec_comm AS
            SELECT state, jurisdiction_level, broad_sector, commodity_prefix,
                   CAST(count(*) AS INTEGER) AS n,
                   ROUND(quantile_cont(amount_usd, 0.25), 2) AS p25,
                   ROUND(median(amount_usd), 2) AS p50,
                   ROUND(quantile_cont(amount_usd, 0.75), 2) AS p75
            FROM hist_awards
            WHERE state IS NOT NULL AND commodity_prefix IS NOT NULL
            GROUP BY 1, 2, 3, 4
            HAVING count(*) >= 3;

            CREATE TEMP TABLE val_state_jur_sec AS
            SELECT state, jurisdiction_level, broad_sector,
                   CAST(count(*) AS INTEGER) AS n,
                   ROUND(quantile_cont(amount_usd, 0.25), 2) AS p25,
                   ROUND(median(amount_usd), 2) AS p50,
                   ROUND(quantile_cont(amount_usd, 0.75), 2) AS p75
            FROM hist_awards
            WHERE state IS NOT NULL
            GROUP BY 1, 2, 3
            HAVING count(*) >= 4;

            CREATE TEMP TABLE val_nat_jur_sec AS
            SELECT jurisdiction_level, broad_sector,
                   CAST(count(*) AS INTEGER) AS n,
                   ROUND(quantile_cont(amount_usd, 0.25), 2) AS p25,
                   ROUND(median(amount_usd), 2) AS p50,
                   ROUND(quantile_cont(amount_usd, 0.75), 2) AS p75
            FROM hist_awards
            GROUP BY 1, 2
            HAVING count(*) >= 5;

            CREATE TEMP TABLE val_nat_sec AS
            SELECT broad_sector,
                   CAST(count(*) AS INTEGER) AS n,
                   ROUND(quantile_cont(amount_usd, 0.25), 2) AS p25,
                   ROUND(median(amount_usd), 2) AS p50,
                   ROUND(quantile_cont(amount_usd, 0.75), 2) AS p75
            FROM hist_awards
            GROUP BY 1;

            DROP TABLE hist_awards;
            """
        )

        # -------------------------------------------------------------------
        # Step 3 (Workstream 8.1): Empirical Bidder-Density Calibration + Live Planholders
        # -------------------------------------------------------------------
        con.execute(
            """
            CREATE TEMP TABLE comp_bidder_counts AS
            SELECT
                b.solicitation_uid,
                COALESCE(s.state, NULLIF(UPPER(TRIM(b.state)), '')) AS state,
                COALESCE(s.jurisdiction_level, 'state_dot') AS jurisdiction_level,
                s.normalized_buyer_name,
                COALESCE(s.broad_sector, 'other') AS broad_sector,
                CAST(count(DISTINCT b.normalized_company_name) AS DOUBLE) AS n_bidders
            FROM bidders_src b
            LEFT JOIN all_sols s ON s.solicitation_uid = b.solicitation_uid
            WHERE b.record_kind IN ('bid_tab_bidder', 'planholder')
              AND b.normalized_company_name IS NOT NULL
            GROUP BY 1, 2, 3, 4, 5;

            CREATE TEMP TABLE live_open_planholders AS
            SELECT b.solicitation_uid, CAST(count(DISTINCT b.normalized_company_name) AS INTEGER) AS live_planholders
            FROM bidders_src b
            INNER JOIN all_sols s ON s.solicitation_uid = b.solicitation_uid
            WHERE s.status = 'open'
              AND b.record_kind = 'planholder'
              AND b.normalized_company_name IS NOT NULL
            GROUP BY 1;

            CREATE TEMP TABLE dens_buyer_sec AS
            SELECT normalized_buyer_name, broad_sector, ROUND(median(n_bidders), 2) AS med_bidders
            FROM comp_bidder_counts
            WHERE normalized_buyer_name IS NOT NULL
            GROUP BY 1, 2 HAVING count(*) >= 3;

            CREATE TEMP TABLE dens_state_jur_sec AS
            SELECT state, jurisdiction_level, broad_sector, ROUND(median(n_bidders), 2) AS med_bidders
            FROM comp_bidder_counts
            WHERE state IS NOT NULL
            GROUP BY 1, 2, 3 HAVING count(*) >= 3;

            CREATE TEMP TABLE dens_nat_sec AS
            SELECT broad_sector, ROUND(median(n_bidders), 2) AS med_bidders
            FROM comp_bidder_counts
            GROUP BY 1;

            DROP TABLE comp_bidder_counts;
            DROP TABLE bidders_src;
            """
        )

        # -------------------------------------------------------------------
        # Step 4: Expiring Incumbent Matching (+/- 180d Window)
        # -------------------------------------------------------------------
        stopwords_sql = (
            "('services','service','contract','contracts','statewide','general','county',"
            "'department','system','systems','program','project','projects','annual',"
            "'supply','supplies','equipment','maintenance','procurement','request',"
            "'proposal','proposals','bidding','district','public','construction',"
            "'highway','improvement','improvements','authority','division','office',"
            "'agency','city','state','town','village','national','purchase','purchasing',"
            "'management','support','operations','agreement','master','blanket','solicited')"
        )
        con.execute(
            f"""
            CREATE TEMP TABLE open_sols AS
            SELECT
                *,
                list_filter(
                    list_distinct(regexp_extract_all(LOWER(COALESCE(title, '')), '[a-z]{{5,18}}')),
                    w -> w NOT IN {stopwords_sql}
                ) AS title_tokens
            FROM all_sols
            WHERE status = 'open';

            DROP TABLE all_sols;
            """
        )

        # Candidate contracts expiring within +/-180 days
        con.execute(
            f"""
            CREATE TEMP TABLE expiring_contracts_pool AS
            SELECT
                contract_uid,
                NULLIF(UPPER(TRIM(state)), '') AS state,
                normalized_buyer_name,
                COALESCE(NULLIF(TRIM(broad_sector), ''), 'other') AS broad_sector,
                incumbent_vendor_name,
                normalized_incumbent_name,
                COALESCE(award_or_ceiling_amount, spend_to_date_amount) AS contract_amt,
                expiration_date,
                ABS(COALESCE(days_until_expiration, 90)) AS abs_days_from_exp,
                list_filter(
                    list_distinct(regexp_extract_all(LOWER(COALESCE(title, '')), '[a-z]{{5,18}}')),
                    w -> w NOT IN {stopwords_sql}
                ) AS title_tokens
            FROM contracts_src
            WHERE recompete_window_bucket IN ('expiring_0_90d', 'expiring_91_180d', 'recently_expired')
              AND incumbent_vendor_name IS NOT NULL
              AND TRIM(incumbent_vendor_name) <> '';

            DROP TABLE contracts_src;
            """
        )

        # Tier 1 Incumbent Match: Same/containing buyer in same state + compatible sector within +/-180d
        # Tier 2 Incumbent Match: Same state + compatible sector + >=2 shared domain keywords within +/-180d
        con.execute(
            """
            CREATE TEMP TABLE matched_incumbents AS
            WITH candidates AS (
                SELECT
                    s.solicitation_uid,
                    c.contract_uid,
                    c.incumbent_vendor_name,
                    c.normalized_incumbent_name,
                    c.contract_amt,
                    c.expiration_date,
                    1 AS match_priority,
                    len(list_intersect(s.title_tokens, c.title_tokens)) AS shared_kw_cnt,
                    (CASE WHEN c.broad_sector = s.broad_sector THEN 0 ELSE 1 END) AS sector_distance,
                    c.abs_days_from_exp
                FROM open_sols s
                INNER JOIN expiring_contracts_pool c
                  ON c.state = s.state
                 AND s.normalized_buyer_name IS NOT NULL
                 AND c.normalized_buyer_name IS NOT NULL
                 AND (
                     c.normalized_buyer_name = s.normalized_buyer_name
                     OR (
                         length(s.normalized_buyer_name) >= 10
                         AND (
                             contains(c.normalized_buyer_name, s.normalized_buyer_name)
                             OR contains(s.normalized_buyer_name, c.normalized_buyer_name)
                         )
                     )
                 )
                 AND (
                     c.broad_sector = s.broad_sector
                     OR c.broad_sector = 'other'
                     OR s.broad_sector = 'other'
                 )
                 AND (
                     c.broad_sector = s.broad_sector
                     OR len(list_intersect(s.title_tokens, c.title_tokens)) >= 1
                 )

                UNION ALL

                SELECT
                    s.solicitation_uid,
                    c.contract_uid,
                    c.incumbent_vendor_name,
                    c.normalized_incumbent_name,
                    c.contract_amt,
                    c.expiration_date,
                    2 AS match_priority,
                    len(list_intersect(s.title_tokens, c.title_tokens)) AS shared_kw_cnt,
                    (CASE WHEN c.broad_sector = s.broad_sector THEN 0 ELSE 1 END) AS sector_distance,
                    c.abs_days_from_exp
                FROM open_sols s
                INNER JOIN expiring_contracts_pool c
                  ON c.state = s.state
                 AND (
                     (c.broad_sector = s.broad_sector AND s.broad_sector <> 'other')
                     OR len(list_intersect(s.title_tokens, c.title_tokens)) >= 2
                 )
                 AND len(list_intersect(s.title_tokens, c.title_tokens)) >= 2
            )
            SELECT
                solicitation_uid,
                contract_uid AS matched_expiring_contract_uid,
                incumbent_vendor_name AS matched_expiring_incumbent_name,
                normalized_incumbent_name AS normalized_matched_incumbent_name,
                ROUND(contract_amt, 2) AS prior_incumbent_amount_usd,
                expiration_date AS incumbent_contract_expiration_date
            FROM candidates
            QUALIFY row_number() OVER (
                PARTITION BY solicitation_uid
                ORDER BY match_priority ASC, shared_kw_cnt DESC, sector_distance ASC, abs_days_from_exp ASC, (contract_amt IS NOT NULL) DESC
            ) = 1;

            DROP TABLE expiring_contracts_pool;
            """
        )

        # -------------------------------------------------------------------
        # Step 5: Join Documents (`sled_solicitation_documents`), Pay Items & Vendor Supply (`sled_vendor_profiles`)
        # -------------------------------------------------------------------
        con.register(
            "docs_rdr",
            rdr(DOCS_URI, ["solicitation_uid", "doc_role", "file_format", "doc_url"]),
        )
        con.execute(
            """
            CREATE TEMP TABLE open_doc_rollup AS
            SELECT
                d.solicitation_uid,
                CAST(count(*) AS INTEGER) AS doc_count,
                CAST(
                    count(*) FILTER (
                        WHERE d.file_format IN ('pdf', 'xlsx', 'docx', 'zip')
                           OR d.doc_role IN ('rfp_or_bid_packet', 'plans_or_drawings', 'addendum_or_amendment')
                    ) > 0 AS BOOLEAN
                ) AS has_downloadable_rfp_or_specs,
                CAST(
                    count(*) FILTER (
                        WHERE d.doc_role = 'pricing_or_cost_sheet' OR d.file_format = 'xlsx'
                    ) > 0 AS BOOLEAN
                ) AS has_pricing_sheet,
                arg_max(
                    d.doc_url,
                    CASE
                        WHEN d.doc_role = 'rfp_or_bid_packet' THEN 4
                        WHEN d.doc_role = 'pricing_or_cost_sheet' THEN 3
                        WHEN d.file_format IN ('pdf', 'xlsx', 'docx', 'zip') THEN 2
                        ELSE 1
                    END
                ) AS primary_packet_url
            FROM docs_rdr d
            SEMI JOIN open_sols os ON d.solicitation_uid = os.solicitation_uid
            GROUP BY 1
            """
        )
        con.unregister("docs_rdr")

        con.register("pay_rdr", rdr(PAY_ITEMS_URI, ["solicitation_uid"]))
        con.execute(
            """
            CREATE TEMP TABLE open_pay_rollup AS
            SELECT p.solicitation_uid, CAST(count(*) AS INTEGER) AS pay_item_count
            FROM pay_rdr p
            SEMI JOIN open_sols os ON p.solicitation_uid = os.solicitation_uid
            GROUP BY 1
            """
        )
        con.unregister("pay_rdr")

        con.register(
            "vp_rdr",
            rdr(VENDOR_PROFILES_URI, ["primary_state", "primary_sector"]),
        )
        con.execute(
            """
            CREATE TEMP TABLE state_sector_vendor_supply AS
            SELECT primary_state AS state, primary_sector AS broad_sector,
                   CAST(count(*) AS INTEGER) AS eligible_vendors_cnt
            FROM vp_rdr
            WHERE primary_state IS NOT NULL AND primary_sector IS NOT NULL
            GROUP BY 1, 2
            """
        )
        con.unregister("vp_rdr")

        # -------------------------------------------------------------------
        # Step 6 (Workstream 8.2): Final Valuation, Duration, Remote, Bidder-Density & Winnability Projection
        # -------------------------------------------------------------------
        final_sql = f"""
        WITH enriched AS (
            SELECT
                s.solicitation_uid,
                s.dedup_cluster_key,
                s.source_uid,
                s.adapter_family,
                s.solicitation_number,
                s.source_url,
                s.buyer_name,
                s.normalized_buyer_name,
                s.jurisdiction_level,
                s.authority_type,
                s.state,
                s.county,
                s.city,
                s.broad_sector,
                s.commodity_prefix,
                s.title,
                s.posted_date,
                s.response_deadline,
                s.letting_date,
                CAST(
                    date_diff(
                        'day',
                        current_date,
                        COALESCE(CAST(s.response_deadline AS DATE), s.letting_date)
                    ) AS INTEGER
                ) AS days_until_due,

                -- Validated stated estimate vs hierarchical empirical median waterfall
                CASE
                    WHEN COALESCE(s.estimate_max, s.estimate_min, 0.0) >= 100.0
                     AND COALESCE(s.estimate_max, s.estimate_min, 0.0) <= 5000000000.0
                        THEN ROUND(
                            CASE
                                WHEN s.estimate_min >= 100.0 AND s.estimate_max >= s.estimate_min
                                    THEN (s.estimate_min + s.estimate_max) / 2.0
                                ELSE COALESCE(s.estimate_max, s.estimate_min)
                            END,
                            2
                        )
                    ELSE COALESCE(
                        vbs.p50,
                        vsjsc.p50,
                        vsjs.p50,
                        vnjs.p50,
                        vns.p50,
                        95000.0
                    )
                END AS stated_or_imputed_value_usd,

                CASE
                    WHEN COALESCE(s.estimate_max, s.estimate_min, 0.0) >= 100.0
                     AND COALESCE(s.estimate_max, s.estimate_min, 0.0) <= 5000000000.0
                        THEN 'stated_estimate'
                    WHEN COALESCE(vbs.p50, vsjsc.p50, vsjs.p50) IS NOT NULL
                        THEN 'imputed_agency_sector_median'
                    ELSE 'imputed_national_sector_median'
                END AS valuation_source,

                COALESCE(vbs.p25, vsjsc.p25, vsjs.p25, vnjs.p25, vns.p25) AS imputed_p25_value_usd,
                COALESCE(vbs.p75, vsjsc.p75, vsjs.p75, vnjs.p75, vns.p75) AS imputed_p75_value_usd,
                CAST(COALESCE(vbs.n, vsjsc.n, vsjs.n, vnjs.n, vns.n, 0) AS INTEGER) AS comparable_sample_size,

                -- Contract Structure & Duration Classification
                CASE
                    WHEN regexp_matches(
                        LOWER(COALESCE(s.title, '') || ' ' || SUBSTR(COALESCE(s.description_excerpt, ''), 1, 900) || ' ' || COALESCE(s.notice_type, '')),
                        '\\b(idiq|indefinite delivery|master agreement|master service|statewide contract|blanket|on-call|on call|task order|job order contract|cooperative|multiple award|qualified vendor)\\b'
                    ) THEN 'idiq_master'
                    WHEN regexp_matches(
                        LOWER(COALESCE(s.working_days_or_duration, '') || ' ' || COALESCE(s.title, '') || ' ' || SUBSTR(COALESCE(s.description_excerpt, ''), 1, 900)),
                        '\\b(multi-year|multi year|(two|three|four|five|[2-9])\\s*(\\([0-9]+\\))?\\s*[-\\s]?years?|24\\s*months?|36\\s*months?|48\\s*months?|60\\s*months?|renewal options?|option years?)\\b'
                    ) THEN 'multi_year_term'
                    WHEN regexp_matches(
                        LOWER(COALESCE(s.working_days_or_duration, '') || ' ' || COALESCE(s.title, '') || ' ' || SUBSTR(COALESCE(s.description_excerpt, ''), 1, 900)),
                        '\\b(annual|one[-\\s]?year|1[-\\s]?year|12[-\\s]?months?|yearly|term contract|maintenance contract|service agreement)\\b'
                    ) THEN 'annual_term'
                    WHEN s.broad_sector <> 'construction_civil'
                     AND regexp_matches(
                        LOWER(COALESCE(s.notice_type, '') || ' ' || COALESCE(s.title, '')),
                        '\\b(rfq|quick quote|spot bid|micro[-\\s]?purchase|one[-\\s]?time purchase|supply and deliver)\\b'
                    ) THEN 'spot_order'
                    ELSE 'one_time_project'
                END AS contract_duration_type,

                -- Remote Deliverability Flag
                CAST(
                    (
                        (
                            s.broad_sector IN ('it_telecom', 'professional_services')
                            AND NOT regexp_matches(
                                LOWER(COALESCE(s.title, '') || ' ' || SUBSTR(COALESCE(s.description_excerpt, ''), 1, 600)),
                                '\\b(on-site|onsite|field inspection|surveying|geotechnical|drilling|boring|cabling|wiring|tower climb|janitorial|mowing|paving)\\b'
                            )
                        )
                        OR regexp_matches(
                            LOWER(COALESCE(s.title, '') || ' ' || SUBSTR(COALESCE(s.description_excerpt, ''), 1, 600)),
                            '\\b(saas|cloud|software license|cybersecurity|penetration test|website|web design|telehealth|telemedicine|actuarial|financial audit|grant writing|data analytics)\\b'
                        )
                    ) AS BOOLEAN
                ) AS is_remote_deliverable,

                -- Expected Bidder Count & Density Calibration
                ROUND(
                    GREATEST(
                        1.0,
                        CAST(COALESCE(lp.live_planholders, 0) AS DOUBLE),
                        COALESCE(dbs.med_bidders, dsjs.med_bidders, dns.med_bidders, 3.0)
                        - (CASE WHEN s.pre_bid_mandatory THEN 0.5 ELSE 0.0 END)
                    ),
                    2
                ) AS expected_bidder_count,
                COALESCE(lp.live_planholders, 0) AS live_planholder_count,

                -- Matched Expiring Incumbent
                mi.matched_expiring_contract_uid,
                mi.matched_expiring_incumbent_name,
                mi.normalized_matched_incumbent_name,
                mi.prior_incumbent_amount_usd,
                mi.incumbent_contract_expiration_date,

                -- Document, Pay-Item & Vendor Supply Context
                COALESCE(dr.doc_count, 0) AS doc_count,
                COALESCE(dr.has_downloadable_rfp_or_specs, false) OR (COALESCE(pr.pay_item_count, 0) > 0) AS has_downloadable_rfp_or_specs,
                COALESCE(dr.has_pricing_sheet, false) OR (COALESCE(pr.pay_item_count, 0) > 0) AS has_pricing_sheet,
                COALESCE(dr.primary_packet_url, s.source_url) AS primary_packet_url,
                COALESCE(pr.pay_item_count, 0) AS pay_item_count,
                COALESCE(vs.eligible_vendors_cnt, 0) AS eligible_state_sector_vendors_count,

                -- Raw fields for completeness scoring
                s.contact_email,
                s.contact_phone,
                s.contact_name,
                s.naics_code,
                s.nigp_codes,
                s.unspsc_codes,
                s.native_category_raw,
                s.description_excerpt,
                s.working_days_or_duration
            FROM open_sols s
            LEFT JOIN val_buyer_sector vbs
              ON vbs.normalized_buyer_name = s.normalized_buyer_name
             AND vbs.broad_sector = s.broad_sector
            LEFT JOIN val_state_jur_sec_comm vsjsc
              ON vbs.p50 IS NULL
             AND vsjsc.state = s.state
             AND vsjsc.jurisdiction_level = s.jurisdiction_level
             AND vsjsc.broad_sector = s.broad_sector
             AND vsjsc.commodity_prefix = s.commodity_prefix
            LEFT JOIN val_state_jur_sec vsjs
              ON vbs.p50 IS NULL AND vsjsc.p50 IS NULL
             AND vsjs.state = s.state
             AND vsjs.jurisdiction_level = s.jurisdiction_level
             AND vsjs.broad_sector = s.broad_sector
            LEFT JOIN val_nat_jur_sec vnjs
              ON vbs.p50 IS NULL AND vsjsc.p50 IS NULL AND vsjs.p50 IS NULL
             AND vnjs.jurisdiction_level = s.jurisdiction_level
             AND vnjs.broad_sector = s.broad_sector
            LEFT JOIN val_nat_sec vns
              ON vns.broad_sector = s.broad_sector
            LEFT JOIN live_open_planholders lp
              ON lp.solicitation_uid = s.solicitation_uid
            LEFT JOIN dens_buyer_sec dbs
              ON dbs.normalized_buyer_name = s.normalized_buyer_name
             AND dbs.broad_sector = s.broad_sector
            LEFT JOIN dens_state_jur_sec dsjs
              ON dbs.med_bidders IS NULL
             AND dsjs.state = s.state
             AND dsjs.jurisdiction_level = s.jurisdiction_level
             AND dsjs.broad_sector = s.broad_sector
            LEFT JOIN dens_nat_sec dns
              ON dns.broad_sector = s.broad_sector
            LEFT JOIN matched_incumbents mi
              ON mi.solicitation_uid = s.solicitation_uid
            LEFT JOIN open_doc_rollup dr
              ON dr.solicitation_uid = s.solicitation_uid
            LEFT JOIN open_pay_rollup pr
              ON pr.solicitation_uid = s.solicitation_uid
            LEFT JOIN state_sector_vendor_supply vs
              ON vs.state = s.state
             AND vs.broad_sector = s.broad_sector
        ),
        scored AS (
            SELECT
                e.*,
                CASE
                    WHEN e.stated_or_imputed_value_usd < 50000.0 THEN 'micro_under_50k'
                    WHEN e.stated_or_imputed_value_usd < 250000.0 THEN 'mid_50k_250k'
                    WHEN e.stated_or_imputed_value_usd < 1000000.0 THEN 'major_250k_1m'
                    ELSE 'enterprise_over_1m'
                END AS value_tier,

                CASE
                    WHEN e.expected_bidder_count <= 2.5 THEN 'low_1_2_bidders'
                    WHEN e.expected_bidder_count <= 5.5 THEN 'moderate_3_5_bidders'
                    ELSE 'high_6_plus_bidders'
                END AS expected_bidder_density_bucket,

                ROUND(
                    e.stated_or_imputed_value_usd * (
                        CASE
                            WHEN e.contract_duration_type IN ('multi_year_term', 'idiq_master')
                             AND e.valuation_source <> 'stated_estimate' THEN 3.0
                            ELSE 1.0
                        END
                    ),
                    2
                ) AS estimated_total_contract_ltv_usd,

                CAST(
                    LEAST(
                        100,
                        GREATEST(
                            0,
                            (CASE
                                WHEN e.has_downloadable_rfp_or_specs OR e.has_pricing_sheet THEN 35
                                WHEN e.doc_count >= 1 OR e.source_url IS NOT NULL THEN 18
                                ELSE 0
                            END)
                            + (CASE
                                WHEN e.contact_email IS NOT NULL THEN 25
                                WHEN e.contact_phone IS NOT NULL OR e.contact_name IS NOT NULL THEN 15
                                ELSE 0
                            END)
                            + (CASE
                                WHEN e.naics_code IS NOT NULL OR e.nigp_codes IS NOT NULL OR e.unspsc_codes IS NOT NULL THEN 15
                                WHEN e.native_category_raw IS NOT NULL THEN 8
                                ELSE 0
                            END)
                            + (CASE
                                WHEN e.days_until_due >= 10 THEN 15
                                WHEN e.days_until_due BETWEEN 4 AND 9 THEN 8
                                WHEN e.days_until_due IS NULL THEN 5
                                ELSE 2
                            END)
                            + (CASE WHEN length(COALESCE(e.description_excerpt, '')) >= 120 THEN 5 ELSE 0 END)
                            + (CASE WHEN e.valuation_source = 'stated_estimate' OR e.working_days_or_duration IS NOT NULL THEN 5 ELSE 0 END)
                        )
                    ) AS INTEGER
                ) AS packet_completeness_score
            FROM enriched e
        )
        SELECT
            CAST(solicitation_uid AS VARCHAR)               AS solicitation_uid,
            CAST(dedup_cluster_key AS VARCHAR)              AS dedup_cluster_key,
            CAST(source_uid AS VARCHAR)                     AS source_uid,
            CAST(adapter_family AS VARCHAR)                 AS adapter_family,
            CAST(solicitation_number AS VARCHAR)            AS solicitation_number,
            CAST(source_url AS VARCHAR)                     AS source_url,
            CAST(buyer_name AS VARCHAR)                     AS buyer_name,
            CAST(normalized_buyer_name AS VARCHAR)          AS normalized_buyer_name,
            CAST(jurisdiction_level AS VARCHAR)             AS jurisdiction_level,
            CAST(authority_type AS VARCHAR)                 AS authority_type,
            CAST(state AS VARCHAR)                          AS state,
            CAST(county AS VARCHAR)                         AS county,
            CAST(city AS VARCHAR)                           AS city,
            CAST(broad_sector AS VARCHAR)                   AS broad_sector,
            CAST(commodity_prefix AS VARCHAR)               AS commodity_prefix,
            CAST(title AS VARCHAR)                          AS title,
            CAST(posted_date AS DATE)                       AS posted_date,
            CAST(response_deadline AS TIMESTAMPTZ)          AS response_deadline,
            CAST(letting_date AS DATE)                      AS letting_date,
            CAST(days_until_due AS INTEGER)                 AS days_until_due,

            CAST(stated_or_imputed_value_usd AS DOUBLE)     AS stated_or_imputed_value_usd,
            CAST(valuation_source AS VARCHAR)               AS valuation_source,
            CAST(value_tier AS VARCHAR)                     AS value_tier,
            CAST(imputed_p25_value_usd AS DOUBLE)           AS imputed_p25_value_usd,
            CAST(imputed_p75_value_usd AS DOUBLE)           AS imputed_p75_value_usd,
            CAST(comparable_sample_size AS INTEGER)         AS comparable_sample_size,

            CAST(contract_duration_type AS VARCHAR)         AS contract_duration_type,
            CAST(estimated_total_contract_ltv_usd AS DOUBLE) AS estimated_total_contract_ltv_usd,
            CAST(is_remote_deliverable AS BOOLEAN)          AS is_remote_deliverable,

            CAST(expected_bidder_count AS DOUBLE)           AS expected_bidder_count,
            CAST(expected_bidder_density_bucket AS VARCHAR) AS expected_bidder_density_bucket,
            CAST(live_planholder_count AS INTEGER)          AS live_planholder_count,

            CAST(matched_expiring_contract_uid AS VARCHAR)  AS matched_expiring_contract_uid,
            CAST(matched_expiring_incumbent_name AS VARCHAR) AS matched_expiring_incumbent_name,
            CAST(normalized_matched_incumbent_name AS VARCHAR) AS normalized_matched_incumbent_name,
            CAST(prior_incumbent_amount_usd AS DOUBLE)      AS prior_incumbent_amount_usd,
            CAST(incumbent_contract_expiration_date AS DATE) AS incumbent_contract_expiration_date,

            CAST(doc_count AS INTEGER)                      AS doc_count,
            CAST(has_downloadable_rfp_or_specs AS BOOLEAN)  AS has_downloadable_rfp_or_specs,
            CAST(has_pricing_sheet AS BOOLEAN)              AS has_pricing_sheet,
            CAST(primary_packet_url AS VARCHAR)             AS primary_packet_url,
            CAST(pay_item_count AS INTEGER)                 AS pay_item_count,
            CAST(eligible_state_sector_vendors_count AS INTEGER) AS eligible_state_sector_vendors_count,
            CAST(contact_email AS VARCHAR)                  AS buyer_contact_email,
            CAST(contact_phone AS VARCHAR)                  AS buyer_contact_phone,

            CAST(packet_completeness_score AS INTEGER)      AS packet_completeness_score,
            CAST(
                LEAST(
                    100,
                    GREATEST(
                        0,
                        (CASE
                            WHEN expected_bidder_density_bucket = 'low_1_2_bidders' THEN 30
                            WHEN expected_bidder_density_bucket = 'moderate_3_5_bidders' THEN 18
                            ELSE 6
                        END)
                        + (CASE
                            WHEN contract_duration_type IN ('multi_year_term', 'idiq_master')
                             AND broad_sector IN {HIGH_MARGIN_SECTORS_SQL} THEN 25
                            WHEN contract_duration_type = 'annual_term'
                             AND broad_sector IN {HIGH_MARGIN_SECTORS_SQL} THEN 18
                            WHEN broad_sector IN {HIGH_MARGIN_SECTORS_SQL} THEN 14
                            ELSE 10
                        END)
                        + CAST(ROUND(packet_completeness_score * 0.25) AS INTEGER)
                        + (CASE WHEN value_tier IN ('mid_50k_250k', 'major_250k_1m', 'enterprise_over_1m') THEN 12 ELSE 4 END)
                        + (CASE WHEN matched_expiring_incumbent_name IS NOT NULL THEN 8 ELSE 0 END)
                    )
                ) AS INTEGER
            )                                               AS winnability_score,
            CASE
                WHEN (
                    (CASE
                        WHEN expected_bidder_density_bucket = 'low_1_2_bidders' THEN 30
                        WHEN expected_bidder_density_bucket = 'moderate_3_5_bidders' THEN 18
                        ELSE 6
                    END)
                    + (CASE
                        WHEN contract_duration_type IN ('multi_year_term', 'idiq_master')
                         AND broad_sector IN {HIGH_MARGIN_SECTORS_SQL} THEN 25
                        WHEN contract_duration_type = 'annual_term'
                         AND broad_sector IN {HIGH_MARGIN_SECTORS_SQL} THEN 18
                        WHEN broad_sector IN {HIGH_MARGIN_SECTORS_SQL} THEN 14
                        ELSE 10
                    END)
                    + CAST(ROUND(packet_completeness_score * 0.25) AS INTEGER)
                    + (CASE WHEN value_tier IN ('mid_50k_250k', 'major_250k_1m', 'enterprise_over_1m') THEN 12 ELSE 4 END)
                    + (CASE WHEN matched_expiring_incumbent_name IS NOT NULL THEN 8 ELSE 0 END)
                ) >= 65 THEN 'tier_1_immediate_capture'
                WHEN (
                    (CASE
                        WHEN expected_bidder_density_bucket = 'low_1_2_bidders' THEN 30
                        WHEN expected_bidder_density_bucket = 'moderate_3_5_bidders' THEN 18
                        ELSE 6
                    END)
                    + (CASE
                        WHEN contract_duration_type IN ('multi_year_term', 'idiq_master')
                         AND broad_sector IN {HIGH_MARGIN_SECTORS_SQL} THEN 25
                        WHEN contract_duration_type = 'annual_term'
                         AND broad_sector IN {HIGH_MARGIN_SECTORS_SQL} THEN 18
                        WHEN broad_sector IN {HIGH_MARGIN_SECTORS_SQL} THEN 14
                        ELSE 10
                    END)
                    + CAST(ROUND(packet_completeness_score * 0.25) AS INTEGER)
                    + (CASE WHEN value_tier IN ('mid_50k_250k', 'major_250k_1m', 'enterprise_over_1m') THEN 12 ELSE 4 END)
                    + (CASE WHEN matched_expiring_incumbent_name IS NOT NULL THEN 8 ELSE 0 END)
                ) >= 48 THEN 'tier_2_qualified_pipeline'
                ELSE 'tier_3_monitor'
            END                                             AS capture_priority_tier,
            current_timestamp                               AS ingested_at
        FROM scored
        """

        con.execute(f"CREATE TEMP TABLE final_opp_mart AS {final_sql}")
        for tmp_tbl in (
            "open_sols",
            "val_buyer_sector",
            "val_state_jur_sec_comm",
            "val_state_jur_sec",
            "val_nat_jur_sec",
            "val_nat_sec",
            "live_open_planholders",
            "dens_buyer_sec",
            "dens_state_jur_sec",
            "dens_nat_sec",
            "matched_incumbents",
            "open_doc_rollup",
            "open_pay_rollup",
            "state_sector_vendor_supply",
        ):
            con.execute(f"DROP TABLE IF EXISTS {tmp_tbl};")

        m_row = con.execute(
            """
            SELECT
                count(*) AS total_open_rows,
                count(DISTINCT broad_sector) AS distinct_sectors,
                count(DISTINCT state) AS distinct_states,
                count(*) FILTER (WHERE valuation_source = 'stated_estimate') AS stated_estimate_rows,
                count(*) FILTER (WHERE valuation_source = 'imputed_agency_sector_median') AS imputed_agency_rows,
                count(*) FILTER (WHERE valuation_source = 'imputed_national_sector_median') AS imputed_national_rows,
                count(*) FILTER (WHERE contract_duration_type IN ('multi_year_term', 'idiq_master', 'annual_term')) AS recurring_term_rows,
                count(*) FILTER (WHERE is_remote_deliverable) AS remote_deliverable_rows,
                count(*) FILTER (WHERE expected_bidder_density_bucket = 'low_1_2_bidders') AS low_competition_rows,
                count(*) FILTER (WHERE matched_expiring_incumbent_name IS NOT NULL) AS matched_incumbent_rows,
                count(*) FILTER (WHERE capture_priority_tier = 'tier_1_immediate_capture') AS tier_1_capture_rows,
                ROUND(avg(packet_completeness_score), 1) AS avg_completeness_score,
                ROUND(sum(stated_or_imputed_value_usd) / 1e9, 2) AS total_open_pipeline_value_billions
            FROM final_opp_mart
            """
        ).fetchone()

        metrics = {
            "total_open_rows": int(m_row[0]),
            "distinct_sectors": int(m_row[1]),
            "distinct_states": int(m_row[2]),
            "stated_estimate_rows": int(m_row[3]),
            "imputed_agency_rows": int(m_row[4]),
            "imputed_national_rows": int(m_row[5]),
            "recurring_term_rows": int(m_row[6]),
            "remote_deliverable_rows": int(m_row[7]),
            "low_competition_rows": int(m_row[8]),
            "matched_incumbent_rows": int(m_row[9]),
            "tier_1_capture_rows": int(m_row[10]),
            "avg_completeness_score": float(m_row[11]),
            "total_open_pipeline_value_billions": float(m_row[12]),
        }
        print(f"[phase8] opportunity intelligence metrics: {metrics}", flush=True)

        rows_written, built_indices = publish_duckdb_query_to_lance(
            con,
            "SELECT * FROM final_opp_mart",
            OPPORTUNITY_INTEL_URI,
            btree_cols=list(OPPORTUNITY_INTEL_BTREE_COLS),
            bitmap_cols=list(OPPORTUNITY_INTEL_BITMAP_COLS),
            stage_root=work_dir,
        )
        return rows_written, built_indices, metrics
    finally:
        try:
            con.close()
        except Exception:  # noqa: BLE001
            pass
        shutil.rmtree(work_dir, ignore_errors=True)
