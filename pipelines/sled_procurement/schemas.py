"""Canonical R2 Lance v2.1 URIs, DuckDB typed projection SQL, and scalar index definitions
for the brand-neutral SLED & State DOT procurement data plane.
"""

from __future__ import annotations

from core.name_norm import name_norm
from pipelines._shared.public_ingest_common import ACTIVE_BASE

PORTALS_DATASET = "sled_agency_portals"
SOLICITATIONS_DATASET = "sled_solicitations"
PAY_ITEMS_DATASET = "state_dot_pay_items"
BIDDERS_DATASET = "sled_bidders_and_awards"
DOCS_DATASET = "sled_solicitation_documents"
CONTRACTS_DATASET = "sled_active_and_expiring_contracts"
VENDOR_PROFILES_DATASET = "sled_vendor_profiles"
OPPORTUNITY_INTEL_DATASET = "sled_opportunity_intelligence"
PACKET_EXTRACTIONS_DATASET = "sled_bid_packet_extractions"
PRICING_LINES_DATASET = "sled_bid_pricing_lines"

PORTALS_URI = ACTIVE_BASE + PORTALS_DATASET + "/"
SOLICITATIONS_URI = ACTIVE_BASE + SOLICITATIONS_DATASET + "/"
PAY_ITEMS_URI = ACTIVE_BASE + PAY_ITEMS_DATASET + "/"
BIDDERS_URI = ACTIVE_BASE + BIDDERS_DATASET + "/"
DOCS_URI = ACTIVE_BASE + DOCS_DATASET + "/"
CONTRACTS_URI = ACTIVE_BASE + CONTRACTS_DATASET + "/"
VENDOR_PROFILES_URI = ACTIVE_BASE + VENDOR_PROFILES_DATASET + "/"
OPPORTUNITY_INTEL_URI = ACTIVE_BASE + OPPORTUNITY_INTEL_DATASET + "/"
PACKET_EXTRACTIONS_URI = ACTIVE_BASE + PACKET_EXTRACTIONS_DATASET + "/"
PRICING_LINES_URI = ACTIVE_BASE + PRICING_LINES_DATASET + "/"

LEDGER_BATCH_TABLE = "sled_batch_runs"
FEED_NAME = "sled_procurement"

PORTALS_BTREE_COLS = ("source_uid", "normalized_agency_name", "county_fips")
PORTALS_BITMAP_COLS = ("adapter_family", "jurisdiction_level", "authority_type", "state", "last_status")

SOLICITATIONS_BTREE_COLS = (
    "solicitation_uid",
    "dedup_cluster_key",
    "source_uid",
    "solicitation_number",
    "normalized_buyer_name",
    "county_fips",
    "posted_date",
    "response_deadline",
    "letting_date",
)
SOLICITATIONS_BITMAP_COLS = (
    "adapter_family",
    "jurisdiction_level",
    "authority_type",
    "state",
    "status",
    "notice_type",
    "broad_sector",
)

PAY_ITEMS_BTREE_COLS = ("pay_item_uid", "solicitation_uid", "letting_date", "item_code")
PAY_ITEMS_BITMAP_COLS = ("source_uid", "state", "unit_of_measure")

BIDDERS_BTREE_COLS = ("record_uid", "solicitation_uid", "normalized_company_name", "event_date")
BIDDERS_BITMAP_COLS = ("source_uid", "state", "record_kind", "company_state")

DOCS_BTREE_COLS = ("doc_uid", "solicitation_uid", "posted_or_amended_date")
DOCS_BITMAP_COLS = ("source_uid", "adapter_family", "state", "broad_sector", "doc_role", "file_format")

CONTRACTS_BTREE_COLS = (
    "contract_uid",
    "contract_number",
    "normalized_buyer_name",
    "normalized_incumbent_name",
    "effective_date",
    "expiration_date",
)
CONTRACTS_BITMAP_COLS = (
    "source_uid",
    "adapter_family",
    "jurisdiction_level",
    "state",
    "broad_sector",
    "recompete_window_bucket",
)

VENDOR_PROFILES_BTREE_COLS = (
    "vendor_uid",
    "normalized_company_name",
    "legal_name_base",
    "sam_uei",
    "primary_state",
    "sam_primary_naics",
    "sled_nearest_contract_expiration_date",
)
VENDOR_PROFILES_BITMAP_COLS = (
    "vendor_origin",
    "primary_sector",
    "sam_match_tier",
    "in_sled_observed",
    "frequent_runner_up_flag",
    "single_portal_winner_flag",
    "expiring_incumbent_flag",
    "federal_sam_not_in_sled_bridge",
    "in_sam_flag",
    "in_sos_flag",
    "in_sba_dsbs_flag",
    "in_fmcsa_flag",
    "has_osha_history_flag",
)

OPPORTUNITY_INTEL_BTREE_COLS = (
    "solicitation_uid",
    "dedup_cluster_key",
    "solicitation_number",
    "normalized_buyer_name",
    "normalized_matched_incumbent_name",
    "posted_date",
    "response_deadline",
)
OPPORTUNITY_INTEL_BITMAP_COLS = (
    "source_uid",
    "adapter_family",
    "jurisdiction_level",
    "authority_type",
    "state",
    "broad_sector",
    "commodity_prefix",
    "valuation_source",
    "value_tier",
    "contract_duration_type",
    "is_remote_deliverable",
    "expected_bidder_density_bucket",
    "capture_priority_tier",
    "has_downloadable_rfp_or_specs",
    "has_pricing_sheet",
)

PACKET_EXTRACTIONS_BTREE_COLS = (
    "extraction_uid",
    "doc_uid",
    "solicitation_uid",
)
PACKET_EXTRACTIONS_BITMAP_COLS = (
    "source_uid",
    "adapter_family",
    "state",
    "broad_sector",
    "capture_priority_tier",
    "doc_role",
    "detected_format",
    "bid_bond_required",
    "performance_bond_required",
    "insurance_required",
    "prevailing_wage_or_davis_bacon",
    "submission_method",
    "evaluation_type",
    "pricing_structure_type",
)

PRICING_LINES_BTREE_COLS = (
    "line_uid",
    "doc_uid",
    "solicitation_uid",
    "item_or_clin_code",
)
PRICING_LINES_BITMAP_COLS = (
    "source_uid",
    "state",
    "broad_sector",
    "capture_priority_tier",
    "unit_of_measure",
    "is_bidder_fill_blank",
)


def typed_solicitations_sql(source_table: str) -> str:
    """Deterministic DuckDB SQL projection casting raw solicitation rows to the canonical Lance schema."""
    return f"""
    SELECT
        CAST(solicitation_uid AS VARCHAR)               AS solicitation_uid,
        CAST(dedup_cluster_key AS VARCHAR)              AS dedup_cluster_key,
        CAST(source_uid AS VARCHAR)                     AS source_uid,
        CAST(adapter_family AS VARCHAR)                 AS adapter_family,
        NULLIF(TRIM(CAST(solicitation_number AS VARCHAR)), '') AS solicitation_number,
        NULLIF(TRIM(CAST(project_or_contract_id AS VARCHAR)), '') AS project_or_contract_id,
        NULLIF(TRIM(CAST(source_url AS VARCHAR)), '')   AS source_url,
        NULLIF(TRIM(CAST(buyer_name AS VARCHAR)), '')   AS buyer_name,
        {name_norm("buyer_name")}                       AS normalized_buyer_name,
        NULLIF(TRIM(CAST(buyer_department AS VARCHAR)), '') AS buyer_department,
        CAST(jurisdiction_level AS VARCHAR)             AS jurisdiction_level,
        CAST(authority_type AS VARCHAR)                 AS authority_type,
        NULLIF(UPPER(TRIM(CAST(state AS VARCHAR))), '') AS state,
        NULLIF(TRIM(CAST(county AS VARCHAR)), '')       AS county,
        NULLIF(TRIM(CAST(county_fips AS VARCHAR)), '')  AS county_fips,
        NULLIF(TRIM(CAST(city AS VARCHAR)), '')         AS city,
        NULLIF(TRIM(CAST(zip_code AS VARCHAR)), '')     AS zip_code,
        NULLIF(TRIM(CAST(dot_district AS VARCHAR)), '') AS dot_district,
        NULLIF(TRIM(CAST(route_or_location AS VARCHAR)), '') AS route_or_location,
        COALESCE(NULLIF(LOWER(TRIM(CAST(status AS VARCHAR))), ''), 'open') AS status,
        COALESCE(NULLIF(LOWER(TRIM(CAST(notice_type AS VARCHAR))), ''), 'solicitation') AS notice_type,
        TRY_CAST(posted_date AS DATE)                   AS posted_date,
        TRY_CAST(response_deadline AS TIMESTAMPTZ)      AS response_deadline,
        TRY_CAST(letting_date AS DATE)                  AS letting_date,
        TRY_CAST(pre_bid_at AS TIMESTAMPTZ)             AS pre_bid_at,
        TRY_CAST(pre_bid_mandatory AS BOOLEAN)          AS pre_bid_mandatory,
        NULLIF(TRIM(CAST(naics_code AS VARCHAR)), '')   AS naics_code,
        NULLIF(TRIM(CAST(nigp_codes AS VARCHAR)), '')   AS nigp_codes,
        NULLIF(TRIM(CAST(unspsc_codes AS VARCHAR)), '') AS unspsc_codes,
        NULLIF(TRIM(CAST(native_category_raw AS VARCHAR)), '') AS native_category_raw,
        NULLIF(TRIM(CAST(prequalification_classes AS VARCHAR)), '') AS prequalification_classes,
        COALESCE(NULLIF(TRIM(CAST(broad_sector AS VARCHAR)), ''), 'other') AS broad_sector,
        NULLIF(TRIM(CAST(title AS VARCHAR)), '')        AS title,
        NULLIF(SUBSTR(TRIM(CAST(description_excerpt AS VARCHAR)), 1, 4000), '') AS description_excerpt,
        TRY_CAST(estimate_min AS DOUBLE)                AS estimate_min,
        TRY_CAST(estimate_max AS DOUBLE)                AS estimate_max,
        NULLIF(TRIM(CAST(estimate_display AS VARCHAR)), '') AS estimate_display,
        TRY_CAST(dbe_goal_pct AS DOUBLE)                AS dbe_goal_pct,
        NULLIF(TRIM(CAST(set_aside_or_goal_label AS VARCHAR)), '') AS set_aside_or_goal_label,
        NULLIF(TRIM(CAST(working_days_or_duration AS VARCHAR)), '') AS working_days_or_duration,
        NULLIF(TRIM(CAST(contact_name AS VARCHAR)), '') AS contact_name,
        NULLIF(TRIM(CAST(contact_email AS VARCHAR)), '') AS contact_email,
        NULLIF(TRIM(CAST(contact_phone AS VARCHAR)), '') AS contact_phone,
        COALESCE(TRY_CAST(has_pay_items AS BOOLEAN), false) AS has_pay_items,
        COALESCE(TRY_CAST(has_planholders AS BOOLEAN), false) AS has_planholders,
        NULLIF(TRIM(CAST(attachment_urls_json AS VARCHAR)), '') AS attachment_urls_json,
        NULLIF(SUBSTR(CAST(raw_json AS VARCHAR), 1, 16000), '') AS raw_json,
        COALESCE(TRY_CAST(first_seen_at AS TIMESTAMPTZ), current_timestamp) AS first_seen_at,
        COALESCE(TRY_CAST(ingested_at AS TIMESTAMPTZ), current_timestamp)   AS ingested_at
    FROM {source_table}
    WHERE solicitation_uid IS NOT NULL
      AND TRIM(CAST(solicitation_uid AS VARCHAR)) <> ''
    QUALIFY row_number() OVER (
        PARTITION BY CAST(solicitation_uid AS VARCHAR)
        ORDER BY COALESCE(TRY_CAST(ingested_at AS TIMESTAMPTZ), current_timestamp) DESC
    ) = 1
    """


def typed_pay_items_sql(source_table: str) -> str:
    """Deterministic DuckDB SQL projection casting DOT/civil pay-item rows to Lance schema."""
    return f"""
    SELECT
        CAST(pay_item_uid AS VARCHAR)                   AS pay_item_uid,
        CAST(solicitation_uid AS VARCHAR)               AS solicitation_uid,
        CAST(source_uid AS VARCHAR)                     AS source_uid,
        NULLIF(UPPER(TRIM(CAST(state AS VARCHAR))), '') AS state,
        TRY_CAST(letting_date AS DATE)                  AS letting_date,
        NULLIF(TRIM(CAST(line_number AS VARCHAR)), '')  AS line_number,
        NULLIF(TRIM(CAST(item_code AS VARCHAR)), '')    AS item_code,
        NULLIF(TRIM(CAST(item_description AS VARCHAR)), '') AS item_description,
        TRY_CAST(quantity AS DOUBLE)                    AS quantity,
        NULLIF(UPPER(TRIM(CAST(unit_of_measure AS VARCHAR))), '') AS unit_of_measure,
        TRY_CAST(engineer_unit_price AS DOUBLE)         AS engineer_unit_price,
        TRY_CAST(engineer_extended_amount AS DOUBLE)    AS engineer_extended_amount,
        COALESCE(TRY_CAST(ingested_at AS TIMESTAMPTZ), current_timestamp) AS ingested_at
    FROM {source_table}
    WHERE pay_item_uid IS NOT NULL
      AND TRIM(CAST(pay_item_uid AS VARCHAR)) <> ''
    QUALIFY row_number() OVER (PARTITION BY CAST(pay_item_uid AS VARCHAR) ORDER BY ingested_at DESC) = 1
    """


def typed_bidders_sql(source_table: str) -> str:
    """Deterministic DuckDB SQL projection casting planholders, bid-tab bidders, and awardees."""
    return f"""
    SELECT
        CAST(record_uid AS VARCHAR)                     AS record_uid,
        CAST(solicitation_uid AS VARCHAR)               AS solicitation_uid,
        CAST(source_uid AS VARCHAR)                     AS source_uid,
        NULLIF(UPPER(TRIM(CAST(state AS VARCHAR))), '') AS state,
        CAST(record_kind AS VARCHAR)                    AS record_kind,
        NULLIF(TRIM(CAST(company_name AS VARCHAR)), '') AS company_name,
        {name_norm("company_name")}                     AS normalized_company_name,
        NULLIF(TRIM(CAST(native_vendor_id AS VARCHAR)), '') AS native_vendor_id,
        NULLIF(TRIM(CAST(dbe_or_cert_flag AS VARCHAR)), '') AS dbe_or_cert_flag,
        NULLIF(TRIM(CAST(company_city AS VARCHAR)), '') AS company_city,
        NULLIF(UPPER(TRIM(CAST(company_state AS VARCHAR))), '') AS company_state,
        NULLIF(TRIM(CAST(company_phone AS VARCHAR)), '') AS company_phone,
        NULLIF(TRIM(CAST(contact_name AS VARCHAR)), '') AS contact_name,
        NULLIF(TRIM(CAST(contact_email AS VARCHAR)), '') AS contact_email,
        TRY_CAST(bid_amount AS DOUBLE)                  AS bid_amount,
        TRY_CAST(engineer_estimate AS DOUBLE)           AS engineer_estimate,
        TRY_CAST(pct_over_under_estimate AS DOUBLE)     AS pct_over_under_estimate,
        TRY_CAST(bid_rank AS INTEGER)                   AS bid_rank,
        COALESCE(TRY_CAST(is_apparent_low_or_winner AS BOOLEAN), false) AS is_apparent_low_or_winner,
        TRY_CAST(event_date AS DATE)                    AS event_date,
        NULLIF(SUBSTR(CAST(raw_json AS VARCHAR), 1, 8000), '') AS raw_json,
        COALESCE(TRY_CAST(ingested_at AS TIMESTAMPTZ), current_timestamp) AS ingested_at
    FROM {source_table}
    WHERE record_uid IS NOT NULL
      AND TRIM(CAST(record_uid AS VARCHAR)) <> ''
      AND company_name IS NOT NULL
      AND TRIM(CAST(company_name AS VARCHAR)) <> ''
    QUALIFY row_number() OVER (PARTITION BY CAST(record_uid AS VARCHAR) ORDER BY ingested_at DESC) = 1
    """


def typed_solicitation_docs_sql(source_table: str) -> str:
    """Deterministic DuckDB SQL projection casting harvested bid-packet, pricing-sheet, and addendum links."""
    return f"""
    SELECT
        CAST(doc_uid AS VARCHAR)                        AS doc_uid,
        CAST(solicitation_uid AS VARCHAR)               AS solicitation_uid,
        CAST(source_uid AS VARCHAR)                     AS source_uid,
        CAST(adapter_family AS VARCHAR)                 AS adapter_family,
        NULLIF(UPPER(TRIM(CAST(state AS VARCHAR))), '') AS state,
        COALESCE(NULLIF(TRIM(CAST(broad_sector AS VARCHAR)), ''), 'other') AS broad_sector,
        COALESCE(NULLIF(TRIM(CAST(doc_role AS VARCHAR)), ''), 'rfp_or_bid_packet') AS doc_role,
        COALESCE(NULLIF(LOWER(TRIM(CAST(file_format AS VARCHAR))), ''), 'html_portal') AS file_format,
        NULLIF(SUBSTR(TRIM(CAST(doc_title AS VARCHAR)), 1, 500), '') AS doc_title,
        CAST(doc_url AS VARCHAR)                        AS doc_url,
        TRY_CAST(posted_or_amended_date AS DATE)        AS posted_or_amended_date,
        COALESCE(TRY_CAST(ingested_at AS TIMESTAMPTZ), current_timestamp) AS ingested_at
    FROM {source_table}
    WHERE doc_uid IS NOT NULL
      AND TRIM(CAST(doc_uid AS VARCHAR)) <> ''
      AND doc_url IS NOT NULL
      AND TRIM(CAST(doc_url AS VARCHAR)) <> ''
    QUALIFY row_number() OVER (PARTITION BY CAST(doc_uid AS VARCHAR) ORDER BY ingested_at DESC) = 1
    """


def typed_active_contracts_sql(source_table: str) -> str:
    """Deterministic DuckDB SQL projection casting active & expiring SLED term contracts."""
    return f"""
    SELECT
        CAST(contract_uid AS VARCHAR)                   AS contract_uid,
        CAST(source_uid AS VARCHAR)                     AS source_uid,
        CAST(adapter_family AS VARCHAR)                 AS adapter_family,
        NULLIF(TRIM(CAST(contract_number AS VARCHAR)), '') AS contract_number,
        NULLIF(TRIM(CAST(source_url AS VARCHAR)), '')   AS source_url,
        NULLIF(TRIM(CAST(buyer_name AS VARCHAR)), '')   AS buyer_name,
        {name_norm("buyer_name")}                       AS normalized_buyer_name,
        CAST(jurisdiction_level AS VARCHAR)             AS jurisdiction_level,
        NULLIF(UPPER(TRIM(CAST(state AS VARCHAR))), '') AS state,
        COALESCE(NULLIF(TRIM(CAST(broad_sector AS VARCHAR)), ''), 'other') AS broad_sector,
        NULLIF(TRIM(CAST(commodity_code AS VARCHAR)), '') AS commodity_code,
        NULLIF(SUBSTR(TRIM(CAST(commodity_description AS VARCHAR)), 1, 400), '') AS commodity_description,
        NULLIF(SUBSTR(TRIM(CAST(title AS VARCHAR)), 1, 500), '') AS title,
        NULLIF(TRIM(CAST(incumbent_vendor_name AS VARCHAR)), '') AS incumbent_vendor_name,
        {name_norm("incumbent_vendor_name")}            AS normalized_incumbent_name,
        TRY_CAST(award_or_ceiling_amount AS DOUBLE)     AS award_or_ceiling_amount,
        TRY_CAST(spend_to_date_amount AS DOUBLE)        AS spend_to_date_amount,
        TRY_CAST(effective_date AS DATE)                AS effective_date,
        TRY_CAST(expiration_date AS DATE)               AS expiration_date,
        TRY_CAST(days_until_expiration AS INTEGER)      AS days_until_expiration,
        COALESCE(NULLIF(TRIM(CAST(recompete_window_bucket AS VARCHAR)), ''), 'multi_year_active') AS recompete_window_bucket,
        NULLIF(SUBSTR(TRIM(CAST(renewal_options_text AS VARCHAR)), 1, 400), '') AS renewal_options_text,
        NULLIF(SUBSTR(CAST(raw_json AS VARCHAR), 1, 8000), '') AS raw_json,
        COALESCE(TRY_CAST(ingested_at AS TIMESTAMPTZ), current_timestamp) AS ingested_at
    FROM {source_table}
    WHERE contract_uid IS NOT NULL
      AND TRIM(CAST(contract_uid AS VARCHAR)) <> ''
      AND incumbent_vendor_name IS NOT NULL
      AND TRIM(CAST(incumbent_vendor_name AS VARCHAR)) <> ''
    QUALIFY row_number() OVER (
        PARTITION BY CAST(contract_uid AS VARCHAR)
        ORDER BY COALESCE(TRY_CAST(ingested_at AS TIMESTAMPTZ), current_timestamp) DESC
    ) = 1
    """


def typed_bid_packet_extractions_sql(source_table: str) -> str:
    """Deterministic DuckDB SQL projection casting extracted RFP/IFB compliance checklists."""
    return f"""
    SELECT
        CAST(extraction_uid AS VARCHAR)                 AS extraction_uid,
        CAST(doc_uid AS VARCHAR)                        AS doc_uid,
        CAST(solicitation_uid AS VARCHAR)               AS solicitation_uid,
        CAST(source_uid AS VARCHAR)                     AS source_uid,
        CAST(adapter_family AS VARCHAR)                 AS adapter_family,
        NULLIF(UPPER(TRIM(CAST(state AS VARCHAR))), '') AS state,
        COALESCE(NULLIF(TRIM(CAST(broad_sector AS VARCHAR)), ''), 'other') AS broad_sector,
        COALESCE(NULLIF(TRIM(CAST(capture_priority_tier AS VARCHAR)), ''), 'unclassified') AS capture_priority_tier,
        COALESCE(NULLIF(TRIM(CAST(doc_role AS VARCHAR)), ''), 'rfp_or_bid_packet') AS doc_role,
        COALESCE(NULLIF(LOWER(TRIM(CAST(detected_format AS VARCHAR))), ''), 'unknown') AS detected_format,
        NULLIF(SUBSTR(TRIM(CAST(doc_title AS VARCHAR)), 1, 500), '') AS doc_title,
        CAST(doc_url AS VARCHAR)                        AS doc_url,
        NULLIF(SUBSTR(TRIM(CAST(inner_files_csv AS VARCHAR)), 1, 1200), '') AS inner_files_csv,
        COALESCE(TRY_CAST(byte_size AS INTEGER), 0)     AS byte_size,
        COALESCE(TRY_CAST(page_or_sheet_count AS INTEGER), 0) AS page_or_sheet_count,
        COALESCE(TRY_CAST(extracted_char_count AS INTEGER), 0) AS extracted_char_count,
        COALESCE(TRY_CAST(bid_bond_required AS BOOLEAN), false) AS bid_bond_required,
        NULLIF(SUBSTR(TRIM(CAST(bid_bond_pct_or_amount AS VARCHAR)), 1, 80), '') AS bid_bond_pct_or_amount,
        COALESCE(TRY_CAST(performance_bond_required AS BOOLEAN), false) AS performance_bond_required,
        COALESCE(TRY_CAST(payment_bond_required AS BOOLEAN), false) AS payment_bond_required,
        COALESCE(TRY_CAST(insurance_required AS BOOLEAN), false) AS insurance_required,
        TRY_CAST(general_liability_min_usd AS DOUBLE)   AS general_liability_min_usd,
        TRY_CAST(auto_liability_min_usd AS DOUBLE)      AS auto_liability_min_usd,
        TRY_CAST(professional_eo_or_cyber_min_usd AS DOUBLE) AS professional_eo_or_cyber_min_usd,
        COALESCE(TRY_CAST(workers_comp_required AS BOOLEAN), false) AS workers_comp_required,
        COALESCE(TRY_CAST(prevailing_wage_or_davis_bacon AS BOOLEAN), false) AS prevailing_wage_or_davis_bacon,
        COALESCE(TRY_CAST(background_check_or_security_clearance AS BOOLEAN), false) AS background_check_or_security_clearance,
        NULLIF(SUBSTR(TRIM(CAST(mandatory_certifications_csv AS VARCHAR)), 1, 600), '') AS mandatory_certifications_csv,
        TRY_CAST(dbe_mwbe_goal_pct AS DOUBLE)           AS dbe_mwbe_goal_pct,
        NULLIF(SUBSTR(TRIM(CAST(qa_deadline_text AS VARCHAR)), 1, 300), '') AS qa_deadline_text,
        COALESCE(NULLIF(TRIM(CAST(submission_method AS VARCHAR)), ''), 'unspecified') AS submission_method,
        NULLIF(SUBSTR(TRIM(CAST(submission_portal_or_email AS VARCHAR)), 1, 240), '') AS submission_portal_or_email,
        COALESCE(NULLIF(TRIM(CAST(evaluation_type AS VARCHAR)), ''), 'unspecified') AS evaluation_type,
        NULLIF(SUBSTR(TRIM(CAST(evaluation_criteria_summary AS VARCHAR)), 1, 800), '') AS evaluation_criteria_summary,
        NULLIF(SUBSTR(TRIM(CAST(contract_term_text AS VARCHAR)), 1, 240), '') AS contract_term_text,
        COALESCE(NULLIF(TRIM(CAST(pricing_structure_type AS VARCHAR)), ''), 'unspecified') AS pricing_structure_type,
        COALESCE(TRY_CAST(extracted_pricing_lines_count AS INTEGER), 0) AS extracted_pricing_lines_count,
        NULLIF(SUBSTR(TRIM(CAST(scope_of_work_excerpt AS VARCHAR)), 1, 2500), '') AS scope_of_work_excerpt,
        NULLIF(SUBSTR(TRIM(CAST(compliance_summary_excerpt AS VARCHAR)), 1, 1500), '') AS compliance_summary_excerpt,
        COALESCE(TRY_CAST(ingested_at AS TIMESTAMPTZ), current_timestamp) AS ingested_at
    FROM {source_table}
    WHERE extraction_uid IS NOT NULL
      AND TRIM(CAST(extraction_uid AS VARCHAR)) <> ''
    QUALIFY row_number() OVER (
        PARTITION BY CAST(extraction_uid AS VARCHAR)
        ORDER BY COALESCE(TRY_CAST(ingested_at AS TIMESTAMPTZ), current_timestamp) DESC
    ) = 1
    """


def typed_bid_pricing_lines_sql(source_table: str) -> str:
    """Deterministic DuckDB SQL projection casting extracted Excel/DOCX/PDF pricing worksheet rows."""
    return f"""
    SELECT
        CAST(line_uid AS VARCHAR)                       AS line_uid,
        CAST(doc_uid AS VARCHAR)                        AS doc_uid,
        CAST(solicitation_uid AS VARCHAR)               AS solicitation_uid,
        CAST(source_uid AS VARCHAR)                     AS source_uid,
        NULLIF(UPPER(TRIM(CAST(state AS VARCHAR))), '') AS state,
        COALESCE(NULLIF(TRIM(CAST(broad_sector AS VARCHAR)), ''), 'other') AS broad_sector,
        COALESCE(NULLIF(TRIM(CAST(capture_priority_tier AS VARCHAR)), ''), 'unclassified') AS capture_priority_tier,
        NULLIF(SUBSTR(TRIM(CAST(source_file_name AS VARCHAR)), 1, 300), '') AS source_file_name,
        NULLIF(SUBSTR(TRIM(CAST(sheet_or_section_name AS VARCHAR)), 1, 200), '') AS sheet_or_section_name,
        NULLIF(SUBSTR(TRIM(CAST(line_number AS VARCHAR)), 1, 60), '') AS line_number,
        NULLIF(SUBSTR(TRIM(CAST(item_or_clin_code AS VARCHAR)), 1, 120), '') AS item_or_clin_code,
        NULLIF(SUBSTR(TRIM(CAST(line_description AS VARCHAR)), 1, 1000), '') AS line_description,
        TRY_CAST(quantity AS DOUBLE)                    AS quantity,
        NULLIF(UPPER(SUBSTR(TRIM(CAST(unit_of_measure AS VARCHAR)), 1, 40)), '') AS unit_of_measure,
        TRY_CAST(benchmark_or_ceiling_unit_price AS DOUBLE) AS benchmark_or_ceiling_unit_price,
        TRY_CAST(extended_or_budget_amount AS DOUBLE)   AS extended_or_budget_amount,
        NULLIF(SUBSTR(TRIM(CAST(option_or_period_label AS VARCHAR)), 1, 120), '') AS option_or_period_label,
        COALESCE(TRY_CAST(is_bidder_fill_blank AS BOOLEAN), false) AS is_bidder_fill_blank,
        COALESCE(TRY_CAST(ingested_at AS TIMESTAMPTZ), current_timestamp) AS ingested_at
    FROM {source_table}
    WHERE line_uid IS NOT NULL
      AND TRIM(CAST(line_uid AS VARCHAR)) <> ''
      AND line_description IS NOT NULL
      AND TRIM(CAST(line_description AS VARCHAR)) <> ''
    QUALIFY row_number() OVER (
        PARTITION BY CAST(line_uid AS VARCHAR)
        ORDER BY COALESCE(TRY_CAST(ingested_at AS TIMESTAMPTZ), current_timestamp) DESC
    ) = 1
    """
