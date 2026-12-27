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

PORTALS_URI = ACTIVE_BASE + PORTALS_DATASET + "/"
SOLICITATIONS_URI = ACTIVE_BASE + SOLICITATIONS_DATASET + "/"
PAY_ITEMS_URI = ACTIVE_BASE + PAY_ITEMS_DATASET + "/"
BIDDERS_URI = ACTIVE_BASE + BIDDERS_DATASET + "/"
DOCS_URI = ACTIVE_BASE + DOCS_DATASET + "/"
CONTRACTS_URI = ACTIVE_BASE + CONTRACTS_DATASET + "/"
VENDOR_PROFILES_URI = ACTIVE_BASE + VENDOR_PROFILES_DATASET + "/"
OPPORTUNITY_INTEL_URI = ACTIVE_BASE + OPPORTUNITY_INTEL_DATASET + "/"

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
