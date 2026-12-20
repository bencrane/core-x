"""Compute worker — openFDA + FDA Orange Book + FDA Purple Book full bulk ingest (26 Lance datasets).

Part of the ``openfda-pipelines`` Modal app. Self-contained Gen-3 worker split into 5
independent Modal functions so fast, medium, MAUDE, and FAERS execute concurrently:

  - ingest_fda_books()      -> 4 datasets (Orange Book products/patents/exclusivity + Purple Book)
  - ingest_openfda_fast()   -> 18 datasets (drugsfda, ndc, orangebook, drug/enforcement, shortages,
                               crl, 510k, pma, classification, device/recall, device/enforcement,
                               device/registrationlisting, caers food/event, food/enforcement,
                               cosmetic/event, unii, nsde, substances)
  - ingest_openfda_medium() -> 2 datasets (drug/label SPL, device/udi GUDID)
  - ingest_openfda_maude()  -> 1 dataset  (device/event MAUDE, 380 parts, ~27.1M rows)
  - ingest_openfda_faers()  -> 1 dataset  (drug/event FAERS, 1,799 parts, ~21.1M rows)

Deploy & spawn (never use `modal run` for long backfills):
  modal deploy pipelines/openfda/ingest.py
"""

from __future__ import annotations

import os

import modal

BUCKET = "data-sink"
FEED = "openfda_bulk"
SCRATCH_DIR = "/tmp/openfda_bulk"
MANIFEST_URL = "https://api.fda.gov/download.json"
ORANGE_BOOK_URL = "https://www.fda.gov/media/76860/download?attachment"
PURPLE_BOOK_PAGE = "https://purplebooksearch.fda.gov/downloads"
USER_AGENT = "ClinicallyTrialed-DataFactory/1.0 (+https://clinicallytrialed.com)"

MAX_ROWS_PER_FILE = 1048576
MAX_BYTES_PER_FILE = 90 * 1024**3
DATA_STORAGE_VERSION = "2.1"

_R2_PUBLISH_ATTEMPTS = 4
_R2_RETRY_BACKOFF_S = 8
_R2_SINGLE_COPY_MAX = 5 * 1024**3

OPS_DDL = """
CREATE SCHEMA IF NOT EXISTS ops;
CREATE TABLE IF NOT EXISTS ops.openfda_runs (
    id             bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    feed           text        NOT NULL,
    phase          text        NOT NULL,
    endpoint       text,
    dataset_uri    text,
    export_date    text,
    partitions     integer,
    rows_processed bigint,
    indices_count  integer,
    status         text        NOT NULL,
    error          text,
    started_at     timestamptz,
    completed_at   timestamptz,
    recorded_at    timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS openfda_runs_endpoint_idx    ON ops.openfda_runs (endpoint);
CREATE INDEX IF NOT EXISTS openfda_runs_status_idx      ON ops.openfda_runs (status);
CREATE INDEX IF NOT EXISTS openfda_runs_recorded_at_idx ON ops.openfda_runs (recorded_at DESC);
"""

_NDJSON_READ = (
    "read_csv('{ndjson}', header=false, delim='\\t', quote='', escape='', "
    "auto_detect=false, columns={'raw_json': 'VARCHAR'}, max_line_size=104857600)"
)

# ─────────────────────── 18 Fast openFDA endpoints ───────────────────────
FAST_SPECS: list[dict] = [
    {
        "dom": "drug", "ep": "drugsfda", "name": "openfda_drugs_at_fda",
        "probe_col": "application_number",
        "btree": ["application_number", "sponsor_name"],
        "bitmap": [],
        "sql": f"""
            SELECT
              CAST(json_extract_string(raw_json, '$.application_number') AS VARCHAR) AS application_number,
              CAST(json_extract_string(raw_json, '$.sponsor_name') AS VARCHAR) AS sponsor_name,
              CAST(json_extract(raw_json, '$.openfda.brand_name') AS VARCHAR) AS openfda_brand_names_json,
              CAST(json_extract(raw_json, '$.openfda.generic_name') AS VARCHAR) AS openfda_generic_names_json,
              CAST(json_extract(raw_json, '$.openfda.manufacturer_name') AS VARCHAR) AS openfda_manufacturer_names_json,
              CAST(json_extract(raw_json, '$.openfda.product_ndc') AS VARCHAR) AS openfda_product_ndcs_json,
              CAST(json_extract(raw_json, '$.openfda.rxcui') AS VARCHAR) AS openfda_rxcuis_json,
              CAST(json_extract(raw_json, '$.openfda.unii') AS VARCHAR) AS openfda_uniis_json,
              CAST(json_extract(raw_json, '$.submissions') AS VARCHAR) AS submissions_json,
              CAST(json_extract(raw_json, '$.products') AS VARCHAR) AS products_json,
              CAST(raw_json AS VARCHAR) AS raw_json,
              CAST('{{export_date}}' AS VARCHAR) AS export_date,
              CAST(now() AS TIMESTAMPTZ) AS ingested_at
            FROM {_NDJSON_READ}
        """,
    },
    {
        "dom": "drug", "ep": "ndc", "name": "openfda_ndc_directory",
        "probe_col": "product_ndc",
        "btree": ["product_ndc", "application_number", "spl_id", "generic_name", "brand_name", "labeler_name"],
        "bitmap": ["marketing_category", "product_type", "finished"],
        "sql": f"""
            SELECT
              CAST(json_extract_string(raw_json, '$.product_id') AS VARCHAR) AS product_id,
              CAST(json_extract_string(raw_json, '$.product_ndc') AS VARCHAR) AS product_ndc,
              CAST(json_extract_string(raw_json, '$.application_number') AS VARCHAR) AS application_number,
              CAST(json_extract_string(raw_json, '$.spl_id') AS VARCHAR) AS spl_id,
              CAST(json_extract_string(raw_json, '$.generic_name') AS VARCHAR) AS generic_name,
              CAST(json_extract_string(raw_json, '$.brand_name') AS VARCHAR) AS brand_name,
              CAST(json_extract_string(raw_json, '$.brand_name_base') AS VARCHAR) AS brand_name_base,
              CAST(json_extract_string(raw_json, '$.labeler_name') AS VARCHAR) AS labeler_name,
              CAST(json_extract_string(raw_json, '$.dosage_form') AS VARCHAR) AS dosage_form,
              CAST(json_extract(raw_json, '$.route') AS VARCHAR) AS route_json,
              CAST(json_extract_string(raw_json, '$.marketing_category') AS VARCHAR) AS marketing_category,
              CAST(json_extract_string(raw_json, '$.product_type') AS VARCHAR) AS product_type,
              CAST(json_extract_string(raw_json, '$.marketing_start_date') AS VARCHAR) AS marketing_start_date,
              CAST(json_extract_string(raw_json, '$.listing_expiration_date') AS VARCHAR) AS listing_expiration_date,
              TRY_CAST(json_extract_string(raw_json, '$.finished') AS BOOLEAN) AS finished,
              CAST(json_extract(raw_json, '$.active_ingredients') AS VARCHAR) AS active_ingredients_json,
              CAST(json_extract(raw_json, '$.packaging') AS VARCHAR) AS packaging_json,
              CAST(json_extract(raw_json, '$.pharm_class') AS VARCHAR) AS pharm_class_json,
              CAST(raw_json AS VARCHAR) AS raw_json,
              CAST('{{export_date}}' AS VARCHAR) AS export_date,
              CAST(now() AS TIMESTAMPTZ) AS ingested_at
            FROM {_NDJSON_READ}
        """,
    },
    {
        "dom": "drug", "ep": "orangebook", "name": "openfda_orangebook",
        "probe_col": "application_number",
        "btree": ["application_number", "brand_name", "generic_name", "applicant_name"],
        "bitmap": ["marketing_status", "te_code", "rld", "rs"],
        "sql": f"""
            SELECT
              CAST(json_extract_string(raw_json, '$.products[0].application_number') AS VARCHAR) AS application_number,
              CAST(json_extract_string(raw_json, '$.products[0].application_type') AS VARCHAR) AS application_type,
              CAST(json_extract_string(raw_json, '$.product_number') AS VARCHAR) AS product_number,
              CAST(json_extract_string(raw_json, '$.products[0].brand_name') AS VARCHAR) AS brand_name,
              CAST(json_extract_string(raw_json, '$.products[0].active_ingredients[0].name') AS VARCHAR) AS generic_name,
              CAST(json_extract_string(raw_json, '$.products[0].active_ingredients[0].strength') AS VARCHAR) AS strength,
              CAST(json_extract_string(raw_json, '$.products[0].application_name') AS VARCHAR) AS applicant_name,
              CAST(json_extract_string(raw_json, '$.products[0].application_full_name') AS VARCHAR) AS applicant_full_name,
              CAST(json_extract_string(raw_json, '$.products[0].dosage_form') AS VARCHAR) AS dosage_form,
              CAST(json_extract_string(raw_json, '$.products[0].route') AS VARCHAR) AS route,
              CAST(json_extract_string(raw_json, '$.products[0].therapeutic_equivalence_codes[0]') AS VARCHAR) AS te_code,
              CAST(json_extract_string(raw_json, '$.products[0].marketing_status') AS VARCHAR) AS marketing_status,
              CAST(json_extract_string(raw_json, '$.approval_date') AS VARCHAR) AS approval_date,
              TRY_CAST(json_extract_string(raw_json, '$.products[0].reference_listed_drug') AS BOOLEAN) AS rld,
              TRY_CAST(json_extract_string(raw_json, '$.products[0].reference_standard') AS BOOLEAN) AS rs,
              CAST(json_extract(raw_json, '$.products') AS VARCHAR) AS products_json,
              CAST(raw_json AS VARCHAR) AS raw_json,
              CAST('{{export_date}}' AS VARCHAR) AS export_date,
              CAST(now() AS TIMESTAMPTZ) AS ingested_at
            FROM {_NDJSON_READ}
        """,
    },
    {
        "dom": "drug", "ep": "enforcement", "name": "openfda_drug_enforcement",
        "probe_col": "recall_number",
        "btree": ["recall_number", "event_id", "recalling_firm", "recall_initiation_date"],
        "bitmap": ["classification", "status", "state"],
        "sql": f"""
            SELECT
              CAST(json_extract_string(raw_json, '$.recall_number') AS VARCHAR) AS recall_number,
              CAST(json_extract_string(raw_json, '$.event_id') AS VARCHAR) AS event_id,
              CAST(json_extract_string(raw_json, '$.recalling_firm') AS VARCHAR) AS recalling_firm,
              CAST(json_extract_string(raw_json, '$.classification') AS VARCHAR) AS classification,
              CAST(json_extract_string(raw_json, '$.status') AS VARCHAR) AS status,
              CAST(json_extract_string(raw_json, '$.voluntary_mandated') AS VARCHAR) AS voluntary_mandated,
              CAST(json_extract_string(raw_json, '$.product_type') AS VARCHAR) AS product_type,
              CAST(json_extract_string(raw_json, '$.product_description') AS VARCHAR) AS product_description,
              CAST(json_extract_string(raw_json, '$.reason_for_recall') AS VARCHAR) AS reason_for_recall,
              CAST(json_extract_string(raw_json, '$.recall_initiation_date') AS VARCHAR) AS recall_initiation_date,
              CAST(json_extract_string(raw_json, '$.report_date') AS VARCHAR) AS report_date,
              CAST(json_extract_string(raw_json, '$.termination_date') AS VARCHAR) AS termination_date,
              CAST(json_extract_string(raw_json, '$.city') AS VARCHAR) AS city,
              CAST(json_extract_string(raw_json, '$.state') AS VARCHAR) AS state,
              CAST(json_extract_string(raw_json, '$.country') AS VARCHAR) AS country,
              CAST(json_extract_string(raw_json, '$.openfda.application_number[0]') AS VARCHAR) AS primary_application_number,
              CAST(json_extract_string(raw_json, '$.openfda.product_ndc[0]') AS VARCHAR) AS primary_product_ndc,
              CAST(raw_json AS VARCHAR) AS raw_json,
              CAST('{{export_date}}' AS VARCHAR) AS export_date,
              CAST(now() AS TIMESTAMPTZ) AS ingested_at
            FROM {_NDJSON_READ}
        """,
    },
    {
        "dom": "drug", "ep": "shortages", "name": "openfda_drug_shortages",
        "probe_col": "package_ndc",
        "btree": ["package_ndc", "generic_name", "company_name"],
        "bitmap": ["status"],
        "sql": f"""
            SELECT
              CAST(json_extract_string(raw_json, '$.package_ndc') AS VARCHAR) AS package_ndc,
              CAST(json_extract_string(raw_json, '$.generic_name') AS VARCHAR) AS generic_name,
              CAST(json_extract_string(raw_json, '$.company_name') AS VARCHAR) AS company_name,
              CAST(json_extract_string(raw_json, '$.status') AS VARCHAR) AS status,
              CAST(json_extract_string(raw_json, '$.update_type') AS VARCHAR) AS update_type,
              CAST(json_extract_string(raw_json, '$.dosage_form') AS VARCHAR) AS dosage_form,
              CAST(json_extract_string(raw_json, '$.presentation') AS VARCHAR) AS presentation,
              CAST(json_extract(raw_json, '$.therapeutic_category') AS VARCHAR) AS therapeutic_category_json,
              CAST(json_extract_string(raw_json, '$.initial_posting_date') AS VARCHAR) AS initial_posting_date,
              CAST(json_extract_string(raw_json, '$.update_date') AS VARCHAR) AS update_date,
              CAST(json_extract_string(raw_json, '$.discontinued_date') AS VARCHAR) AS discontinued_date,
              CAST(json_extract_string(raw_json, '$.contact_info') AS VARCHAR) AS contact_info,
              CAST(json_extract_string(raw_json, '$.related_info') AS VARCHAR) AS related_info,
              CAST(raw_json AS VARCHAR) AS raw_json,
              CAST('{{export_date}}' AS VARCHAR) AS export_date,
              CAST(now() AS TIMESTAMPTZ) AS ingested_at
            FROM {_NDJSON_READ}
        """,
    },
    {
        "dom": "transparency", "ep": "crl", "name": "openfda_complete_response_letters",
        "probe_col": "file_name",
        "btree": ["file_name", "primary_application_number", "company_name", "letter_year"],
        "bitmap": ["approval_status", "letter_type"],
        "sql": f"""
            SELECT
              CAST(json_extract_string(raw_json, '$.file_name') AS VARCHAR) AS file_name,
              CAST(json_extract_string(raw_json, '$.application_number[0]') AS VARCHAR) AS primary_application_number,
              CAST(json_extract(raw_json, '$.application_number') AS VARCHAR) AS application_numbers_json,
              CAST(json_extract_string(raw_json, '$.company_name') AS VARCHAR) AS company_name,
              CAST(json_extract_string(raw_json, '$.company_address') AS VARCHAR) AS company_address,
              CAST(json_extract_string(raw_json, '$.company_rep') AS VARCHAR) AS company_rep,
              CAST(json_extract_string(raw_json, '$.approval_status') AS VARCHAR) AS approval_status,
              CAST(json_extract(raw_json, '$.approver_center') AS VARCHAR) AS approver_center_json,
              CAST(json_extract_string(raw_json, '$.approver_name') AS VARCHAR) AS approver_name,
              CAST(json_extract_string(raw_json, '$.approver_title') AS VARCHAR) AS approver_title,
              CAST(json_extract_string(raw_json, '$.letter_date') AS VARCHAR) AS letter_date,
              CAST(json_extract_string(raw_json, '$.letter_type') AS VARCHAR) AS letter_type,
              CAST(json_extract_string(raw_json, '$.letter_year') AS VARCHAR) AS letter_year,
              CAST(json_extract_string(raw_json, '$.text') AS VARCHAR) AS letter_text,
              CAST('{{export_date}}' AS VARCHAR) AS export_date,
              CAST(now() AS TIMESTAMPTZ) AS ingested_at
            FROM {_NDJSON_READ}
        """,
    },
    {
        "dom": "device", "ep": "510k", "name": "openfda_device_510k",
        "probe_col": "k_number",
        "btree": ["k_number", "applicant", "product_code", "device_name", "decision_date"],
        "bitmap": ["decision_code", "device_class", "advisory_committee", "state"],
        "sql": f"""
            SELECT
              CAST(json_extract_string(raw_json, '$.k_number') AS VARCHAR) AS k_number,
              CAST(json_extract_string(raw_json, '$.applicant') AS VARCHAR) AS applicant,
              CAST(json_extract_string(raw_json, '$.device_name') AS VARCHAR) AS device_name,
              CAST(json_extract_string(raw_json, '$.product_code') AS VARCHAR) AS product_code,
              CAST(json_extract_string(raw_json, '$.advisory_committee') AS VARCHAR) AS advisory_committee,
              CAST(json_extract_string(raw_json, '$.advisory_committee_description') AS VARCHAR) AS advisory_committee_description,
              CAST(json_extract_string(raw_json, '$.review_advisory_committee') AS VARCHAR) AS review_advisory_committee,
              CAST(json_extract_string(raw_json, '$.decision_code') AS VARCHAR) AS decision_code,
              CAST(json_extract_string(raw_json, '$.decision_description') AS VARCHAR) AS decision_description,
              CAST(json_extract_string(raw_json, '$.decision_date') AS VARCHAR) AS decision_date,
              CAST(json_extract_string(raw_json, '$.date_received') AS VARCHAR) AS date_received,
              CAST(json_extract_string(raw_json, '$.clearance_type') AS VARCHAR) AS clearance_type,
              CAST(json_extract_string(raw_json, '$.statement_or_summary') AS VARCHAR) AS statement_or_summary,
              CAST(json_extract_string(raw_json, '$.expedited_review_flag') AS VARCHAR) AS expedited_review_flag,
              CAST(json_extract_string(raw_json, '$.third_party_flag') AS VARCHAR) AS third_party_flag,
              CAST(json_extract_string(raw_json, '$.city') AS VARCHAR) AS city,
              CAST(json_extract_string(raw_json, '$.state') AS VARCHAR) AS state,
              CAST(json_extract_string(raw_json, '$.country_code') AS VARCHAR) AS country_code,
              CAST(json_extract_string(raw_json, '$.openfda.device_class') AS VARCHAR) AS device_class,
              CAST(json_extract_string(raw_json, '$.openfda.medical_specialty_description') AS VARCHAR) AS medical_specialty_description,
              CAST(json_extract_string(raw_json, '$.openfda.regulation_number') AS VARCHAR) AS regulation_number,
              CAST(raw_json AS VARCHAR) AS raw_json,
              CAST('{{export_date}}' AS VARCHAR) AS export_date,
              CAST(now() AS TIMESTAMPTZ) AS ingested_at
            FROM {_NDJSON_READ}
        """,
    },
    {
        "dom": "device", "ep": "pma", "name": "openfda_device_pma",
        "probe_col": "pma_number",
        "btree": ["pma_number", "applicant", "product_code", "trade_name", "decision_date"],
        "bitmap": ["decision_code", "advisory_committee", "expedited_review_flag"],
        "sql": f"""
            SELECT
              CAST(json_extract_string(raw_json, '$.pma_number') AS VARCHAR) AS pma_number,
              CAST(json_extract_string(raw_json, '$.supplement_number') AS VARCHAR) AS supplement_number,
              CAST(json_extract_string(raw_json, '$.applicant') AS VARCHAR) AS applicant,
              CAST(json_extract_string(raw_json, '$.trade_name') AS VARCHAR) AS trade_name,
              CAST(json_extract_string(raw_json, '$.generic_name') AS VARCHAR) AS generic_name,
              CAST(json_extract_string(raw_json, '$.product_code') AS VARCHAR) AS product_code,
              CAST(json_extract_string(raw_json, '$.advisory_committee') AS VARCHAR) AS advisory_committee,
              CAST(json_extract_string(raw_json, '$.advisory_committee_description') AS VARCHAR) AS advisory_committee_description,
              CAST(json_extract_string(raw_json, '$.supplement_type') AS VARCHAR) AS supplement_type,
              CAST(json_extract_string(raw_json, '$.supplement_reason') AS VARCHAR) AS supplement_reason,
              CAST(json_extract_string(raw_json, '$.decision_code') AS VARCHAR) AS decision_code,
              CAST(json_extract_string(raw_json, '$.decision_date') AS VARCHAR) AS decision_date,
              CAST(json_extract_string(raw_json, '$.date_received') AS VARCHAR) AS date_received,
              CAST(json_extract_string(raw_json, '$.expedited_review_flag') AS VARCHAR) AS expedited_review_flag,
              CAST(json_extract_string(raw_json, '$.ao_statement') AS VARCHAR) AS ao_statement,
              CAST(json_extract_string(raw_json, '$.state') AS VARCHAR) AS state,
              CAST(raw_json AS VARCHAR) AS raw_json,
              CAST('{{export_date}}' AS VARCHAR) AS export_date,
              CAST(now() AS TIMESTAMPTZ) AS ingested_at
            FROM {_NDJSON_READ}
        """,
    },
    {
        "dom": "device", "ep": "classification", "name": "openfda_device_classification",
        "probe_col": "product_code",
        "btree": ["product_code", "device_name", "regulation_number"],
        "bitmap": ["device_class", "medical_specialty", "implant_flag"],
        "sql": f"""
            SELECT
              CAST(json_extract_string(raw_json, '$.product_code') AS VARCHAR) AS product_code,
              CAST(json_extract_string(raw_json, '$.device_name') AS VARCHAR) AS device_name,
              CAST(json_extract_string(raw_json, '$.device_class') AS VARCHAR) AS device_class,
              CAST(json_extract_string(raw_json, '$.regulation_number') AS VARCHAR) AS regulation_number,
              CAST(json_extract_string(raw_json, '$.review_panel') AS VARCHAR) AS review_panel,
              CAST(json_extract_string(raw_json, '$.medical_specialty') AS VARCHAR) AS medical_specialty,
              CAST(json_extract_string(raw_json, '$.medical_specialty_description') AS VARCHAR) AS medical_specialty_description,
              CAST(json_extract_string(raw_json, '$.definition') AS VARCHAR) AS definition,
              CAST(json_extract_string(raw_json, '$.submission_type_id') AS VARCHAR) AS submission_type_id,
              CAST(json_extract_string(raw_json, '$.implant_flag') AS VARCHAR) AS implant_flag,
              CAST(json_extract_string(raw_json, '$.life_sustain_support_flag') AS VARCHAR) AS life_sustain_support_flag,
              CAST(json_extract_string(raw_json, '$.gmp_exempt_flag') AS VARCHAR) AS gmp_exempt_flag,
              CAST(json_extract_string(raw_json, '$.third_party_flag') AS VARCHAR) AS third_party_flag,
              CAST(raw_json AS VARCHAR) AS raw_json,
              CAST('{{export_date}}' AS VARCHAR) AS export_date,
              CAST(now() AS TIMESTAMPTZ) AS ingested_at
            FROM {_NDJSON_READ}
        """,
    },
    {
        "dom": "device", "ep": "recall", "name": "openfda_device_recalls",
        "probe_col": "res_event_number",
        "btree": ["res_event_number", "product_res_number", "recalling_firm", "product_code"],
        "bitmap": ["recall_status", "root_cause_description"],
        "sql": f"""
            SELECT
              CAST(json_extract_string(raw_json, '$.res_event_number') AS VARCHAR) AS res_event_number,
              CAST(json_extract_string(raw_json, '$.product_res_number') AS VARCHAR) AS product_res_number,
              CAST(json_extract_string(raw_json, '$.recalling_firm') AS VARCHAR) AS recalling_firm,
              CAST(json_extract_string(raw_json, '$.firm_fei_number') AS VARCHAR) AS firm_fei_number,
              CAST(json_extract_string(raw_json, '$.product_code') AS VARCHAR) AS product_code,
              CAST(json_extract(raw_json, '$.k_numbers') AS VARCHAR) AS k_numbers_json,
              CAST(json_extract(raw_json, '$.pma_numbers') AS VARCHAR) AS pma_numbers_json,
              CAST(json_extract_string(raw_json, '$.event_date_initiated') AS VARCHAR) AS event_date_initiated,
              CAST(json_extract_string(raw_json, '$.event_date_posted') AS VARCHAR) AS event_date_posted,
              CAST(json_extract_string(raw_json, '$.event_date_terminated') AS VARCHAR) AS event_date_terminated,
              CAST(json_extract_string(raw_json, '$.recall_status') AS VARCHAR) AS recall_status,
              CAST(json_extract_string(raw_json, '$.root_cause_description') AS VARCHAR) AS root_cause_description,
              CAST(json_extract_string(raw_json, '$.reason_for_recall') AS VARCHAR) AS reason_for_recall,
              CAST(json_extract_string(raw_json, '$.product_description') AS VARCHAR) AS product_description,
              CAST(json_extract_string(raw_json, '$.code_info') AS VARCHAR) AS code_info,
              CAST(json_extract_string(raw_json, '$.action') AS VARCHAR) AS action,
              CAST(json_extract_string(raw_json, '$.state') AS VARCHAR) AS state,
              CAST(raw_json AS VARCHAR) AS raw_json,
              CAST('{{export_date}}' AS VARCHAR) AS export_date,
              CAST(now() AS TIMESTAMPTZ) AS ingested_at
            FROM {_NDJSON_READ}
        """,
    },
    {
        "dom": "device", "ep": "enforcement", "name": "openfda_device_enforcement",
        "probe_col": "recall_number",
        "btree": ["recall_number", "event_id", "recalling_firm"],
        "bitmap": ["classification", "status", "state"],
        "sql": f"""
            SELECT
              CAST(json_extract_string(raw_json, '$.recall_number') AS VARCHAR) AS recall_number,
              CAST(json_extract_string(raw_json, '$.event_id') AS VARCHAR) AS event_id,
              CAST(json_extract_string(raw_json, '$.recalling_firm') AS VARCHAR) AS recalling_firm,
              CAST(json_extract_string(raw_json, '$.classification') AS VARCHAR) AS classification,
              CAST(json_extract_string(raw_json, '$.status') AS VARCHAR) AS status,
              CAST(json_extract_string(raw_json, '$.voluntary_mandated') AS VARCHAR) AS voluntary_mandated,
              CAST(json_extract_string(raw_json, '$.product_description') AS VARCHAR) AS product_description,
              CAST(json_extract_string(raw_json, '$.reason_for_recall') AS VARCHAR) AS reason_for_recall,
              CAST(json_extract_string(raw_json, '$.recall_initiation_date') AS VARCHAR) AS recall_initiation_date,
              CAST(json_extract_string(raw_json, '$.report_date') AS VARCHAR) AS report_date,
              CAST(json_extract_string(raw_json, '$.city') AS VARCHAR) AS city,
              CAST(json_extract_string(raw_json, '$.state') AS VARCHAR) AS state,
              CAST(json_extract_string(raw_json, '$.country') AS VARCHAR) AS country,
              CAST(raw_json AS VARCHAR) AS raw_json,
              CAST('{{export_date}}' AS VARCHAR) AS export_date,
              CAST(now() AS TIMESTAMPTZ) AS ingested_at
            FROM {_NDJSON_READ}
        """,
    },
    {
        "dom": "device", "ep": "registrationlisting", "name": "openfda_device_registrations",
        "probe_col": "registration_number",
        "btree": ["registration_number", "fei_number", "establishment_name", "owner_operator_firm_name", "k_number", "pma_number"],
        "bitmap": ["reg_status_code", "state_code", "iso_country_code"],
        "sql": f"""
            SELECT
              CAST(json_extract_string(raw_json, '$.registration.registration_number') AS VARCHAR) AS registration_number,
              CAST(json_extract_string(raw_json, '$.registration.fei_number') AS VARCHAR) AS fei_number,
              CAST(json_extract_string(raw_json, '$.registration.name') AS VARCHAR) AS establishment_name,
              CAST(json_extract_string(raw_json, '$.registration.owner_operator.owner_operator_number') AS VARCHAR) AS owner_operator_number,
              CAST(json_extract_string(raw_json, '$.registration.owner_operator.firm_name') AS VARCHAR) AS owner_operator_firm_name,
              CAST(json_extract_string(raw_json, '$.registration.status_code') AS VARCHAR) AS reg_status_code,
              CAST(json_extract_string(raw_json, '$.registration.reg_expiry_date_year') AS VARCHAR) AS reg_expiry_date_year,
              CAST(json_extract_string(raw_json, '$.registration.city') AS VARCHAR) AS city,
              CAST(json_extract_string(raw_json, '$.registration.state_code') AS VARCHAR) AS state_code,
              CAST(json_extract_string(raw_json, '$.registration.iso_country_code') AS VARCHAR) AS iso_country_code,
              CAST(nullif(json_extract_string(raw_json, '$.k_number'), '') AS VARCHAR) AS k_number,
              CAST(nullif(json_extract_string(raw_json, '$.pma_number'), '') AS VARCHAR) AS pma_number,
              CAST(json_extract(raw_json, '$.products') AS VARCHAR) AS products_json,
              CAST(json_extract(raw_json, '$.proprietary_name') AS VARCHAR) AS proprietary_names_json,
              CAST(json_extract(raw_json, '$.establishment_type') AS VARCHAR) AS establishment_types_json,
              CAST('{{export_date}}' AS VARCHAR) AS export_date,
              CAST(now() AS TIMESTAMPTZ) AS ingested_at
            FROM {_NDJSON_READ}
        """,
    },
    {
        "dom": "food", "ep": "event", "name": "openfda_caers_events",
        "probe_col": "report_number",
        "btree": ["report_number", "primary_product_name", "date_created"],
        "bitmap": ["primary_industry_name", "consumer_gender"],
        "sql": f"""
            SELECT
              CAST(json_extract_string(raw_json, '$.report_number') AS VARCHAR) AS report_number,
              CAST(json_extract_string(raw_json, '$.date_created') AS VARCHAR) AS date_created,
              CAST(json_extract_string(raw_json, '$.date_started') AS VARCHAR) AS date_started,
              CAST(json_extract_string(raw_json, '$.products[0].name_brand') AS VARCHAR) AS primary_product_name,
              CAST(json_extract_string(raw_json, '$.products[0].industry_code') AS VARCHAR) AS primary_industry_code,
              CAST(json_extract_string(raw_json, '$.products[0].industry_name') AS VARCHAR) AS primary_industry_name,
              CAST(json_extract_string(raw_json, '$.products[0].role') AS VARCHAR) AS primary_product_role,
              CAST(json_extract(raw_json, '$.outcomes') AS VARCHAR) AS outcomes_json,
              CAST(json_extract(raw_json, '$.reactions') AS VARCHAR) AS reactions_json,
              CAST(json_extract(raw_json, '$.products') AS VARCHAR) AS products_json,
              TRY_CAST(json_extract_string(raw_json, '$.consumer.age') AS DOUBLE) AS consumer_age,
              CAST(json_extract_string(raw_json, '$.consumer.age_unit') AS VARCHAR) AS consumer_age_unit,
              CAST(json_extract_string(raw_json, '$.consumer.gender') AS VARCHAR) AS consumer_gender,
              CAST(raw_json AS VARCHAR) AS raw_json,
              CAST('{{export_date}}' AS VARCHAR) AS export_date,
              CAST(now() AS TIMESTAMPTZ) AS ingested_at
            FROM {_NDJSON_READ}
        """,
    },
    {
        "dom": "food", "ep": "enforcement", "name": "openfda_food_enforcement",
        "probe_col": "recall_number",
        "btree": ["recall_number", "event_id", "recalling_firm"],
        "bitmap": ["classification", "status", "state"],
        "sql": f"""
            SELECT
              CAST(json_extract_string(raw_json, '$.recall_number') AS VARCHAR) AS recall_number,
              CAST(json_extract_string(raw_json, '$.event_id') AS VARCHAR) AS event_id,
              CAST(json_extract_string(raw_json, '$.recalling_firm') AS VARCHAR) AS recalling_firm,
              CAST(json_extract_string(raw_json, '$.classification') AS VARCHAR) AS classification,
              CAST(json_extract_string(raw_json, '$.status') AS VARCHAR) AS status,
              CAST(json_extract_string(raw_json, '$.product_description') AS VARCHAR) AS product_description,
              CAST(json_extract_string(raw_json, '$.reason_for_recall') AS VARCHAR) AS reason_for_recall,
              CAST(json_extract_string(raw_json, '$.recall_initiation_date') AS VARCHAR) AS recall_initiation_date,
              CAST(json_extract_string(raw_json, '$.report_date') AS VARCHAR) AS report_date,
              CAST(json_extract_string(raw_json, '$.city') AS VARCHAR) AS city,
              CAST(json_extract_string(raw_json, '$.state') AS VARCHAR) AS state,
              CAST(json_extract_string(raw_json, '$.country') AS VARCHAR) AS country,
              CAST(raw_json AS VARCHAR) AS raw_json,
              CAST('{{export_date}}' AS VARCHAR) AS export_date,
              CAST(now() AS TIMESTAMPTZ) AS ingested_at
            FROM {_NDJSON_READ}
        """,
    },
    {
        "dom": "cosmetic", "ep": "event", "name": "openfda_cosmetic_events",
        "probe_col": "report_number",
        "btree": ["report_number", "primary_product_name"],
        "bitmap": ["report_type"],
        "sql": f"""
            SELECT
              CAST(json_extract_string(raw_json, '$.report_number') AS VARCHAR) AS report_number,
              CAST(json_extract_string(raw_json, '$.report_type') AS VARCHAR) AS report_type,
              CAST(json_extract_string(raw_json, '$.initial_received_date') AS VARCHAR) AS initial_received_date,
              CAST(json_extract_string(raw_json, '$.latest_received_date') AS VARCHAR) AS latest_received_date,
              CAST(json_extract_string(raw_json, '$.meddra_version') AS VARCHAR) AS meddra_version,
              CAST(json_extract_string(raw_json, '$.products[0].name_brand') AS VARCHAR) AS primary_product_name,
              CAST(json_extract(raw_json, '$.outcomes') AS VARCHAR) AS outcomes_json,
              CAST(json_extract(raw_json, '$.reactions') AS VARCHAR) AS reactions_json,
              CAST(json_extract(raw_json, '$.products') AS VARCHAR) AS products_json,
              CAST(raw_json AS VARCHAR) AS raw_json,
              CAST('{{export_date}}' AS VARCHAR) AS export_date,
              CAST(now() AS TIMESTAMPTZ) AS ingested_at
            FROM {_NDJSON_READ}
        """,
    },
    {
        "dom": "other", "ep": "unii", "name": "openfda_unii",
        "probe_col": "unii",
        "btree": ["unii", "substance_name"],
        "bitmap": [],
        "sql": f"""
            SELECT
              CAST(json_extract_string(raw_json, '$.unii') AS VARCHAR) AS unii,
              CAST(json_extract_string(raw_json, '$.substance_name') AS VARCHAR) AS substance_name,
              CAST('{{export_date}}' AS VARCHAR) AS export_date,
              CAST(now() AS TIMESTAMPTZ) AS ingested_at
            FROM {_NDJSON_READ}
        """,
    },
    {
        "dom": "other", "ep": "nsde", "name": "openfda_nsde",
        "probe_col": "package_ndc",
        "btree": ["package_ndc", "package_ndc11", "application_number_or_citation", "proprietary_name"],
        "bitmap": ["product_type", "marketing_category"],
        "sql": f"""
            SELECT
              CAST(json_extract_string(raw_json, '$.package_ndc') AS VARCHAR) AS package_ndc,
              CAST(json_extract_string(raw_json, '$.package_ndc11') AS VARCHAR) AS package_ndc11,
              CAST(json_extract_string(raw_json, '$.proprietary_name') AS VARCHAR) AS proprietary_name,
              CAST(json_extract_string(raw_json, '$.dosage_form') AS VARCHAR) AS dosage_form,
              CAST(json_extract_string(raw_json, '$.product_type') AS VARCHAR) AS product_type,
              CAST(json_extract_string(raw_json, '$.marketing_category') AS VARCHAR) AS marketing_category,
              CAST(json_extract_string(raw_json, '$.application_number_or_citation') AS VARCHAR) AS application_number_or_citation,
              CAST(json_extract_string(raw_json, '$.marketing_start_date') AS VARCHAR) AS marketing_start_date,
              CAST(json_extract_string(raw_json, '$.inactivation_date') AS VARCHAR) AS inactivation_date,
              CAST(json_extract_string(raw_json, '$.billing_unit') AS VARCHAR) AS billing_unit,
              CAST('{{export_date}}' AS VARCHAR) AS export_date,
              CAST(now() AS TIMESTAMPTZ) AS ingested_at
            FROM {_NDJSON_READ}
        """,
    },
    {
        "dom": "other", "ep": "substance", "name": "openfda_substances",
        "probe_col": "unii",
        "btree": ["unii", "uuid", "primary_name"],
        "bitmap": ["substance_class"],
        "trim_fn": "substance",
        "sql": f"""
            SELECT
              CAST(json_extract_string(raw_json, '$.uuid') AS VARCHAR) AS uuid,
              CAST(json_extract_string(raw_json, '$.unii') AS VARCHAR) AS unii,
              CAST(json_extract_string(raw_json, '$.substance_class') AS VARCHAR) AS substance_class,
              CAST(json_extract_string(raw_json, '$.definition_type') AS VARCHAR) AS definition_type,
              CAST(json_extract_string(raw_json, '$.definition_level') AS VARCHAR) AS definition_level,
              CAST(json_extract_string(raw_json, '$.names[0].name') AS VARCHAR) AS primary_name,
              CAST(json_extract_string(raw_json, '$.structure.formula') AS VARCHAR) AS formula,
              CAST(json_extract_string(raw_json, '$.structure.smiles') AS VARCHAR) AS smiles,
              CAST(json_extract_string(raw_json, '$.structure.molecularWeight') AS VARCHAR) AS molecular_weight,
              CAST(json_extract(raw_json, '$.names') AS VARCHAR) AS names_json,
              CAST(json_extract(raw_json, '$.codes') AS VARCHAR) AS codes_json,
              CAST('{{export_date}}' AS VARCHAR) AS export_date,
              CAST(now() AS TIMESTAMPTZ) AS ingested_at
            FROM {_NDJSON_READ}
        """,
    },
]

image = modal.Image.debian_slim(python_version="3.12").pip_install(
    "duckdb>=1.5,<2",
    "lancedb>=0.15",
    "pylance>=7",
    "pyarrow>=17",
    "boto3>=1.35",
    "requests>=2.32",
    "psycopg[binary]>=3.2",
    "orjson>=3.10",
).env({"LANCE_BYPASS_SPILLING": "true"})

app = modal.App("openfda-pipelines", image=image)


# ─────────────────────── R2 / publish / ops helpers ───────────────────────
def _r2_storage_options() -> dict[str, str]:
    endpoint = os.environ.get("R2_ENDPOINT")
    account_id = os.environ.get("R2_ACCOUNT_ID")
    if not endpoint and account_id:
        endpoint = f"https://{account_id}.r2.cloudflarestorage.com"
    if not endpoint:
        raise RuntimeError("Set R2_ENDPOINT or R2_ACCOUNT_ID in the Modal secret.")
    return {
        "aws_access_key_id": os.environ["R2_ACCESS_KEY_ID"],
        "aws_secret_access_key": os.environ["R2_SECRET_ACCESS_KEY"],
        "endpoint": endpoint,
        "region": "auto",
    }


def _s3_client():
    import boto3
    from botocore.config import Config

    so = _r2_storage_options()
    cfg = Config(
        request_checksum_calculation="when_required",
        response_checksum_validation="when_required",
        retries={"max_attempts": 5, "mode": "standard"},
        s3={"addressing_style": "path"},
    )
    return boto3.client(
        "s3", endpoint_url=so["endpoint"],
        aws_access_key_id=so["aws_access_key_id"],
        aws_secret_access_key=so["aws_secret_access_key"],
        region_name="auto", config=cfg,
    )


def _upload_rank(rel: str) -> int:
    if rel.startswith("_versions/"):
        return 4
    if rel.startswith("_transactions/"):
        return 3
    if rel.startswith("_indices/"):
        return 2
    return 1


def _ordered_rels(rels) -> list[str]:
    return sorted(rels, key=lambda r: (_upload_rank(r), r))


def _list_prefix_sizes(s3, prefix: str) -> dict[str, int]:
    out: dict[str, int] = {}
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=prefix):
        for o in page.get("Contents", []):
            rel = o["Key"][len(prefix):]
            if rel:
                out[rel] = o["Size"]
    return out


def _local_file_sizes(local_dir: str) -> dict[str, int]:
    out: dict[str, int] = {}
    for root, _dirs, files in os.walk(local_dir):
        for fn in files:
            lp = os.path.join(root, fn)
            rel = os.path.relpath(lp, local_dir).replace(os.sep, "/")
            out[rel] = os.path.getsize(lp)
    return out


def _upload_file_retry(s3, local_path: str, key: str) -> None:
    import time

    last: Exception | None = None
    for attempt in range(1, _R2_PUBLISH_ATTEMPTS + 1):
        try:
            s3.upload_file(local_path, BUCKET, key)
            return
        except Exception as exc:  # noqa: BLE001
            last = exc
            if attempt < _R2_PUBLISH_ATTEMPTS:
                time.sleep(_R2_RETRY_BACKOFF_S * attempt)
    raise RuntimeError(f"upload failed: {key}: {last}")


def _copy_key_retry(s3, src_key: str, dst_key: str) -> None:
    import time

    last: Exception | None = None
    for attempt in range(1, _R2_PUBLISH_ATTEMPTS + 1):
        try:
            s3.copy_object(Bucket=BUCKET, Key=dst_key, CopySource={"Bucket": BUCKET, "Key": src_key})
            return
        except Exception as exc:  # noqa: BLE001
            last = exc
            if attempt < _R2_PUBLISH_ATTEMPTS:
                time.sleep(_R2_RETRY_BACKOFF_S * attempt)
    raise RuntimeError(f"copy failed: {src_key} -> {dst_key}: {last}")


def _delete_keys(s3, keys: list[str]) -> int:
    n = 0
    for i in range(0, len(keys), 1000):
        batch = [{"Key": k} for k in keys[i:i + 1000]]
        s3.delete_objects(Bucket=BUCKET, Delete={"Objects": batch, "Quiet": True})
        n += len(batch)
    return n


def _delete_prefix(s3, prefix: str) -> int:
    keys: list[str] = []
    n = 0
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=prefix):
        for o in page.get("Contents", []):
            keys.append(o["Key"])
            if len(keys) == 1000:
                n += _delete_keys(s3, keys)
                keys = []
    if keys:
        n += _delete_keys(s3, keys)
    return n


def _publish_full_swap(s3, live_prefix: str, local_dir: str) -> int:
    local_sizes = _local_file_sizes(local_dir)
    if not local_sizes:
        raise RuntimeError(f"refusing to publish empty dataset to {live_prefix}")
    staging = live_prefix.rstrip("/") + "__staging/"
    ordered = _ordered_rels(local_sizes)
    staged_before = _list_prefix_sizes(s3, staging)
    for rel in ordered:
        if staged_before.get(rel) == local_sizes[rel]:
            continue
        _upload_file_retry(s3, os.path.join(local_dir, rel.replace("/", os.sep)), staging + rel)
    stale = [staging + rel for rel in staged_before if rel not in local_sizes]
    if stale:
        _delete_keys(s3, stale)
    if _list_prefix_sizes(s3, staging) != local_sizes:
        raise RuntimeError(f"staging verify failed for {staging}")
    _delete_prefix(s3, live_prefix)
    for rel in ordered:
        if local_sizes[rel] > _R2_SINGLE_COPY_MAX:
            _upload_file_retry(s3, os.path.join(local_dir, rel.replace("/", os.sep)), live_prefix + rel)
        else:
            _copy_key_retry(s3, staging + rel, live_prefix + rel)
    if _list_prefix_sizes(s3, live_prefix) != local_sizes:
        raise RuntimeError(f"live verify failed after swap for {live_prefix}")
    try:
        _delete_prefix(s3, staging)
    except Exception:
        pass
    return len(local_sizes)


def _list_committed_indices(ds) -> list:
    for attr in ("list_indices", "list_indexes"):
        fn = getattr(ds, attr, None)
        if fn is None:
            continue
        try:
            return [
                {k: ix.get(k) for k in ("name", "type", "fields")}
                if isinstance(ix, dict)
                else {"name": getattr(ix, "name", None), "type": str(getattr(ix, "type", None)), "fields": getattr(ix, "fields", None)}
                for ix in fn()
            ]
        except Exception as exc:  # noqa: BLE001
            return [{"error": str(exc)}]
    return []


def _verify_published(uri: str, expected_rows: int, probe_col: str, storage_options: dict) -> dict:
    import lance

    ds = lance.dataset(uri, storage_options=storage_options)
    rows = ds.count_rows()
    if rows != expected_rows:
        raise RuntimeError(f"verify {uri}: R2 rows={rows:,} != local {expected_rows:,}")
    healthy = [i for i in _list_committed_indices(ds) if "error" not in i]
    if rows > 0:
        probe = ds.scanner(filter=f"{probe_col} IS NOT NULL", columns=[probe_col], limit=1, prefilter=True).to_table().num_rows
        if probe < 1:
            raise RuntimeError(f"verify {uri}: probe on {probe_col} returned 0 rows")
    return {"rows": rows, "cols": len(ds.schema), "indices": len(healthy)}


def _record_run(phase, endpoint, dataset_uri, export_date, partitions, rows, indices_count,
                status, error, started_at, completed_at) -> None:
    import psycopg

    dsn = os.environ.get("HQX_DB_URL_POOLED")
    if not dsn:
        return
    try:
        with psycopg.connect(dsn) as conn, conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO ops.openfda_runs
                    (feed, phase, endpoint, dataset_uri, export_date, partitions,
                     rows_processed, indices_count, status, error, started_at, completed_at)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                """,
                (FEED, phase, endpoint, dataset_uri, export_date, partitions,
                 rows, indices_count, status, error, started_at, completed_at),
            )
            conn.commit()
    except Exception as exc:  # noqa: BLE001
        print(f"WARN: ops.* write failed: {exc}")


def _post_callback(url, payload, attempts: int = 3) -> None:
    if not url:
        return
    import time
    import requests

    for i in range(attempts):
        try:
            if requests.post(url, json=payload, timeout=30).status_code < 300:
                return
        except Exception:
            pass
        time.sleep(2 * (i + 1))


def _build_indexes_local(local_ds: str, btree: list[str], bitmap: list[str]) -> list[str]:
    import lance

    ds = lance.dataset(local_ds)
    built = []
    for col in btree:
        try:
            ds.create_scalar_index(col, index_type="BTREE", replace=True)
            built.append(f"BTREE:{col}")
        except Exception as exc:  # noqa: BLE001
            print(f"  WARN BTREE {col}: {exc}")
    for col in bitmap:
        try:
            ds.create_scalar_index(col, index_type="BITMAP", replace=True)
            built.append(f"BITMAP:{col}")
        except Exception as exc:  # noqa: BLE001
            print(f"  WARN BITMAP {col}: {exc}")
    return built


import threading as _threading

_DL_LOCK = _threading.Lock()
_DL_LAST_TS = 0.0


def _download_file(url: str, dest_path: str, attempts: int = 10, min_interval_s: float = 0.75) -> str:
    global _DL_LAST_TS
    import random
    import time
    import requests

    backoffs = [10, 20, 40, 60, 90, 120, 180, 240, 300]
    last = None
    for i in range(attempts):
        with _DL_LOCK:
            wait_gap = min_interval_s - (time.monotonic() - _DL_LAST_TS)
            if wait_gap > 0:
                time.sleep(wait_gap)
            _DL_LAST_TS = time.monotonic()
        try:
            with requests.get(url, stream=True, headers={"User-Agent": USER_AGENT}, timeout=(30, 300)) as r:
                if r.status_code == 429 or r.status_code >= 500:
                    ra = r.headers.get("Retry-After")
                    ra_s = int(ra) if ra and ra.isdigit() else 0
                    sleep_s = max(ra_s, backoffs[min(i, len(backoffs) - 1)]) + random.uniform(0.5, 4.0)
                    last = f"HTTP {r.status_code}"
                    print(f"    WARN {last} on {url.rsplit('/', 1)[-1]} (attempt {i + 1}/{attempts}); sleeping {sleep_s:.1f}s")
                    time.sleep(sleep_s)
                    continue
                r.raise_for_status()
                with open(dest_path, "wb") as f:
                    for chunk in r.iter_content(chunk_size=1 << 20):
                        if chunk:
                            f.write(chunk)
            return dest_path
        except Exception as exc:  # noqa: BLE001
            last = exc
            sleep_s = backoffs[min(i, len(backoffs) - 1)] + random.uniform(0.5, 3.0)
            print(f"    WARN download err on {url.rsplit('/', 1)[-1]} (attempt {i + 1}/{attempts}): {str(exc)[:140]}; sleeping {sleep_s:.1f}s")
            time.sleep(sleep_s)
    raise RuntimeError(f"download failed after {attempts} attempts: {url}: {last}")


def _trim_record(rec: dict, trim_fn: str | None) -> dict:
    if trim_fn == "substance":
        st = rec.get("structure") or {}
        rec = {
            "uuid": rec.get("uuid"),
            "unii": rec.get("unii"),
            "substance_class": rec.get("substance_class"),
            "definition_type": rec.get("definition_type"),
            "definition_level": rec.get("definition_level"),
            "names": [{"name": n.get("name"), "preferred": n.get("preferred"), "type": n.get("type")} for n in (rec.get("names") or [])[:10]],
            "codes": [{"code_system": c.get("code_system"), "code": c.get("code")} for c in (rec.get("codes") or [])[:15]],
            "structure": {k: st.get(k) for k in ("formula", "smiles", "molecularWeight") if st.get(k) is not None},
        }
    elif trim_fn == "faers":
        patient = rec.get("patient") or {}
        drugs_out = []
        for d in (patient.get("drug") or [])[:25]:
            ofda = d.get("openfda") or {}
            compact_ofda = {
                k: ofda[k][:3]
                for k in ("application_number", "brand_name", "generic_name", "manufacturer_name", "rxcui", "unii", "product_ndc")
                if ofda.get(k)
            }
            drugs_out.append({
                "medicinalproduct": d.get("medicinalproduct"),
                "drugcharacterization": d.get("drugcharacterization"),
                "drugindication": d.get("drugindication"),
                "drugadministrationroute": d.get("drugadministrationroute"),
                "drugdosagetext": (d.get("drugdosagetext") or "")[:120] or None,
                "actiondrug": d.get("actiondrug"),
                "openfda": compact_ofda,
            })
        rec = {
            "safetyreportid": rec.get("safetyreportid"),
            "safetyreportversion": rec.get("safetyreportversion"),
            "receivedate": rec.get("receivedate"),
            "receiptdate": rec.get("receiptdate"),
            "transmissiondate": rec.get("transmissiondate"),
            "serious": rec.get("serious"),
            "seriousnessdeath": rec.get("seriousnessdeath"),
            "seriousnesslifethreatening": rec.get("seriousnesslifethreatening"),
            "seriousnesshospitalization": rec.get("seriousnesshospitalization"),
            "seriousnessdisabling": rec.get("seriousnessdisabling"),
            "seriousnesscongenitalanomali": rec.get("seriousnesscongenitalanomali"),
            "seriousnessother": rec.get("seriousnessother"),
            "occurcountry": rec.get("occurcountry"),
            "primarysourcecountry": rec.get("primarysourcecountry"),
            "primarysource": {"qualification": (rec.get("primarysource") or {}).get("qualification")},
            "sender": {"senderorganization": (rec.get("sender") or {}).get("senderorganization")},
            "companynumb": rec.get("companynumb"),
            "duplicate": rec.get("duplicate"),
            "patient": {
                "patientonsetage": patient.get("patientonsetage"),
                "patientonsetageunit": patient.get("patientonsetageunit"),
                "patientsex": patient.get("patientsex"),
                "patientweight": patient.get("patientweight"),
                "reaction": [{"reactionmeddrapt": rx.get("reactionmeddrapt"), "reactionoutcome": rx.get("reactionoutcome")} for rx in (patient.get("reaction") or [])[:40]],
                "drug": drugs_out,
            },
        }
    elif trim_fn == "maude":
        devs = []
        for dv in (rec.get("device") or [])[:5]:
            dv_copy = {k: v for k, v in dv.items() if k != "openfda"}
            devs.append(dv_copy)
        txts = []
        total_len = 0
        for mt in (rec.get("mdr_text") or []):
            t = (mt.get("text") or "")
            if not t:
                continue
            rem = 16000 - total_len
            if rem <= 0:
                break
            txts.append({"text_type_code": mt.get("text_type_code"), "text": t[:rem]})
            total_len += min(len(t), rem)
        rec = {
            "mdr_report_key": rec.get("mdr_report_key"),
            "report_number": rec.get("report_number"),
            "event_key": rec.get("event_key"),
            "pma_pmn_number": rec.get("pma_pmn_number"),
            "event_type": rec.get("event_type"),
            "date_received": rec.get("date_received"),
            "date_of_event": rec.get("date_of_event"),
            "date_report": rec.get("date_report"),
            "adverse_event_flag": rec.get("adverse_event_flag"),
            "product_problem_flag": rec.get("product_problem_flag"),
            "event_location": rec.get("event_location"),
            "manufacturer_name": rec.get("manufacturer_name") or rec.get("manufacturer_g1_name"),
            "report_source_code": rec.get("report_source_code"),
            "reporter_occupation_code": rec.get("reporter_occupation_code"),
            "health_professional": rec.get("health_professional"),
            "number_devices_in_event": rec.get("number_devices_in_event"),
            "number_patients_in_event": rec.get("number_patients_in_event"),
            "product_problems": rec.get("product_problems"),
            "device": devs,
            "mdr_text": txts,
        }
    elif trim_fn == "label":
        import orjson
        ofda = rec.get("openfda") or {}
        def _j(v):
            return orjson.dumps(v).decode("utf-8") if v is not None else None
        def _first(arr):
            return str(arr[0]) if isinstance(arr, list) and arr else None
        rec = {
            "id": rec.get("id"),
            "set_id": rec.get("set_id"),
            "effective_time": rec.get("effective_time"),
            "version": rec.get("version"),
            "primary_application_number": _first(ofda.get("application_number")),
            "primary_brand_name": _first(ofda.get("brand_name")),
            "primary_generic_name": _first(ofda.get("generic_name")),
            "primary_manufacturer_name": _first(ofda.get("manufacturer_name")),
            "primary_product_type": _first(ofda.get("product_type")),
            "openfda_json": _j(ofda),
            "indications_and_usage": _j(rec.get("indications_and_usage")),
            "clinical_studies": _j(rec.get("clinical_studies")),
            "boxed_warning": _j(rec.get("boxed_warning")),
            "adverse_reactions": _j(rec.get("adverse_reactions")),
            "warnings_and_cautions": _j(rec.get("warnings_and_cautions")),
            "warnings": _j(rec.get("warnings")),
            "dosage_and_administration": _j(rec.get("dosage_and_administration")),
            "clinical_pharmacology": _j(rec.get("clinical_pharmacology")),
            "mechanism_of_action": _j(rec.get("mechanism_of_action")),
            "contraindications": _j(rec.get("contraindications")),
            "drug_interactions": _j(rec.get("drug_interactions")),
            "description": _j(rec.get("description")),
            "active_ingredient": _j(rec.get("active_ingredient")),
            "purpose": _j(rec.get("purpose")),
        }
    elif trim_fn == "udi":
        import orjson
        pcodes = rec.get("product_codes") or []
        def _j(v):
            return orjson.dumps(v).decode("utf-8") if v is not None else None
        rec = {
            "public_device_record_key": rec.get("public_device_record_key"),
            "brand_name": rec.get("brand_name"),
            "version_or_model_number": rec.get("version_or_model_number"),
            "catalog_number": rec.get("catalog_number"),
            "company_name": rec.get("company_name"),
            "labeler_duns_number": rec.get("labeler_duns_number"),
            "commercial_distribution_status": rec.get("commercial_distribution_status"),
            "device_description": rec.get("device_description"),
            "publish_date": rec.get("publish_date"),
            "public_version_date": rec.get("public_version_date"),
            "record_status": rec.get("record_status"),
            "mri_safety": rec.get("mri_safety"),
            "primary_product_code": pcodes[0].get("code") if pcodes and isinstance(pcodes[0], dict) else None,
            "product_codes_json": _j(pcodes) if pcodes else None,
            "gmdn_terms_json": _j(rec.get("gmdn_terms")),
            "identifiers_json": _j(rec.get("identifiers")),
            "is_rx": str(rec.get("is_rx")) if rec.get("is_rx") is not None else None,
            "is_otc": str(rec.get("is_otc")) if rec.get("is_otc") is not None else None,
            "is_single_use": str(rec.get("is_single_use")) if rec.get("is_single_use") is not None else None,
            "is_combination_product": str(rec.get("is_combination_product")) if rec.get("is_combination_product") is not None else None,
            "is_kit": str(rec.get("is_kit")) if rec.get("is_kit") is not None else None,
            "is_hct_p": str(rec.get("is_hct_p")) if rec.get("is_hct_p") is not None else None,
        }
    return rec


def _unpack_zip_to_ndjson(args: tuple[str, str, str | None]) -> int:
    """Worker helper for unpacking a single openFDA .json.zip into a 1-line-per-record NDJSON."""
    import zipfile
    import orjson

    zip_path, out_ndjson, trim_fn = args
    n = 0
    with zipfile.ZipFile(zip_path) as zf, open(out_ndjson, "wb") as out:
        for name in zf.namelist():
            if not name.lower().endswith(".json"):
                continue
            data = orjson.loads(zf.read(name))
            for rec in data.get("results") or []:
                if trim_fn:
                    rec = _trim_record(rec, trim_fn)
                line = orjson.dumps(rec).replace(b"\t", b"\\t").replace(b"\n", b"\\n").replace(b"\r", b"\\r")
                out.write(line + b"\n")
                n += 1
    try:
        os.remove(zip_path)
    except OSError:
        pass
    return n


def _fetch_manifest() -> dict:
    import requests
    r = requests.get(MANIFEST_URL, headers={"User-Agent": USER_AGENT}, timeout=30)
    r.raise_for_status()
    return r.json()["results"]


def _append_sql_to_local(con, sql: str, local_ds: str, created: bool) -> tuple[bool, int]:
    import lance
    import pyarrow as pa

    reader = con.sql(sql).to_arrow_reader(MAX_ROWS_PER_FILE)
    written = 0
    for batch in reader:
        if batch.num_rows == 0:
            continue
        tbl = pa.Table.from_batches([batch], schema=batch.schema)
        lance.write_dataset(
            tbl, local_ds, schema=batch.schema,
            mode="append" if created else "create",
            data_storage_version=DATA_STORAGE_VERSION,
            max_rows_per_file=MAX_ROWS_PER_FILE,
            max_bytes_per_file=MAX_BYTES_PER_FILE,
        )
        created = True
        written += batch.num_rows
    return created, written


def _run_partitioned_endpoint(
    dom: str, ep: str, name: str, sql_tmpl: str, probe_col: str,
    btree: list[str], bitmap: list[str], manifest: dict,
    batch_size: int = 10, dl_workers: int = 6, unpack_workers: int = 6,
    trim_fn: str | None = None, duck_threads: int = 8, duck_mem_gb: int = 22,
    phase: str = "fast", min_interval_s: float = 0.75,
) -> dict:
    import concurrent.futures as cf
    import datetime as dt
    import multiprocessing as mp
    import shutil

    import duckdb
    import lance

    info = manifest[dom][ep]
    export_date = str(info.get("export_date") or "")
    parts = [p["file"] for p in info.get("partitions", [])]
    uri = f"s3://{BUCKET}/active/{name}/"
    prefix = uri.split(f"s3://{BUCKET}/", 1)[1]
    started_at = dt.datetime.now(dt.timezone.utc)

    ep_dir = os.path.join(SCRATCH_DIR, name)
    zip_dir = os.path.join(ep_dir, "zips")
    ndj_dir = os.path.join(ep_dir, "ndjson")
    local_ds = os.path.join(ep_dir, "lance")
    spill_dir = os.path.join(ep_dir, "spill")
    shutil.rmtree(ep_dir, ignore_errors=True)
    os.makedirs(zip_dir, exist_ok=True)
    os.makedirs(ndj_dir, exist_ok=True)
    os.makedirs(spill_dir, exist_ok=True)

    s3 = _s3_client()
    so = _r2_storage_options()
    created = False
    con = duckdb.connect(":memory:")
    con.execute(f"PRAGMA threads={duck_threads};")
    con.execute("SET enable_progress_bar=false;")
    con.execute(f"SET memory_limit='{duck_mem_gb}GB';")
    con.execute("SET preserve_insertion_order=false;")
    con.execute(f"SET temp_directory='{spill_dir}';")

    try:
        print(f"[{name}] {dom}/{ep} export={export_date} parts={len(parts)} batch={batch_size}")
        for b_start in range(0, len(parts), batch_size):
            batch_urls = parts[b_start:b_start + batch_size]
            zip_paths = []
            with cf.ThreadPoolExecutor(max_workers=dl_workers) as pool:
                futs = [
                    pool.submit(_download_file, u, os.path.join(zip_dir, f"p_{b_start + i:04d}.zip"), 10, min_interval_s)
                    for i, u in enumerate(batch_urls)
                ]
                for f in futs:
                    zip_paths.append(f.result())

            tasks = [(zp, os.path.join(ndj_dir, f"p_{b_start + i:04d}.ndjson"), trim_fn) for i, zp in enumerate(zip_paths)]
            total_recs = 0
            if len(tasks) == 1 or unpack_workers <= 1:
                for t in tasks:
                    total_recs += _unpack_zip_to_ndjson(t)
            else:
                with cf.ProcessPoolExecutor(max_workers=min(unpack_workers, len(tasks)), mp_context=mp.get_context("spawn")) as pool:
                    for cnt in pool.map(_unpack_zip_to_ndjson, tasks):
                        total_recs += cnt

            # Concatenate batch NDJSONs into one file or pass glob (glob reads all cleanly)
            glob_ndj = os.path.join(ndj_dir, "*.ndjson").replace("'", "''")
            # Explicit replace (not str.format) so JSON braces inside DuckDB SQL never break
            sql = sql_tmpl.replace("{ndjson}", glob_ndj).replace("{export_date}", export_date)
            created, written = _append_sql_to_local(con, sql, local_ds, created)
            shutil.rmtree(ndj_dir, ignore_errors=True)
            os.makedirs(ndj_dir, exist_ok=True)
            print(f"  [{name}] batch {b_start // batch_size + 1}/{(len(parts) + batch_size - 1) // batch_size}: unpacked={total_recs:,} written={written:,}")

        con.close()
        ds_local = lance.dataset(local_ds)
        local_rows = ds_local.count_rows()
        print(f"[{name}] total local rows={local_rows:,}; building indexes...")
        built = _build_indexes_local(local_ds, btree, bitmap)
        _publish_full_swap(s3, prefix, local_ds)
        v = _verify_published(uri, local_rows, probe_col, so)
        print(f"[{name}] VERIFIED OK: {v} | built={built}")
        _record_run(phase, f"{dom}/{ep}", uri, export_date, len(parts), v["rows"], v["indices"],
                    "success", None, started_at, dt.datetime.now(dt.timezone.utc))
        return {**v, "uri": uri, "export_date": export_date, "partitions": len(parts)}
    except Exception as exc:  # noqa: BLE001
        _record_run(phase, f"{dom}/{ep}", uri, export_date, len(parts), 0, 0,
                    "error", str(exc)[:2000], started_at, dt.datetime.now(dt.timezone.utc))
        raise
    finally:
        try:
            con.close()
        except Exception:
            pass
        shutil.rmtree(ep_dir, ignore_errors=True)


# ─────────────────────── Modal functions ───────────────────────
@app.function(secrets=[modal.Secret.from_name("hqx-postgres")], timeout=60 * 5)
def apply_state_schema() -> dict:
    import psycopg

    with psycopg.connect(os.environ["HQX_DB_URL_POOLED"]) as conn, conn.cursor() as cur:
        cur.execute(OPS_DDL)
        conn.commit()
    return {"status": "success", "table": "ops.openfda_runs"}


@app.function(
    secrets=[modal.Secret.from_name("r2-credentials"), modal.Secret.from_name("hqx-postgres")],
    timeout=60 * 30,
    memory=16384,
    cpu=4.0,
)
def ingest_fda_books(trigger_callback_url: str | None = None) -> dict:
    """Ingest FDA Orange Book (3 tables) and FDA Purple Book (1 table) into active/."""
    import datetime as dt
    import re
    import shutil
    import zipfile

    import duckdb
    import lance
    import requests

    work = os.path.join(SCRATCH_DIR, "fda_books")
    shutil.rmtree(work, ignore_errors=True)
    os.makedirs(work, exist_ok=True)
    s3 = _s3_client()
    so = _r2_storage_options()
    summary: dict[str, dict] = {}

    def _snake(s: str) -> str:
        return re.sub(r"[^0-9a-z]+", "_", s.strip().lower()).strip("_")

    def _ingest_csv(name: str, csv_path: str, delim: str, probe_col: str, btree: list[str], bitmap: list[str], export_tag: str) -> None:
        t0 = dt.datetime.now(dt.timezone.utc)
        uri = f"s3://{BUCKET}/active/{name}/"
        prefix = uri.split(f"s3://{BUCKET}/", 1)[1]
        local_ds = os.path.join(work, f"{name}_lance")
        con = duckdb.connect(":memory:")
        lit = csv_path.replace("'", "''")
        opts = f"all_varchar=true, header=true, delim='{delim}', quote='\"', escape='\"', sample_size=-1, ignore_errors=true, null_padding=true"
        desc = con.execute(f"DESCRIBE SELECT * FROM read_csv('{lit}', {opts})").fetchall()
        exprs = [f"nullif(trim(\"{r[0].replace(chr(34), chr(34)*2)}\"), '') AS {_snake(r[0])}" for r in desc if _snake(r[0])]
        sql = f"SELECT {', '.join(exprs)}, CAST('{export_tag}' AS VARCHAR) AS export_date, CAST(now() AS TIMESTAMPTZ) AS ingested_at FROM read_csv('{lit}', {opts})"
        reader = con.sql(sql).to_arrow_reader(MAX_ROWS_PER_FILE)
        lance.write_dataset(reader, local_ds, schema=reader.schema, mode="create",
                            data_storage_version=DATA_STORAGE_VERSION,
                            max_rows_per_file=MAX_ROWS_PER_FILE, max_bytes_per_file=MAX_BYTES_PER_FILE)
        con.close()
        local_rows = lance.dataset(local_ds).count_rows()
        _build_indexes_local(local_ds, btree, bitmap)
        _publish_full_swap(s3, prefix, local_ds)
        v = _verify_published(uri, local_rows, probe_col, so)
        summary[name] = {**v, "uri": uri, "export_date": export_tag}
        print(f"[{name}] VERIFIED OK: {v}")
        _record_run("fda_books", name, uri, export_tag, 1, v["rows"], v["indices"],
                    "success", None, t0, dt.datetime.now(dt.timezone.utc))

    # 1. Orange Book ZIP
    ob_zip = os.path.join(work, "orange_book.zip")
    _download_file(ORANGE_BOOK_URL, ob_zip)
    ob_tag = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%d")
    with zipfile.ZipFile(ob_zip) as zf:
        for member, name, probe, btree, bitmap in [
            ("products.txt", "fda_orange_book_products", "appl_no", ["appl_no", "ingredient", "trade_name", "applicant"], ["appl_type", "type", "rld", "rs", "te_code"]),
            ("patent.txt", "fda_orange_book_patents", "appl_no", ["appl_no", "patent_no"], ["appl_type", "drug_substance_flag", "drug_product_flag"]),
            ("exclusivity.txt", "fda_orange_book_exclusivity", "appl_no", ["appl_no", "exclusivity_code"], ["appl_type"]),
        ]:
            out_txt = os.path.join(work, member)
            with open(out_txt, "w", encoding="utf-8", newline="") as f:
                f.write(zf.read(member).decode("latin-1"))
            _ingest_csv(name, out_txt, "~", probe, btree, bitmap, ob_tag)

    # 2. Purple Book latest monthly CSV (Section 2 = full database extract)
    pb_html = requests.get(PURPLE_BOOK_PAGE, headers={"User-Agent": USER_AGENT}, timeout=30).text
    pb_links = re.findall(r"https://www\.accessdata\.fda\.gov/drugsatfda_docs/PurpleBook/(\d{4})/purplebook-search-([a-zA-Z]+)-data-download\.csv", pb_html)
    months = {m: i for i, m in enumerate(["january", "february", "march", "april", "may", "june", "july", "august", "september", "october", "november", "december"], start=1)}
    if not pb_links:
        raise RuntimeError("No Purple Book CSV links found on downloads page")
    pb_links_sorted = sorted(pb_links, key=lambda x: (int(x[0]), months.get(x[1].lower(), 0)))
    yr, mo = pb_links_sorted[-1]
    pb_url = f"https://www.accessdata.fda.gov/drugsatfda_docs/PurpleBook/{yr}/purplebook-search-{mo}-data-download.csv"
    pb_raw = requests.get(pb_url, headers={"User-Agent": USER_AGENT}, timeout=60).content.decode("utf-8-sig", errors="replace")
    lines = pb_raw.splitlines()
    hdr_idxs = [i for i, l in enumerate(lines) if l.startswith("N/R/U,Applicant,BLA Number,")]
    if not hdr_idxs:
        raise RuntimeError(f"Could not locate Section 2 header in Purple Book CSV: {pb_url}")
    pb_csv = os.path.join(work, "purple_book.csv")
    with open(pb_csv, "w", encoding="utf-8", newline="") as f:
        f.write("\n".join(lines[hdr_idxs[-1]:]))
    _ingest_csv(
        "fda_purple_book_biologics", pb_csv, ",", "bla_number",
        ["bla_number", "proprietary_name", "proper_name", "applicant"],
        ["license_type", "marketing_status", "licensure"],
        f"{yr}-{months.get(mo.lower(), 0):02d}",
    )

    shutil.rmtree(work, ignore_errors=True)
    result = {"status": "success", "feed": FEED, "phase": "fda_books", "datasets": summary}
    _post_callback(trigger_callback_url, result)
    return result


@app.function(
    secrets=[modal.Secret.from_name("r2-credentials"), modal.Secret.from_name("hqx-postgres")],
    timeout=60 * 90,
    memory=32768,
    cpu=8.0,
    ephemeral_disk=524288,
    retries=2,
)
def ingest_openfda_fast(only_endpoints: list[str] | None = None, trigger_callback_url: str | None = None) -> dict:
    """Ingest all 18 fast openFDA endpoints (~1.2 GB total compressed)."""
    manifest = _fetch_manifest()
    summary: dict[str, dict] = {}
    failures: list[dict] = []
    specs = FAST_SPECS if not only_endpoints else [s for s in FAST_SPECS if f"{s['dom']}/{s['ep']}" in only_endpoints or s["name"] in only_endpoints]
    for s in specs:
        try:
            summary[s["name"]] = _run_partitioned_endpoint(
                s["dom"], s["ep"], s["name"], s["sql"], s["probe_col"],
                s["btree"], s["bitmap"], manifest,
                batch_size=4, dl_workers=1, unpack_workers=2,
                trim_fn=s.get("trim_fn"), duck_threads=8, duck_mem_gb=22, phase="fast",
            )
        except Exception as exc:  # noqa: BLE001
            print(f"[{s['name']}] FAILED: {exc}")
            failures.append({"name": s["name"], "error": str(exc)[:1000]})
    status = "success" if not failures else ("error" if not summary else "partial")
    result = {"status": status, "feed": FEED, "phase": "fast", "datasets": summary, "failures": failures}
    _post_callback(trigger_callback_url, result)
    if status == "error":
        raise RuntimeError(f"openfda fast failed: {failures}")
    return result


def _project_canonical_delimited(
    con, txt_path: str, delim: str,
    canonical_cols: list[tuple[str, list[str]]],
    extra_literals: dict[str, str],
) -> str:
    """Build a deterministic DuckDB SELECT over a delimited flat file with byte-identical
    Arrow schema across historical years (missing columns emit typed NULLs)."""
    lit = txt_path.replace("'", "''")
    opts = (
        f"all_varchar=true, header=true, delim='{delim}', quote='', escape='', "
        f"strict_mode=false, max_line_size=104857600, "
        f"sample_size=-1, ignore_errors=true, null_padding=true, parallel=false"
    )
    desc = con.execute(f"DESCRIBE SELECT * FROM read_csv('{lit}', {opts})").fetchall()
    # Map normalized header (strip BOM / whitespace / lowercase) -> actual DuckDB column name
    actual_map: dict[str, str] = {}
    for row in desc:
        raw_name = row[0]
        norm = raw_name.lstrip("\ufeff").strip().lower()
        if norm and norm not in actual_map:
            actual_map[norm] = raw_name

    exprs: list[str] = []
    for out_col, candidates in canonical_cols:
        matched_src = None
        for cand in candidates:
            if cand.lower() in actual_map:
                matched_src = actual_map[cand.lower()]
                break
        if matched_src is not None:
            q = '"' + matched_src.replace('"', '""') + '"'
            exprs.append(f"CAST(nullif(trim({q}), '') AS VARCHAR) AS {out_col}")
        else:
            exprs.append(f"CAST(NULL AS VARCHAR) AS {out_col}")
    for k, v in extra_literals.items():
        vl = v.replace("'", "''")
        exprs.append(f"CAST('{vl}' AS VARCHAR) AS {k}")
    exprs.append("CAST(now() AS TIMESTAMPTZ) AS ingested_at")
    return f"SELECT {', '.join(exprs)} FROM read_csv('{lit}', {opts})"


def _decode_stream_to_utf8(zf, member: str, out_path: str, encoding: str = "latin-1") -> None:
    """Stream-decode a zip member to UTF-8 text on disk (strips leading UTF-8 BOM)."""
    import codecs

    dec = codecs.getincrementaldecoder(encoding)(errors="replace")
    first_chunk = True
    with zf.open(member, "r") as src, open(out_path, "w", encoding="utf-8", newline="") as out:
        while True:
            chunk = src.read(1 << 20)
            if not chunk:
                break
            txt = dec.decode(chunk, final=False)
            if first_chunk and txt:
                txt = txt.lstrip("\ufeff")
                first_chunk = False
            if txt:
                out.write(txt)
        tail = dec.decode(b"", final=True)
        if tail:
            out.write(tail)


@app.function(
    secrets=[modal.Secret.from_name("r2-credentials"), modal.Secret.from_name("hqx-postgres")],
    timeout=60 * 180,
    memory=65536,
    cpu=8.0,
    ephemeral_disk=524288,
    retries=2,
)
def ingest_openfda_medium(trigger_callback_url: str | None = None) -> dict:
    """Ingest drug/label (14 parts) and device/udi (52 parts) via single-pass json_transform.

    Host: download.open.fda.gov — paced at min_interval_s=4.5s, batch_size=1, dl_workers=1
    to stay safely below CloudFront's burst/429 limit and keep DuckDB peak RAM < 1 GiB.
    """
    manifest = _fetch_manifest()
    summary: dict[str, dict] = {}
    failures: list[dict] = []

    specs = [
        {
            "dom": "drug", "ep": "label", "name": "openfda_drug_labeling",
            "probe_col": "id", "trim_fn": "label",
            "btree": ["id", "set_id", "primary_application_number", "primary_brand_name", "primary_generic_name", "primary_manufacturer_name"],
            "bitmap": ["primary_product_type"],
            "sql": f"""
                WITH parsed AS (
                  SELECT json_transform(raw_json, '{{"id":"VARCHAR","set_id":"VARCHAR","effective_time":"VARCHAR","version":"VARCHAR","primary_application_number":"VARCHAR","primary_brand_name":"VARCHAR","primary_generic_name":"VARCHAR","primary_manufacturer_name":"VARCHAR","primary_product_type":"VARCHAR","openfda_json":"VARCHAR","indications_and_usage":"VARCHAR","clinical_studies":"VARCHAR","boxed_warning":"VARCHAR","adverse_reactions":"VARCHAR","warnings_and_cautions":"VARCHAR","warnings":"VARCHAR","dosage_and_administration":"VARCHAR","clinical_pharmacology":"VARCHAR","mechanism_of_action":"VARCHAR","contraindications":"VARCHAR","drug_interactions":"VARCHAR","description":"VARCHAR","active_ingredient":"VARCHAR","purpose":"VARCHAR"}}') AS s
                  FROM {_NDJSON_READ.replace("{{", "{").replace("}}", "}")}
                )
                SELECT
                  s.id, s.set_id, s.effective_time, s.version,
                  s.primary_application_number, s.primary_brand_name, s.primary_generic_name,
                  s.primary_manufacturer_name, s.primary_product_type, s.openfda_json,
                  s.indications_and_usage, s.clinical_studies, s.boxed_warning,
                  s.adverse_reactions, s.warnings_and_cautions, s.warnings,
                  s.dosage_and_administration, s.clinical_pharmacology, s.mechanism_of_action,
                  s.contraindications, s.drug_interactions, s.description,
                  s.active_ingredient, s.purpose,
                  CAST('{{export_date}}' AS VARCHAR) AS export_date,
                  CAST(now() AS TIMESTAMPTZ) AS ingested_at
                FROM parsed
            """,
        },
        {
            "dom": "device", "ep": "udi", "name": "openfda_device_udi",
            "probe_col": "public_device_record_key", "trim_fn": "udi",
            "btree": ["public_device_record_key", "brand_name", "company_name", "labeler_duns_number", "primary_product_code"],
            "bitmap": ["commercial_distribution_status", "is_rx", "is_otc", "is_single_use"],
            "sql": f"""
                WITH parsed AS (
                  SELECT json_transform(raw_json, '{{"public_device_record_key":"VARCHAR","brand_name":"VARCHAR","version_or_model_number":"VARCHAR","catalog_number":"VARCHAR","company_name":"VARCHAR","labeler_duns_number":"VARCHAR","commercial_distribution_status":"VARCHAR","device_description":"VARCHAR","publish_date":"VARCHAR","public_version_date":"VARCHAR","record_status":"VARCHAR","mri_safety":"VARCHAR","primary_product_code":"VARCHAR","product_codes_json":"VARCHAR","gmdn_terms_json":"VARCHAR","identifiers_json":"VARCHAR","is_rx":"VARCHAR","is_otc":"VARCHAR","is_single_use":"VARCHAR","is_combination_product":"VARCHAR","is_kit":"VARCHAR","is_hct_p":"VARCHAR"}}') AS s
                  FROM {_NDJSON_READ.replace("{{", "{").replace("}}", "}")}
                )
                SELECT
                  s.public_device_record_key, s.brand_name, s.version_or_model_number,
                  s.catalog_number, s.company_name, s.labeler_duns_number,
                  s.commercial_distribution_status, s.device_description,
                  s.publish_date, s.public_version_date, s.record_status, s.mri_safety,
                  s.primary_product_code, s.product_codes_json, s.gmdn_terms_json,
                  s.identifiers_json, s.is_rx, s.is_otc, s.is_single_use,
                  s.is_combination_product, s.is_kit, s.is_hct_p,
                  CAST('{{export_date}}' AS VARCHAR) AS export_date,
                  CAST(now() AS TIMESTAMPTZ) AS ingested_at
                FROM parsed
            """,
        },
    ]
    for s in specs:
        try:
            summary[s["name"]] = _run_partitioned_endpoint(
                s["dom"], s["ep"], s["name"], s["sql"], s["probe_col"],
                s["btree"], s["bitmap"], manifest,
                batch_size=1, dl_workers=1, unpack_workers=1,
                trim_fn=s["trim_fn"], duck_threads=4, duck_mem_gb=48,
                phase="medium", min_interval_s=4.5,
            )
        except Exception as exc:  # noqa: BLE001
            print(f"[{s['name']}] FAILED: {exc}")
            failures.append({"name": s["name"], "error": str(exc)[:1000]})
    status = "success" if not failures else ("error" if not summary else "partial")
    result = {"status": status, "feed": FEED, "phase": "medium", "datasets": summary, "failures": failures}
    _post_callback(trigger_callback_url, result)
    if status == "error":
        raise RuntimeError(f"openfda medium failed: {failures}")
    return result


@app.function(
    secrets=[modal.Secret.from_name("r2-credentials"), modal.Secret.from_name("hqx-postgres")],
    timeout=60 * 180,
    memory=65536,
    cpu=16.0,
    ephemeral_disk=524288,
    retries=2,
)
def ingest_openfda_maude(trigger_callback_url: str | None = None) -> dict:
    """Ingest FDA CDRH MAUDE directly from accessdata.fda.gov/MAUDE/ftparea/ (zero openFDA 429s).

    Produces 2 relational Lance v2.1 datasets:
      - s3://data-sink/active/openfda_maude_events/   (mdrfoiThru2025 + mdrfoi + mdrfoiAdd)
      - s3://data-sink/active/openfda_maude_devices/  (foidevthru1997 + 1998..2025 + foidev + foidevAdd)
    """
    import datetime as dt
    import shutil
    import time
    import zipfile

    import duckdb
    import lance
    import requests

    MAUDE_BASE = "https://www.accessdata.fda.gov/MAUDE/ftparea/"
    work = os.path.join(SCRATCH_DIR, "maude_flat")
    shutil.rmtree(work, ignore_errors=True)
    os.makedirs(work, exist_ok=True)
    spill = os.path.join(work, "spill")
    os.makedirs(spill, exist_ok=True)

    s3 = _s3_client()
    so = _r2_storage_options()
    summary: dict[str, dict] = {}
    export_tag = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%d")

    def _try_dl(filename: str, dest: str) -> bool:
        url = MAUDE_BASE + filename
        try:
            r = requests.head(url, headers={"User-Agent": USER_AGENT}, timeout=15)
            if r.status_code == 404:
                return False
        except Exception:
            pass
        time.sleep(0.8)
        try:
            _download_file(url, dest, attempts=4, min_interval_s=0.8)
            return True
        except Exception as exc:
            if "404" in str(exc):
                return False
            raise

    con = duckdb.connect(":memory:")
    con.execute("PRAGMA threads=16;")
    con.execute("SET enable_progress_bar=false;")
    con.execute("SET memory_limit='44GB';")
    con.execute("SET preserve_insertion_order=false;")
    con.execute(f"SET temp_directory='{spill}';")

    # ── 1. MAUDE Master Events (mdrfoi) ──
    ev_name = "openfda_maude_events"
    ev_uri = f"s3://{BUCKET}/active/{ev_name}/"
    ev_prefix = ev_uri.split(f"s3://{BUCKET}/", 1)[1]
    ev_local = os.path.join(work, f"{ev_name}_lance")
    ev_cols: list[tuple[str, list[str]]] = [
        ("mdr_report_key", ["mdr_report_key"]),
        ("event_key", ["event_key"]),
        ("report_number", ["report_number"]),
        ("report_source_code", ["report_source_code"]),
        ("manufacturer_link_flag", ["manufacturer_link_flag_", "manufacturer_link_flag"]),
        ("number_devices_in_event", ["number_devices_in_event"]),
        ("number_patients_in_event", ["number_patients_in_event"]),
        ("date_received", ["date_received"]),
        ("adverse_event_flag", ["adverse_event_flag"]),
        ("product_problem_flag", ["product_problem_flag"]),
        ("date_report", ["date_report"]),
        ("date_of_event", ["date_of_event"]),
        ("reprocessed_and_reused_flag", ["reprocessed_and_reused_flag"]),
        ("reporter_occupation_code", ["reporter_occupation_code"]),
        ("health_professional", ["health_professional"]),
        ("initial_report_to_fda", ["initial_report_to_fda"]),
        ("event_location", ["event_location"]),
        ("event_type", ["event_type"]),
        ("manufacturer_name", ["manufacturer_name", "manufacturer_g1_name"]),
        ("manufacturer_state", ["manufacturer_state", "manufacturer_g1_state"]),
        ("manufacturer_country", ["manufacturer_country", "manufacturer_g1_country"]),
        ("type_of_report", ["type_of_report"]),
        ("product_problems", ["product_problem_flag"]),
        ("pma_pmn_number", ["pma_pmn_number"]),
        ("exemption_number", ["exemption_number"]),
        ("source_type", ["source_type"]),
    ]
    ev_started = dt.datetime.now(dt.timezone.utc)
    ev_created = False
    ev_files = 0
    for fn in ["mdrfoiThru2025.zip", "mdrfoi.zip", "mdrfoiAdd.zip"]:
        zp = os.path.join(work, fn)
        if not _try_dl(fn, zp):
            print(f"[{ev_name}] skipped missing {fn}")
            continue
        with zipfile.ZipFile(zp) as zf:
            txts = [m for m in zf.namelist() if m.lower().endswith(".txt")]
            for m in txts:
                out_t = os.path.join(work, f"ev_{ev_files}.txt")
                _decode_stream_to_utf8(zf, m, out_t, encoding="latin-1")
                sql = _project_canonical_delimited(con, out_t, "|", ev_cols, {"source_archive": fn})
                ev_created, n = _append_sql_to_local(con, sql, ev_local, ev_created)
                os.remove(out_t)
                ev_files += 1
                print(f"  [{ev_name}] {fn}/{m}: +{n:,} rows")
        os.remove(zp)

    ev_rows = lance.dataset(ev_local).count_rows()
    print(f"[{ev_name}] total local rows={ev_rows:,}; building indexes...")
    _build_indexes_local(
        ev_local,
        ["mdr_report_key", "report_number", "pma_pmn_number", "manufacturer_name", "date_received"],
        ["event_type", "adverse_event_flag", "product_problem_flag", "report_source_code"],
    )
    _publish_full_swap(s3, ev_prefix, ev_local)
    v_ev = _verify_published(ev_uri, ev_rows, "mdr_report_key", so)
    summary[ev_name] = {**v_ev, "uri": ev_uri, "files": ev_files}
    print(f"[{ev_name}] VERIFIED OK: {v_ev}")
    _record_run("maude", "maude/mdrfoi", ev_uri, export_tag, ev_files, v_ev["rows"], v_ev["indices"],
                "success", None, ev_started, dt.datetime.now(dt.timezone.utc))
    shutil.rmtree(ev_local, ignore_errors=True)

    # ── 2. MAUDE Device Records (foidev / deviceYYYY) ──
    dv_name = "openfda_maude_devices"
    dv_uri = f"s3://{BUCKET}/active/{dv_name}/"
    dv_prefix = dv_uri.split(f"s3://{BUCKET}/", 1)[1]
    dv_local = os.path.join(work, f"{dv_name}_lance")
    dv_cols: list[tuple[str, list[str]]] = [
        ("mdr_report_key", ["mdr_report_key"]),
        ("device_event_key", ["device_event_key"]),
        ("implant_flag", ["implant_flag"]),
        ("date_removed_flag", ["date_removed_flag"]),
        ("device_sequence_no", ["device_sequence_no"]),
        ("date_received", ["date_received"]),
        ("brand_name", ["brand_name"]),
        ("generic_name", ["generic_name"]),
        ("manufacturer_d_name", ["manufacturer_d_name"]),
        ("manufacturer_d_city", ["manufacturer_d_city"]),
        ("manufacturer_d_state", ["manufacturer_d_state"]),
        ("manufacturer_d_country", ["manufacturer_d_country"]),
        ("model_number", ["model_number"]),
        ("catalog_number", ["catalog_number"]),
        ("lot_number", ["lot_number"]),
        ("other_id_number", ["other_id_number"]),
        ("device_operator", ["device_operator"]),
        ("device_report_product_code", ["device_report_product_code"]),
        ("device_age_text", ["device_age_text"]),
        ("device_evaluated_by_manufact", ["device_evaluated_by_manufact"]),
        ("combination_product_flag", ["combination_product_flag"]),
        ("udi_di", ["udi_di"]),
        ("udi_public", ["udi_public"]),
    ]
    dv_started = dt.datetime.now(dt.timezone.utc)
    dv_created = False
    dv_files = 0
    dev_candidates: list[list[str]] = [["foidevthru1997.zip"]]
    for yr in range(1998, 2026):
        dev_candidates.append([f"foidev{yr}.zip", f"device{yr}.zip"])
    dev_candidates.extend([["foidev.zip"], ["foidevAdd.zip"]])

    for group in dev_candidates:
        found = None
        zp = None
        for fn in group:
            cand_zp = os.path.join(work, fn)
            if _try_dl(fn, cand_zp):
                found, zp = fn, cand_zp
                break
        if not found or not zp:
            continue
        with zipfile.ZipFile(zp) as zf:
            txts = [m for m in zf.namelist() if m.lower().endswith(".txt")]
            for m in txts:
                out_t = os.path.join(work, f"dv_{dv_files}.txt")
                _decode_stream_to_utf8(zf, m, out_t, encoding="latin-1")
                sql = _project_canonical_delimited(con, out_t, "|", dv_cols, {"source_archive": found})
                dv_created, n = _append_sql_to_local(con, sql, dv_local, dv_created)
                os.remove(out_t)
                dv_files += 1
                print(f"  [{dv_name}] {found}/{m}: +{n:,} rows")
        os.remove(zp)

    con.close()
    dv_rows = lance.dataset(dv_local).count_rows()
    print(f"[{dv_name}] total local rows={dv_rows:,}; building indexes...")
    _build_indexes_local(
        dv_local,
        ["mdr_report_key", "device_report_product_code", "brand_name", "generic_name", "manufacturer_d_name", "udi_di"],
        ["implant_flag", "combination_product_flag"],
    )
    _publish_full_swap(s3, dv_prefix, dv_local)
    v_dv = _verify_published(dv_uri, dv_rows, "mdr_report_key", so)
    summary[dv_name] = {**v_dv, "uri": dv_uri, "files": dv_files}
    print(f"[{dv_name}] VERIFIED OK: {v_dv}")
    _record_run("maude", "maude/foidev", dv_uri, export_tag, dv_files, v_dv["rows"], v_dv["indices"],
                "success", None, dv_started, dt.datetime.now(dt.timezone.utc))

    shutil.rmtree(work, ignore_errors=True)
    out = {"status": "success", "feed": FEED, "phase": "maude", "datasets": summary}
    _post_callback(trigger_callback_url, out)
    return out


@app.function(
    secrets=[modal.Secret.from_name("r2-credentials"), modal.Secret.from_name("hqx-postgres")],
    timeout=60 * 180,
    memory=65536,
    cpu=16.0,
    ephemeral_disk=524288,
    retries=2,
)
def ingest_openfda_faers(trigger_callback_url: str | None = None) -> dict:
    """Ingest FDA CDER FAERS ASCII Quarterly Data Extracts from fis.fda.gov (zero openFDA 429s).

    Produces 5 clean relational Lance v2.1 datasets (~3.5 GB compressed vs 116.5 GB JSON):
      - s3://data-sink/active/openfda_faers_demo/
      - s3://data-sink/active/openfda_faers_drugs/
      - s3://data-sink/active/openfda_faers_reactions/
      - s3://data-sink/active/openfda_faers_outcomes/
      - s3://data-sink/active/openfda_faers_indications/
    """
    import datetime as dt
    import re
    import shutil
    import time
    import zipfile

    import duckdb
    import lance
    import requests

    FAERS_PAGE = "https://fis.fda.gov/extensions/FPD-QDE-FAERS/FPD-QDE-FAERS.html"
    work = os.path.join(SCRATCH_DIR, "faers_ascii")
    shutil.rmtree(work, ignore_errors=True)
    os.makedirs(work, exist_ok=True)
    spill = os.path.join(work, "spill")
    os.makedirs(spill, exist_ok=True)

    html = requests.get(FAERS_PAGE, headers={"User-Agent": USER_AGENT}, timeout=30).text
    raw_urls = re.findall(r"https://fis\.fda\.gov/content/Exports/faers_ascii_(\d{4}[qQ][1-4])\.zip", html)
    by_q: dict[str, str] = {}
    for q in raw_urls:
        qk = q.lower()
        if qk not in by_q:
            by_q[qk] = f"https://fis.fda.gov/content/Exports/faers_ascii_{q}.zip"
    quarters = sorted(by_q.items())
    print(f"[faers_ascii] discovered {len(quarters)} quarterly ZIPs: {quarters[0][0]} .. {quarters[-1][0]}")

    SPECS: dict[str, dict] = {
        "demo": {
            "name": "openfda_faers_demo", "probe": "primaryid",
            "cols": [
                ("primaryid", ["primaryid"]), ("caseid", ["caseid"]), ("caseversion", ["caseversion"]),
                ("i_f_code", ["i_f_code"]), ("event_dt", ["event_dt"]), ("mfr_dt", ["mfr_dt"]),
                ("init_fda_dt", ["init_fda_dt"]), ("fda_dt", ["fda_dt"]), ("rept_cod", ["rept_cod"]),
                ("auth_num", ["auth_num"]), ("mfr_num", ["mfr_num"]), ("mfr_sndr", ["mfr_sndr"]),
                ("lit_ref", ["lit_ref"]), ("age", ["age"]), ("age_cod", ["age_cod"]),
                ("age_grp", ["age_grp"]), ("sex", ["sex", "gndr_cod"]), ("e_sub", ["e_sub"]),
                ("wt", ["wt"]), ("wt_cod", ["wt_cod"]), ("rept_dt", ["rept_dt"]),
                ("to_mfr", ["to_mfr"]), ("occp_cod", ["occp_cod"]),
                ("reporter_country", ["reporter_country"]), ("occr_country", ["occr_country"]),
            ],
            "btree": ["primaryid", "caseid", "fda_dt", "mfr_sndr"],
            "bitmap": ["faers_quarter", "sex", "occr_country", "rept_cod", "occp_cod"],
        },
        "drug": {
            "name": "openfda_faers_drugs", "probe": "primaryid",
            "cols": [
                ("primaryid", ["primaryid"]), ("caseid", ["caseid"]), ("drug_seq", ["drug_seq"]),
                ("role_cod", ["role_cod"]), ("drugname", ["drugname"]), ("prod_ai", ["prod_ai"]),
                ("val_vbm", ["val_vbm"]), ("route", ["route"]), ("dose_vbm", ["dose_vbm"]),
                ("cum_dose_chr", ["cum_dose_chr"]), ("cum_dose_unit", ["cum_dose_unit"]),
                ("dechal", ["dechal"]), ("rechal", ["rechal"]), ("lot_nbr", ["lot_nbr"]),
                ("exp_dt", ["exp_dt"]), ("nda_num", ["nda_num"]), ("dose_amt", ["dose_amt"]),
                ("dose_unit", ["dose_unit"]), ("dose_form", ["dose_form"]), ("dose_freq", ["dose_freq"]),
            ],
            "btree": ["primaryid", "caseid", "drugname", "prod_ai", "nda_num"],
            "bitmap": ["role_cod", "faers_quarter"],
        },
        "reac": {
            "name": "openfda_faers_reactions", "probe": "primaryid",
            "cols": [
                ("primaryid", ["primaryid"]), ("caseid", ["caseid"]),
                ("pt", ["pt"]), ("drug_rec_act", ["drug_rec_act"]),
            ],
            "btree": ["primaryid", "caseid", "pt"],
            "bitmap": ["faers_quarter"],
        },
        "outc": {
            "name": "openfda_faers_outcomes", "probe": "primaryid",
            "cols": [
                ("primaryid", ["primaryid"]), ("caseid", ["caseid"]),
                ("outc_code", ["outc_code"]),
            ],
            "btree": ["primaryid", "caseid"],
            "bitmap": ["outc_code", "faers_quarter"],
        },
        "indi": {
            "name": "openfda_faers_indications", "probe": "primaryid",
            "cols": [
                ("primaryid", ["primaryid"]), ("caseid", ["caseid"]),
                ("indi_drug_seq", ["indi_drug_seq"]), ("indi_pt", ["indi_pt"]),
            ],
            "btree": ["primaryid", "caseid", "indi_pt"],
            "bitmap": ["faers_quarter"],
        },
    }

    created: dict[str, bool] = {k: False for k in SPECS}
    local_dirs: dict[str, str] = {k: os.path.join(work, f"{v['name']}_lance") for k, v in SPECS.items()}
    s3 = _s3_client()
    so = _r2_storage_options()
    export_tag = quarters[-1][0] if quarters else dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%d")

    con = duckdb.connect(":memory:")
    con.execute("PRAGMA threads=16;")
    con.execute("SET enable_progress_bar=false;")
    con.execute("SET memory_limit='44GB';")
    con.execute("SET preserve_insertion_order=false;")
    con.execute(f"SET temp_directory='{spill}';")

    for qi, (qk, url) in enumerate(quarters, start=1):
        zp = os.path.join(work, f"faers_{qk}.zip")
        _download_file(url, zp, attempts=6, min_interval_s=1.0)
        counts = {}
        with zipfile.ZipFile(zp) as zf:
            members = zf.namelist()
            for key, spec in SPECS.items():
                matched = [m for m in members if os.path.basename(m).lower().startswith(key) and m.lower().endswith(".txt")]
                if not matched:
                    continue
                out_t = os.path.join(work, f"{key}_{qk}.txt")
                _decode_stream_to_utf8(zf, matched[0], out_t, encoding="utf-8")
                sql = _project_canonical_delimited(con, out_t, "$", spec["cols"], {"faers_quarter": qk})
                created[key], n = _append_sql_to_local(con, sql, local_dirs[key], created[key])
                os.remove(out_t)
                counts[key] = n
        os.remove(zp)
        print(f"  [faers {qi}/{len(quarters)} {qk}] {counts}")
        time.sleep(0.5)

    con.close()
    summary: dict[str, dict] = {}
    for key, spec in SPECS.items():
        t0 = dt.datetime.now(dt.timezone.utc)
        name = spec["name"]
        uri = f"s3://{BUCKET}/active/{name}/"
        prefix = uri.split(f"s3://{BUCKET}/", 1)[1]
        ldir = local_dirs[key]
        rows = lance.dataset(ldir).count_rows()
        print(f"[{name}] total local rows={rows:,}; building indexes...")
        _build_indexes_local(ldir, spec["btree"], spec["bitmap"])
        _publish_full_swap(s3, prefix, ldir)
        v = _verify_published(uri, rows, spec["probe"], so)
        summary[name] = {**v, "uri": uri, "quarters": len(quarters)}
        print(f"[{name}] VERIFIED OK: {v}")
        _record_run("faers", f"faers_ascii/{key}", uri, export_tag, len(quarters), v["rows"], v["indices"],
                    "success", None, t0, dt.datetime.now(dt.timezone.utc))
        shutil.rmtree(ldir, ignore_errors=True)

    shutil.rmtree(work, ignore_errors=True)
    out = {"status": "success", "feed": FEED, "phase": "faers", "datasets": summary}
    _post_callback(trigger_callback_url, out)
    return out
