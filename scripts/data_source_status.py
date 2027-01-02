#!/usr/bin/env python3
"""Canonical Data Source Governance & Freshness Registry CLI.

Single source of truth for every primary data source in `s3://data-sink/`:
  1. When it was last ingested (`last_ingested_at` + `last_data_watermark`)
  2. When it was last supposed to be ingested (`last_expected_at` / `next_expected_at`)
  3. Whether ingestion is enabled or disabled by operator decision (`is_enabled` + `status_reason`)

Storage:
  - HQX Postgres: `ops.data_source_registry` (authoritative control table)
  - Cloudflare R2: `s3://data-sink/active/data_source_registry/` (Lance v2.1 mirror)

Usage:
  doppler run -p core-x -c prd -- .venv/bin/python scripts/data_source_status.py
  doppler run -p core-x -c prd -- .venv/bin/python scripts/data_source_status.py --sync
  doppler run -p core-x -c prd -- .venv/bin/python scripts/data_source_status.py --filter overdue
  doppler run -p core-x -c prd -- .venv/bin/python scripts/data_source_status.py --filter disabled
  doppler run -p core-x -c prd -- .venv/bin/python scripts/data_source_status.py --markdown
  doppler run -p core-x -c prd -- .venv/bin/python scripts/data_source_status.py --disable uspto_trademarks --reason "intentionally skipped"
  doppler run -p core-x -c prd -- .venv/bin/python scripts/data_source_status.py --enable sba_7a
"""

from __future__ import annotations

import argparse
import json
import os
import re
import shutil
import tempfile
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any

REGISTRY_URI = "s3://data-sink/active/data_source_registry/"
REGISTRY_PREFIX = "active/data_source_registry"
BUCKET = "data-sink"

DDL = """
CREATE SCHEMA IF NOT EXISTS ops;
CREATE TABLE IF NOT EXISTS ops.data_source_registry (
    source_id           TEXT PRIMARY KEY,
    display_name        TEXT NOT NULL,
    domain              TEXT NOT NULL,
    is_enabled          BOOLEAN NOT NULL DEFAULT TRUE,
    status_reason       TEXT NOT NULL,
    toggled_by          TEXT NOT NULL DEFAULT 'operator',
    toggled_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    acquisition_mode    TEXT NOT NULL,
    expected_cadence    TEXT NOT NULL,
    cadence_hours       INTEGER,
    cron_expr           TEXT,
    trigger_task_id     TEXT,
    compute_target      TEXT,
    ops_ledger_table    TEXT,
    ops_ledger_where    TEXT,
    r2_uris             TEXT[] NOT NULL DEFAULT '{}',
    upstream_url        TEXT,
    last_ingested_at    TIMESTAMPTZ,
    last_data_watermark TEXT,
    last_run_status     TEXT,
    last_expected_at    TIMESTAMPTZ,
    next_expected_at    TIMESTAMPTZ,
    freshness_state     TEXT NOT NULL DEFAULT 'UNKNOWN',
    notes               TEXT,
    synced_at           TIMESTAMPTZ NOT NULL DEFAULT now()
);
"""


@dataclass(frozen=True)
class SourceDef:
    source_id: str
    display_name: str
    domain: str
    default_enabled: bool
    default_reason: str
    acquisition_mode: str  # self_download | hybrid_staged | manual_landing | metered_api | static_complete
    expected_cadence: str  # daily | weekly | monthly | quarterly | semi_annual | annual | static | none
    cadence_hours: int | None
    cron_expr: str | None
    trigger_task_id: str | None
    compute_target: str | None
    ops_ledger_table: str | None
    ops_ledger_where: str | None
    r2_uris: tuple[str, ...]
    upstream_url: str | None
    notes: str = ""


# Canonical primary data sources (+ explicit exclusion sentinels)
SOURCES: tuple[SourceDef, ...] = (
    # --- GovCon / Federal ---
    SourceDef(
        "dibbs_rfq_daily", "DIBBS RFQ Daily Capture", "govcon", True, "active primary federal source",
        "self_download", "daily", 30, "0 16 * * *", "dibbs-rfq-daily-capture",
        "dibbs-pipelines::capture_rfq_daily", "dibbs_rfq_daily_r2_ingest_runs", "stream IN ('index','solicitation_zip','batch_quote_zip')",
        ("s3://data-sink/raw/dibbs_rfq_daily/",),
        "https://www.dibbs.bsm.dla.mil/RFQ/", "Regex fix (SP470527T0001) deployed 2026-12-19; DLA portal on Saturday maintenance — Sunday 16:00 UTC cron active.",
    ),
    SourceDef(
        "dibbs_rfq_parsed", "DIBBS RFQ Parsed PDFs", "govcon", True, "active primary federal source",
        "self_download", "daily", 30, "45 16 * * *", "dibbs-parse-rfq-daily",
        "dibbs-pdf-parser::backfill_all_days", "dibbs_pdf_parse_runs", None,
        ("s3://data-sink/active/dibbs_solicitation_items/", "s3://data-sink/active/dibbs_approved_makers/", "s3://data-sink/active/dibbs_procurement_history/"),
        "https://www.dibbs.bsm.dla.mil/RFQ/", "Parsed line items, approved makers, procurement history.",
    ),
    SourceDef(
        "dibbs_rfp_daily", "DIBBS RFP Daily Capture", "govcon", True, "active primary federal source",
        "self_download", "daily", 30, "15 16 * * *", "dibbs-rfp-daily-capture",
        "dibbs-rfp-pipelines::capture_rfp_daily", "dibbs_rfp_daily_r2_ingest_runs", None,
        ("s3://data-sink/raw/dibbs_rfp_daily/",),
        "https://www.dibbs.bsm.dla.mil/Rfp/", "13-char PIID guard (27T) deployed 2026-12-19; DLA portal on Saturday maintenance — Sunday 16:15 UTC cron active.",
    ),
    SourceDef(
        "dibbs_awards_daily", "DIBBS Awards Daily Capture", "govcon", True, "active primary federal source",
        "self_download", "daily", 30, "30 16 * * *", "dibbs-awards-daily-capture",
        "dibbs-awards-pipelines::capture_awards_daily", "dibbs_awards_daily_r2_ingest_runs", None,
        ("s3://data-sink/raw/dibbs_awards_daily/",),
        "https://www.dibbs.bsm.dla.mil/Awards/", "Raw DLA Awards HTML + PDFs.",
    ),
    SourceDef(
        "sam_opps_active", "SAM.gov Active Contract Opps", "govcon", True, "active primary federal source",
        "self_download", "daily", 36, "0 12 * * *", "sam-opps-bulk-dispatcher",
        "sam-gov-pipelines::ingest_sam_opps_bulk", "sam_opps_canonical_runs", None,
        ("s3://data-sink/sam-gov-opps/active/",),
        "https://sam.gov/api/prod/fileextractservices/v1/api/download/Contract%20Opportunities/datagov/ContractOpportunitiesFullCSV.csv?privacy=Public",
        "Keyless public ContractOpportunitiesFullCSV active snapshot.",
    ),
    SourceDef(
        "sam_opps_archived", "SAM.gov Archived Opps Delta", "govcon", True, "active primary federal source",
        "self_download", "monthly", 744, None, None,
        "local:pipelines/sam_gov/sam_opps_archived_delta.py", "sam_opps_archived_runs", None,
        ("s3://data-sink/sam-gov-opps/archived/", "s3://data-sink/active/sam_opps_raw_fy26_fy27/"),
        "https://s3.amazonaws.com/falextracts/Contract%20Opportunities/Archived%20Data/",
        "FY2026/FY2027 archived opportunities delta append (local CLI).",
    ),
    SourceDef(
        "sam_entity_registrations", "SAM.gov Entity Registrations V2", "govcon", True, "active primary federal source",
        "self_download", "monthly", 840, "0 13 8 * *", "sam-entity-registrations-monthly",
        "sam-gov-entity-pipelines::run_backfill", "sam_entity_registration_runs", None,
        ("s3://data-sink/active/entity_registrations/",),
        "https://sam.gov/api/prod/fileextractservices/v1/api/listfiles?domain=Entity%20Registration/Public%20V2&privacy=Public",
        "Keyless public monthly V2 ZIP auto-synced into landing/ and rebuilt into Lance.",
    ),
    SourceDef(
        "usaspending_prime_txn_fresh", "USAspending Fresh Prime Contract Txns", "govcon", True, "active primary federal source",
        "self_download", "daily", 48, "30 8 * * *", "usaspending-api-fresh-schedule",
        "usaspending-api-fresh::run_daily", "usaspending_api_fresh_runs", None,
        ("s3://data-sink/active/usaspending_api_fresh/contract_prime_txn/",),
        "https://api.usaspending.gov/api/v2/bulk_download/awards/",
        "Daily overlapping 7-day window; weekly compaction Sunday 09:00 UTC.",
    ),
    SourceDef(
        "usaspending_subaward_fresh", "USAspending Fresh Subawards", "govcon", True, "active primary federal source",
        "self_download", "weekly", 240, None, None,
        "local:pipelines/usaspending/usaspending_api_subaward_fresh.py", "usaspending_api_subaward_fresh_runs", None,
        ("s3://data-sink/active/usaspending_api_fresh/contract_subaward/",),
        "https://api.usaspending.gov/api/v2/bulk_download/awards/",
        "Local CLI bulk_download procurement subawards with recursive zombie splitting.",
    ),
    SourceDef(
        "usaspending_award_fresh", "USAspending Fresh Prime Award Summaries", "govcon", True, "active primary federal source",
        "self_download", "weekly", 240, None, None,
        "usaspending-api-award-fresh::run_daily", "usaspending_api_award_fresh_runs", None,
        ("s3://data-sink/active/usaspending_api_fresh/contract_prime_award/",),
        "https://api.usaspending.gov/api/v2/download/awards/",
        "1-day chunked OpenSearch-safe download/awards stream.",
    ),
    SourceDef(
        "usaspending_archive_monthly", "USAspending Monthly Contract Archives", "govcon", True, "active primary federal source",
        "hybrid_staged", "monthly", 840, None, None,
        "local:pipelines/usaspending/usaspending_archive.py", "usaspending_archive_runs", None,
        ("s3://data-sink/active/usaspending_archive_full/", "s3://data-sink/active/usaspending_archive_delta/"),
        "https://files.usaspending.gov/award_data_archive/",
        "Immutable monthly Full & Delta ZIPs staged to landing/usaspending/.",
    ),
    SourceDef(
        "gsa_iolp_buildings", "GSA IOLP Federal Buildings", "govcon", True, "active primary federal source",
        "self_download", "monthly", 840, None, None,
        "local:pipelines/serving/ingest_gsa_iolp_buildings.py", "gsa_iolp_runs", "dataset = 'buildings'",
        ("s3://data-sink/active/gsa_buildings_lance/",),
        "https://services1.arcgis.com/eBupDfPlEJK3mdAm/arcgis/rest/services/IOLP_NEW/FeatureServer/0/query",
        "Public ArcGIS FeatureServer REST API.",
    ),
    SourceDef(
        "gsa_iolp_leases", "GSA IOLP Federal Leases", "govcon", True, "active primary federal source",
        "self_download", "monthly", 840, None, None,
        "local:pipelines/serving/ingest_gsa_leases_lance.py", "gsa_iolp_runs", "dataset = 'leases'",
        ("s3://data-sink/active/gsa_leases_lance/",),
        "https://services1.arcgis.com/eBupDfPlEJK3mdAm/arcgis/rest/services/IOLP_NEW/FeatureServer/1/query",
        "Public ArcGIS FeatureServer REST API.",
    ),
    SourceDef(
        "omb_apportionment", "OMB SF-132 Public Apportionments", "govcon", True, "active primary federal source",
        "self_download", "monthly", 840, None, None,
        "local:pipelines/reference/omb_apportionment_ingest.py", "omb_apportionment_ingest_runs", None,
        ("s3://data-sink/active/omb_apportionment_files/", "s3://data-sink/active/omb_apportionment_lines/", "s3://data-sink/active/omb_apportionment_footnotes/"),
        "https://apportionment-public.max.gov/",
        "Incremental checkpointed crawl of SF-132 JSON apportionments.",
    ),
    # --- SBA & Credit ---
    SourceDef(
        "sba_7a", "SBA 7(a) Loan FOIA", "sba_credit", True, "active primary SBA source",
        "self_download", "quarterly", 2400, "0 14 5 2,5,8,11 *", "sba-foia-quarterly",
        "sba-7a-504::ingest_sba_program", "sba_foia_runs", "UPPER(program) = '7A'",
        ("s3://data-sink/active/sba_7a/",),
        "https://data.sba.gov/data.json",
        "Dynamic DKAN/DCAT discovery (auto-extracts latest asof_YYMMDD stamp).",
    ),
    SourceDef(
        "sba_504", "SBA 504 Loan FOIA", "sba_credit", True, "active primary SBA source",
        "self_download", "quarterly", 2400, "0 14 5 2,5,8,11 *", "sba-foia-quarterly",
        "sba-7a-504::ingest_sba_program", "sba_foia_runs", "program = '504'",
        ("s3://data-sink/active/sba_504/",),
        "https://data.sba.gov/data.json",
        "Dynamic DKAN/DCAT discovery (auto-extracts latest asof_YYMMDD stamp).",
    ),
    SourceDef(
        "sba_dsbs", "SBA DSBS Certified Firms", "sba_credit", True, "active primary SBA source",
        "self_download", "monthly", 840, None, None,
        "local:pipelines/sba_dsbs/dsbs_ingest.py", "sba_dsbs_runs", None,
        ("s3://data-sink/active/sba_dsbs_certified_firms/", "s3://data-sink/active/sba_dsbs_raw/"),
        "https://search.certifications.sba.gov/_api/v2/search",
        "Runs locally (residential egress avoids datacenter 503s).",
    ),
    SourceDef(
        "sbir_awards", "SBIR / STTR Awards", "sba_credit", True, "active primary SBA source",
        "hybrid_staged", "quarterly", 2400, None, None,
        "local:pipelines/sbir/ingest.py", "sbir_awards_runs", None,
        ("s3://data-sink/active/sbir_awards/",),
        "https://data.www.sbir.gov/awarddatapublic/award_data.csv",
        "2026-12-19 upstream CSV is older/smaller (2026-01-01, 367MB) than landed 2026-06 snapshot (394MB).",
    ),
    SourceDef(
        "sba_ppp", "SBA PPP Loans (Closed Program)", "sba_credit", False, "program closed — final 2024-09-30 FOIA release ingested",
        "static_complete", "static", None, None, None,
        "sba-ppp-pipelines::ingest_ppp_extract", "ppp_loan_runs", None,
        ("s3://data-sink/active/ppp/",),
        "https://data.sba.gov/data.json",
        "Historical closed program; no further releases expected.",
    ),
    # --- Healthcare ---
    SourceDef(
        "nppes_monthly", "CMS NPPES NPI Registry", "healthcare", True, "active primary healthcare source",
        "self_download", "monthly", 840, "0 12 15 * *", "nppes-monthly",
        "nppes-pipelines::ingest_nppes", "nppes_runs", None,
        ("s3://data-sink/active/nppes/",),
        "https://download.cms.gov/nppes/NPI_Files.html",
        "Monthly full dissemination ZIP archived to landing/nppes/ + materialized.",
    ),
    SourceDef(
        "nucc_taxonomy_ref", "NUCC Health Care Provider Taxonomy", "healthcare", True, "active primary healthcare reference",
        "self_download", "semi_annual", 4600, None, None,
        "nppes-taxonomy-ref::ingest", "nppes_taxonomy_ref_runs", None,
        ("s3://data-sink/active/nppes_taxonomy_ref/",),
        "https://nucc.org/images/stories/CSV/nucc_taxonomy_261.csv",
        "Published ~2x/year (Jan/Jul); v26.1 live 2026-07-20.",
    ),
    SourceDef(
        "cms_pecos_enrollment", "CMS PECOS Provider Enrollment", "healthcare", True, "active primary healthcare source",
        "hybrid_staged", "quarterly", 2400, None, None,
        "cms-medicare-pipelines::ingest_dataset", "cms_medicare_runs", "dataset LIKE 'cms_provider_enrollment%'",
        ("s3://data-sink/active/cms_provider_enrollment/", "s3://data-sink/active/cms_provider_enrollment_reassignment/", "s3://data-sink/active/cms_provider_enrollment_practice/", "s3://data-sink/active/cms_provider_enrollment_specialty/", "s3://data-sink/active/cms_provider_enrollment_npi/"),
        "https://data.cms.gov/data.json",
        "Quarterly PPEF snapshots staged to landing/cms/medicare-datasets/.",
    ),
    SourceDef(
        "cms_dme_pos", "CMS DMEPOS Utilization", "healthcare", True, "active primary healthcare source",
        "hybrid_staged", "annual", 9200, None, None,
        "cms-medicare-pipelines::ingest_dataset", "cms_medicare_runs", "dataset LIKE 'cms_dme_%'",
        ("s3://data-sink/active/cms_dme_supplier/", "s3://data-sink/active/cms_dme_supplier_service/", "s3://data-sink/active/cms_dme_referring_provider/", "s3://data-sink/active/cms_dme_geography_service/"),
        "https://data.cms.gov/data.json",
        "Annual Medicare DMEPOS release (DY24 published 2026-07).",
    ),
    SourceDef(
        "cms_partd_provider", "CMS Part D Prescribers by Provider", "healthcare", True, "active primary healthcare source",
        "hybrid_staged", "annual", 9200, None, None,
        "cms-medicare-pipelines::ingest_dataset", "cms_medicare_runs", "dataset = 'cms_partd_provider'",
        ("s3://data-sink/active/cms_partd_provider/",),
        "https://data.cms.gov/data.json",
        "Annual Part D prescribers by provider (DY21-DY24 refreshed 2026-08).",
    ),
    SourceDef(
        "cms_open_payments", "CMS Open Payments", "healthcare", True, "active primary healthcare source",
        "self_download", "semi_annual", 4600, "0 6 1 2,7 *", "cms-open-payments-refresh",
        "cms-open-payments-pipelines::refresh_all", "cms_open_payments_runs", None,
        ("s3://data-sink/active/cms_general_payments/", "s3://data-sink/active/cms_research_payments/", "s3://data-sink/active/cms_ownership/"),
        "https://openpaymentsdata.cms.gov/api/1/metastore/schemas/dataset/items",
        "General, Research, and Ownership payment files.",
    ),
    SourceDef(
        "clinicaltrials_gov", "ClinicalTrials.gov", "healthcare", True, "owned by parallel clinical ingest workstream",
        "self_download", "daily", 48, None, None,
        "clinicaltrials", "clinicaltrials_runs", None,
        ("s3://data-sink/active/clinicaltrials/",),
        "https://clinicaltrials.gov/api/v2/studies",
        "Read-only registry entry (code owned by feat/clinical-openfda-nih-ingest).",
    ),
    SourceDef(
        "openfda", "openFDA", "healthcare", True, "owned by parallel clinical ingest workstream",
        "self_download", "weekly", 240, None, None,
        "openfda", "openfda_runs", None,
        ("s3://data-sink/active/openfda/",),
        "https://api.fda.gov/download.json",
        "Read-only registry entry (code owned by feat/clinical-openfda-nih-ingest).",
    ),
    SourceDef(
        "nih_reporter", "NIH RePORTER", "healthcare", True, "owned by parallel clinical ingest workstream",
        "self_download", "weekly", 240, None, None,
        "nih_reporter", "nih_reporter_runs", None,
        ("s3://data-sink/active/nih_reporter/",),
        "https://api.reporter.nih.gov/v2/projects/search",
        "Read-only registry entry (code owned by feat/clinical-openfda-nih-ingest).",
    ),
    # --- Entity / Geo ---
    SourceDef(
        "gleif_golden_copy", "GLEIF Golden Copy (L1 + L2)", "entity_geo", True, "active primary entity source",
        "self_download", "daily", 36, "0 6 * * *", "gleif-daily",
        "gleif-pipelines::ingest_gleif", "gleif_runs", None,
        ("s3://data-sink/active/gleif_l1_entities/", "s3://data-sink/active/gleif_l2_relationships/"),
        "https://goldencopy.gleif.org/api/v2/golden-copies/publishes",
        "Global LEI entities (L1) and parent/child relationships (L2).",
    ),
    SourceDef(
        "overture_places", "Overture Maps US Places", "entity_geo", True, "active primary geo source",
        "self_download", "monthly", 840, "0 6 20 * *", "overture-places-ingest",
        "overture-maps-pipelines::ingest_overture_places", "overture_places_runs", None,
        ("s3://data-sink/active/overture_places/",),
        "s3://overturemaps-us-west-2/release/",
        "Monthly global places filtered to US (country='US').",
    ),
    # --- Regulatory / Labor / Environment ---
    SourceDef(
        "osha_daily_triggers", "OSHA Severe Violations Sniper", "regulatory_labor", True, "active primary regulatory source",
        "self_download", "daily", 36, "0 13 * * *", "osha-sniper-dispatcher",
        "osha-pipelines::osha_sniper", "osha_sniper_runs", None,
        ("s3://data-sink/active/osha_daily_triggers/",),
        "https://apiprod.dol.gov/v4/get/OSHA/violation/csv",
        "DOL Open Data v4 API (quota-guarded daily merge).",
    ),
    SourceDef(
        "fmcsa_bulk", "FMCSA Motor Carrier Bulk Feeds (Daily)", "regulatory_labor", True, "active primary regulatory source",
        "self_download", "daily", 48, "0 15 * * *", "fmcsa-daily",
        "fmcsa-pipelines::ingest_fmcsa_feed_xl", "fmcsa_feed_runs",
        "feed IN ('carrier','census','auth_hist','revocation','insurance','boc3','oos','act_pend_insur','rej_insur','crash','inspections','inspection_units','inspection_violations','inspection_citations')",
        (
            "s3://data-sink/active/fmcsa/census/",
            "s3://data-sink/active/fmcsa/carrier/",
            "s3://data-sink/active/fmcsa/auth_hist/",
            "s3://data-sink/active/fmcsa/revocation/",
            "s3://data-sink/active/fmcsa/insurance/",
            "s3://data-sink/active/fmcsa/boc3/",
            "s3://data-sink/active/fmcsa/oos/",
            "s3://data-sink/active/fmcsa/act_pend_insur/",
            "s3://data-sink/active/fmcsa/rej_insur/",
            "s3://data-sink/active/fmcsa/crash/",
            "s3://data-sink/active/fmcsa/inspections/",
            "s3://data-sink/active/fmcsa/inspection_units/",
            "s3://data-sink/active/fmcsa/inspection_violations/",
            "s3://data-sink/active/fmcsa/inspection_citations/",
        ),
        "https://data.transportation.gov/",
        "14 DOT SODA tabular feeds (7 Phase-1 + 7 Phase-2 incl. active/pending & rejected insurance, crashes, inspections, units/VINs, violations, citations).",
    ),
    SourceDef(
        "fmcsa_sms_monthly", "FMCSA SMS Safety & BASIC Feeds (Monthly)", "regulatory_labor", True, "active primary regulatory source",
        "self_download", "monthly", 840, "0 16 6 * *", "fmcsa-monthly",
        "fmcsa-pipelines::ingest_fmcsa_feed_xl", "fmcsa_feed_runs",
        "feed IN ('sms_crash','sms_inspection','sms_violation','sms_ab_passprop','sms_c_passprop')",
        (
            "s3://data-sink/active/fmcsa/sms_crash/",
            "s3://data-sink/active/fmcsa/sms_inspection/",
            "s3://data-sink/active/fmcsa/sms_violation/",
            "s3://data-sink/active/fmcsa/sms_ab_passprop/",
            "s3://data-sink/active/fmcsa/sms_c_passprop/",
        ),
        "https://data.transportation.gov/",
        "5 monthly SMS SODA feeds: crashes, inspections, violations, AB/C PassProperty scores.",
    ),
    SourceDef(
        "epa_multimedia", "EPA ECHO / FRS Multi-Media", "regulatory_labor", True, "active primary regulatory source",
        "hybrid_staged", "monthly", 840, None, None,
        "epa-pipelines::run_epa_ingest", "epa_ingest_runs", None,
        ("s3://data-sink/active/epa_echo_exporter/", "s3://data-sink/active/epa_frs/"),
        "https://echo.epa.gov/files/echodownloads/",
        "Staged ZIPs under landing/epa/; skip_bridge=True omits derived SoS bridge.",
    ),
    SourceDef(
        "msha_bulk", "MSHA Mine Safety Bulk", "regulatory_labor", True, "active primary regulatory source",
        "hybrid_staged", "monthly", 840, None, None,
        "msha-pipelines::ingest_msha", "msha_ingest_runs", None,
        ("s3://data-sink/active/msha_mines/", "s3://data-sink/active/msha_corporate_history/", "s3://data-sink/active/msha_enforcement_ledger/"),
        "https://arlweb.msha.gov/OpenGovernmentData/DataSets/",
        "Staged ZIPs under landing/msha/.",
    ),
    SourceDef(
        "dol_form5500", "DOL Form 5500 Benefits Filings", "regulatory_labor", True, "active primary regulatory source",
        "self_download", "monthly", 840, None, None,
        "local:pipelines/form5500/ingest_form5500.py", "form5500_runs", None,
        ("s3://data-sink/active/form5500_main/", "s3://data-sink/active/form5500_sf/"),
        "https://askebsa.dol.gov/FOIA%20Files/2025/Latest/",
        "11 EFAST2 tables; --sync-upstream pulls updated Latest ZIPs from askebsa.dol.gov.",
    ),
    SourceDef(
        "jsearch_capture_roles", "JSearch Capture Roles", "regulatory_labor", True, "active metered job-signals source",
        "metered_api", "daily", 36, "0 13 * * *", "jsearch-capture-roles-daily",
        "jsearch-capture-roles::harvest_capture_roles", "jsearch_capture_runs", None,
        ("s3://data-sink/active/jsearch_capture_roles/",),
        "https://api.openwebninja.com/jsearch/search-v2",
        "Metered OpenWebNinja JSearch API.",
    ),
    # --- Financial / Political / Legal ---
    SourceDef(
        "hmda_lar_panels", "HMDA Mortgage LAR & Panels", "financial", True, "active primary financial source",
        "self_download", "annual", 9200, None, None,
        "hmda-pipelines::ingest_lar_year", "hmda_runs", None,
        ("s3://data-sink/active/hmda_lar/", "s3://data-sink/active/hmda_panels/"),
        "https://files.ffiec.cfpb.gov/static-data/snapshot/",
        "Official annual Snapshot CSV ZIPs (2025 snapshot published 2026-06).",
    ),
    SourceDef(
        "fec_individual_contributions", "FEC Individual Contributions", "financial", True, "active primary political-finance source",
        "self_download", "monthly", 840, None, None,
        "fec-contributions::ingest_indiv_cycle", "fec_indiv_runs", None,
        ("s3://data-sink/active/fec_individual_contributions/",),
        "https://www.fec.gov/files/bulk-downloads/2026/indiv26.zip",
        "Current cycle indiv26.zip appended with employer_norm/name_norm.",
    ),
    SourceDef(
        "nmls_rosters", "NMLS Mortgage Licensing Rosters", "financial", True, "active primary financial source",
        "self_download", "quarterly", 2400, None, None,
        "nmls-pipelines::acquire_rosters", "nmls_runs", None,
        ("s3://data-sink/active/nmls_company_roster/",),
        "https://mortgage.nationwidelicensingsystem.org/about/SitePages/Reports.aspx",
        "Playwright SharePoint discovery + 7 nmls_* targets. Fallback ZIP URL rotated (HTTP 404 on 2026-12-19).",
    ),
    SourceDef(
        "epiq_bankruptcy", "Epiq Corporate Bankruptcy", "financial", True, "active primary legal/financial source",
        "self_download", "monthly", 840, None, None,
        "epiq-pipelines::harvest_cases", "epiq_runs", None,
        ("s3://data-sink/active/epiq_cases/", "s3://data-sink/active/epiq_claims/", "s3://data-sink/active/epiq_dockets/"),
        "https://dm.epiq11.com/api/search/getcases",
        "Public JSON API harvest (cases, claims, dockets). Upstream returning HTTP 403 WAF on 2026-12-19.",
    ),
    SourceDef(
        "fdic_bankfind", "FDIC BankFind API Financials & Call Reports", "financial", True, "active primary financial source",
        "self_download", "quarterly", 2400, "0 7 25 2,5,8,11 *", "banking-call-reports-quarterly",
        "banking-call-reports-pipelines::ingest_fdic_api", "fdic_runs", None,
        (
            "s3://data-sink/active/fdic_institutions/",
            "s3://data-sink/active/fdic_financial/",
            "s3://data-sink/active/fdic_locations/",
            "s3://data-sink/active/fdic_sod/",
            "s3://data-sink/active/fdic_structure_changes/",
            "s3://data-sink/active/fdic_failures/",
        ),
        "https://banks.data.fdic.gov/api/",
        "Automated quarterly pull via banks.data.fdic.gov REST API (institutions, Call Report financials 2023+, branches, SOD, history, failures).",
    ),
    SourceDef(
        "ncua_credit_unions", "NCUA Credit Unions & Call Reports", "financial", True, "active primary financial source",
        "self_download", "quarterly", 2400, "0 7 25 2,5,8,11 *", "banking-call-reports-quarterly",
        "banking-call-reports-pipelines::ingest_ncua_bulk", "ncua_runs", None,
        (
            "s3://data-sink/active/ncua_credit_unions/",
            "s3://data-sink/active/ncua_call_report_financials/",
            "s3://data-sink/active/ncua_account_descriptions/",
        ),
        "https://ncua.gov/analysis/credit-union-corporate-call-report-data/quarterly-data",
        "Automated quarterly ZIP scrape (FOICU roster + FS220/FS220A financials + account descriptions).",
    ),
    # --- Macro / Workforce Reference ---
    SourceDef(
        "census_bds", "Census BDS Firm Dynamics", "macro_reference", True, "active macro reference source",
        "self_download", "annual", 9200, None, None,
        "local:pipelines/reference/industry_cost_structure_ingest.py", "industry_cost_structure_runs", "dataset LIKE '%bds%'",
        ("s3://data-sink/active/census_bds_firm_dynamics/",),
        "https://www2.census.gov/programs-surveys/bds/tables/time-series/2023/",
        "Modal bds-gap-fetch helper handles WAF-blocked vcn files.",
    ),
    SourceDef(
        "industry_cost_structure", "BEA / IRS SOI / ACES / QCEW Cost Structure", "macro_reference", True, "active macro reference source",
        "self_download", "annual", 9200, None, None,
        "local:pipelines/reference/industry_cost_structure_ingest.py", "industry_cost_structure_runs", None,
        ("s3://data-sink/active/bea_bls_klems/", "s3://data-sink/active/irs_soi_corp_industry/", "s3://data-sink/active/bls_qcew_annual/"),
        "https://www.bea.gov/",
        "Annual macroeconomic & tax-return industry benchmark tables.",
    ),
    SourceDef(
        "census_abs", "Census Annual Business Survey (ABS)", "macro_reference", True, "active primary federal survey",
        "self_download", "annual", 9200, "0 7 15 11 *", "census-abs-nesd-annual",
        "census-abs-pipelines::ingest_census_abs", "census_abs_runs", "dataset = 'census_abs_owner_characteristics'",
        (
            "s3://data-sink/active/census_abs_owner_characteristics/",
            "s3://data-sink/active/census_abs_company_summary/",
            "s3://data-sink/active/census_abs_business_characteristics/",
        ),
        "https://www2.census.gov/programs-surveys/abs/data/2024/",
        "Bulk pipe-delimited ABS archives (employer demographics, owner age brackets, receipts, payroll) normalized to naics_2022 + FIPS/CBSA.",
    ),
    SourceDef(
        "census_nesd", "Census Nonemployer Statistics by Demographics (NES-D)", "macro_reference", True, "active primary federal survey",
        "self_download", "annual", 9200, "0 7 15 11 *", "census-abs-nesd-annual",
        "census-abs-pipelines::ingest_census_nesd", "census_abs_runs", "dataset = 'census_nesd_company_summary'",
        (
            "s3://data-sink/active/census_nesd_company_summary/",
            "s3://data-sink/active/census_nesd_owner_characteristics/",
        ),
        "https://www2.census.gov/programs-surveys/abs/data/2024/",
        "Bulk pipe-delimited NES-D archives (nonemployer owner demographics, establishments, receipts) normalized to naics_2022 + FIPS/CBSA.",
    ),
    SourceDef(
        "census_cbp_zbp", "Census County & ZIP Business Patterns (CBP/ZBP)", "macro_reference", True, "active primary federal survey",
        "self_download", "annual", 9200, "0 8 20 6 *", "census-cbp-zbp-annual",
        "census-cbp-pipelines::ingest_census_cbp", "census_cbp_runs", "dataset = 'census_cbp_establishments'",
        (
            "s3://data-sink/active/census_cbp_establishments/",
            "s3://data-sink/active/census_zbp_establishments/",
        ),
        "https://www2.census.gov/programs-surveys/cbp/datasets/2023/",
        "2021-2023 US/state/CBSA/county & 5-digit ZIP establishment counts by employment size class, normalized to naics_2022.",
    ),
    SourceDef(
        "fed_scf", "Federal Reserve Survey of Consumer Finances (SCF)", "financial", True, "active primary macro/household survey",
        "self_download", "triennial", 27000, "0 9 1 5 *", "fed-surveys-annual",
        "fed-surveys-pipelines::ingest_fed_scf", "fed_survey_runs", "dataset = 'fed_scf_summary_extract'",
        ("s3://data-sink/active/fed_scf_summary_extract/",),
        "https://www.federalreserve.gov/econres/files/scfp2025excel.zip",
        "2010-2025 triennial summary extracts with household net worth, business equity (bus/actbus/nonactbus), and bus_share_of_networth.",
    ),
    SourceDef(
        "fed_sbcs", "Federal Reserve Small Business Credit Survey (SBCS)", "financial", True, "active primary small-business survey",
        "self_download", "annual", 9200, "0 9 1 5 *", "fed-surveys-annual",
        "fed-surveys-pipelines::ingest_fed_sbcs", "fed_survey_runs", "dataset = 'fed_sbcs_survey_tables'",
        ("s3://data-sink/active/fed_sbcs_survey_tables/",),
        "https://www.fedsmallbusiness.org/",
        "2024-2025 employer, nonemployer, and trend appendix workbooks normalized to long relational rows.",
    ),
    SourceDef(
        "bls_oews_ep", "BLS OEWS & Employment Projections", "macro_reference", True, "manual landing source (bls.gov 403s bots)",
        "manual_landing", "annual", 9200, None, None,
        "local:pipelines/bls/ingest.py", "bls_runs", None,
        ("s3://data-sink/active/bls_oews/",),
        "https://www.bls.gov/oes/tables.htm",
        "Drop annual ZIP/CSV in landing/bls/ then run pipelines.bls.ingest --all.",
    ),
    SourceDef(
        "onet_database", "O*NET Occupational Database", "macro_reference", True, "manual landing source",
        "manual_landing", "semi_annual", 4600, None, None,
        "local:pipelines/onet/ingest.py", "onet_runs", None,
        ("s3://data-sink/active/onet_occupation_data/",),
        "https://www.onetcenter.org/database.html",
        "Drop Excel ZIP in landing/o-net/ then run pipelines.onet.ingest --all.",
    ),
    # --- State Registries (UCC / SoS / Licensing / Liens) ---
    SourceDef(
        "ny_sos_corps", "NY SoS Active Corporations", "state_registries", True, "active open-data state registry",
        "self_download", "monthly", 840, "0 10 3 * *", "ny-sos-corporations-monthly",
        "ny-sos-corporations::ingest_ny_sos", "ny_sos_corporation_runs", None,
        ("s3://data-sink/active/ny_sos/",),
        "https://data.ny.gov/resource/n9v6-gdp6.csv",
        "Automated SODA parallel fetch (n9v6-gdp6, ~4.30M rows) preserving full ny_sos schema parity.",
    ),
    SourceDef(
        "co_sos_entities", "CO SoS Business Entities", "state_registries", True, "active open-data state registry",
        "self_download", "monthly", 840, "30 10 3 * *", "co-sos-entities-monthly",
        "co-sos-entities::ingest_co_sos", "co_sos_entity_runs", None,
        ("s3://data-sink/active/co_sos/",),
        "https://data.colorado.gov/resource/4ykn-tg5h.csv",
        "Automated SODA parallel fetch (4ykn-tg5h, ~3.16M rows, active + dissolved + delinquent).",
    ),
    SourceDef(
        "ct_sos_entities", "CT SoS Business Registry", "state_registries", True, "active open-data state registry",
        "self_download", "monthly", 840, "0 11 3 * *", "state-sos-open-monthly",
        "state-sos-open-pipelines::ingest_ct_sos_entities", "state_sos_open_runs", "dataset = 'ct_sos_entities'",
        ("s3://data-sink/active/ct_sos_entities/",),
        "https://data.ct.gov/resource/n7gp-d28j.csv",
        "Automated SODA parallel fetch (n7gp-d28j, ~1.31M rows with NAICS, status & dissolution date).",
    ),
    SourceDef(
        "or_sos_businesses", "OR SoS Business Registry", "state_registries", True, "active open-data state registry",
        "self_download", "monthly", 840, "0 11 3 * *", "state-sos-open-monthly",
        "state-sos-open-pipelines::ingest_or_sos_businesses", "state_sos_open_runs", "dataset = 'or_sos_businesses'",
        ("s3://data-sink/active/or_sos_businesses/",),
        "https://data.oregon.gov/resource/tckn-sxa6.csv",
        "Automated SODA parallel fetch (tckn-sxa6, ~1.60M rows with registry_date & associated names).",
    ),
    SourceDef(
        "tx_sos_franchise", "TX Comptroller / SoS Active Franchise Taxpayers", "state_registries", True, "active open-data state registry",
        "self_download", "monthly", 840, "0 11 3 * *", "state-sos-open-monthly",
        "state-sos-open-pipelines::ingest_tx_sos_franchise", "state_sos_open_runs", "dataset = 'tx_sos_franchise_entities'",
        ("s3://data-sink/active/tx_sos_franchise_entities/",),
        "https://data.texas.gov/resource/9cir-efmm.csv",
        "Automated SODA parallel fetch (9cir-efmm, ~3.58M rows with charter date, status & NAICS).",
    ),
    SourceDef(
        "co_ucc_filings", "CO UCC Filings", "state_registries", True, "state registry (open-data check / manual drop)",
        "manual_landing", "monthly", 840, None, None,
        "co-ucc-filings::ingest_co_ucc_transactions", "co_ucc_runs", None,
        ("s3://data-sink/active/co_ucc_transactions/",),
        "https://data.colorado.gov/",
        "CO UCC CSV under landing/co_ucc/. Socrata HTTP 503 maintenance 2026-12-19.",
    ),
    SourceDef(
        "ca_sos_entities", "CA SoS Business Entities", "state_registries", True, "manual landing source",
        "manual_landing", "quarterly", 2400, None, None,
        "ca-sos-businesses::run_all_remote", "ca_sos_runs", None,
        ("s3://data-sink/active/ca_sos_entities/",),
        "https://bizfileonline.sos.ca.gov/",
        "Manual bulk drop required in landing/ca_sos/.",
    ),
    SourceDef(
        "ca_ucc_filings", "CA UCC Filings", "state_registries", True, "manual landing source",
        "manual_landing", "quarterly", 2400, None, None,
        "ca-ucc-filings::ingest_ca_ucc", "ca_ucc_runs", None,
        ("s3://data-sink/active/ca_ucc_filings/",),
        "https://bizfileonline.sos.ca.gov/",
        "Manual bulk drop required in landing/ca_ucc/.",
    ),
    SourceDef(
        "ca_cslb_contractors", "CA CSLB Licensed Contractors", "state_registries", True, "manual landing source",
        "manual_landing", "quarterly", 2400, None, None,
        "ca-cslb-pipelines::ingest_target", "cslb_runs", None,
        ("s3://data-sink/active/ca_cslb_licenses/",),
        "https://www.cslb.ca.gov/onlineservices/dataportal/",
        "Manual CSV drops required in landing/ca_cslb/.",
    ),
    SourceDef(
        "fl_sos_sunbiz", "FL SoS Corporations (Sunbiz)", "state_registries", True, "manual landing source",
        "manual_landing", "quarterly", 2400, None, None,
        "fl-sos-corporations::run_all_remote", "fl_sos_runs", None,
        ("s3://data-sink/active/fl_sos_corporations/", "s3://data-sink/active/fl_sos_events/"),
        "https://dos.fl.gov/sunbiz/",
        "Manual FTP/ZIP drop required in landing/fl_sos/.",
    ),
    SourceDef(
        "fl_federal_tax_liens", "FL Federal Tax Liens (FLR)", "state_registries", True, "manual landing source",
        "manual_landing", "quarterly", 2400, None, None,
        "fl-federal-tax-liens::ingest_fl_flr", "fl_flr_runs", None,
        ("s3://data-sink/active/fl_federal_tax_liens/",),
        "https://dos.fl.gov/sunbiz/other-services/data-downloads/",
        "Manual ZIP drop required in landing/fl_federal_tax_liens/.",
    ),
    # --- Environmental, Safety, Licensing, Permit & Bankruptcy Primary Sources ---
    SourceDef(
        "nrc_spills", "USCG National Response Center Spills", "environmental", True,
        "active primary environmental source",
        "self_download", "weekly", 240, "0 7 * * 1", "nrc-spills-weekly",
        "nrc-spills-pipelines::ingest_nrc_spills", "nrc_spill_runs", "dataset = 'nrc_spill_reports'",
        (
            "s3://data-sink/active/nrc_spill_reports/",
            "s3://data-sink/active/nrc_materials_involved/",
            "s3://data-sink/active/nrc_mobile_incidents/",
            "s3://data-sink/active/nrc_rail_incidents/",
            "s3://data-sink/active/nrc_vessel_incidents/",
        ),
        "https://nrc.uscg.mil/FOIAFiles/",
        "USCG FOIA annual Excel workbooks (CY20-CY26) joined on SEQNOS.",
    ),
    SourceDef(
        "epa_superfund_brownfields", "EPA Superfund (SEMS) & Brownfields (ACRES)", "environmental", True,
        "active primary environmental source",
        "self_download", "monthly", 840, "0 8 2 * *", "epa-sites-monthly",
        "epa-sites-pipelines::ingest_epa_superfund_and_brownfields", "epa_site_runs", "dataset = 'epa_superfund_sites'",
        (
            "s3://data-sink/active/epa_superfund_sites/",
            "s3://data-sink/active/epa_brownfield_sites/",
        ),
        "https://services.arcgis.com/cJ9YHowT8TU7DUyn/arcgis/rest/services/FRS_INTERESTS_SEMS/FeatureServer/0",
        "National SEMS (+ NPL flag) and ACRES Brownfields via EPA ArcGIS FeatureServer.",
    ),
    SourceDef(
        "epa_lust_ust", "EPA 50-State LUST Releases & UST Facilities", "environmental", True,
        "active primary environmental source",
        "self_download", "monthly", 840, "0 8 2 * *", "epa-sites-monthly",
        "epa-sites-pipelines::ingest_epa_lust_and_ust", "epa_site_runs", "dataset = 'epa_lust_releases'",
        (
            "s3://data-sink/active/epa_lust_releases/",
            "s3://data-sink/active/epa_ust_facilities/",
        ),
        "https://services.arcgis.com/cJ9YHowT8TU7DUyn/arcgis/rest/services/UST_Finder_Feature_Layer_2/FeatureServer",
        "50-state leaking underground storage tank (531K+) and facility (743K+) inventory.",
    ),
    SourceDef(
        "osha_bulk_enforcement", "DOL / OSHA Bulk Enforcement Archive", "regulatory_labor", True,
        "active primary regulatory source",
        "self_download", "weekly", 240, "0 9 * * 0", "osha-bulk-weekly",
        "osha-bulk-pipelines::ingest_osha_inspections", "osha_bulk_runs", "dataset = 'osha_inspections'",
        (
            "s3://data-sink/active/osha_inspections/",
            "s3://data-sink/active/osha_violations/",
            "s3://data-sink/active/osha_accidents/",
            "s3://data-sink/active/osha_accident_injuries/",
        ),
        "https://data.dol.gov/data-catalog/OSHA/",
        "Full historical inspections, violations (hazmat/abatement tagged), accidents + narratives, and injuries.",
    ),
    SourceDef(
        "osha_sir_and_ita", "OSHA Severe Injury Reports & ITA 300A/Case Detail", "regulatory_labor", True,
        "active primary regulatory source",
        "self_download", "weekly", 240, "0 9 * * 0", "osha-bulk-weekly",
        "osha-bulk-pipelines::ingest_osha_ita", "osha_bulk_runs", "dataset = 'osha_ita_300a_summaries'",
        (
            "s3://data-sink/active/osha_severe_injury_reports/",
            "s3://data-sink/active/osha_ita_300a_summaries/",
            "s3://data-sink/active/osha_ita_case_details/",
        ),
        "https://www.osha.gov/Establishment-Specific-Injury-and-Illness-Data",
        "Establishment-level ITA 300A/case detail (with TRIR/DART rates) and SIR hospitalization/amputation narratives.",
    ),
    SourceDef(
        "state_spill_incidents", "State Spill Incident Databases (NY/TX/CT/CO)", "environmental", True,
        "active primary state environmental source",
        "self_download", "daily", 48, "30 11 * * *", "state-env-daily",
        "state-env-pipelines::ingest_state_spills", "state_env_runs", "dataset = 'state_spill_incidents'",
        ("s3://data-sink/active/state_spill_incidents/",),
        "https://data.ny.gov/api/views/u44d-k5fk",
        "NYSDEC, TX TCEQ, CT DEEP, and CO OPS spills. CAPTCHA/WAF states (CA GeoTracker 403, NJ DataMiner, PA eFACTS) covered via EPA LUST/NRC.",
    ),
    SourceDef(
        "state_remediation_sites", "State Remediation, Brownfield & Tank Sites", "environmental", True,
        "active primary state environmental source",
        "self_download", "daily", 48, "30 11 * * *", "state-env-daily",
        "state-env-pipelines::ingest_state_remediation_sites", "state_env_runs", "dataset = 'state_remediation_sites'",
        ("s3://data-sink/active/state_remediation_sites/",),
        "https://data.ny.gov/api/views/c6ci-rzpg",
        "NY, NYC OER, FL FDEP ArcGIS, TX TCEQ, CT, CO, DE, OR remediation/brownfield/tank registries.",
    ),
    SourceDef(
        "remediation_contractors_registry", "Environmental, Abatement & Hazmat Contractor Licenses", "state_registries", True,
        "active specialty licensing registry",
        "self_download", "daily", 48, "30 11 * * *", "state-env-daily",
        "state-env-pipelines::ingest_remediation_contractors", "state_env_runs", "dataset = 'remediation_contractors_registry'",
        ("s3://data-sink/active/remediation_contractors_registry/",),
        "https://data.texas.gov/api/views/7358-krk7",
        "TX/NY/IL/DE/WA specialty boards unioned with CA CSLB, SAM.gov (562910/562112/562211/562998/238910), and FMCSA active hazmat carriers.",
    ),
    SourceDef(
        "us_bankruptcy_dockets", "US Bankruptcy Court Dockets (CourtListener, 2018+)", "financial", True,
        "active primary legal/financial source",
        "self_download", "monthly", 840, "0 9 5 * *", "courtlistener-bankruptcy-monthly",
        "courtlistener-bankruptcy-pipelines::ingest_us_bankruptcy_dockets", "courtlistener_bankruptcy_runs", "dataset = 'us_bankruptcy_dockets'",
        ("s3://data-sink/active/us_bankruptcy_dockets/",),
        "https://com-courtlistener-storage.s3-us-west-2.amazonaws.com/",
        "CourtListener bulk dockets filtered to FB/FBP courts (2018-01-01 to current_date) with commercial debtor flag. Chapter omitted (absent from bulk export).",
    ),
    SourceDef(
        "warn_layoff_notices", "State WARN Act Layoff Notices (TX/CA)", "regulatory_labor", True,
        "active primary labor source",
        "self_download", "daily", 48, "0 12 * * *", "warn-notices-daily",
        "warn-notices-pipelines::ingest_warn_notices", "warn_notice_runs", "dataset = 'warn_layoff_notices'",
        ("s3://data-sink/active/warn_layoff_notices/",),
        "https://data.texas.gov/api/views/8w53-c4f6",
        "TX TWC Socrata CSV + CA EDD daily XLSX report (with R2 landing fallback).",
    ),
    SourceDef(
        "municipal_env_demo_permits", "Municipal Demo, Asbestos & UST Permits", "state_registries", True,
        "active municipal permit source",
        "self_download", "daily", 48, "15 12 * * *", "municipal-permits-daily",
        "municipal-permits-pipelines::ingest_municipal_env_demo_permits", "municipal_permit_runs", "dataset = 'municipal_env_demo_permits'",
        ("s3://data-sink/active/municipal_env_demo_permits/",),
        "https://data.cityofnewyork.us/api/views/vq35-j9qm",
        "NYC, Chicago, Cook County, MO, Seattle, LA, Montgomery County MD, Austin, Cambridge.",
    ),
    SourceDef(
        "env_remediation_solicitations", "Public Environmental, Abatement & Demolition Solicitations", "govcon", True,
        "active public procurement source",
        "self_download", "daily", 48, "15 12 * * *", "municipal-permits-daily",
        "municipal-permits-pipelines::ingest_env_remediation_solicitations", "municipal_permit_runs", "dataset = 'env_remediation_solicitations'",
        ("s3://data-sink/active/env_remediation_solicitations/",),
        "https://data.cityofnewyork.us/resource/dg92-zbpx.csv",
        "SAM.gov active solicitations + NYC City Record Online + Montgomery MD (eeq6-nnwe via SODA).",
    ),
    # --- Explicitly Disabled / Skipped per Operator 2026-12-19 ---
    SourceDef(
        "uspto_trademarks", "USPTO Trademarks Daily", "ip_securities", False,
        "intentionally not ingested — skipped per operator 2026-12-19",
        "self_download", "daily", 36, None, "uspto-tm-daily",
        "uspto-tm-pipelines", "uspto_tm_runs", None,
        ("s3://data-sink/active/uspto_tm_case_file/",),
        "https://bulkdata.uspto.gov/",
        "Schedule remains parked; excluded from remediation and watchdog cadence checks.",
    ),
    SourceDef(
        "sec_form_adv", "SEC Form ADV Advisers", "ip_securities", False,
        "deferred per operator 2026-12-19",
        "self_download", "monthly", 840, None, "sec-adv-monthly",
        "sec-adv-pipelines", "sec_adv_runs", None,
        ("s3://data-sink/active/sec_adv_firms/",),
        "https://adviserinfo.sec.gov/compilation",
        "Schedule remains parked; may revisit later.",
    ),
    SourceDef(
        "uspto_patents",
        "USPTO Patents, Pre-Grant Applications, Full Text, Assignments & Maintenance Fees",
        "ip_securities",
        True,
        "active primary patent intelligence source",
        "self_download",
        "weekly",
        192,
        "0 9 * * 5",
        "uspto-patents-odp-weekly",
        "uspto-patents-pipelines::ingest_odp_weekly_sync",
        "uspto_patents_runs",
        None,
        (
            "s3://data-sink/active/uspto_patent_grants/",
            "s3://data-sink/active/uspto_patent_applications/",
            "s3://data-sink/active/uspto_patent_fulltext/",
            "s3://data-sink/active/uspto_patent_assignees/",
            "s3://data-sink/active/uspto_patent_inventors/",
            "s3://data-sink/active/uspto_patent_gov_interest/",
            "s3://data-sink/active/uspto_patent_assignments/",
            "s3://data-sink/active/uspto_patent_maintenance_events/",
        ),
        "https://api.uspto.gov/api/v1/datasets/products/search",
        "1976-2024 PatentsView spine + 2025-present ODP weekly PTGRXML/APPXML full-text, 1900-present PASYR/PASDL assignments, PTMNFEE2 maintenance fees, and on-demand DRW/PDF drawing hydrator.",
    ),
    SourceDef(
        "sec_form_d", "SEC EDGAR Form D Private Offerings", "ip_securities", True,
        "active primary private-offering source",
        "self_download", "quarterly", 2400, "30 9 10 1,4,7,10 *", "edgar-form-d-quarterly",
        "edgar-pipelines::ingest_form_quarter", "edgar_runs", "dataset = 'form_d'",
        ("s3://data-sink/active/edgar_form_d/", "s3://data-sink/active/edgar_cik_map/"),
        "https://www.sec.gov/data-research/sec-markets-data/form-d-data-sets",
        "Quarterly DERA Form D TSV ZIPs (2017q2-2026q1 backfilled, nested issuers/recipients/related persons).",
    ),
    SourceDef(
        "sec_edgar", "SEC EDGAR Filings & XBRL", "ip_securities", False,
        "deferred per operator 2026-12-19",
        "self_download", "daily", 36, None, None,
        "edgar-pipelines", "edgar_runs", "dataset = 'form_4'",
        ("s3://data-sink/active/edgar_filings/",),
        "https://www.sec.gov/Archives/edgar/",
        "Form 4/XBRL deferred; Form D tracked separately under sec_form_d.",
    ),
    SourceDef(
        "building_equipment_inspections",
        "Statutory Boilers, Elevators, Cooling Towers, Facade/Scaffold Inspections & Commercial MEP Permits",
        "commercial_real_estate",
        True,
        "active primary building-equipment and exterior-envelope inspection source",
        "self_download",
        "weekly",
        192,
        "0 8 * * 1",
        "building-equipment-inspections-weekly",
        "building-equipment-inspections-pipelines::ingest_all",
        "building_equipment_inspections_runs",
        None,
        (
            "s3://data-sink/active/tx_tdlr_boilers_and_elevators/",
            "s3://data-sink/active/nyc_building_mechanical_equipment/",
            "s3://data-sink/active/exterior_facade_and_scaffold_inspections/",
            "s3://data-sink/active/metro_commercial_mep_permits/",
        ),
        "https://data.cityofnewyork.us/resource/52dp-yji6.csv",
        "TX TDLR statewide boilers/elevators (install year/age), NYC DOB boilers/elevators/cooling towers, NYC FISP/Chicago facade & scaffold registries, 5-metro commercial MEP permits.",
    ),
    SourceDef(
        "facility_compliance_capex",
        "Building Performance Standards (BPS) Penalties, HVAC/Refrigerant Rules & Hospital Plant Maintenance",
        "commercial_real_estate",
        True,
        "active primary facility decarbonization, refrigerant, and institutional plant source",
        "self_download",
        "monthly",
        840,
        "0 8 14 * *",
        "facility-compliance-capex-monthly",
        "facility-compliance-capex-pipelines::ingest_all",
        "facility_compliance_capex_runs",
        None,
        (
            "s3://data-sink/active/building_performance_standards_compliance/",
            "s3://data-sink/active/federal_hvac_refrigerant_efficiency_rules/",
            "s3://data-sink/active/epa_stationary_refrigeration_enforcement/",
            "s3://data-sink/active/cms_hospital_plant_deferred_maintenance/",
        ),
        "https://www.federalregister.gov/api/v1/documents.json",
        "12-city BPS carbon/CapEx fine exposure (LL97/BERDO/BEPS), EPA/DOE AIM Act HFC & 10 CFR 431 rules, CAA Section 608 enforcement, and CMS HCRIS Form 2552-10 hospital plant spend & age of plant.",
    ),
    SourceDef(
        "trade_contractor_registries",
        "Multi-State Hard & Soft Facility Trade Contractor, Bonding & Insurance Rosters",
        "corporate_registries",
        True,
        "active primary multi-state trade licensing and surety/insurance source",
        "self_download",
        "weekly",
        192,
        "0 8 * * 2",
        "trade-contractor-registries-weekly",
        "trade-contractor-registries-pipelines::ingest_all",
        "trade_contractor_registries_runs",
        None,
        (
            "s3://data-sink/active/tx_tdlr_facility_trade_licenses/",
            "s3://data-sink/active/wa_lni_contractors_and_bonding/",
            "s3://data-sink/active/multi_state_hard_trade_contractors/",
            "s3://data-sink/active/multi_state_soft_service_contractors/",
        ),
        "https://data.texas.gov/resource/7358-krk7.csv",
        "10-state Hard FM (HVAC, electrical, plumbing, boiler, elevator, fire, roofing) and 8-state Soft FM (pest control, landscaping, security, janitorial) trade licenses, qualifiers, WC, GL & surety bonds.",
    ),
    SourceDef(
        "individual_professional_licensing",
        "SEC IAPD Representatives, FINRA Exams, 24-State Real Estate, 37-State Insurance Producers & 50-State Coverage Audit",
        "corporate_registries",
        True,
        "on-demand primary individual licensing & multi-license overlap snapshot (no continuous cron)",
        "self_download",
        "none",
        None,
        None,
        None,
        "individual-professional-licensing-pipelines::ingest_all",
        "individual_professional_licensing_runs",
        None,
        (
            "s3://data-sink/active/sec_iapd_individual_representatives/",
            "s3://data-sink/active/ny_real_estate_licensees/",
            "s3://data-sink/active/multi_state_real_estate_licensees/",
            "s3://data-sink/active/multi_state_insurance_producers/",
            "s3://data-sink/active/finra_ny_individuals_and_exams/",
            "s3://data-sink/active/individual_professional_license_overlaps/",
            "s3://data-sink/active/state_licensing_coverage_audit/",
        ),
        "https://reports.adviserinfo.sec.gov/reports/CompilationReports/CompilationReports.manifest.json",
        "On-demand snapshot (no recurring cron): nationwide SEC IAPD individual compilation + OBA flags, 29-jurisdiction active real estate licensees (CA/FL/TX/NY/IL/VA/CO/CT/DE + OH/MI/KS/NV/OR/ID/IA/RI/ME/WV/NC/TN/OK/LA/DC/KY/NM/WY/AL/MS), 37-jurisdiction individual insurance producers (9 bulk DOIs FL/TX/IL/IA/NV/ME/VT/OH/MS + 28 NAIC SBS REST jurisdictions w/ direct email/phone), FINRA exam profiles (SIE/S7/S79/S66/S24), cross-domain licensure overlap mart, and 102-row 50-state+DC coverage audit.",
    ),
    SourceDef(
        "soft_facility_operations",
        "DOL H-2B Seasonal Labor, Metro Sanitary/Pest Violations & Public Facility-Services Contracts Mart",
        "labor_workforce",
        True,
        "active primary soft-facility labor, sanitary inspection, and FM contracts source",
        "self_download",
        "weekly",
        192,
        "0 8 * * 3",
        "soft-facility-operations-weekly",
        "soft-facility-operations-pipelines::ingest_all",
        "soft_facility_operations_runs",
        None,
        (
            "s3://data-sink/active/dol_h2b_seasonal_labor_disclosures/",
            "s3://data-sink/active/metro_sanitary_and_pest_violations/",
            "s3://data-sink/active/public_facility_services_contracts_mart/",
        ),
        "https://www.dol.gov/agencies/eta/foreign-labor/performance",
        "FY2022-FY2026 DOL OFLC H-2B seasonal labor filings, 5-metro commercial rodent/sanitary/ventilation violations, and classified federal + SLED Hard/Soft/IFM contracts & expirations.",
    ),
    SourceDef(
        "facility_risk_insurance",
        "NOAA Storm Property Damage, County HDD/CDD Anomalies, OpenFEMA Commercial Flood/PA & Insurance PPIs",
        "commercial_real_estate",
        True,
        "active primary facility hazard loss, degree-day stress, and commercial insurance PPI source",
        "self_download",
        "monthly",
        840,
        "0 8 16 * *",
        "facility-risk-insurance-monthly",
        "facility-risk-insurance-pipelines::ingest_all",
        "facility_risk_insurance_runs",
        None,
        (
            "s3://data-sink/active/noaa_storm_property_damage_events/",
            "s3://data-sink/active/noaa_degree_days_and_climate_anomalies/",
            "s3://data-sink/active/openfema_commercial_flood_and_facility_damage/",
            "s3://data-sink/active/commercial_insurance_and_facility_cost_indices/",
        ),
        "https://www.ncei.noaa.gov/pub/data/cirs/climdiv/",
        "NOAA NCEI county storm property damage (2018+), nClimDiv 3,142-county HDD/CDD/precip/drought 10-yr anomalies, OpenFEMA commercial flood & PA building damage, and 20 BLS insurance/equipment PPIs.",
    ),
    SourceDef(
        "edgar_cmbs_absee", "SEC EDGAR Form ABS-EE CMBS Loans & Properties", "commercial_real_estate", True, "active primary structured-finance source",
        "self_download", "monthly", 840, "0 9 18 * *", "edgar-cmbs-monthly",
        "edgar-cmbs-pipelines::ingest_cmbs_absee", "edgar_cmbs_runs", "dataset IN ('edgar_cmbs_loans','edgar_cmbs_properties')",
        ("s3://data-sink/active/edgar_cmbs_loans/", "s3://data-sink/active/edgar_cmbs_properties/"),
        "https://www.sec.gov/Archives/edgar/full-index/",
        "Latest ABS-EE XML exhibit per CMBS trust CIK (loans, maturities, DSCR, NOI/NCF, occupancy, special servicing).",
    ),
    SourceDef(
        "edgar_reit_cre_xbrl", "SEC EDGAR REIT & CRE Operator XBRL Facts", "commercial_real_estate", True, "active primary public-REIT financial source",
        "self_download", "quarterly", 2400, "0 10 18 2,5,8,11 *", "edgar-reit-cre-quarterly",
        "edgar-cmbs-pipelines::ingest_reit_cre_xbrl", "edgar_cmbs_runs", "dataset = 'edgar_reit_cre_financials'",
        ("s3://data-sink/active/edgar_reit_cre_financials/",),
        "https://www.sec.gov/Archives/edgar/daily-index/xbrl/companyfacts.zip",
        "Targeted SIC 6798/6500-6552/6159/6199 XBRL facts (2018+); general sec_edgar remains disabled.",
    ),
    SourceDef(
        "hud_multifamily_lihtc", "HUD Multifamily Mortgages, Assisted, LIHTC, REAC & CDFI OZ", "commercial_real_estate", True, "active primary multifamily source",
        "self_download", "monthly", 840, "0 8 7 * *", "hud-cre-monthly",
        "hud-cre-pipelines::ingest_all", "hud_cre_runs", None,
        (
            "s3://data-sink/active/hud_insured_multifamily_mortgages/",
            "s3://data-sink/active/hud_assisted_multifamily_properties/",
            "s3://data-sink/active/hud_lihtc_projects/",
            "s3://data-sink/active/hud_reac_inspection_scores/",
            "s3://data-sink/active/cdfi_opportunity_zones/",
        ),
        "https://hudgis-hud.opendata.arcgis.com/",
        "HUD ArcGIS FeatureServers + latest REAC physical inspection scores + CDFI Opportunity Zones.",
    ),
    SourceDef(
        "nyc_acris", "NYC ACRIS Real Property Deeds, Mortgages & Liens (2018+)", "commercial_real_estate", True, "active primary municipal real-property source",
        "self_download", "monthly", 840, "0 6 12 * *", "nyc-acris-monthly",
        "cre-parcels-benchmarking-pipelines::ingest_nyc_acris", "cre_parcels_runs", "dataset LIKE 'nyc_acris_%'",
        (
            "s3://data-sink/active/nyc_acris_master/",
            "s3://data-sink/active/nyc_acris_parties/",
            "s3://data-sink/active/nyc_acris_legals/",
        ),
        "https://data.cityofnewyork.us/",
        "SODA parallel fetch (document_id >= 2018); derives 10-digit BBL joining nyc_re/pluto.",
    ),
    SourceDef(
        "cook_parcels_benchmarking_fema", "Cook County Parcels, Energy Benchmarking & FEMA NRI", "commercial_real_estate", True, "active primary parcel & underwriting source",
        "self_download", "quarterly", 2400, "0 7 14 1,4,7,10 *", "cre-parcels-benchmarking-quarterly",
        "cre-parcels-benchmarking-pipelines::ingest_cook_benchmarking_fema", "cre_parcels_runs", "dataset NOT LIKE 'nyc_acris_%'",
        (
            "s3://data-sink/active/cook_county_commercial_valuations/",
            "s3://data-sink/active/cook_county_parcel_universe/",
            "s3://data-sink/active/cook_county_parcel_sales/",
            "s3://data-sink/active/commercial_building_benchmarking/",
            "s3://data-sink/active/fema_nri_counties/",
            "s3://data-sink/active/fema_nri_tracts/",
        ),
        "https://datacatalog.cookcountyil.gov/",
        "Cook County Socrata + NYC LL84 / Chicago / Seattle / Boston BERDO + FEMA NRI v1.20.",
    ),
    SourceDef(
        "freight_hazmat_bulk", "PHMSA Hazmat, CFS, FHWA FAF5, NHTSA Recalls & TX Fuel Carriers", "freight_hazmat", True, "active primary freight & hazmat source",
        "self_download", "monthly", 840, "0 9 9 * *", "freight-hazmat-monthly",
        "freight-hazmat-pipelines::ingest_all", "freight_hazmat_runs", None,
        (
            "s3://data-sink/active/phmsa_hazmat_incidents/",
            "s3://data-sink/active/cfs_hazmat_shipments/",
            "s3://data-sink/active/fhwa_faf5_freight_flows/",
            "s3://data-sink/active/nhtsa_safety_recalls/",
            "s3://data-sink/active/tx_motor_fuel_transporters/",
        ),
        "https://www.phmsa.dot.gov/",
        "PHMSA Form 5800.1 incidents (DLP mirror), DOT CFS hazmat, FAF5 2018-2024 OD flows, NHTSA recalls, TX fuel transporters.",
    ),
    SourceDef(
        "courts_judicial_bulk", "FJC Integrated Database & CourtListener Judicial Disclosures", "legal_judicial", True, "active primary federal judicial source",
        "self_download", "quarterly", 2400, "0 8 15 1,4,7,10 *", "courts-judicial-quarterly",
        "courts-judicial-pipelines::ingest_all", "courts_judicial_runs", None,
        (
            "s3://data-sink/active/fjc_integrated_database/",
            "s3://data-sink/active/courtlistener_courts/",
            "s3://data-sink/active/courtlistener_judges/",
            "s3://data-sink/active/courtlistener_judge_positions/",
            "s3://data-sink/active/courtlistener_judicial_disclosures/",
            "s3://data-sink/active/courtlistener_judicial_investments/",
        ),
        "https://com-courtlistener-storage.s3-us-west-2.amazonaws.com/",
        "8-thread lbzip2 bulk S3 snapshots: FJC IDB (10.3M federal cases), courts, judges, positions, financial disclosures.",
    ),
    SourceDef(
        "admin_tribunals_breaches", "NLRB, DOL WHD, CFPB Complaints, HHS HIPAA & State AG Breaches", "legal_judicial", True, "active primary tribunal & enforcement source",
        "self_download", "weekly", 240, "0 10 * * 2", "admin-tribunals-breaches-weekly",
        "admin-tribunals-pipelines::ingest_all", "admin_tribunals_runs", None,
        (
            "s3://data-sink/active/nlrb_cases/",
            "s3://data-sink/active/nlrb_participants/",
            "s3://data-sink/active/dol_whd_enforcement/",
            "s3://data-sink/active/cfpb_consumer_complaints/",
            "s3://data-sink/active/hhs_hipaa_breaches/",
            "s3://data-sink/active/state_data_breach_notices/",
        ),
        "https://data.dol.gov/",
        "NLRB SQLite (cases + counsel participants), DOL WHD bulk ZIP, CFPB CCDB ZIP, HHS OCR HIPAA JSF export, CA & WA AG breach registries.",
    ),
    SourceDef(
        "legal_spend_rosters", "DOJ FARA, IRS EO/990, DOL OLMS LM-2, Senate LDA & NYS Attorneys", "legal_judicial", True, "active primary legal-spend & bar-roster source",
        "self_download", "monthly", 840, "0 11 11 * *", "legal-spend-rosters-monthly",
        "legal-spend-rosters-pipelines::ingest_fara_irs_olms_bar", "legal_spend_runs", None,
        (
            "s3://data-sink/active/doj_fara_registrants/",
            "s3://data-sink/active/doj_fara_foreign_principals/",
            "s3://data-sink/active/doj_fara_short_forms/",
            "s3://data-sink/active/irs_eo_bmf_organizations/",
            "s3://data-sink/active/irs_form990_extracts/",
            "s3://data-sink/active/dol_olms_lm_filings/",
            "s3://data-sink/active/dol_olms_lm2_disbursements/",
            "s3://data-sink/active/ny_attorney_registrations/",
            "s3://data-sink/active/senate_lda_high_value_filings/",
        ),
        "https://efile.fara.gov/",
        "FARA bulk CSVs, IRS EO BMF + Form 990/990-PF extracts, OLMS LM-2 filings/disbursements, NYS attorney registry, Senate LDA >=$100K filings.",
    ),
    SourceDef(
        "sled_procurement_and_dots",
        "National SLED Procurement, State Roll-Ups & State DOT Lettings",
        "govcon",
        True,
        "active primary state, DOT, county, municipal & special-district procurement source",
        "self_download",
        "daily",
        30,
        "45 12 * * *",
        "sled-procurement-daily",
        "sled-procurement-pipelines::ingest_sled_procurement_all",
        "sled_batch_runs",
        None,
        (
            "s3://data-sink/active/sled_agency_portals/",
            "s3://data-sink/active/sled_solicitations/",
            "s3://data-sink/active/state_dot_pay_items/",
            "s3://data-sink/active/sled_bidders_and_awards/",
            "s3://data-sink/active/sled_solicitation_documents/",
            "s3://data-sink/active/sled_active_and_expiring_contracts/",
            "s3://data-sink/active/sled_vendor_profiles/",
            "s3://data-sink/active/sled_opportunity_intelligence/",
            "s3://data-sink/active/sled_bid_packet_extractions/",
            "s3://data-sink/active/sled_bid_pricing_lines/",
        ),
        "https://data.texas.gov/",
        "Two-level ops.sled_sources + ops.sled_source_runs ledger across State DOTs, State Roll-Ups, Socrata, Bonfire, PlanetBids & OpenGov.",
    ),
    SourceDef(
        "edgar_corporate_disclosures",
        "SEC EDGAR Corporate Disclosures & Footnote Diffs (8-K / 10-Q / 10-K)",
        "ip_securities",
        True,
        "active primary corporate disclosure & governance source",
        "self_download",
        "daily",
        48,
        "30 11 * * *",
        "corporate-disclosures-and-dockets-daily",
        "edgar-disclosures-pipelines::ingest_edgar_disclosures",
        "edgar_disclosures_runs",
        None,
        (
            "s3://data-sink/active/edgar_filer_profiles/",
            "s3://data-sink/active/edgar_ma_friction_disclosures/",
            "s3://data-sink/active/edgar_8k_item_events/",
            "s3://data-sink/active/edgar_periodic_legal_proceedings/",
        ),
        "https://efts.sec.gov/LATEST/search-index",
        "Public issuer size spine (XBRL EntityPublicFloat + filer category), 8-K/10-Q/10-K post-M&A friction, 8-K Items 4.01/4.02/5.02 exits & 90d pairings, and longitudinal 10-Q/10-K legal-proceedings footnote diffs.",
    ),
    SourceDef(
        "civil_commercial_dockets",
        "Federal District (PACER/RECAP) & Delaware Chancery Commercial Dockets",
        "judicial_legal",
        True,
        "active primary commercial civil litigation & docket crosswalk source",
        "self_download",
        "daily",
        48,
        "30 11 * * *",
        "corporate-disclosures-and-dockets-daily",
        "commercial-dockets-pipelines::ingest_commercial_dockets",
        "commercial_dockets_runs",
        None,
        (
            "s3://data-sink/active/civil_commercial_dockets/",
            "s3://data-sink/active/docket_entity_crosswalk/",
            "s3://data-sink/active/corporate_legal_signal_events/",
        ),
        "https://courts.delaware.gov/opinions/index.aspx?ag=court+of+chancery",
        "81-district Federal PACER civil RSS + Delaware Court of Chancery & Superior Court CCLD rulings/PDFs + CourtListener RECAP bulk commercial dockets, cross-referenced to public & PE-backed entities.",
    ),
    SourceDef(
        "derived_marts_and_sidecars", "Derived Marts, Profiles & Query Sidecar", "derived_marts", False,
        "intentionally not rebuilt — visual/serving layers deferred per operator 2026-12-19",
        "hybrid_staged", "none", None, None, "query-sidecar-rebuild",
        "query-sidecar-builder", "query_sidecar_runs", None,
        ("s3://data-sink/query-sidecar/",),
        None,
        "Gates ops-watchdog /healthz staleness alert so skipped sidecar rebuilds do not alert hourly.",
    ),
)


# ---------------------------------------------------------------------------
# Pure-Python 5-field UTC cron helper (supports *, N, N-M, */S, lists)
# ---------------------------------------------------------------------------
def _parse_cron_field(field: str, lo: int, hi: int) -> set[int]:
    vals: set[int] = set()
    for part in field.split(","):
        part = part.strip()
        if "/" in part:
            base, step_s = part.split("/", 1)
            step = int(step_s)
        else:
            base, step = part, 1
        if base == "*":
            a, b = lo, hi
        elif "-" in base:
            a_s, b_s = base.split("-", 1)
            a, b = int(a_s), int(b_s)
        else:
            a = b = int(base)
        for v in range(a, b + 1, step):
            if lo <= v <= hi:
                vals.add(v)
    return vals


def _cron_matches(dt: datetime, expr: str) -> bool:
    parts = expr.split()
    if len(parts) != 5:
        return False
    mins = _parse_cron_field(parts[0], 0, 59)
    hours = _parse_cron_field(parts[1], 0, 23)
    doms = _parse_cron_field(parts[2], 1, 31)
    mons = _parse_cron_field(parts[3], 1, 12)
    # cron dow: 0/7=Sun, 1=Mon .. 6=Sat; Python weekday: 0=Mon .. 6=Sun
    raw_dows = _parse_cron_field(parts[4], 0, 7)
    dows = {(d - 1) % 7 for d in raw_dows} if parts[4] != "*" else set(range(7))
    if dt.minute not in mins or dt.hour not in hours or dt.month not in mons:
        return False
    if parts[2] != "*" and parts[4] != "*":
        return (dt.day in doms) or (dt.weekday() in dows)
    return (dt.day in doms) and (dt.weekday() in dows)


def last_and_next_cron(expr: str, now: datetime) -> tuple[datetime | None, datetime | None]:
    """Find most recent fire <= now and next fire > now within +/- 400 days."""
    base = now.replace(second=0, microsecond=0)
    last_dt: datetime | None = None
    next_dt: datetime | None = None

    # Step backward by minute only when close, else jump hours/days for speed.
    cur = base
    for _ in range(400 * 24):
        if _cron_matches_hour(cur, expr):
            for m in range(59, -1, -1):
                cand = cur.replace(minute=m)
                if cand <= base and _cron_matches(cand, expr):
                    last_dt = cand
                    break
            if last_dt:
                break
        cur -= timedelta(hours=1)

    cur = base
    for _ in range(400 * 24):
        if _cron_matches_hour(cur, expr):
            for m in range(0, 60):
                cand = cur.replace(minute=m)
                if cand > base and _cron_matches(cand, expr):
                    next_dt = cand
                    break
            if next_dt:
                break
        cur += timedelta(hours=1)

    return last_dt, next_dt


def _cron_matches_hour(dt: datetime, expr: str) -> bool:
    parts = expr.split()
    if len(parts) != 5:
        return False
    hours = _parse_cron_field(parts[1], 0, 23)
    doms = _parse_cron_field(parts[2], 1, 31)
    mons = _parse_cron_field(parts[3], 1, 12)
    raw_dows = _parse_cron_field(parts[4], 0, 7)
    dows = {(d - 1) % 7 for d in raw_dows} if parts[4] != "*" else set(range(7))
    if dt.hour not in hours or dt.month not in mons:
        return False
    if parts[2] != "*" and parts[4] != "*":
        return (dt.day in doms) or (dt.weekday() in dows)
    return (dt.day in doms) and (dt.weekday() in dows)


# ---------------------------------------------------------------------------
# Helpers: R2, Trigger.dev, Postgres inspection
# ---------------------------------------------------------------------------
def _s3_client():
    import boto3
    from botocore.config import Config

    ep = os.environ.get("R2_ENDPOINT")
    if not ep:
        acct = os.environ.get("R2_ACCOUNT_ID")
        if acct:
            ep = f"https://{acct}.r2.cloudflarestorage.com"
    if not ep:
        raise RuntimeError("R2_ENDPOINT is required in environment")
    return boto3.client(
        "s3",
        endpoint_url=ep,
        aws_access_key_id=os.environ["R2_ACCESS_KEY_ID"],
        aws_secret_access_key=os.environ["R2_SECRET_ACCESS_KEY"],
        region_name="auto",
        config=Config(
            request_checksum_calculation="when_required",
            response_checksum_validation="when_required",
            retries={"max_attempts": 4, "mode": "standard"},
        ),
    )


def _fetch_trigger_schedules() -> dict[str, dict[str, Any]]:
    import urllib.request

    key = os.environ.get("TRIGGER_SECRET_KEY")
    if not key:
        return {}
    req = urllib.request.Request(
        "https://api.trigger.dev/api/v1/schedules",
        headers={"Authorization": f"Bearer {key}", "User-Agent": "core-x-registry"},
    )
    try:
        with urllib.request.urlopen(req, timeout=20) as r:
            body = json.loads(r.read().decode())
        out: dict[str, dict[str, Any]] = {}
        for item in body.get("data", []):
            tid = item.get("task")
            if tid:
                out[tid] = {
                    "active": bool(item.get("active")),
                    "cron": item.get("generator", {}).get("expression"),
                    "next_run": item.get("nextRun"),
                }
        return out
    except Exception as exc:
        print(f"[warn] Trigger schedules API unavailable: {exc}")
        return {}


def _probe_r2_freshness(s3, uris: tuple[str, ...]) -> tuple[datetime | None, str | None]:
    """Return (latest_last_modified, inferred_watermark) across R2 URIs (bounded listing)."""
    latest_dt: datetime | None = None
    watermarks: list[str] = []
    for uri in uris:
        if not uri.startswith("s3://data-sink/"):
            continue
        prefix = uri[len("s3://data-sink/"):].lstrip("/")
        try:
            # Prefer _versions/ for Lance datasets; otherwise top-level listing.
            resp = s3.list_objects_v2(Bucket=BUCKET, Prefix=prefix + "_versions/", MaxKeys=50)
            objs = resp.get("Contents", [])
            if not objs:
                resp = s3.list_objects_v2(Bucket=BUCKET, Prefix=prefix, Delimiter="/", MaxKeys=100)
                objs = resp.get("Contents", [])
                for cp in resp.get("CommonPrefixes", []):
                    cp_name = cp["Prefix"].rstrip("/").split("/")[-1]
                    m = re.search(r"(snapshot=|asof=)?(\d{4}-(?:\d{2}(?:-\d{2})?|Q\d)|\d{6}|\d{8})", cp_name)
                    if m:
                        watermarks.append(cp_name)
            for o in objs:
                lm = o.get("LastModified")
                if lm and (latest_dt is None or lm > latest_dt):
                    latest_dt = lm
        except Exception:
            continue
    wm = sorted(set(watermarks))[-1] if watermarks else None
    return latest_dt, wm


def _probe_ledger(cur, table: str, where_clause: str | None) -> dict[str, Any]:
    cur.execute(
        """
        SELECT column_name
        FROM information_schema.columns
        WHERE table_schema = 'ops' AND table_name = %s
        """,
        (table,),
    )
    cols = {r[0] for r in cur.fetchall()}
    if not cols:
        return {}

    ts_col = next(
        (c for c in ("completed_at", "finished_at", "recorded_at", "updated_at", "run_started_at", "started_at") if c in cols),
        None,
    )
    if not ts_col or "status" not in cols:
        return {}

    where_sql = f"({where_clause})" if where_clause else "TRUE"
    # Latest success row
    cur.execute(
        f"""
        SELECT {ts_col}, status
        FROM ops."{table}"
        WHERE {where_sql}
          AND lower(status) IN ('success', 'ok', 'completed', 'partial')
          AND {ts_col} IS NOT NULL
        ORDER BY {ts_col} DESC
        LIMIT 1
        """
    )
    ok_row = cur.fetchone()

    # Latest any row
    cur.execute(
        f"""
        SELECT {ts_col}, status
        FROM ops."{table}"
        WHERE {where_sql}
          AND {ts_col} IS NOT NULL
        ORDER BY {ts_col} DESC
        LIMIT 1
        """
    )
    any_row = cur.fetchone()

    # Infer watermark from well-known columns on latest success row
    wm = None
    for wc in ("as_of", "snapshot_month", "snapshot_date", "release", "cycle_year", "post_date", "stamp", "data_year", "end_date", "extract_label"):
        if wc in cols:
            cur.execute(
                f"""
                SELECT "{wc}"::text
                FROM ops."{table}"
                WHERE {where_sql}
                  AND lower(status) IN ('success', 'ok', 'completed', 'partial')
                  AND "{wc}" IS NOT NULL
                ORDER BY "{wc}"::text DESC
                LIMIT 1
                """
            )
            r = cur.fetchone()
            if r and r[0]:
                wm = f"{wc}={r[0]}"
                break

    return {
        "last_ok_at": ok_row[0] if ok_row else None,
        "last_ok_status": ok_row[1] if ok_row else None,
        "last_any_at": any_row[0] if any_row else None,
        "last_any_status": any_row[1] if any_row else None,
        "watermark": wm,
    }


def _compute_freshness(
    *,
    is_enabled: bool,
    acquisition_mode: str,
    cadence_hours: int | None,
    last_ingested_at: datetime | None,
    last_expected_at: datetime | None,
    last_any_at: datetime | None,
    last_any_status: str | None,
    now: datetime,
) -> str:
    if acquisition_mode == "static_complete":
        return "STATIC_COMPLETE"
    if not is_enabled:
        return "DISABLED"
    if last_any_status and re.search(r"(error|fail|stall|reject)", last_any_status, re.I):
        if last_ingested_at is None or (last_any_at and last_any_at > last_ingested_at):
            return "ERROR"
    if last_ingested_at is None:
        return "AWAITING_MANUAL_DROP" if acquisition_mode == "manual_landing" else "OVERDUE"
    if last_expected_at is not None and last_ingested_at < last_expected_at:
        # Allow a 6h execution buffer past cron fire time for long-running ingests.
        if (now - last_expected_at) > timedelta(hours=6):
            return "AWAITING_MANUAL_DROP" if acquisition_mode == "manual_landing" else "OVERDUE"
    if cadence_hours is not None:
        age_hours = (now - last_ingested_at).total_seconds() / 3600.0
        if age_hours > cadence_hours * 1.5:
            return "AWAITING_MANUAL_DROP" if acquisition_mode == "manual_landing" else "OVERDUE"
    return "CURRENT"


def _mirror_to_lance(conn, s3) -> int:
    import lance
    import pyarrow as pa

    with conn.cursor() as cur:
        cur.execute("SELECT * FROM ops.data_source_registry ORDER BY source_id")
        cols = [d.name for d in cur.description]
        rows = cur.fetchall()

    def _norm_val(v):
        if isinstance(v, list):
            return [str(x) for x in v]
        return v

    pydict = {c: [_norm_val(r[i]) for r in rows] for i, c in enumerate(cols)}
    table = pa.table(pydict)

    with tempfile.TemporaryDirectory(prefix="ds_registry_") as tmp:
        local_dir = os.path.join(tmp, "lance")
        ds = lance.write_dataset(table, local_dir, mode="create", data_storage_version="2.1")
        ds.create_scalar_index("source_id", index_type="BTREE", replace=True)
        ds.create_scalar_index("domain", index_type="BITMAP", replace=True)
        ds.create_scalar_index("freshness_state", index_type="BITMAP", replace=True)

        # Clean old R2 prefix then upload non-_versions files first, _versions/ last.
        paginator = s3.get_paginator("list_objects_v2")
        old_keys = []
        for page in paginator.paginate(Bucket=BUCKET, Prefix=REGISTRY_PREFIX + "/"):
            for obj in page.get("Contents", []):
                old_keys.append({"Key": obj["Key"]})
        for i in range(0, len(old_keys), 1000):
            s3.delete_objects(Bucket=BUCKET, Delete={"Objects": old_keys[i : i + 1000]})

        regular_files: list[tuple[str, str]] = []
        version_files: list[tuple[str, str]] = []
        for root, _, files in os.walk(local_dir):
            for fname in files:
                full = os.path.join(root, fname)
                rel = os.path.relpath(full, local_dir).replace(os.sep, "/")
                dest = f"{REGISTRY_PREFIX}/{rel}"
                if rel.startswith("_versions/"):
                    version_files.append((full, dest))
                else:
                    regular_files.append((full, dest))
        for full, dest in regular_files + version_files:
            s3.upload_file(full, BUCKET, dest)

    # Suppress unused warning on shutil import if refactored
    _ = shutil
    return len(rows)


def cmd_sync(conn, reset_decisions: bool = False) -> None:
    now = datetime.now(timezone.utc)
    s3 = _s3_client()
    live_schedules = _fetch_trigger_schedules()

    with conn.cursor() as cur:
        cur.execute(DDL)

        for sd in SOURCES:
            # Upsert definition — preserve operator toggle unless --reset-decisions.
            if reset_decisions:
                cur.execute(
                    """
                    INSERT INTO ops.data_source_registry (
                        source_id, display_name, domain, is_enabled, status_reason,
                        acquisition_mode, expected_cadence, cadence_hours, cron_expr,
                        trigger_task_id, compute_target, ops_ledger_table, ops_ledger_where,
                        r2_uris, upstream_url, notes
                    ) VALUES (
                        %s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s
                    )
                    ON CONFLICT (source_id) DO UPDATE SET
                        display_name = EXCLUDED.display_name,
                        domain = EXCLUDED.domain,
                        is_enabled = EXCLUDED.is_enabled,
                        status_reason = EXCLUDED.status_reason,
                        toggled_at = now(),
                        acquisition_mode = EXCLUDED.acquisition_mode,
                        expected_cadence = EXCLUDED.expected_cadence,
                        cadence_hours = EXCLUDED.cadence_hours,
                        cron_expr = EXCLUDED.cron_expr,
                        trigger_task_id = EXCLUDED.trigger_task_id,
                        compute_target = EXCLUDED.compute_target,
                        ops_ledger_table = EXCLUDED.ops_ledger_table,
                        ops_ledger_where = EXCLUDED.ops_ledger_where,
                        r2_uris = EXCLUDED.r2_uris,
                        upstream_url = EXCLUDED.upstream_url,
                        notes = EXCLUDED.notes
                    """,
                    (
                        sd.source_id, sd.display_name, sd.domain, sd.default_enabled, sd.default_reason,
                        sd.acquisition_mode, sd.expected_cadence, sd.cadence_hours, sd.cron_expr,
                        sd.trigger_task_id, sd.compute_target, sd.ops_ledger_table, sd.ops_ledger_where,
                        list(sd.r2_uris), sd.upstream_url, sd.notes,
                    ),
                )
            else:
                cur.execute(
                    """
                    INSERT INTO ops.data_source_registry (
                        source_id, display_name, domain, is_enabled, status_reason,
                        acquisition_mode, expected_cadence, cadence_hours, cron_expr,
                        trigger_task_id, compute_target, ops_ledger_table, ops_ledger_where,
                        r2_uris, upstream_url, notes
                    ) VALUES (
                        %s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s
                    )
                    ON CONFLICT (source_id) DO UPDATE SET
                        display_name = EXCLUDED.display_name,
                        domain = EXCLUDED.domain,
                        status_reason = CASE
                            WHEN ops.data_source_registry.toggled_by = 'operator' THEN ops.data_source_registry.status_reason
                            ELSE EXCLUDED.status_reason
                        END,
                        acquisition_mode = EXCLUDED.acquisition_mode,
                        expected_cadence = EXCLUDED.expected_cadence,
                        cadence_hours = EXCLUDED.cadence_hours,
                        cron_expr = EXCLUDED.cron_expr,
                        trigger_task_id = EXCLUDED.trigger_task_id,
                        compute_target = EXCLUDED.compute_target,
                        ops_ledger_table = EXCLUDED.ops_ledger_table,
                        ops_ledger_where = EXCLUDED.ops_ledger_where,
                        r2_uris = EXCLUDED.r2_uris,
                        upstream_url = EXCLUDED.upstream_url,
                        notes = EXCLUDED.notes
                    """,
                    (
                        sd.source_id, sd.display_name, sd.domain, sd.default_enabled, sd.default_reason,
                        sd.acquisition_mode, sd.expected_cadence, sd.cadence_hours, sd.cron_expr,
                        sd.trigger_task_id, sd.compute_target, sd.ops_ledger_table, sd.ops_ledger_where,
                        list(sd.r2_uris), sd.upstream_url, sd.notes,
                    ),
                )

            cur.execute(
                "SELECT is_enabled, acquisition_mode, cadence_hours, cron_expr, trigger_task_id FROM ops.data_source_registry WHERE source_id = %s",
                (sd.source_id,),
            )
            is_enabled, acq_mode, cad_hours, cron_expr, trig_id = cur.fetchone()

            # Use live Trigger cron if registered & active
            effective_cron = cron_expr
            if trig_id and trig_id in live_schedules and live_schedules[trig_id]["active"]:
                effective_cron = live_schedules[trig_id]["cron"] or cron_expr

            ledger_info = _probe_ledger(cur, sd.ops_ledger_table, sd.ops_ledger_where) if sd.ops_ledger_table else {}
            r2_dt, r2_wm = _probe_r2_freshness(s3, sd.r2_uris)

            last_ingested = ledger_info.get("last_ok_at") or r2_dt
            if ledger_info.get("last_ok_at") and r2_dt and r2_dt > ledger_info["last_ok_at"]:
                # Keep ledger timestamp for explicit runs, fall back to R2 if ledger far behind.
                if (r2_dt - ledger_info["last_ok_at"]) > timedelta(days=7):
                    last_ingested = r2_dt
            watermark = ledger_info.get("watermark") or r2_wm
            last_status = ledger_info.get("last_any_status") or ledger_info.get("last_ok_status") or ("r2_present" if r2_dt else None)

            last_expected = None
            next_expected = None
            if is_enabled and effective_cron:
                last_expected, next_expected = last_and_next_cron(effective_cron, now)
            elif is_enabled and cad_hours:
                last_expected = now - timedelta(hours=cad_hours)

            freshness = _compute_freshness(
                is_enabled=is_enabled,
                acquisition_mode=acq_mode,
                cadence_hours=cad_hours,
                last_ingested_at=last_ingested,
                last_expected_at=last_expected,
                last_any_at=ledger_info.get("last_any_at"),
                last_any_status=ledger_info.get("last_any_status"),
                now=now,
            )

            cur.execute(
                """
                UPDATE ops.data_source_registry
                SET last_ingested_at = %s,
                    last_data_watermark = %s,
                    last_run_status = %s,
                    last_expected_at = %s,
                    next_expected_at = %s,
                    freshness_state = %s,
                    synced_at = now()
                WHERE source_id = %s
                """,
                (last_ingested, watermark, last_status, last_expected, next_expected, freshness, sd.source_id),
            )
        cur.execute(
            "DELETE FROM ops.data_source_registry WHERE NOT (source_id = ANY(%s))",
            ([s.source_id for s in SOURCES],),
        )
    conn.commit()
    n = _mirror_to_lance(conn, s3)
    print(f"Synced {n} data sources -> ops.data_source_registry & {REGISTRY_URI}")


def cmd_toggle(conn, source_id: str, enabled: bool, reason: str) -> None:
    s3 = _s3_client()
    with conn.cursor() as cur:
        cur.execute(DDL)
        cur.execute(
            "SELECT acquisition_mode, cadence_hours, last_ingested_at, last_expected_at, cron_expr, trigger_task_id FROM ops.data_source_registry WHERE source_id = %s",
            (source_id,),
        )
        row = cur.fetchone()
        if not row:
            raise SystemExit(f"Unknown source_id: {source_id}")
        acq_mode, cad_hours, last_ingested, last_expected, cron_expr, trig_id = row
        now = datetime.now(timezone.utc)
        freshness = _compute_freshness(
            is_enabled=enabled,
            acquisition_mode=acq_mode,
            cadence_hours=cad_hours,
            last_ingested_at=last_ingested,
            last_expected_at=last_expected,
            last_any_at=None,
            last_any_status=None,
            now=now,
        )
        cur.execute(
            """
            UPDATE ops.data_source_registry
            SET is_enabled = %s,
                status_reason = %s,
                toggled_by = 'operator',
                toggled_at = now(),
                freshness_state = %s,
                synced_at = now()
            WHERE source_id = %s
            """,
            (enabled, reason, freshness, source_id),
        )
    conn.commit()
    _mirror_to_lance(conn, s3)
    print(f"Updated {source_id}: is_enabled={enabled} freshness_state={freshness} reason={reason!r}")
    if trig_id and cron_expr:
        action = "uncomment" if enabled else "comment out"
        print(f"NOTE: Also {action} cron in src/trigger/ for task '{trig_id}' and run `npx trigger.dev@4.5.8 deploy`.")


def _fmt_dt(dt: datetime | None) -> str:
    if not dt:
        return "-"
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%MZ")


def cmd_show(conn, *, filt: str, domain: str | None, markdown: bool, as_json: bool) -> None:
    with conn.cursor() as cur:
        cur.execute(DDL)
        clauses = ["TRUE"]
        params: list[Any] = []
        if filt == "enabled":
            clauses.append("is_enabled = TRUE")
        elif filt == "disabled":
            clauses.append("is_enabled = FALSE")
        elif filt == "overdue":
            clauses.append("freshness_state IN ('OVERDUE', 'ERROR')")
        elif filt == "manual":
            clauses.append("acquisition_mode = 'manual_landing'")
        if domain:
            clauses.append("domain = %s")
            params.append(domain)

        cur.execute(
            f"""
            SELECT source_id, display_name, domain, is_enabled, freshness_state,
                   last_ingested_at, last_data_watermark, last_expected_at, next_expected_at,
                   expected_cadence, cron_expr, acquisition_mode, status_reason
            FROM ops.data_source_registry
            WHERE {' AND '.join(clauses)}
            ORDER BY domain, source_id
            """,
            params,
        )
        rows = cur.fetchall()

    if as_json:
        keys = [
            "source_id", "display_name", "domain", "is_enabled", "freshness_state",
            "last_ingested_at", "last_data_watermark", "last_expected_at", "next_expected_at",
            "expected_cadence", "cron_expr", "acquisition_mode", "status_reason",
        ]
        print(json.dumps([dict(zip(keys, [str(v) if isinstance(v, datetime) else v for v in r])) for r in rows], indent=2))
        return

    if markdown:
        print("| Source ID | Domain | Enabled | State | Last Ingested | Watermark | Last Expected | Cadence / Cron | Mode | Decision / Reason |")
        print("|---|---|---|---|---|---|---|---|---|---|")
        for sid, _name, dom, en, st, li, wm, le, _ne, cad, cron, mode, reason in rows:
            cc = f"{cad} (`{cron}`)" if cron else cad
            print(f"| `{sid}` | {dom} | {'YES' if en else 'NO'} | **{st}** | {_fmt_dt(li)} | `{wm or '-'}` | {_fmt_dt(le)} | {cc} | {mode} | {reason} |")
        return

    # Plain summary table
    counts: dict[str, int] = {}
    for r in rows:
        counts[r[4]] = counts.get(r[4], 0) + 1
    print(f"Total: {len(rows)} sources | " + " | ".join(f"{k}={v}" for k, v in sorted(counts.items())))
    print("-" * 138)
    print(f"{'SOURCE_ID':<28} {'EN':<3} {'STATE':<20} {'LAST_INGESTED':<17} {'WATERMARK':<18} {'LAST_EXPECTED':<17} {'CADENCE':<11} {'REASON'}")
    print("-" * 138)
    for sid, _name, _dom, en, st, li, wm, le, _ne, cad, _cron, _mode, reason in rows:
        print(f"{sid:<28} {'Y' if en else 'N':<3} {st:<20} {_fmt_dt(li):<17} {(wm or '-')[:17]:<18} {_fmt_dt(le):<17} {cad:<11} {reason[:40]}")


def main() -> None:
    import psycopg

    parser = argparse.ArgumentParser(description="Canonical data source governance & freshness registry")
    parser.add_argument("--sync", action="store_true", help="Refresh ops.data_source_registry + R2 Lance mirror")
    parser.add_argument("--reset-decisions", action="store_true", help="Reset is_enabled/status_reason to defaults during --sync")
    parser.add_argument("--enable", metavar="SOURCE_ID", help="Enable a data source")
    parser.add_argument("--disable", metavar="SOURCE_ID", help="Disable a data source")
    parser.add_argument("--reason", default="", help="Reason for enable/disable toggle")
    parser.add_argument("--filter", default="all", choices=["all", "enabled", "disabled", "overdue", "manual"])
    parser.add_argument("--domain", default=None)
    parser.add_argument("--markdown", action="store_true")
    parser.add_argument("--json", action="store_true")
    args = parser.parse_args()

    dsn = os.environ["HQX_DB_URL_POOLED"]
    with psycopg.connect(dsn, connect_timeout=20) as conn:
        if args.enable:
            cmd_toggle(conn, args.enable, True, args.reason or "re-enabled by operator")
        elif args.disable:
            if not args.reason:
                raise SystemExit("--reason is required with --disable")
            cmd_toggle(conn, args.disable, False, args.reason)
        elif args.sync:
            cmd_sync(conn, reset_decisions=args.reset_decisions)
            cmd_show(conn, filt=args.filter, domain=args.domain, markdown=args.markdown, as_json=args.json)
        else:
            cmd_show(conn, filt=args.filter, domain=args.domain, markdown=args.markdown, as_json=args.json)


if __name__ == "__main__":
    main()
