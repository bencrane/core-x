"""Modal & CLI pipeline — Docket-to-Entity Crosswalk & Unified Corporate/Litigation Signal Mart.

Modal app: ``corporate-disclosure-signals-pipelines`` (ledger: ``ops.corporate_disclosure_signals_runs``).
100% brand-neutral derived analytical pipeline in DuckDB reading upstream R2 Lance v2.1 tables:
  - ``edgar_filer_profiles``
  - ``edgar_ma_friction_disclosures``
  - ``edgar_8k_item_events``
  - ``edgar_periodic_legal_proceedings``
  - ``civil_commercial_dockets``
  - ``edgar_form_d`` (institutional private-placement operating companies)
  - ``sec_adv_ucc_link`` (private-fund / private-credit backed portfolio borrowers)

Materializes two Gold Lance v2.1 marts on Cloudflare R2 (`s3://data-sink/active/`):
  1. ``docket_entity_crosswalk``
     Deterministic party resolution matching Federal District & Delaware Chancery/CCLD
     plaintiffs and defendants against small/mid-cap public issuers and PE/private-fund-backed
     operating companies with strict uniqueness & corporate-designator anti-collision guards.
  2. ``corporate_legal_signal_events``
     Unified, normalized multi-consumer corporate & commercial-litigation signal table
     (`entity_name`, `cik_or_id`, `signal_category`, `event_date`, `source_url`,
     `exact_trigger_excerpt`, `context_summary`, plus `signal_uid`, `ticker`, `entity_segment`,
     `filer_category`, `public_float_usd`, `signal_subtype`, `severity_score`, `source_type`,
     `source_form_or_court`, `accession_or_docket_id`, `evidence_json`, `ingested_at`).
"""

from __future__ import annotations

import json
import shutil
import tempfile
from typing import Any

import modal

from core.name_norm import legal_name_base, name_norm
from pipelines._shared.public_ingest_common import (
    ACTIVE_BASE,
    MODAL_SECRETS,
    build_ingest_image,
    ledger_finish,
    ledger_start,
    post_trigger_callback,
    publish_duckdb_query_to_lance,
    r2_storage_options,
    utc_watermark,
)

FEED = "corporate_disclosure_signals"
LEDGER_TABLE = "corporate_disclosure_signals_runs"

CROSSWALK_URI = ACTIVE_BASE + "docket_entity_crosswalk/"
SIGNALS_URI = ACTIVE_BASE + "corporate_legal_signal_events/"

GENERIC_SINGLE_TOKEN_STOPWORDS = (
    "'ALPHA','APEX','SUMMIT','UNITED','FIRST','NATIONAL','GLOBAL','PREMIER','PRIME','DELTA',"
    "'OMEGA','CAPITAL','PARTNERS','HOLDINGS','VENTURES','ENTERPRISES','SOLUTIONS','SYSTEMS',"
    "'TECHNOLOGIES','GROUP','AMERICAN','PACIFIC','ATLANTIC','HERITAGE','LEGACY','LIBERTY',"
    "'PIONEER','PINNACLE','CATALYST','HORIZON','VANGUARD','MERIDIAN','NEXUS','VERTEX','MATRIX',"
    "'QUANTUM','SYNERGY','PHOENIX','TITAN','ATLAS','ORION','NOVA','ZENITH','TRUST','ENERGY',"
    "'HEALTH','MEDICAL','SERVICES','MANAGEMENT','PROPERTIES','REALTY','LOGISTICS','NETWORK'"
)

CORP_DESIGNATOR_REGEX = (
    "\\b(INC\\.?|LLC|L\\.L\\.C\\.?|CORP\\.?|CORPORATION|COMPANY|CO\\.?|LTD\\.?|L\\.P\\.?|LP|LLP|"
    "HOLDINGS?|PARTNERS?|GROUP|TECHNOLOGIES|THERAPEUTICS|BIOSCIENCES|PHARMACEUTICALS|"
    "SYSTEMS|SOLUTIONS|ENTERPRISES|INDUSTRIES|CAPITAL|VENTURES|FINANCIAL|BANK|PLC|N\\.A\\.)\\b"
)

image = build_ingest_image(local_packages=("pipelines.corporate_disclosure_signals",))
app = modal.App("corporate-disclosure-signals-pipelines", image=image)


def build_corporate_disclosure_signals(
    *,
    include_large_cap_dockets: bool = False,
    trigger_callback_url: str | None = None,
) -> dict[str, Any]:
    """Build docket_entity_crosswalk and corporate_legal_signal_events in DuckDB and publish to R2."""
    import duckdb
    import lance

    stage = tempfile.mkdtemp(prefix="corp_signals_")
    wm = utc_watermark()
    so = r2_storage_options()

    rid_xw = ledger_start(LEDGER_TABLE, FEED, "docket_entity_crosswalk", CROSSWALK_URI)
    rid_sg = ledger_start(LEDGER_TABLE, FEED, "corporate_legal_signal_events", SIGNALS_URI)

    try:
        con = duckdb.connect(":memory:")
        con.execute("PRAGMA threads=8;")
        con.execute(f"PRAGMA temp_directory='{stage}';")

        # Register upstream Lance datasets with strict column projection (Rule 3)
        con.register(
            "t_filer_profiles",
            lance.dataset(
                ACTIVE_BASE + "edgar_filer_profiles/",
                storage_options=so,
            ).to_table(
                columns=[
                    "cik10",
                    "ticker",
                    "entity_name",
                    "normalized_legal_name",
                    "legal_name_base",
                    "filer_category",
                    "public_float_usd",
                    "market_cap_tier",
                    "is_small_or_mid_cap",
                ]
            ),
        )
        con.register(
            "t_ma_friction",
            lance.dataset(ACTIVE_BASE + "edgar_ma_friction_disclosures/", storage_options=so).to_table(),
        )
        con.register(
            "t_8k_events",
            lance.dataset(ACTIVE_BASE + "edgar_8k_item_events/", storage_options=so).to_table(),
        )
        con.register(
            "t_legal_proc",
            lance.dataset(ACTIVE_BASE + "edgar_periodic_legal_proceedings/", storage_options=so).to_table(),
        )
        con.register(
            "t_dockets",
            lance.dataset(ACTIVE_BASE + "civil_commercial_dockets/", storage_options=so).to_table(),
        )
        con.register(
            "t_adv_ucc",
            lance.dataset(ACTIVE_BASE + "sec_adv_ucc_link/", storage_options=so).to_table(
                columns=[
                    "crd_number",
                    "adviser_legal_name",
                    "debtor_name",
                    "debtor_state",
                    "filing_id",
                    "pc_flag",
                ]
            ),
        )
        con.register(
            "t_form_d",
            lance.dataset(ACTIVE_BASE + "edgar_form_d/", storage_options=so).to_table(
                columns=[
                    "primary_issuer_cik",
                    "primary_issuer_name",
                    "industry_group_type",
                    "investment_fund_type",
                    "is_40_act",
                    "total_offering_amount",
                    "total_amount_sold",
                    "filing_date",
                ]
            ),
        )

        ucc_nln = name_norm("debtor_name")
        ucc_base = legal_name_base(ucc_nln)
        fd_nln = name_norm("primary_issuer_name")
        fd_base = legal_name_base(fd_nln)

        # 1. Construct unified target corporate entity spine (public issuers + PE/private-credit borrowers + Form D institutional operating issuers)
        con.execute(
            f"""
            CREATE OR REPLACE TEMP TABLE target_entities AS
            WITH public_co AS (
                SELECT
                    cik10 AS entity_id,
                    entity_name,
                    ticker,
                    normalized_legal_name,
                    legal_name_base,
                    CASE
                        WHEN market_cap_tier = 'mid_cap' THEN 'mid_cap_public'
                        WHEN market_cap_tier = 'small_cap' THEN 'small_cap_public'
                        WHEN market_cap_tier = 'micro_cap' THEN 'micro_cap_public'
                        WHEN market_cap_tier = 'large_cap' THEN 'large_cap_public'
                        ELSE 'small_cap_public'
                    END AS entity_segment,
                    filer_category,
                    public_float_usd,
                    is_small_or_mid_cap AS is_target_midmarket_or_pe,
                    'edgar_public_issuer' AS spine_source,
                    CAST(NULL AS VARCHAR) AS sponsor_or_lender_name,
                    1 AS source_priority
                FROM t_filer_profiles
                WHERE normalized_legal_name IS NOT NULL
            ),
            pe_ucc_borrowers AS (
                SELECT
                    'UCC_CRD_' || CAST(crd_number AS VARCHAR) || '_' || md5({ucc_nln})[1:10] AS entity_id,
                    debtor_name AS entity_name,
                    CAST(NULL AS VARCHAR) AS ticker,
                    {ucc_nln} AS normalized_legal_name,
                    {ucc_base} AS legal_name_base,
                    'pe_or_private_backed' AS entity_segment,
                    'Private-Fund / Private-Credit Backed' AS filer_category,
                    CAST(NULL AS DOUBLE) AS public_float_usd,
                    TRUE AS is_target_midmarket_or_pe,
                    'sec_adv_ucc_borrower' AS spine_source,
                    adviser_legal_name AS sponsor_or_lender_name,
                    2 AS source_priority
                FROM t_adv_ucc
                WHERE debtor_name IS NOT NULL AND {ucc_nln} IS NOT NULL
                QUALIFY row_number() OVER (PARTITION BY {ucc_nln} ORDER BY pc_flag DESC NULLS LAST) = 1
            ),
            form_d_operating AS (
                SELECT
                    lpad(trim(CAST(primary_issuer_cik AS VARCHAR)), 10, '0') AS entity_id,
                    primary_issuer_name AS entity_name,
                    CAST(NULL AS VARCHAR) AS ticker,
                    {fd_nln} AS normalized_legal_name,
                    {fd_base} AS legal_name_base,
                    'pe_or_private_backed' AS entity_segment,
                    'Institutional Form D Operating Company' AS filer_category,
                    CAST(NULL AS DOUBLE) AS public_float_usd,
                    TRUE AS is_target_midmarket_or_pe,
                    'edgar_form_d_operating' AS spine_source,
                    CAST(NULL AS VARCHAR) AS sponsor_or_lender_name,
                    3 AS source_priority
                FROM t_form_d
                WHERE primary_issuer_cik IS NOT NULL
                  AND primary_issuer_name IS NOT NULL
                  AND COALESCE(lower(CAST(is_40_act AS VARCHAR)), '') NOT IN ('true', 'yes', '1')
                  AND COALESCE(trim(CAST(investment_fund_type AS VARCHAR)), '') = ''
                  AND COALESCE(CAST(industry_group_type AS VARCHAR), '') NOT ILIKE '%Pooled Investment%'
                  AND COALESCE(CAST(industry_group_type AS VARCHAR), '') NOT ILIKE '%Banking%'
                  AND NOT regexp_matches(upper(primary_issuer_name), '\\b(FUND|LP|L\\.P\\.|PARTNERS LP|CAPITAL PARTNERS|VENTURE|FEEDER|MASTER|SPV|SERIES|TRUST)\\b')
                  AND (
                      COALESCE(TRY_CAST(total_amount_sold AS DOUBLE), 0) >= 3000000
                      OR COALESCE(TRY_CAST(total_offering_amount AS DOUBLE), 0) >= 5000000
                  )
                QUALIFY row_number() OVER (PARTITION BY primary_issuer_cik ORDER BY filing_date DESC NULLS LAST) = 1
            ),
            unioned AS (
                SELECT * FROM public_co
                UNION ALL
                SELECT * FROM pe_ucc_borrowers
                UNION ALL
                SELECT * FROM form_d_operating
            )
            SELECT *
            FROM unioned
            WHERE length(COALESCE(normalized_legal_name, '')) >= 5
            QUALIFY row_number() OVER (PARTITION BY normalized_legal_name ORDER BY source_priority ASC) = 1
            """
        )

        # Compute base-name collision frequency across the target entity universe
        con.execute(
            """
            CREATE OR REPLACE TEMP TABLE target_entities_indexed AS
            SELECT
                t.*,
                count(*) OVER (PARTITION BY t.legal_name_base) AS base_collision_count
            FROM target_entities t
            """
        )

        # 2. Cross-reference civil_commercial_dockets parties (plaintiff + defendant) against target_entities_indexed
        con.execute(
            f"""
            CREATE OR REPLACE TEMP TABLE docket_matches AS
            WITH party_sides AS (
                SELECT
                    docket_uid,
                    source_stream,
                    court_id,
                    court_name,
                    jurisdiction_tier,
                    docket_number,
                    date_filed,
                    case_name,
                    'plaintiff' AS party_role,
                    plaintiff_raw AS matched_party_raw,
                    plaintiff_name_norm AS party_name_norm,
                    plaintiff_legal_base AS party_legal_base,
                    defendant_raw AS counterparty_raw,
                    nature_of_suit,
                    claim_categories,
                    entry_type,
                    source_url,
                    docket_excerpt
                FROM t_dockets
                WHERE plaintiff_name_norm IS NOT NULL
                UNION ALL
                SELECT
                    docket_uid,
                    source_stream,
                    court_id,
                    court_name,
                    jurisdiction_tier,
                    docket_number,
                    date_filed,
                    case_name,
                    'defendant' AS party_role,
                    defendant_raw AS matched_party_raw,
                    defendant_name_norm AS party_name_norm,
                    defendant_legal_base AS party_legal_base,
                    plaintiff_raw AS counterparty_raw,
                    nature_of_suit,
                    claim_categories,
                    entry_type,
                    source_url,
                    docket_excerpt
                FROM t_dockets
                WHERE defendant_name_norm IS NOT NULL
            ),
            exact_matches AS (
                SELECT
                    p.*,
                    e.entity_id,
                    e.entity_name,
                    e.ticker,
                    e.entity_segment,
                    e.filer_category,
                    e.public_float_usd,
                    e.is_target_midmarket_or_pe,
                    e.spine_source,
                    e.sponsor_or_lender_name,
                    'exact_normalized_legal_name' AS match_method,
                    1 AS match_rank
                FROM party_sides p
                INNER JOIN target_entities_indexed e
                    ON p.party_name_norm = e.normalized_legal_name
                WHERE length(p.party_name_norm) >= 6
                  AND (
                      regexp_matches(upper(p.matched_party_raw), '{CORP_DESIGNATOR_REGEX}')
                      OR array_length(string_split(p.party_name_norm, ' ')) >= 2
                  )
            ),
            base_matches AS (
                SELECT
                    p.*,
                    e.entity_id,
                    e.entity_name,
                    e.ticker,
                    e.entity_segment,
                    e.filer_category,
                    e.public_float_usd,
                    e.is_target_midmarket_or_pe,
                    e.spine_source,
                    e.sponsor_or_lender_name,
                    'distinctive_legal_name_base' AS match_method,
                    2 AS match_rank
                FROM party_sides p
                INNER JOIN target_entities_indexed e
                    ON p.party_legal_base = e.legal_name_base
                WHERE p.party_legal_base IS NOT NULL
                  AND length(p.party_legal_base) >= 8
                  AND p.party_legal_base NOT IN ({GENERIC_SINGLE_TOKEN_STOPWORDS})
                  AND e.base_collision_count = 1
                  AND regexp_matches(upper(p.matched_party_raw), '{CORP_DESIGNATOR_REGEX}')
            )
            SELECT
                md5(docket_uid || '::' || party_role || '::' || entity_id)[1:24] AS crosswalk_uid,
                docket_uid,
                entity_id,
                entity_name,
                ticker,
                entity_segment,
                filer_category,
                public_float_usd,
                is_target_midmarket_or_pe,
                spine_source,
                sponsor_or_lender_name,
                match_method,
                party_role,
                matched_party_raw,
                counterparty_raw,
                source_stream,
                court_id,
                court_name,
                jurisdiction_tier,
                docket_number,
                date_filed,
                case_name,
                nature_of_suit,
                claim_categories,
                entry_type,
                source_url,
                docket_excerpt,
                now() AS ingested_at
            FROM (
                SELECT * FROM exact_matches
                UNION ALL
                SELECT * FROM base_matches
            )
            QUALIFY row_number() OVER (
                PARTITION BY docket_uid, entity_id
                ORDER BY match_rank ASC, party_role ASC
            ) = 1
            """
        )

        n_xw, idx_xw = publish_duckdb_query_to_lance(
            con,
            "SELECT * FROM docket_matches",
            CROSSWALK_URI,
            btree_cols=["crosswalk_uid", "docket_uid", "entity_id", "date_filed"],
            bitmap_cols=["entity_segment", "spine_source", "match_method", "jurisdiction_tier"],
            stage_root=stage,
        )

        # 3. Materialize unified brand-neutral Gold signal table across all 4 categories
        docket_filter_clause = (
            "TRUE" if include_large_cap_dockets else "is_target_midmarket_or_pe = TRUE"
        )

        signals_sql = f"""
            WITH cat1_ma_friction AS (
                SELECT
                    md5('ma_friction::' || disclosure_uid)[1:24] AS signal_uid,
                    entity_name,
                    cik10 AS cik_or_id,
                    ticker,
                    CASE
                        WHEN market_cap_tier = 'mid_cap' THEN 'mid_cap_public'
                        WHEN market_cap_tier = 'micro_cap' THEN 'micro_cap_public'
                        ELSE 'small_cap_public'
                    END AS entity_segment,
                    filer_category,
                    public_float_usd,
                    'post_ma_earnout_escrow_friction' AS signal_category,
                    friction_subtype AS signal_subtype,
                    CAST(
                        CASE
                            WHEN has_active_litigation_or_arbitration AND friction_subtype IN ('earnout_dispute', 'indemnification_or_escrow_claim', 'contested_purchase_agreement') THEN 92
                            WHEN friction_subtype IN ('earnout_dispute', 'working_capital_dispute', 'indemnification_or_escrow_claim') THEN 85
                            ELSE 78
                        END AS INTEGER
                    ) AS severity_score,
                    filing_date AS event_date,
                    'edgar_' || lower(replace(replace(form_type, '/A', ''), '-', '')) AS source_type,
                    form_type AS source_form_or_court,
                    accession_number AS accession_or_docket_id,
                    filing_url AS source_url,
                    exact_trigger_excerpt,
                    entity_name || COALESCE(' (' || ticker || ')', '') || ' [' || COALESCE(market_cap_tier, 'small/mid-cap')
                        || '] disclosed ' || replace(friction_subtype, '_', ' ')
                        || ' in Form ' || form_type || ' filed ' || CAST(filing_date AS VARCHAR)
                        || COALESCE(' (amount referenced: ' || dollar_amount_mentioned || ')', '')
                        || CASE WHEN has_active_litigation_or_arbitration THEN ' with active litigation/arbitration.' ELSE '.' END
                        AS context_summary,
                    json_object(
                        'accession_number', accession_number,
                        'form_type', form_type,
                        'friction_subtype', friction_subtype,
                        'has_active_litigation_or_arbitration', has_active_litigation_or_arbitration,
                        'dollar_amount_mentioned', dollar_amount_mentioned,
                        'public_float_usd', public_float_usd
                    )::VARCHAR AS evidence_json
                FROM t_ma_friction
                WHERE is_small_or_mid_cap = TRUE
                  AND NOT regexp_matches(upper(entity_name), '\\bETF\\b')
            ),
            cat2_exec_governance AS (
                SELECT
                    md5('exec_gov::' || event_uid)[1:24] AS signal_uid,
                    entity_name,
                    cik10 AS cik_or_id,
                    ticker,
                    CASE
                        WHEN market_cap_tier = 'large_cap' THEN 'large_cap_public'
                        WHEN market_cap_tier = 'mid_cap' THEN 'mid_cap_public'
                        WHEN market_cap_tier = 'micro_cap' THEN 'micro_cap_public'
                        ELSE 'small_cap_public'
                    END AS entity_segment,
                    filer_category,
                    public_float_usd,
                    'executive_departure_governance_red_flag' AS signal_category,
                    CASE
                        WHEN has_target_exec_exit AND paired_4_02_within_90d THEN 'exec_exit_paired_restatement_4_02'
                        WHEN has_target_exec_exit AND has_affirmative_disagreement THEN 'exec_exit_with_affirmative_disagreement'
                        WHEN has_target_exec_exit AND paired_4_01_within_90d THEN 'exec_exit_paired_auditor_change_4_01'
                        WHEN has_item_4_02 THEN 'financial_non_reliance_item_4_02'
                        WHEN has_item_4_01 AND has_affirmative_disagreement THEN 'auditor_change_with_disagreement_4_01'
                        WHEN has_item_4_01 THEN 'auditor_change_item_4_01'
                        ELSE 'abrupt_c_suite_or_gc_exit_5_02'
                    END AS signal_subtype,
                    CAST(
                        CASE
                            WHEN has_target_exec_exit AND (paired_4_02_within_90d OR has_affirmative_disagreement) THEN 97
                            WHEN has_target_exec_exit AND paired_4_01_within_90d THEN 94
                            WHEN has_item_4_02 THEN 91
                            WHEN has_item_4_01 AND (has_affirmative_disagreement OR has_material_weakness) THEN 89
                            WHEN has_target_exec_exit AND is_abrupt_departure THEN 84
                            ELSE 76
                        END AS INTEGER
                    ) AS severity_score,
                    filing_date AS event_date,
                    'edgar_8k' AS source_type,
                    form_type || ' (' || items_reported || ')' AS source_form_or_court,
                    accession_number AS accession_or_docket_id,
                    filing_url AS source_url,
                    exact_trigger_excerpt,
                    entity_name || COALESCE(' (' || ticker || ')', '') || ' filed Form ' || form_type
                        || ' (Items ' || items_reported || ') on ' || CAST(filing_date AS VARCHAR)
                        || COALESCE(': departure affecting ' || departed_roles, '')
                        || CASE
                            WHEN has_target_exec_exit AND paired_4_02_within_90d THEN ' [PAIRED WITH ITEM 4.02 NON-RELIANCE/RESTATEMENT ' || COALESCE(paired_4_02_accession, '') || ']'
                            WHEN has_item_4_02 THEN ' [ITEM 4.02 NON-RELIANCE / FINANCIAL RESTATEMENT]'
                            ELSE ''
                           END
                        || CASE
                            WHEN has_target_exec_exit AND paired_4_01_within_90d THEN ' [PAIRED WITH ITEM 4.01 AUDITOR CHANGE ' || COALESCE(paired_4_01_accession, '') || ']'
                            WHEN has_item_4_01 THEN ' [ITEM 4.01 AUDITOR CHANGE]'
                            ELSE ''
                           END
                        || CASE WHEN has_affirmative_disagreement THEN ' [AFFIRMATIVE DISAGREEMENT / INVESTIGATION LANGUAGE]' ELSE '' END
                        || '.' AS context_summary,
                    json_object(
                        'accession_number', accession_number,
                        'items_reported', items_reported,
                        'departed_roles', departed_roles,
                        'is_abrupt_departure', is_abrupt_departure,
                        'has_affirmative_disagreement', has_affirmative_disagreement,
                        'has_non_reliance', has_non_reliance,
                        'has_material_weakness', has_material_weakness,
                        'paired_4_01_accession', paired_4_01_accession,
                        'paired_4_02_accession', paired_4_02_accession
                    )::VARCHAR AS evidence_json
                FROM t_8k_events
                WHERE is_small_or_mid_cap = TRUE
                   OR paired_4_02_within_90d = TRUE
                   OR paired_4_01_within_90d = TRUE
                   OR has_affirmative_disagreement = TRUE
            ),
            cat3_first_time_reg AS (
                SELECT
                    md5('first_reg::' || disclosure_uid)[1:24] AS signal_uid,
                    entity_name,
                    cik10 AS cik_or_id,
                    ticker,
                    CASE
                        WHEN market_cap_tier = 'mid_cap' THEN 'mid_cap_public'
                        WHEN market_cap_tier = 'micro_cap' THEN 'micro_cap_public'
                        ELSE 'small_cap_public'
                    END AS entity_segment,
                    filer_category,
                    public_float_usd,
                    'first_time_regulatory_disclosure' AS signal_category,
                    'first_time_' || lower(replace(COALESCE(newly_disclosed_agencies, agencies_mentioned), ',', '_'))
                        || '_' || lower(split_part(COALESCE(newly_disclosed_instruments, instruments_mentioned), ',', 1))
                        AS signal_subtype,
                    CAST(
                        CASE
                            WHEN COALESCE(newly_disclosed_agencies, '') LIKE '%DOJ%' OR COALESCE(newly_disclosed_instruments, '') LIKE '%wells_notice%' THEN 95
                            ELSE 90
                        END AS INTEGER
                    ) AS severity_score,
                    filing_date AS event_date,
                    'edgar_' || lower(replace(replace(form_type, '/A', ''), '-', '')) AS source_type,
                    form_type AS source_form_or_court,
                    accession_number AS accession_or_docket_id,
                    filing_url AS source_url,
                    exact_trigger_excerpt,
                    entity_name || COALESCE(' (' || ticker || ')', '') || ' disclosed a first-time '
                        || COALESCE(newly_disclosed_agencies, agencies_mentioned) || ' '
                        || replace(COALESCE(newly_disclosed_instruments, instruments_mentioned), '_', ' ')
                        || ' in Form ' || form_type || ' filed ' || CAST(filing_date AS VARCHAR)
                        || ' (verified absent in prior periodic filing ' || COALESCE(prior_accession_number, 'baseline')
                        || COALESCE(' filed ' || CAST(prior_filing_date AS VARCHAR), '') || ').'
                        AS context_summary,
                    json_object(
                        'accession_number', accession_number,
                        'prior_accession_number', prior_accession_number,
                        'prior_filing_date', CAST(prior_filing_date AS VARCHAR),
                        'newly_disclosed_agencies', newly_disclosed_agencies,
                        'newly_disclosed_instruments', newly_disclosed_instruments,
                        'prior_agencies_mentioned', prior_agencies_mentioned
                    )::VARCHAR AS evidence_json
                FROM t_legal_proc
                WHERE is_first_time_regulatory_disclosure = TRUE
                  AND is_small_or_mid_cap = TRUE
                  AND NOT regexp_matches(upper(entity_name), '\\bETF\\b')
            ),
            cat4_docket_crossref AS (
                SELECT
                    md5('docket_xref::' || crosswalk_uid)[1:24] AS signal_uid,
                    entity_name,
                    entity_id AS cik_or_id,
                    ticker,
                    entity_segment,
                    filer_category,
                    public_float_usd,
                    'commercial_docket_filing' AS signal_category,
                    jurisdiction_tier || '_' || split_part(claim_categories, ',', 1) AS signal_subtype,
                    CAST(
                        CASE
                            WHEN jurisdiction_tier IN ('delaware_chancery', 'delaware_superior_ccld') THEN 90
                            WHEN claim_categories LIKE '%ma_earnout_escrow%' OR claim_categories LIKE '%trade_secrets%' OR claim_categories LIKE '%fiduciary_duty%' THEN 87
                            ELSE 81
                        END AS INTEGER
                    ) AS severity_score,
                    date_filed AS event_date,
                    source_stream AS source_type,
                    court_name AS source_form_or_court,
                    docket_number AS accession_or_docket_id,
                    source_url,
                    docket_excerpt AS exact_trigger_excerpt,
                    entity_name || COALESCE(' (' || ticker || ')', '')
                        || ' [' || replace(entity_segment, '_', ' ')
                        || COALESCE('; lender/sponsor: ' || sponsor_or_lender_name, '') || '] matched as '
                        || party_role || ' in ' || court_name || ' (' || docket_number || ', filed '
                        || CAST(date_filed AS VARCHAR) || ') vs. ' || COALESCE(counterparty_raw, 'counterparty')
                        || ' — claims: ' || replace(claim_categories, ',', ', ') || '.'
                        AS context_summary,
                    json_object(
                        'docket_uid', docket_uid,
                        'docket_number', docket_number,
                        'court_id', court_id,
                        'court_name', court_name,
                        'party_role', party_role,
                        'matched_party_raw', matched_party_raw,
                        'counterparty_raw', counterparty_raw,
                        'claim_categories', claim_categories,
                        'spine_source', spine_source,
                        'sponsor_or_lender_name', sponsor_or_lender_name,
                        'match_method', match_method
                    )::VARCHAR AS evidence_json
                FROM docket_matches
                WHERE {docket_filter_clause}
            )
            SELECT
                signal_uid,
                entity_name,
                cik_or_id,
                ticker,
                entity_segment,
                filer_category,
                public_float_usd,
                signal_category,
                signal_subtype,
                severity_score,
                event_date,
                source_type,
                source_form_or_court,
                accession_or_docket_id,
                source_url,
                exact_trigger_excerpt,
                context_summary,
                evidence_json,
                now() AS ingested_at
            FROM (
                SELECT * FROM cat1_ma_friction
                UNION ALL
                SELECT * FROM cat2_exec_governance
                UNION ALL
                SELECT * FROM cat3_first_time_reg
                UNION ALL
                SELECT * FROM cat4_docket_crossref
            )
            QUALIFY row_number() OVER (PARTITION BY signal_uid ORDER BY severity_score DESC) = 1
        """

        n_sg, idx_sg = publish_duckdb_query_to_lance(
            con,
            signals_sql,
            SIGNALS_URI,
            btree_cols=["signal_uid", "cik_or_id", "ticker", "event_date", "accession_or_docket_id"],
            bitmap_cols=["signal_category", "signal_subtype", "entity_segment", "source_type"],
            stage_root=stage,
        )

        cat_breakdown = dict(
            con.execute(
                f"SELECT signal_category, count(*) FROM ({signals_sql}) GROUP BY 1 ORDER BY 1"
            ).fetchall()
        )
        con.close()

        ledger_finish(LEDGER_TABLE, rid_xw, feed=FEED, dataset="docket_entity_crosswalk", dataset_uri=CROSSWALK_URI, status="success", rows_written=n_xw, indices_built=idx_xw, watermark=wm)
        ledger_finish(LEDGER_TABLE, rid_sg, feed=FEED, dataset="corporate_legal_signal_events", dataset_uri=SIGNALS_URI, status="success", rows_written=n_sg, indices_built=idx_sg, watermark=wm)

        payload = {
            "status": "success",
            "feed": FEED,
            "rows": n_sg,
            "docket_crosswalk_rows": n_xw,
            "signal_events_rows": n_sg,
            "category_breakdown": cat_breakdown,
        }
        post_trigger_callback(trigger_callback_url, payload)
        return payload
    except Exception as exc:
        err = f"{type(exc).__name__}: {exc}"
        ledger_finish(LEDGER_TABLE, rid_xw, feed=FEED, dataset="docket_entity_crosswalk", dataset_uri=CROSSWALK_URI, status="error", rows_written=0, indices_built=[], watermark=wm, error=err)
        ledger_finish(LEDGER_TABLE, rid_sg, feed=FEED, dataset="corporate_legal_signal_events", dataset_uri=SIGNALS_URI, status="error", rows_written=0, indices_built=[], watermark=wm, error=err)
        post_trigger_callback(trigger_callback_url, {"status": "error", "feed": FEED, "rows": 0, "error": err[:500]})
        raise
    finally:
        shutil.rmtree(stage, ignore_errors=True)


@app.function(
    secrets=MODAL_SECRETS,
    cpu=8,
    memory=32768,
    ephemeral_disk=524288,
    timeout=3600,
    retries=0,
)
def materialize_corporate_disclosure_signals(
    include_large_cap_dockets: bool = False,
    trigger_callback_url: str | None = None,
) -> dict[str, Any]:
    return build_corporate_disclosure_signals(
        include_large_cap_dockets=include_large_cap_dockets,
        trigger_callback_url=trigger_callback_url,
    )


if __name__ == "__main__":
    print(json.dumps(build_corporate_disclosure_signals(), indent=2))
