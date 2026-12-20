# Data Source Governance & Freshness Registry

Authoritative control plane for answering three questions about every primary data source in `s3://data-sink/`:

1. **When was it last ingested?** (`last_ingested_at` + `last_data_watermark`)
2. **When was it last supposed to be ingested?** (`last_expected_at` / `next_expected_at` derived from active Trigger.dev crons or expected cadence)
3. **Is ingestion enabled or disabled by operator decision?** (`is_enabled` + `status_reason` + `toggled_at`)

## Storage

- **HQX Postgres (authoritative):** `ops.data_source_registry`
- **Cloudflare R2 (Lance v2.1 mirror):** `s3://data-sink/active/data_source_registry/` (`BTREE(source_id)`, `BITMAP(domain, freshness_state)`)

## Operator Commands

```bash
# View current table across all sources
doppler run -p core-x -c prd -- .venv/bin/python scripts/data_source_status.py

# Filter views
doppler run -p core-x -c prd -- .venv/bin/python scripts/data_source_status.py --filter overdue
doppler run -p core-x -c prd -- .venv/bin/python scripts/data_source_status.py --filter disabled
doppler run -p core-x -c prd -- .venv/bin/python scripts/data_source_status.py --filter manual
doppler run -p core-x -c prd -- .venv/bin/python scripts/data_source_status.py --markdown

# Live sync from ops.*_runs ledgers + R2 + Trigger.dev schedules API
doppler run -p core-x -c prd -- .venv/bin/python scripts/data_source_status.py --sync

# Toggle an operator decision (persists across future --sync runs)
doppler run -p core-x -c prd -- .venv/bin/python scripts/data_source_status.py --disable sec_form_adv --reason "deferred per operator"
doppler run -p core-x -c prd -- .venv/bin/python scripts/data_source_status.py --enable sec_form_adv --reason "re-enabled"
```

## Domains

The registry tracks **89** primary data sources organized strictly by source domain (`commercial_real_estate`, `freight_hazmat`, `legal_judicial`, `environmental`, `regulatory_labor`, `state_registries`, `financial`, `govcon`, `healthcare`, `sba_credit`, `entity_geo`, `macro_reference`, `ip_securities`, `derived_marts`) with declarative pipeline and ledger names (zero brand-specific naming).

### Commercial Real Estate, Banking Call Reports, Freight/Hazmat, Judicial & Legal-Spend Pipelines

Deployed with Trigger.dev v4 schedules in `src/trigger/cre_freight_legal_schedules.ts`, `src/trigger/fmcsa_daily.ts`, and `src/trigger/fmcsa_monthly.ts`:

- `fmcsa-pipelines` (`ops.fmcsa_feed_runs`, daily + monthly SMS) — 14 daily feeds (7 Phase-1 + active/pending insurance, rejected insurance, crashes, inspections, units/VINs, violations, citations) and 5 monthly SMS feeds.
- `edgar-cmbs-pipelines` (`ops.edgar_cmbs_runs`, monthly/quarterly) — SEC Form ABS-EE CMBS loan/property XML disclosures and targeted REIT/CRE XBRL facts (`SIC 6798/6500-6552/6159/6199`; general `sec_edgar` remains disabled).
- `hud-cre-pipelines` (`ops.hud_cre_runs`, monthly) — HUD insured & assisted multifamily properties, LIHTC tax-credit projects, REAC physical inspection scores, and CDFI Opportunity Zones.
- `banking-call-reports-pipelines` (`ops.fdic_runs`, `ops.ncua_runs`, `ops.banking_cre_runs`, quarterly) — Automated upgrades for `fdic_bankfind` (REST API) and `ncua_credit_unions` (quarterly bulk ZIP + FS220/FS220A Call Report financials).
- `cre-parcels-benchmarking-pipelines` (`ops.cre_parcels_runs`, monthly/quarterly) — NYC ACRIS deeds/mortgages/legals (`2018+`, derived 10-digit `bbl`), Cook County parcels/valuations/sales, municipal energy benchmarking (NYC LL84, Chicago, Seattle, Boston BERDO), and FEMA NRI v1.20.
- `freight-hazmat-pipelines` (`ops.freight_hazmat_runs`, monthly) — PHMSA Form 5800.1 hazmat incidents, DOT CFS hazmat shipments, FHWA FAF5 freight flows (`2018–2024`), NHTSA safety recalls, and TX motor fuel transporters.
- `courts-judicial-pipelines` (`ops.courts_judicial_runs`, quarterly) — FJC Integrated Database (`10.3M+` federal cases) and CourtListener courts, judges, positions, and financial disclosures.
- `admin-tribunals-pipelines` (`ops.admin_tribunals_runs`, weekly) — NLRB cases/counsel participants, DOL WHD enforcement, CFPB consumer complaints, HHS OCR HIPAA breaches, and CA/WA AG data breach notices.
- `legal-spend-rosters-pipelines` (`ops.legal_spend_runs`, monthly) — DOJ FARA bulk filings, IRS EO BMF + Form 990/990-PF extracts, DOL OLMS LM-2 filings/disbursements, NYS attorney registry, and Senate LDA (`≥$100K`) filings.

### Census Surveys, Federal Reserve Surveys, SEC Form D & Open-Data SoS Pipelines

Deployed with Trigger.dev v4 schedules in `src/trigger/census_fed_sos_schedules.ts` and `src/trigger/edgar_form_d.ts`:

- `census-abs-pipelines` (`ops.census_abs_runs`, annual) — U.S. Census ABS & NES-D bulk pipe-delimited archives normalized to `naics_2022` and FIPS/CBSA.
- `census-cbp-pipelines` (`ops.census_cbp_runs`, annual) — U.S. Census County & ZIP Business Patterns (`2021–2023`) normalized to `naics_2022`.
- `fed-surveys-pipelines` (`ops.fed_survey_runs`, annual) — Federal Reserve SCF (`2010–2025` triennial extracts) & SBCS (`2024–2025` appendix tables).
- `edgar-pipelines` (`ops.edgar_runs`, quarterly) — SEC EDGAR Form D private offerings (`sec_form_d` active; `sec_edgar` Form 4/XBRL remains disabled).
- `ny-sos-corporations` (`ops.ny_sos_corporation_runs`, monthly), `co-sos-entities` (`ops.co_sos_entity_runs`, monthly), and `state-sos-open-pipelines` (`ops.state_sos_open_runs`, monthly) — Free programmatic SODA fetches for NY, CO, CT, OR, and TX business registries.

### Environmental, Safety, Licensing, Permit & Bankruptcy Pipelines

Deployed across 7 source-specific Modal apps with Trigger.dev v4 schedules in `src/trigger/env_safety_civic_schedules.ts`:

- `nrc-spills-pipelines` (`ops.nrc_spill_runs`, weekly) — USCG National Response Center spill reports, materials, mobile, rail, and vessel incidents.
- `epa-sites-pipelines` (`ops.epa_site_runs`, monthly) — EPA Superfund (`SEMS`/`NPL`), Brownfields (`ACRES`), 50-state `LUST`/`UST`, and refreshed ECHO `RCRAInfo`/`ICIS-Air`/sewer-overflow datasets.
- `osha-bulk-pipelines` (`ops.osha_bulk_runs`, weekly) — DOL/OSHA bulk inspections, violations, accidents/injuries, Severe Injury Reports (`SIR`), and `ITA` 300A/case-detail records.
- `state-env-pipelines` (`ops.state_env_runs`, daily) — Multi-state spill logs, remediation/brownfield/tank registries, and unified environmental/abatement/demolition/hazmat contractor licenses (state boards + CA CSLB + SAM.gov + FMCSA hazmat carriers).
- `courtlistener-bankruptcy-pipelines` (`ops.courtlistener_bankruptcy_runs`, monthly) — CourtListener US Bankruptcy Court dockets (`2018-01-01` to current date).
- `warn-notices-pipelines` (`ops.warn_notice_runs`, daily) — State WARN Act layoff and plant-closure notices (TX TWC + CA EDD).
- `municipal-permits-pipelines` (`ops.municipal_permit_runs`, daily) — Municipal demolition/asbestos/UST permits and public environmental/abatement/demolition solicitations.

## Watchdog Integration

`pipelines/ops_watchdog/watchdog.py` reads `ops.data_source_registry` directly:
- Active cadence checks run **only** for rows where `is_enabled = TRUE AND cron_expr IS NOT NULL`.
- Disabled sources (`uspto_trademarks`, `sec_form_adv`, `sec_edgar`) never generate cadence-miss alerts.
- Sidecar `/healthz` staleness checks are gated on `derived_marts_and_sidecars.is_enabled`.
- Fleet-wide hung-ingest check (`_check_hung_ingests()`) scans all `IN_SCOPE_RUNS_TABLES` (including all 7 environmental, safety, licensing, permit, and bankruptcy `ops.*_runs` ledgers) and alerts on any row stuck in `status = 'running'` for more than **90 minutes**.
