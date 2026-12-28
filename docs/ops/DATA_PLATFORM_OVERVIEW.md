# Data Platform Overview (`core-x` Context Map)

Human- and agent-readable orientation map for `core-x`: what this repository is, what data and scrapers exist today, how to query live truth without guessing, and which directories are active vs. parked.

> **Context vs. Skills:** This document is **context** (what the system is). When you are ready to **execute** an action, load the matching procedural skill under `.agents/skills/` (`build-data-pipeline`, `sidecar-query`, `sidecar-gaps`, `sidecar-build`, `sidecar-priority`).

---

## 1. Mission & Scope

`core-x` is a **100% brand-neutral multi-domain data lakehouse and compute substrate**.
- **System of Record (Write Plane):** Cloudflare R2 (`s3://data-sink/active/<dataset_name>/`) stored as **Lance** datasets (`v2.0` for immutable raw Bronze extracts; `v2.1` for deduplicated/reconciled Silver & Gold tables with `BTREE` and `BITMAP` scalar indices). Currently **900+ active Lance datasets**.
- **Warm Analytical Serving (Read Plane):** `query-sidecar` (`apps/query_sidecar_api/` on Render, queried via `scripts/sidecar_query.py`) serving **150+ sorted DuckDB tables (~1.85B+ rows)** in milliseconds over a blue-green `s3://data-sink/query-sidecar/LATEST.json` artifact built on Modal (`pipelines/query_sidecar/build_query_sidecar.py`).
- **Strict Brand Neutrality:** Downstream applications and brands consume from the data plane; `core-x` pipelines, schemas, R2 URIs, Postgres `ops.*` ledgers, and documentation never embed downstream brand names.

---

## 2. How to Inspect Live Truth (Run Before Planning or Scraping)

Static prose counts drift as feeds grow. Always check live state with these three commands:

### A. Registered Primary Data Sources, Scrapers, Crons & Freshness (`ops.data_source_registry`)
```bash
# Full table of 89+ primary source groups across 14 domains (watermarks, crons, enabled/disabled state)
doppler run -p core-x -c prd -- .venv/bin/python scripts/data_source_status.py

# Filter overdue, disabled, or manual sources
doppler run -p core-x -c prd -- .venv/bin/python scripts/data_source_status.py --filter overdue
```
Full governance reference: `docs/ops/DATA_SOURCE_GOVERNANCE.md`. Fleet health and `>90m` hung-run alerts: `pipelines/ops_watchdog/watchdog.py`.

### B. Warm Query-Sidecar Catalog (`150+` Sorted DuckDB Tables)
```bash
python3 scripts/sidecar_query.py --healthz
python3 scripts/sidecar_query.py --tables
python3 scripts/sidecar_query.py --describe <table_name>
```
Full table/grain/join navigation guide: `docs/reference/QUERY_SIDECAR_AGENT_GUIDE.md`.

### C. Raw R2 Lance Lakehouse (`s3://data-sink/active/`)
Non-sidecar domains (e.g., EPA enforcement, OSHA inspections, FDA, HUD/CRE parcels, courts, Form 5500, SEC Form D, state corporate registries) reside directly in `s3://data-sink/active/<dataset_name>/` and can be inspected via `lance.dataset("s3://data-sink/active/<name>/", storage_options=...)`. Verified `pylance` (`import lance`) and `DuckDB` API docs live in `docs/canonical/README.md`.

---

## 3. Existing Domains & Representative Pipelines

`core-x` organizes compute workers strictly by data-source domain under `pipelines/<domain>/`:

| Domain | Representative `pipelines/<domain>/` Directories | Key R2 / Sidecar Outputs |
|---|---|---|
| **Federal Procurement & Entities** | `sam_gov/`, `usaspending/`, `dibbs/`, `resolution/` | `gtm_sam_entities`, `sam_master_entities`, `entity_hierarchy`, `usaspending_fpds_canonical_txn`, `usaspending_award_canonical`, `gtm_txn_events_slim` |
| **State, Local & DOT Procurement (SLED)** | `sled_procurement/` | `sled_solicitations`, `sled_bidders_and_awards`, `state_dot_pay_items`, `sled_active_and_expiring_contracts`, `sled_vendor_profiles`, `sled_bid_packet_extractions`, `sled_bid_pricing_lines` |
| **Empirical Procurement & Macro Economics** | `govcon_economics/`, `bea/`, `bls/`, `census_abs/`, `census_cbp/`, `fed_surveys/` | `govcon_federal_combo_economics`, `govcon_federal_naics_economics`, `govcon_sled_niche_economics`, `bea_io_use_summary_annual`, `bea_bls_klems`, `bls_ecec_costs` |
| **Private Funds, Securities & UCC Credit** | `sec_adv/`, `edgar/`, `edgar_cmbs/`, `ca_ucc/`, `co_ucc/` | `sec_adv_firm_profile`, `sec_adv_private_funds`, `sec_adv_private_credit`, `sec_adv_ucc_link`, `edgar_form_d`, `ucc_filings_all`, `sam_ucc_filings` |
| **Intellectual Property & Patents** | `uspto_patents/`, `uspto_tm/` | `uspto_patent_grants`, `uspto_patent_applications`, `uspto_patent_fulltext`, `uspto_patent_assignees`, `uspto_patent_inventors`, `uspto_patent_gov_interest`, `uspto_patent_assignments`, `uspto_patent_maintenance_events`, `uspto_patent_drawing_assets` |
| **State Corporate & Licensing Registries** | `ny_sos/`, `co_sos/`, `fl_sos/`, `ca_sos/`, `ca_cslb/`, `state_sos_open/` | State Secretary of State business entities and contractor license boards |
| **Commercial Real Estate, Banking & Housing** | `cre_parcels/`, `hud_cre/`, `banking_call_reports/`, `fdic/`, `ncua/` | ACRIS/Cook County parcels, municipal energy benchmarking, HUD multifamily/LIHTC/REAC, FDIC & NCUA FOICU Call Reports |
| **Commercial & Institutional Facility Services (Hard & Soft FM)** | `building_equipment_inspections/`, `facility_compliance_capex/`, `trade_contractor_registries/`, `soft_facility_operations/`, `facility_risk_insurance/` | TX/NYC/Chicago boilers, elevators, cooling towers & FISP facades/scaffolds, 5-metro commercial MEP permits, 12-city BPS fine exposure, EPA/DOE HFC refrigerant rules, CMS HCRIS hospital plant age/spend, 10-state Hard & Soft trade licenses/bonds, DOL H-2B labor, sanitary/pest triggers, NOAA storm/HDD-CDD anomalies, OpenFEMA commercial flood/PA damage, BLS P&C insurance & HVAC/elevator PPIs |
| **Freight, Fleet & Hazmat** | `fmcsa/`, `freight_hazmat/` | 14 daily + 5 monthly FMCSA carrier/inspection/insurance/VIN feeds, PHMSA hazmat, FAF5 freight flows |
| **Environmental, Workplace Safety & Permits** | `epa_sites/`, `nrc_spills/`, `osha_bulk/`, `state_env/`, `municipal_permits/`, `warn_notices/` | Superfund/Brownfields/UST, NRC spills, OSHA inspections/ITA/SIR, municipal demolition/environmental permits, WARN notices |
| **Healthcare, Life Sciences & Benefits** | `nppes/`, `cms_open_payments/`, `openfda/`, `nih_reporter/`, `clinicaltrials/`, `form5500/` | `hc_provider_screen`, `hc_practice_screen`, `cms_ownership`, OpenFDA, Form 5500 ERISA plans |
| **Courts, Administrative Tribunals & Legal** | `courts_judicial/`, `courtlistener_bankruptcy/`, `admin_tribunals/`, `legal_spend/` | FJC federal cases, bankruptcy dockets, NLRB/WHD/CFPB/HIPAA enforcement, FARA, Form 990, Senate LDA |
| **Firmographics & People Graph** | `pdl/`, `gtm/`, `overture/` | `firmographics_blitz`, `us_software_companies`, `people_canonical`, `gtm_sam_people` |

---

## 4. The Three Reference Pipeline Shapes

When building a new scraper or pipeline (using `.agents/skills/build-data-pipeline/SKILL.md`), match one of these three battle-tested shapes:

1. **Public Bulk / API Feed:** `pipelines/sam_gov/sam_opps_bulk.py` + `src/trigger/sam_opps_bulk.ts`
   - Trigger.dev v4 mints a waitpoint callback token (`wait.createToken`), POSTs `core/modal_dispatcher.py` (`universal-dispatcher`), Modal downloads to `/tmp`, transforms in DuckDB, writes Lance to R2, logs to `ops.*_runs`, and completes the Trigger token.
2. **Multi-Portal Web Scraper + Document (PDF/XLSX/DOCX/ZIP) Extractor:** `pipelines/sled_procurement/pipeline.py`, `pipelines/sled_procurement/schemas.py`, `pipelines/sled_procurement/proposal_prep_extraction.py`, and `src/trigger/sled_procurement_schedules.ts`
   - Isolates per-portal adapters so one portal error never aborts healthy portals, enforces fail-closed bot/WAF detection (never bypasses CAPTCHAs), and preserves monotonic R2 history via DuckDB union on publish.
3. **Cross-Dataset Derived Analytical Mart (+ Optional Sidecar Promotion):** `pipelines/govcon_economics/niche_economics.py` + `pipelines/query_sidecar/build_query_sidecar.py`
   - Projects only required columns from upstream R2 Lance tables into DuckDB, materializes versioned Gold Lance v2.1 tables with `BTREE` indices, and promotes high-frequency analytical tables to Tier `D` of the warm `query-sidecar`.

---

## 5. Repository Layout & Off-Limits Directories

| Path | Status | Purpose |
|---|---|---|
| `pipelines/<domain>/` | **ACTIVE** | Modal ingestion, scraping, and mart workers + `pipelines/query_sidecar/` + `pipelines/ops_watchdog/` |
| `src/trigger/` | **ACTIVE** | Trigger.dev v4 cron schedules (`wait.createToken` -> `MODAL_DISPATCHER_URL`) |
| `core/modal_dispatcher.py` | **ACTIVE** | Single proxy-authed stateless Modal router (`universal-dispatcher`) |
| `scripts/` | **ACTIVE** | Operator CLIs (`data_source_status.py`, `sidecar_query.py`, `niche_economics_query.py`) |
| `docs/` | **ACTIVE** | `ops/` governance, `reference/` schema guides, `canonical/` verified Lance & DuckDB manuals, `sidecar_gaps/` |
| `apps/query_sidecar_api/` | **ACTIVE** | Render warm read-only DuckDB HTTP-SQL server |
| `apps/gtm_mcp/` | **ACTIVE** | Render read-only MCP server over R2 Lance + DuckDB |
| `apps/edge_api/` | **PARKED / OFF-LIMITS** | Legacy CRM, Documenso proposals, Stripe billing, Cal/Close webhooks (`_hqx` vestige). Disconnected on Railway. Ignore unless explicitly instructed. |
| `apps/catalyst_api/` | **PARKED / OFF-LIMITS** | Legacy product UI drawer/map gateway. Disconnected on Railway. Ignore unless explicitly instructed. |
| `harness/` | **FROZEN / OFF-LIMITS** | Machine-wide global hook scripts. Never edit unless explicitly tasked with harness work. |
