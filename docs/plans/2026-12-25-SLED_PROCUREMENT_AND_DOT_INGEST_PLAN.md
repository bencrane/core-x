# Strategic Plan & Ingest Directive: National SLED Procurement & State DOT Letting Plane (`core-x` -> R2 Lance v2.1)

**Status:** All Phases 1–8 Complete & Live on Modal (`sled-procurement-pipelines`) & R2 Lance v2.1 (`8` Canonical Datasets: `2,650` portals across `51/51` State DOTs + DC, `51/51` State Central Portals + DC, `55` Megaproject Authorities, `1,590` CivicPlus local governments across `50` states, `36` Jaggaer ERPs, `47` IonWave, `39` Socrata, `33` PublicPurchase, `23` Bonfire, `311` PlanetBids, `414` OpenGov; `220,868` solicitations; `41,222` multi-state DOT pay items; `153,753` bidder, planholder & award rows; `5,257` bid documents; `40,504` active & expiring term contracts; `193,309` cross-spine vendor profiles; `36,349` scored open opportunities in `sled_opportunity_intelligence`)
**Created:** 2026-12-25
**Updated:** 2026-12-26 (All Phases 1–8 Verified — see `2026-12-26-SLED_PHASE5_TO_8_CAPTURE_AND_BID_DESK_PLAN.md`)
**Target Repo:** `/Users/benjamincrane/core-x` (Gen-3 brand-neutral data & compute plane)
**First Downstream Consumer:** `/Users/benjamincrane/equipment-work-hq` (heavy-iron construction slice projected read-only from R2; zero brand coupling inside `core-x`)

---

## 1. Executive Summary & Locked Architectural Decisions

Federal direct contracting (`SAM.gov`, ingested via `pipelines/sam_gov/sam_opps_bulk.py`) captures roughly 7% to 9% of U.S. public construction put in place (~\$40B to \$45B/yr) and a fraction of total public-sector purchasing. The remaining **91% to 93% of public infrastructure construction (~\$500B+/yr)** and **\$1.5T+ in broader State, Local, Special-District, and Education (SLED) procurement** is let across 50 State DOTs, 50 State central procurement portals, 3,031 counties, 19,491 municipalities, and 39,555 special districts.

To capture this market without drowning in bespoke scraper maintenance or runaway workflow-engine bills, five architectural decisions are locked:

1. **Brand-Neutral Multi-Vertical Data Lake (`core-x` -> R2 Lance v2.1):**
   All scraping and ingestion lives in `core-x` under `pipelines/sled_procurement/`, publishing brand-neutral Lance v2.1 datasets to `s3://data-sink/active/*`. On general state and municipal portals (where 80% to 90% of postings are IT, facilities, environmental, fleet, healthcare, staffing, or supplies rather than heavy civil construction), **we retain 100% of commodity rows**. Nothing is thrown away at ingest. Downstream vertical brands (`equipment-work-hq` and future portfolio brands) filter and project their own domain slices read-only from R2.
2. **Trigger.dev = \$0 Clock Only; Modal = Python Compute Plane:**
   We never execute scraper loops or fan out per-portal runs inside Trigger.dev (which burns hundreds of dollars per day on I/O wait, container spin-up, and per-run invocation fees, while locking parsers into Node.js). Instead, following `ARCHITECTURE.md` and `src/trigger/env_safety_civic_schedules.ts`:
   * **Trigger.dev v4** runs **1 consolidated daily `schedules.task`** using durable waitpoints (`wait.createToken()` + `wait.forToken()`), posting to `universal-dispatcher` and suspending at **zero compute cost** (`<1s` total Node execution per day).
   * **Modal Python 3.12 workers** perform all HTTP/XHR crawling (`curl_cffi` / `requests`), PDF/Excel pay-item parsing (`fastexcel`, `openpyxl`, `pymupdf` / `pdfplumber`), DuckDB SQL normalization, and direct R2 Lance v2.1 writes.
3. **Two-Level Registry & Ledger (`ops.*` in HQX Postgres Answers "What Ran and When"):**
   Batch-level completion lives in `ops.sled_batch_runs` and Trigger.dev. **Granular per-portal truth** (every Socrata feed, every State DOT, every State Roll-Up portal, and every individual city/county/district OpenGov, PlanetBids, or Bonfire tenant) lives in two SQL tables in HQX Postgres:
   * `ops.sled_sources` (Master Source Registry: enabled flag, cadence, watermark cursor, `last_attempted_at`, `last_succeeded_at`, `last_status`, `last_open_count`, `rolling_7d_open_avg`, `consecutive_failures`).
   * `ops.sled_source_runs` (Append-only per-source execution audit log linked to `batch_run_id` and `trigger_run_id`).
   * `pipelines/ops_watchdog/watchdog.py` monitors both batch cadence misses and per-source **silent-zero DOM drift** (`HTTP 200` where an active DOT or portal drops >70% against its 7-day rolling open-bid baseline) and alerts via Telegram (`OPS_ALERT_WEBHOOK`).
4. **Full Bidding Lifecycle Coverage (Solicitations + Pay Items + Planholders & Bid Tabs):**
   Alongside active solicitations, workers extract **itemized DOT pay-item quantities** (e.g., cubic yards of excavation, tons of asphalt, linear feet of pipe) plus **pre-bid Planholders / Prospective Bidders lists** and **post-opening ranked Bid Tabulations**. Bidder company names are normalized with `core.name_norm` so regional non-federal contractors join directly onto `core-x`'s corporate, SoS, SAM, FMCSA fleet, OSHA, and contact enrichment spines.
5. **Strict Public-Access & Polite Rate Governance Boundary:**
   Phase 1 through Phase 4 target unauthenticated public `.gov` pages, open-data APIs (Socrata/ArcGIS), and public multi-tenant GovTech portals (`OpenGov`, `PlanetBids`, `Bonfire`, `IonWave`, `PublicPurchase`, `CivicPlus /Bids.aspx`). Paywalled or login-gated commercial aggregators (`BidNet Direct`, `DemandStar`, `Periscope S2G`) are excluded. Every HTTP worker enforces `pipelines/_lib/rate_governor.py` (token-bucket pacing, warm-up ramp, immediate `403`/`429` circuit-breaker halt, zero CAPTCHA or Turnstile bypassing).

---

## 2. Market Physics & Software Consolidation Topology

### 2.1 Public Infrastructure Spend Distribution (Census VIP Benchmark)

| Public Construction Segment | Annualized Spend (Approx.) | Primary Letting Buyers | Heavy-Civil Density | Multi-Brand Adjacent Value |
| :--- | :--- | :--- | :--- | :--- |
| **Highway & Street** | ~\$148B / yr | 50 State DOTs (~70% to 75%), large counties, major city DOTs | 90% to 98% | Traffic control, aggregates, striping, engineering |
| **Sewage, Waste & Water Supply** | ~\$90B / yr (~\$53B sewer + ~\$37B water) | Regional water/sewer authorities, MUDs, city public works | 70% to 85% | Environmental, pumps/filtration, pipes/valves, scada |
| **Transportation (Transit, Air, Marine)** | ~\$54B / yr | Top ~65 airports, ~50 ports, ~60 transit authorities | 65% to 85% | Rail/aviation systems, security, marine dredging, facilities |
| **Conservation & Flood Control** | ~\$16B / yr | USACE + state DNR/water management & levee districts | 85% to 95% | Environmental remediation, forestry, marine |
| **Public Buildings, Schools & General SLED** | ~\$195B+ construction + \$1T+ goods/services | States, counties, cities, universities, school districts | 10% to 25% | Facilities/HVAC, abatement/demo, IT, fleet, staffing, medical |

### 2.2 Collapsing 90,837 Local Governments into ~75 Code Modules

The U.S. Census of Governments counts `3,031` counties, `19,491` municipalities, `16,214` townships, `12,546` school districts, and `39,555` special districts. Custom-scraping thousands of rural agency websites creates unsustainable weekly selector breakage for <5% of contract volume. Instead, public procurement collapses along four structural axes:

1. **State DOT `.gov` Letting Pages (50 Finite High-Yield Sources, Not `bidx.com`):**
   Over 40 State DOTs use Infotech's `bidx.com` (AASHTOWare Project Bids) for authenticated bid submission, which gates deep line-item schedules behind subscriber logins and Digital IDs. However, public-advertisement statutes compel nearly every State DOT to publish **free, unauthenticated letting calendars, Notices to Contractors, engineer estimates, pay-item quantities, planholders, and bid tabulations directly on its `.gov` site** (e.g., TxDOT *Plans Online* / letting dashboards, Caltrans *CCOP*, FDOT *Office of Construction Lettings*, NCDOT, GDOT, ODOT, NYSDOT, VDOT, WSDOT, IDOT). The top 10 DOTs alone represent >52% of national DOT capital outlay; the top 15 represent ~65%.
2. **State Central Portals Split into "Local Roll-Ups" vs. "State-Only ERPs":**
   * **Roll-Up State Portals (~10 states):** States that legally mandate or heavily aggregate local county, municipal, and special-district bids alongside state agencies (e.g., **Georgia GPR** mandating all local public works $\ge \$100\text{K}$ under O.C.G.A. § 36-91-20; **Texas ESBD**; **NYS Contract Reporter**; **South Carolina SCBO**; **Virginia eVA**; **Maryland eMMA**; **Massachusetts COMMBUYS / Central Register**; **North Carolina eVP**; **California Cal eProcure**; **Washington WEBS**). High multi-brand yield per adapter.
   * **State-Only ERP Portals (~40 states):** Where DOT lets highways separately and municipalities post locally, leaving state agency goods/services and DNR/university facilities behind shared ERP software families (`Periscope BuySpeed`, `Jaggaer / SciQuest`, `CGI Advantage VSS`, `PeopleSoft`, `SAP Ariba`, `Ivalua`). Handled later via shared vendor-family engines rather than 40 bespoke scripts.
3. **Multi-Tenant Local GovTech SaaS & CMS Consolidation (7 Engines = ~3,000+ Local Buyers):**
   * **OpenGov Procurement** (`procurement.opengov.com/portal/<slug>`): Hundreds of cities, counties, and special districts on one clean schema.
   * **PlanetBids** (`pbsystem.planetbids.com/portal/<agency_id>`): Dominant across California and Western municipalities, water districts, airports, and ports; exposes open solicitations, prospective bidders (planholders), and bid results via uniform XHR endpoints.
   * **Bonfire / Euna** (`<slug>.bonfirehub.com`): Hundreds of mid-to-large counties, cities, transit agencies, and utilities; discoverable via Certificate Transparency (`crt.sh`) and uniform public portal endpoints.
   * **IonWave (Euna)** & **PublicPurchase**: Broad Texas, Midwest, and Mountain West municipal/county/ISD footprint.
   * **CivicPlus `/Bids.aspx` (+ `/rss.aspx`)**: Standardized municipal CMS bid module used across ~800 to 1,200 U.S. counties and cities; one parser covers all tenants.
   * **Socrata SODA & ArcGIS Open Data**: Zero-fragility REST APIs covering major metros (NYC City Record, Chicago, Cook County, Los Angeles, Seattle, Austin, Montgomery County) and state open-data portals.
4. **Special Districts Power Law (`39,555` Total vs. `~425` Capital Giants):**
   Over 85% of special-district infrastructure capex sits inside the **Top ~65 Commercial Hub Airports**, **Top ~50 Marine Port Authorities**, **Top ~60 Regional Transit Authorities**, and **Top ~250 Regional Water, Wastewater, and Flood Control Districts**. Roughly 60% to 70% of these ~425 authorities already run on PlanetBids, Bonfire, OpenGov, or State Roll-Up Portals; only ~120 to 150 require standalone adapters in Phase 3.

### 2.3 Master Coverage & Allocation Matrix

| Tier | Target Group | Buyer Count | Share of Public Heavy-Civil Spend | Multi-Brand All-Sector Yield | Modules to Build | Maintenance Cost | Target Phase |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **1A** | **Top 10 State DOTs** (`TX, CA, FL, NY, GA, NC, OH, IL, VA, WA`) | 10 DOTs | **~52%** of national DOT capex | High civil, aggregates, traffic, A&E | 10 DOT adapters | Very Low | **Phase 1** |
| **1B** | **Remaining 40 State DOTs + DC** | 41 DOTs | **~48%** of national DOT capex | High civil, aggregates, traffic, A&E | 41 DOT adapters | Low | **Phase 2** |
| **2A** | **Top 5 State Roll-Up Portals** (`TX ESBD, GA GPR, CA Cal eProcure, VA eVA, SCBO/COMMBUYS`) | 5 states + 1,000s of local buyers | ~10% to 12% | **Very High** (all industries) | 5 adapters | Low-Medium | **Phase 1** |
| **2B** | **Next 5 State Roll-Up Portals** (`NYSCR, MD eMMA, NC eVP, WA WEBS, FL VIP`) | 5 states + local buyers | ~6% to 8% | **Very High** (all industries) | 5 adapters | Medium | **Phase 2** |
| **3A** | **Big 3 Multi-Tenant SaaS + Metro Socrata** (`OpenGov, PlanetBids, Bonfire, Socrata`) | ~1,500+ cities, counties, water, ports, airports | ~18% to 22% | **Extreme** (all municipal verticals) | 4 platform engines + discovery sweep | **Very Low per buyer** | **Phase 1** |
| **3B** | **IonWave + PublicPurchase SaaS Engines** | ~500+ cities, counties, districts | ~4% to 6% | High (all municipal verticals) | 2 platform engines | Very Low per buyer | **Phase 2** |
| **3C** | **CivicPlus `/Bids.aspx` National Engine** | ~800 to 1,200 counties & cities | ~6% to 8% | High (local public works & services) | 1 CMS engine + domain sweep | Low | **Phase 3** |
| **4A** | **Top Standalone Megaproject Authorities** (PANYNJ, MTA, MWRA, MWRD Chicago, top non-SaaS ports/airports/water) | ~50 flagship authorities | ~8% to 10% | High civil, transit, marine, facilities | ~30 to 50 adapters | Medium | **Phase 3** |
| **2C** | **Remaining State-Only ERP Portals** (`BuySpeed, Jaggaer, CGI VSS, Ariba`) | ~35 state portals | ~4% to 5% | High IT, Healthcare, Facilities, Goods | ~4 ERP family drivers | Medium-High | **Phase 4** |
| **Long Tail** | **Bespoke Rural Counties, Small Towns & Micro-Districts** | ~55,000+ sites | **<5%** | Low (sporadic PDFs / newspaper ads) | Thousands (if brute-forced) | **Negative ROI** | **Excluded** |

---

## 3. Data Plane Architecture & Canonical R2 Lance v2.1 Schemas

All transformations run 100% in DuckDB (`all_varchar=true` on raw reads, defensive `TRY_CAST` projections) and publish directly to Cloudflare R2 (`s3://data-sink/active/<dataset>/`) using `DATA_STORAGE_VERSION = "2.1"` via `pipelines/_shared/public_ingest_common.py`.

### 3.1 Dataset 1: `s3://data-sink/active/sled_agency_portals/`
Mirrored at the end of every batch from `ops.sled_sources` so every downstream consumer and analytical query can inspect national portal coverage and per-agency freshness.

* **Grain:** 1 row per discovered/configured procurement source (`source_uid`).
* **Columns:**
  * `source_uid` (`VARCHAR`, `BTREE`): canonical key, e.g. `dot:txdot`, `state:ga_gpr`, `socrata:nyc_city_record`, `planetbids:14210`, `opengov:austintexas`, `bonfire:portofhouston`
  * `adapter_family` (`VARCHAR`, `BITMAP`): `state_dot`, `state_rollup`, `socrata`, `opengov`, `planetbids`, `bonfire`, `ionwave`, `publicpurchase`, `civicplus`, `special_authority`
  * `tenant_slug` (`VARCHAR`): vendor tenant ID, subdomain, or Socrata `domain:view_id`
  * `agency_name` (`VARCHAR`), `normalized_agency_name` (`VARCHAR`, `BTREE` via `core.name_norm`)
  * `jurisdiction_level` (`VARCHAR`, `BITMAP`): `state_dot`, `state_agency`, `county`, `municipal`, `special_district`, `education`
  * `authority_type` (`VARCHAR`, `BITMAP`): `highway_dot`, `water_sewer`, `transit`, `airport`, `port`, `flood_conservation`, `general_government`, `university_school`, `other`
  * `state` (`VARCHAR`, `BITMAP`), `county_fips` (`VARCHAR`, `BTREE`), `city` (`VARCHAR`)
  * `portal_url` (`VARCHAR`), `is_enabled` (`BOOLEAN`)
  * `last_attempted_at` (`TIMESTAMPTZ`), `last_succeeded_at` (`TIMESTAMPTZ`), `last_status` (`VARCHAR`, `BITMAP`)
  * `last_open_count` (`BIGINT`), `rolling_7d_open_avg` (`DOUBLE`), `verified_at` (`TIMESTAMPTZ`)

### 3.2 Dataset 2: `s3://data-sink/active/sled_solicitations/`
Canonical multi-brand system of record for open and recently closed state, DOT, county, municipal, and special-district solicitations across **all industries**.

* **Grain:** 1 row per source solicitation (`solicitation_uid`), paired with `dedup_cluster_key` for cross-portal syndication collapsing.
* **Columns:**
  * **Identity & Provenance:**
    * `solicitation_uid` (`VARCHAR`, `BTREE`): `<source_uid>:<native_id>`
    * `dedup_cluster_key` (`VARCHAR`, `BTREE`): deterministic hash of `(state, normalized_buyer_name, normalized_solicitation_number)` with fallback `(state, county_fips, due_date_bucket, normalized_title_fingerprint)` to link duplicate listings across state roll-ups and local boards
    * `source_uid` (`VARCHAR`, `BTREE`), `adapter_family` (`VARCHAR`, `BITMAP`)
    * `solicitation_number` (`VARCHAR`, `BTREE`), `project_or_contract_id` (`VARCHAR`)
    * `source_url` (`VARCHAR`)
  * **Buyer & Geography:**
    * `buyer_name` (`VARCHAR`), `normalized_buyer_name` (`VARCHAR`, `BTREE` via `core.name_norm`)
    * `buyer_department` (`VARCHAR`)
    * `jurisdiction_level` (`VARCHAR`, `BITMAP`), `authority_type` (`VARCHAR`, `BITMAP`)
    * `state` (`VARCHAR`, `BITMAP`), `county` (`VARCHAR`), `county_fips` (`VARCHAR`, `BTREE`), `city` (`VARCHAR`), `zip_code` (`VARCHAR`)
    * `dot_district` (`VARCHAR`), `route_or_location` (`VARCHAR`)
  * **Lifecycle & Critical Dates:**
    * `status` (`VARCHAR`, `BITMAP`): `open`, `closed`, `awarded`, `cancelled`
    * `notice_type` (`VARCHAR`, `BITMAP`): `invitation_to_bid`, `highway_letting`, `rfp`, `rfq`, `sources_sought`, `award_notice`
    * `posted_date` (`DATE`, `BTREE`), `response_deadline` (`TIMESTAMPTZ`, `BTREE`), `letting_date` (`DATE`, `BTREE`)
    * `pre_bid_at` (`TIMESTAMPTZ`), `pre_bid_mandatory` (`BOOLEAN`)
  * **Brand-Neutral Taxonomy (Lossless Across All Verticals):**
    * `naics_code` (`VARCHAR`), `nigp_codes` (`VARCHAR`), `unspsc_codes` (`VARCHAR`)
    * `native_category_raw` (`VARCHAR`), `prequalification_classes` (`VARCHAR`)
    * `broad_sector` (`VARCHAR`, `BITMAP`): deterministic top-level bucket (`construction_civil`, `facilities_trades`, `environmental_waste`, `it_telecom`, `fleet_equipment`, `professional_services`, `healthcare_medical`, `general_supplies`, `other`)
  * **Scope & Commercials:**
    * `title` (`VARCHAR`), `description_excerpt` (`VARCHAR`, up to 4,000 chars, boilerplate-cleaned)
    * `estimate_min` (`DOUBLE`), `estimate_max` (`DOUBLE`), `estimate_display` (`VARCHAR`)
    * `dbe_goal_pct` (`DOUBLE`), `set_aside_or_goal_label` (`VARCHAR`)
    * `working_days_or_duration` (`VARCHAR`)
    * `contact_name` (`VARCHAR`), `contact_email` (`VARCHAR`), `contact_phone` (`VARCHAR`)
    * `has_pay_items` (`BOOLEAN`), `has_planholders` (`BOOLEAN`), `attachment_urls_json` (`VARCHAR`)
    * `raw_json` (`VARCHAR`), `first_seen_at` (`TIMESTAMPTZ`), `ingested_at` (`TIMESTAMPTZ`)

### 3.3 Dataset 3: `s3://data-sink/active/state_dot_pay_items/`
Normalized line-item quantity schedules attached to State DOT and civil public-works lettings.

* **Grain:** 1 row per `(solicitation_uid, line_number)`.
* **Columns:**
  * `pay_item_uid` (`VARCHAR`, `BTREE`)
  * `solicitation_uid` (`VARCHAR`, `BTREE`), `source_uid` (`VARCHAR`, `BITMAP`), `state` (`VARCHAR`, `BITMAP`), `letting_date` (`DATE`, `BTREE`)
  * `line_number` (`VARCHAR`), `item_code` (`VARCHAR`, `BTREE`), `item_description` (`VARCHAR`)
  * `quantity` (`DOUBLE`), `unit_of_measure` (`VARCHAR`, `BITMAP`: `CY`, `TON`, `LF`, `SY`, `SF`, `EA`, `LS`, `GAL`, `LB`)
  * `engineer_unit_price` (`DOUBLE`), `engineer_extended_amount` (`DOUBLE`)
  * `ingested_at` (`TIMESTAMPTZ`)

### 3.4 Dataset 4: `s3://data-sink/active/sled_bidders_and_awards/`
Pre-bid Planholders / Prospective Bidders lists and post-opening ranked Bid Tabulations across State DOTs and public multi-tenant portals (such as PlanetBids, OpenGov, and State Roll-Ups).

* **Grain:** 1 row per `(solicitation_uid, record_kind, normalized_company_name, bid_rank)`.
* **Columns:**
  * `record_uid` (`VARCHAR`, `BTREE`)
  * `solicitation_uid` (`VARCHAR`, `BTREE`), `source_uid` (`VARCHAR`, `BITMAP`), `state` (`VARCHAR`, `BITMAP`)
  * `record_kind` (`VARCHAR`, `BITMAP`): `planholder`, `bid_tab_bidder`, `awardee`
  * `company_name` (`VARCHAR`), `normalized_company_name` (`VARCHAR`, `BTREE` via `core.name_norm` for direct joins to `sam_master_entities`, `sos_normalized`, `fmcsa`, and `entity_profile_gold`)
  * `native_vendor_id` (`VARCHAR`), `dbe_or_cert_flag` (`VARCHAR`)
  * `company_city` (`VARCHAR`), `company_state` (`VARCHAR`, `BITMAP`), `company_phone` (`VARCHAR`), `contact_name` (`VARCHAR`), `contact_email` (`VARCHAR`)
  * `bid_amount` (`DOUBLE`), `engineer_estimate` (`DOUBLE`), `pct_over_under_estimate` (`DOUBLE`), `bid_rank` (`INTEGER`), `is_apparent_low_or_winner` (`BOOLEAN`)
  * `event_date` (`DATE`, `BTREE`), `raw_json` (`VARCHAR`), `ingested_at` (`TIMESTAMPTZ`)

---

## 4. Control Plane, Two-Level Ledger & Rate Governance ("What Ran and When")

### 4.1 Execution & Ledger Flow

```mermaid
flowchart LR
  subgraph TR["Trigger.dev v4 (1 Schedule Slot, <1s Compute/Day)"]
    SCHED["sled-procurement-daily\nwait.createToken() + wait.forToken()"]
  end

  subgraph DISP["Modal Universal Dispatcher"]
    UD["core/modal_dispatcher.py\nspawn() fire-and-forget (202)"]
  end

  subgraph MW["Modal Workers (pipelines/sled_procurement/)"]
    W_DOT["ingest_state_dot_lettings\n(RateGovernor per .gov host)"]
    W_STATE["ingest_state_rollups\n(RateGovernor per portal)"]
    W_SAAS["ingest_sled_saas_and_socrata\n(max_containers=1 per SaaS host)"]
  end

  subgraph OPS["HQX Postgres (ops.*)"]
    B_RUNS["ops.sled_batch_runs\n(1 row per Modal wave)"]
    S_REG["ops.sled_sources\n(1 row per DOT / city / Socrata / tenant)"]
    S_RUNS["ops.sled_source_runs\n(1 receipt per source per scrape)"]
    WD["ops-watchdog (hourly)\n-> Telegram OPS_ALERT_WEBHOOK"]
  end

  subgraph LAKE["Cloudflare R2 (s3://data-sink/active/)"]
    L1["sled_agency_portals/"]
    L2["sled_solicitations/"]
    L3["state_dot_pay_items/"]
    L4["sled_bidders_and_awards/"]
  end

  SCHED -->|"POST + callback URL"| UD
  UD --> W_DOT
  UD --> W_STATE
  UD --> W_SAAS
  W_DOT -->|"read due sources & cursors"| S_REG
  W_STATE -->|"read due sources & cursors"| S_REG
  W_SAAS -->|"read due sources & cursors"| S_REG
  W_DOT --> L2
  W_DOT --> L3
  W_DOT --> L4
  W_STATE --> L2
  W_SAAS --> L2
  W_SAAS --> L4
  W_DOT -->|"update health + COPY receipts"| S_REG
  W_DOT --> S_RUNS
  W_DOT --> B_RUNS
  S_REG -->|"mirror registry"| L1
  W_DOT -->|"POST waitpoint callback"| SCHED
  B_RUNS --> WD
  S_REG --> WD
```

### 4.2 Exact Postgres `ops.*` Ledger DDL

In addition to the standard batch-level `ops.sled_batch_runs` table created by `public_ingest_common.ensure_ops_ledger("sled_batch_runs")`, `pipelines/sled_procurement/ledger.py` maintains two granular tables in HQX Postgres (`HQX_DB_URL_POOLED`):

```sql
CREATE SCHEMA IF NOT EXISTS ops;

-- 1. Master Registry & Current Health State (1 row per individual source / tenant)
CREATE TABLE IF NOT EXISTS ops.sled_sources (
    source_uid              text PRIMARY KEY,           -- e.g. 'dot:txdot', 'socrata:nyc_cro', 'planetbids:14210'
    adapter_family          text NOT NULL,              -- 'state_dot', 'state_rollup', 'socrata', 'opengov', 'planetbids', 'bonfire'
    tenant_slug             text NOT NULL,
    agency_name             text NOT NULL,
    normalized_agency_name  text,
    jurisdiction_level      text NOT NULL,
    authority_type          text NOT NULL,
    state                   text,
    county_fips             text,
    city                    text,
    portal_url              text NOT NULL,
    is_enabled              boolean NOT NULL DEFAULT true,
    cadence_hours           int NOT NULL DEFAULT 24,
    watermark_cursor        text,                       -- ETag, max posted_date, or highest native ID
    last_attempted_at       timestamptz,
    last_succeeded_at       timestamptz,
    last_batch_run_id       bigint,
    last_trigger_run_id     text,
    last_status             text,                       -- 'ok', 'empty_valid', 'silent_zero_suspect', 'blocked_waf', 'throttled', 'http_error', 'parse_error'
    last_http_status        int,
    last_open_count         int DEFAULT 0,
    rolling_7d_open_avg     double precision DEFAULT 0,
    consecutive_failures    int NOT NULL DEFAULT 0,
    last_error              text,
    created_at              timestamptz NOT NULL DEFAULT now(),
    updated_at              timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_sled_sources_due
    ON ops.sled_sources (adapter_family, is_enabled, last_succeeded_at);
CREATE INDEX IF NOT EXISTS idx_sled_sources_status
    ON ops.sled_sources (last_status, consecutive_failures);

-- 2. Granular Per-Source Execution Audit Trail (append-only, bulk-inserted once per worker run)
CREATE TABLE IF NOT EXISTS ops.sled_source_runs (
    id                      bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    batch_run_id            bigint,                     -- FK to ops.sled_batch_runs.id
    trigger_run_id          text,                       -- Trigger.dev ctx.run.id
    source_uid              text NOT NULL REFERENCES ops.sled_sources(source_uid),
    started_at              timestamptz NOT NULL,
    completed_at            timestamptz NOT NULL,
    duration_ms             int NOT NULL,
    status                  text NOT NULL,
    http_status             int,
    rows_fetched            int NOT NULL DEFAULT 0,
    rows_open               int NOT NULL DEFAULT 0,
    rows_new_delta          int NOT NULL DEFAULT 0,
    pay_items_rows          int NOT NULL DEFAULT 0,
    bidders_rows            int NOT NULL DEFAULT 0,
    watermark_before        text,
    watermark_after         text,
    error_detail            text
);

CREATE INDEX IF NOT EXISTS idx_sled_source_runs_source_time
    ON ops.sled_source_runs (source_uid, started_at DESC);
CREATE INDEX IF NOT EXISTS idx_sled_source_runs_batch
    ON ops.sled_source_runs (batch_run_id);
```

### 4.3 Standard Operational Queries ("What Ran and When")

* **Freshness & SLA audit across every DOT, Socrata view, State Portal, and SaaS tenant:**
  ```sql
  SELECT adapter_family, last_status, count(*) AS sources, sum(last_open_count) AS open_solicitations
  FROM ops.sled_sources
  WHERE is_enabled
  GROUP BY 1, 2
  ORDER BY 1, 2;
  ```
* **Silent-zero DOM drift detector (wired into `ops-watchdog`):**
  Flags any active source where `rolling_7d_open_avg >= 10` and `last_open_count = 0` (or dropped >70% in a single day) despite `HTTP 200`:
  ```sql
  SELECT source_uid, agency_name, rolling_7d_open_avg, last_open_count, last_attempted_at
  FROM ops.sled_sources
  WHERE is_enabled
    AND rolling_7d_open_avg >= 10
    AND last_open_count < (rolling_7d_open_avg * 0.30);
  ```

### 4.4 Binding Rate & WAF Discipline

All network calls route through `pipelines/_lib/rate_governor.py`:
1. **Single-writer per multi-tenant vendor host:** Modal functions scraping `pbsystem.planetbids.com`, `procurement.opengov.com`, or `*.bonfirehub.com` run with `max_containers=1` per vendor family so two containers never double the request rate seen by the vendor's edge firewall.
2. **Token-bucket pacing:** Sustained rate $\le 2.0$ req/s per host (warm-up ramp of 100 requests at $1.0$ req/s).
3. **Delta-first fetching:** Check index listings / `watermark_cursor` first; only fetch detail endpoints or Notice attachments (`< 5 MB`; never download 100MB+ blueprint plan-set ZIPs) for new or amended solicitation IDs.
4. **Fail-closed circuit breaker:** Any `403` or `429` trips `RateGovernor`'s 300s cool-off; a second trip marks the source `last_status = 'throttled'` (or `'blocked_waf'`), checkpoints completed tenants, and halts cleanly without grinding into an IP ban. Never solve or bypass CAPTCHAs, Cloudflare Turnstile, or login gates.

---

## 5. Phase 1 Execution Scope (Immediate Build Plan)

Phase 1 is scoped to ship **~19 high-leverage code modules** in `core-x` that establish all four canonical Lance datasets, the two-level `ops.*` ledger, national multi-tenant SaaS coverage (~1,500+ buyers), and >52% of national State DOT highway/bridge capital spend, with deliberate geographic overlap in `TX, CA, FL, NY, GA, VA, NC, OH, IL, WA`.

### Workstream 1.1: Core Harness, `ops.*` Ledger & Deduplication Engine
* Create `pipelines/sled_procurement/__init__.py`, `schemas.py` (explicit PyArrow schemas for all 4 Lance v2.1 datasets), `ledger.py` (`ops.sled_sources` + `ops.sled_source_runs` bulk-upsert and `rolling_7d_open_avg` silent-zero evaluator), and `normalize.py` (`dedup_cluster_key`, `broad_sector` classifier, `core.name_norm` buyer/bidder keys, county FIPS resolver).

### Workstream 1.2: National Multi-Tenant Portal Discovery Worker (`discover_sled_portals.py`)
* Build a parallel Modal discovery worker that enumerates and live-verifies active public agency portals into `ops.sled_sources` and `s3://data-sink/active/sled_agency_portals/`:
  * **Bonfire:** Certificate Transparency (`crt.sh` query for `%.bonfirehub.com`) + public portal metadata verification.
  * **OpenGov Procurement:** Public portal directory / slug enumeration (`procurement.opengov.com/portal/<slug>`).
  * **PlanetBids:** Active agency portal ID sweep (`pbsystem.planetbids.com/portal/<id>/bo/bo-search`).
  * **Socrata Open Data:** Discovery API catalog scan (`api.us.socrata.com/api/catalog/v1`) for active municipal/state solicitation and contract-opportunity views.

### Workstream 1.3: Multi-Tenant Local SaaS & Metro Open-Data Engines (`saas_and_open_data.py`)
* **Socrata All-Commodity Engine:** Ingests all commodity categories (not restricted to environmental keywords) across NYC City Record (`dg92-zbpx`), Chicago, Cook County, Los Angeles, Seattle, Austin, Montgomery County, and discovered Socrata solicitation views.
* **OpenGov Engine:** Polls verified OpenGov agency tenants via `RateGovernor`, extracting open/closed solicitations, categories, deadlines, pre-bid flags, and contact metadata.
* **PlanetBids Engine:** Polls verified PlanetBids portals for open/recent solicitations (`sled_solicitations`), prospective bidders/planholders, and bid results (`sled_bidders_and_awards`).
* **Bonfire Engine:** Polls verified `*.bonfirehub.com` public opportunity endpoints into `sled_solicitations`.

### Workstream 1.4: Top 5 State Roll-Up Portals (`state_rollups.py`)
* Build all-commodity public adapters for five high-volume state portals that aggregate local municipal, county, water-authority, university, and state agency bids:
  1. **Texas ESBD** (Electronic State Business Daily)
  2. **Georgia GPR** (Georgia Procurement Registry; includes mandatory local public works $\ge \$100\text{K}$)
  3. **California Cal eProcure** (public event listings across state agencies + Caltrans cross-posts)
  4. **Virginia eVA** (Virginia Business Opportunities public feed covering state + hundreds of local public bodies)
  5. **Massachusetts COMMBUYS / South Carolina SCBO** (public open-bid boards)

### Workstream 1.5: Top 10 State DOT Letting, Pay-Item & Bid-Tab Adapters (`state_dots.py`)
* Build public `.gov` letting adapters for the 10 anchor State DOTs (**`TxDOT`, `Caltrans`, `FDOT`, `NYSDOT`, `GDOT`, `NCDOT`, `ODOT`, `IDOT`, `VDOT`, `WSDOT`**):
  * Extract upcoming letting projects, districts, counties, routes, engineer estimates / range codes, DBE goals, working days, and letting dates into `sled_solicitations`.
  * Extract proposal pay-item schedules (quantities + units of measure) into `state_dot_pay_items`.
  * Extract published pre-letting Planholders lists and post-letting ranked Bid Tabulations into `sled_bidders_and_awards`.

### Workstream 1.6: Trigger.dev Control Plane, `ops-watchdog` Integration & Verification Gates
* Add `src/trigger/sled_procurement_schedules.ts` (1 consolidated daily `schedules.task` dispatching `ingest_state_dot_lettings`, `ingest_state_rollups`, and `ingest_sled_saas_and_socrata` via `universal-dispatcher` waitpoints).
* Register `sled_batch_runs` and the `ops.sled_sources` silent-zero check in `pipelines/ops_watchdog/watchdog.py`.
* Pass all `core-x` release gates (`py_compile`, `ruff check`, zero brand-specific strings, non-zero R2 Lance read-backs across all 4 tables, `BTREE`/`BITMAP` index verification, `ops.sled_source_runs` populated per portal) and merge cleanly to `core-x` `main`.

---

## 6. Downstream Projection & Multi-Phase Roadmap

### Phase 1B: Downstream Projection into `equipment-work-hq` (Local Branch Only)
Once the four R2 Lance v2.1 datasets are live in `s3://data-sink/active/`, update `equipment-work-hq` on a local feature branch (respecting `equipment-work-hq/HANDOFF.md`: never push `origin/main` or deploy production until explicitly authorized):
1. Generalize `public.federal_opportunities` to support multi-jurisdiction fields (`source_system`, `source_url`, `source_label`, `jurisdiction_level`, `authority_type`, `county_fips`, `letting_date`, `pre_bid_mandatory`, `engineers_estimate_min/max`, `dbe_goal_pct`).
2. Extend `equipment-work-hq/scripts/sync_supabase_data.py` to read `sled_solicitations` + `state_dot_pay_items` read-only from R2, apply the **Heavy-Iron Relevance Firewall** (hard-excluding IT/janitorial/office/vehicles noise while mapping civil NIGP/DOT scopes and pay-item quantities into the 7 canonical `CONSTRUCTION_BUCKETS`), collapse `dedup_cluster_key` collisions, and resolve nearby equipment yards via county centroids.

### Phase 2: 50-State DOT Completion + Secondary SaaS Multipliers
* Remaining **40 State DOTs + DC** (bringing State DOT coverage to 100% nationwide).
* **IonWave** and **PublicPurchase** multi-tenant SaaS engines (~500+ additional local buyers).
* Next **5 State Roll-Up Portals** (`NYS Contract Reporter`, `Maryland eMMA`, `North Carolina eVP`, `Washington WEBS`, `Florida VIP`).

### Phase 3: CivicPlus National Sweep + Standalone Megaproject Special Authorities
* **CivicPlus `/Bids.aspx` (+ `/rss.aspx`) Engine:** Run a Modal domain-fingerprinting sweep across Census municipal/county domains and onboard ~800 to 1,200 local governments through one standardized parser.
* **Top ~50 Standalone Special Authorities:** Custom adapters for top-capex Port, Airport, Transit, and Regional Water/Flood authorities not already captured by PlanetBids, OpenGov, Bonfire, or State Roll-Ups (e.g., PANYNJ, MTA, MWRA, MWRD Greater Chicago, Harris County Flood Control).

### Phase 4: Shared Enterprise ERP Drivers & Demand-Pulled Additions
* Shared vendor-family engines (`Periscope BuySpeed`, `Jaggaer / SciQuest`, `CGI Advantage VSS`) for remaining state-agency-only procurement portals to expand non-construction multi-brand verticals (IT, healthcare, facilities, fleet).

### Phases 5–8: All-Vertical Bid-Packet Harvesting, Recompete Radar, Vendor Graph & Winnability Mart
* See companion directive `docs/plans/2026-12-26-SLED_PHASE5_TO_8_CAPTURE_AND_BID_DESK_PLAN.md` for Phases 5 through 8 (`sled_solicitation_documents`, `sled_active_and_expiring_contracts`, `sled_vendor_profiles`, and `sled_opportunity_intelligence`).
* Onboard bespoke county pages strictly when pulled by active customer geographic demand, never via speculative rural crawling.
