# Strategic Plan & Execution Directive: National SLED & GovCon Capture, Incumbency & Bid-Execution Plane (Phases 5–8)

**Status:** Phases 5–8 Complete & Live on Modal (`sled-procurement-pipelines`) & R2 Lance v2.1 (`8` Canonical Datasets: `2,650` portals; `220,868` solicitations; `41,222` multi-state DOT pay items; `153,753` planholders, ranked bid-tab bidders & awardees; `5,257` harvested bid documents; `40,504` active & expiring term contracts; `193,309` cross-spine vendor & prospect profiles; `36,349` scored open opportunities [`\$31.46B` pipeline, `2,107` `low_1_2_bidders`, `2,001` matched expiring incumbents, `856` `tier_1_immediate_capture`] in `sled_opportunity_intelligence`)
**Created:** 2026-12-26
**Updated:** 2026-12-26 (All Phases 5–8 Verified)
**Target Repo:** `/Users/benjamincrane/core-x` (Gen-3 brand-neutral data & compute plane -> Cloudflare R2 Lance v2.1)
**Prerequisite Baseline:** Phases 1–4 Complete (`PR #1396`–`#1399`; `1,757` registered portals across `51/51` State DOTs + DC, `51/51` State Central Portals + DC, `55` Megaproject Special Authorities, `697` CivicPlus local governments, `36` Jaggaer ERPs, `47` IonWave, `39` Socrata, `33` PublicPurchase, `23` Bonfire, `311` PlanetBids, `414` OpenGov; `219,423` solicitations [`34,920` open] across all industries)

---

## 1. Strategic Context & Multi-Vertical Economic Thesis

Phases 1 through 4 established national discovery and top-level solicitation ingestion across all 50 states and DC while retaining **100% of commodity categories** (`construction_civil`, `it_telecom`, `professional_services`, `facilities_trades`, `healthcare_medical`, `environmental_waste`, `fleet_equipment`, `general_supplies`, and `other`).

While heavy-civil infrastructure data supports capital-equipment and specialty-subcontractor intelligence, general B2B government contracting (`\$1.5T+/yr` in SLED purchasing) unlocks a second, higher-margin monetization vehicle: **a Managed Government Bid-Desk & Capture Agency operating on a monthly retainer plus performance/win-fee basis across non-construction and specialty-service verticals**.

### 1.1 Why Non-Construction & Specialty-Service Verticals Fit Retainer + Performance-Fee Capture

| Vertical (`broad_sector`) | Typical Gross Margin | Contract Structure | Portal Fragmentation Pain | Retainer + Win-Fee Viability |
| :--- | :--- | :--- | :--- | :--- |
| **`it_telecom`** (SaaS, cybersecurity, cloud, GIS, telecom, managed IT, AV) | 55% – 82% | Multi-year term (3–5 yr) + renewals; remote deliverable nationwide | Extreme (2,000+ local/state/edu portals) | **Highest** (high LTV, recurring renewals, zero physical mobilization) |
| **`professional_services`** (Auditing, accounting, consulting, staffing, legal, marketing, A&E) | 40% – 70% | Multi-year master agreements / IDIQs / annual retainers | Extreme (fragmented municipal, school, university, authority RFPs) | **Very High** (repeatable proposal packets, strong margin headroom) |
| **`healthcare_medical`** (Clinical staffing, behavioral health, lab/diagnostics, pharmaceuticals, medical supplies) | 30% – 65% | Multi-year county, state-hospital, correctional, and university contracts | High (county health depts, state HHS, public university health systems) | **Very High** (large dollar values, often 1–2 qualified bidders) |
| **`facilities_trades`** (Commercial HVAC, roofing, elevator, security guards, fire/life-safety, janitorial, grounds) | 28% – 50% | 1–5 yr preventative maintenance & on-call trade term contracts | High (every city, county, ISD, transit agency, and airport lets separately) | **High** (recurring annual maintenance spend, weak incumbent bid sophistication) |
| **`environmental_waste`** (Remediation, hazmat, testing, solid waste, recycling, water treatment chemicals) | 30% – 55% | Annual/multi-year service & unit-price contracts | High (special districts, utilities, counties, state environmental agencies) | **High** (specialized compliance creates low bidder counts) |
| **`general_supplies` & `fleet_equipment`** (MRO, chemicals, uniforms, tactical/safety gear, specialty vehicles, rentals) | 22% – 45% | Annual blanket POs & cooperative purchasing agreements | High (CivicPlus, BuySpeed, IonWave, PublicPurchase, Jaggaer) | **Moderate-High** (fast quote turnaround, high bid velocity) |
| **`construction_civil`** (Heavy highway, bridge, earthwork, wet utilities) | 8% – 18% (4%–8% net) | Fixed/unit-price capital projects; surety bonding & local iron required | Moderate-High (51 DOTs + municipal public works) | **Low for % win-fee; High for SaaS/data subscription & supplier/rental intelligence** |

### 1.2 What Data Primitives a Managed Bid-Desk Needs Beyond Raw Solicitation Titles

A headline feed ("City of X posted an RFP due Jan 22") is necessary for lead discovery, but **insufficient to sign retainer clients, pick winnable bids, price to win, and execute compliant proposals**. A production capture and bid-execution substrate requires four deeper brand-neutral data layers in `core-x`:

1. **Bid-Packet, Buyer-Contact & Contract-Structure Extraction (Phase 5):** Direct downloadable RFP/IFB PDFs, Excel pricing worksheets, addenda, Q&A deadlines, buyer contact emails/phones, NIGP/UNSPSC codes, pre-bid mandatory flags, and multi-year term indicators so automated or human proposal writers can evaluate and draft bids immediately.
2. **Active Term Contracts, Recompete Expirations & Historical Award Pricing (Phase 6):** Knowing *who holds the current 3-year contract, at what dollar ceiling, and that it expires in 120 days* — plus historical bid tabulations across both non-construction and DOT lettings — lets capture teams engage clients before an RFP hits the street and price against real incumbent benchmarks.
3. **Cross-Spine Vendor & Client-Acquisition Graph (Phase 7):** Linking SLED bidders, runners-up (`bid_rank IN (2, 3)`), single-portal winners, and federal-only SAM registrants onto `core-x` entity spines (`sam_master_entities`, `sos_normalized`, `sba_dsbs`, `fmcsa_bulk`, `osha`) builds the exact outbound prospect list of qualified B2B firms losing or missing SLED revenue today.
4. **All-Vertical Opportunity Intelligence, Imputed Valuation & Competition-Density Mart (Phase 8):** Scoring every open solicitation with imputed dollar value (when unstated on the RFP), historical bidder count (`1–2 bidder` low-competition pockets), multi-year recurring revenue structure, remote-deliverability, and matched incumbent.

---

## 2. Four-Phase Execution Architecture (Phases 5–8)

All phases execute in `/Users/benjamincrane/core-x` on Modal (`sled-procurement-pipelines`, Starter plan compatible via `max_containers=1` and polite `RateGovernor` pacing), tracked in HQX Postgres (`ops.sled_sources`, `ops.sled_source_runs`, `ops.sled_batch_runs`) and published as brand-neutral Lance v2.1 datasets under `s3://data-sink/active/*`.

```mermaid
flowchart TD
  subgraph P14["Phases 1-4 Foundation (Live: 1,757 Portals, 219K Solicitations)"]
    S1["sled_agency_portals"]
    S2["sled_solicitations"]
    S3["state_dot_pay_items"]
    S4["sled_bidders_and_awards"]
  end

  subgraph P5["Phase 5: Full Local Sweep + Bid-Packet & Contact Harvesting"]
    CISA["100% CISA .gov Sweep\n(ops.sled_civicplus_probes cache\n-> 1,200+ CivicPlus portals)"]
    PKT["Detail & Attachment Harvester\n(CivicPlus bidID + BuySpeed bidDetail.sdo\n+ PANYNJ + DOTs + Jaggaer + Bonfire)"]
    D5["s3://data-sink/active/\nsled_solicitation_documents/"]
  end

  subgraph P6["Phase 6: Recompete Expirations, Incumbents & Multi-DOT Takeoffs"]
    TERM["State & Metro Active Term Contracts\n(60-180d Expiration Radar)"]
    MDOT["Top-12 DOT Pay-Item & Planholder\nExpansion (Caltrans, FDOT, VDOT, NCDOT...)"]
    D6["s3://data-sink/active/\nsled_active_and_expiring_contracts/"]
  end

  subgraph P7["Phase 7: Cross-Spine Vendor & Prospect Graph"]
    JOIN["core.name_norm + State Joins\n(SAM.gov + SoS + SBA DSBS + FMCSA + OSHA)"]
    D7["s3://data-sink/active/\nsled_vendor_profiles/"]
  end

  subgraph P8["Phase 8: Opportunity Valuation & Winnability Mart"]
    SCORE["Imputed Value + Bidder Density\n+ Term LTV + Remote Flag + Incumbent Link"]
    D8["s3://data-sink/active/\nsled_opportunity_intelligence/"]
  end

  P14 --> P5
  CISA --> S1
  PKT --> S2
  PKT --> D5
  P5 --> P6
  TERM --> D6
  MDOT --> S3
  MDOT --> S4
  P6 --> P7
  S4 --> JOIN
  D6 --> JOIN
  JOIN --> D7
  P7 --> P8
  S2 --> SCORE
  D5 --> SCORE
  D6 --> SCORE
  D7 --> SCORE
  SCORE --> D8
```

---

## 3. Detailed Phase Specifications & Exit Gates

### Phase 5: Full CISA Local-Government Completion + All-Vertical Bid-Packet & Contact Enrichment

* **Workstream 5.1 — Exhaustive CISA `.gov` Local-Government Sweep with Persistent Probe Ledger (`ops.sled_civicplus_probes`):**
  * Add `ops.sled_civicplus_probes (domain text PRIMARY KEY, probed_at timestamptz, http_status int, is_civicplus boolean)` in `pipelines/sled_procurement/ledger.py`.
  * Sweep **100% of the remaining ~8,400 unprobed CISA `City`, `County`, `Special district`, `School district`, and `Interstate` `.gov` domains** (`14,195` total local `.gov` domains) at 1 GET request per distinct host with strict fail-closed bot-gate rejection (`anubis`, `Turnstile`, `Radware`, `reCAPTCHA`), expanding verified live `civicplus:*` portals from `697` to **`1,100–1,500+` local governments** across all 50 states while guaranteeing future runs never re-probe known non-CivicPlus domains.
* **Workstream 5.2 — Deep Detail, Buyer-Contact & Commodity-Code Enrichment on Open Solicitations (`pipelines/sled_procurement/bid_packets.py`):**
  * **CivicPlus Open Bid Detail Harvester (`/Bids.aspx?bidID=<id>`):** Across independent `.gov` hosts, fetch detail pages for active `open` CivicPlus solicitations to populate `posted_date` (`Publication Date/Time`), full 4,000-character `description_excerpt`, `contact_name`, `contact_email` (including `mailto:` and Cloudflare `data-cfemail` hex decoding), `contact_phone`, `zip_code`, `pre_bid_at`, `pre_bid_mandatory`, `working_days_or_duration` (capturing multi-year contract terms and renewal options), and `attachment_urls_json`.
  * **Periscope BuySpeed Open Bid Detail Harvester (`/bso/external/bidDetail.sdo` across `MA, NJ, IL, NV, OR, AR`):** Enrich active statewide BuySpeed solicitations via `RateGovernor` with `Available Date` (`posted_date`), full `Bulletin Desc` scope, `Item #` **NIGP / UNSPSC commodity codes**, `Ship-to` city/zip, `Purchaser` / `Info Contact` email and phone, `Pre Bid Conference`, and `File Attachments` (`downloadFile('<id>')`).
  * **PlanetBids Post-Maintenance Activation Ready:** Keep `probe_planetbids_and_opengov_portals` armed on `/papi/v1/portals/<id>/bids` so the `311` registered PlanetBids portals ingest automatically as soon as PlanetBids' `/papi/v1` API exits holiday maintenance.
* **Workstream 5.3 — Canonical R2 Dataset #5: `s3://data-sink/active/sled_solicitation_documents/`:**
  * Harvest and normalize downloadable RFP/IFB specifications, Excel pricing/cost sheets, addenda, Q&A responses, plan sets, and portal bid packets across CivicPlus, BuySpeed, PANYNJ, State DOTs, Jaggaer, Bonfire, Georgia GPR, NYSCR, WA WEBS, Vermont VBR, Nebraska DAS, Tennessee CPO, and Socrata.
  * **Schema (`sled_solicitation_documents`):**
    * `doc_uid` (`VARCHAR`, `BTREE`): `<solicitation_uid>:doc:<hash_or_seq>`
    * `solicitation_uid` (`VARCHAR`, `BTREE`), `source_uid` (`VARCHAR`, `BITMAP`), `adapter_family` (`VARCHAR`, `BITMAP`)
    * `state` (`VARCHAR`, `BITMAP`), `broad_sector` (`VARCHAR`, `BITMAP`)
    * `doc_role` (`VARCHAR`, `BITMAP`): `rfp_or_bid_packet`, `pricing_or_cost_sheet`, `addendum_or_amendment`, `qa_clarification`, `plans_or_drawings`, `bid_tab_or_award`, `portal_detail_packet`
    * `file_format` (`VARCHAR`, `BITMAP`): `pdf`, `xlsx`, `docx`, `zip`, `html_portal`
    * `doc_title` (`VARCHAR`), `doc_url` (`VARCHAR`), `posted_or_amended_date` (`DATE`, `BTREE`), `ingested_at` (`TIMESTAMPTZ`)
* **Phase 5 Exit Gate:** 100% of eligible CISA local `.gov` domains probed and cached in `ops.sled_civicplus_probes`; `1,100+` verified CivicPlus portals; non-zero R2 Lance v2.1 read-back and scalar indices verified on `sled_solicitation_documents` alongside the 4 existing tables; `scripts/data_source_status.py --sync` `CURRENT`; `ops-watchdog` `findings: 0`; PR squash-merged to `main`.

---

### Phase 6: Active Term Contracts, Recompete Expiration Radar & Multi-DOT Takeoff/Planholder Expansion

* **Workstream 6.1 — Statewide & Metro Active Term Contracts & Recompete Radar (`s3://data-sink/active/sled_active_and_expiring_contracts/`):**
  * Ingest active blanket/master/term contracts across **all industries** (`IT`, `staffing`, `healthcare`, `facilities`, `fleet`, `supplies`, `environmental`, `construction`) from:
    * Periscope BuySpeed Public Blankets/Contracts (`MA COMMBUYS`, `NJ NJSTART`, `IL BidBuy`, `NV NevadaEPro`, `OR OregonBuys`, `AR ARBuy`)
    * State Open-Data & Transparency Contract Feeds (`NY State Authorities & OGS`, `Virginia eVA Contracts`, `Delaware Awarded Contracts`, `Texas DIR / SmartBuy`, `Pennsylvania eMarketplace Contracts`, `California Cal eProcure / Socrata`, `Maryland Open Data`, `Connecticut data.ct.gov`, `Illinois Socrata`)
    * Major Metro Active Contract Feeds (`NYC`, `Chicago`, `Los Angeles`, `Cook County`, `Montgomery County`, `Austin`)
  * Capture `contract_uid`, `buyer_name`, `normalized_buyer_name`, `state`, `broad_sector`, `commodity_code`, `title`, `incumbent_vendor_name`, `normalized_incumbent_name` (`core.name_norm`), `award_or_ceiling_amount`, `effective_date`, `expiration_date` (`BTREE`), `days_until_expiration`, and `recompete_window_bucket` (`expiring_0_90d`, `expiring_91_180d`, `expiring_181_365d`, `multi_year_active`).
* **Workstream 6.2 — Top-DOT Pay-Item Quantity Schedules & Planholder / Bid-Tab Expansion:**
  * Expand `state_dot_pay_items` and pre-bid `planholder` / post-bid `bid_tab_bidder` extraction beyond TxDOT across open-data and `.gov` State DOTs (`Caltrans`, `FDOT`, `VDOT`, `NCDOT`, `WSDOT`, `ODOT`, `GDOT`, `MDOT`) to capture both line-item quantities and bidder competition counts per letting.
* **Phase 6 Exit Gate:** `sled_active_and_expiring_contracts` live on R2 Lance v2.1 with `BTREE` expiration index and verified 0–180d recompete cohort across all 9 sectors; expanded multi-state `state_dot_pay_items` and `sled_bidders_and_awards` verified on R2; PR squash-merged to `main`.

---

### Phase 7: Cross-Spine Vendor & Client-Acquisition Graph (`sled_vendor_profiles`)

* **Workstream 7.1 — Multi-Vertical SLED Vendor & Prospect Roll-Up:**
  * Aggregate every bidder, planholder, runner-up, and awardee/incumbent across `sled_bidders_and_awards` and `sled_active_and_expiring_contracts` by `(normalized_company_name, company_state)`.
* **Workstream 7.2 — Join Against `core-x` Corporate, Federal & Regulatory Spines:**
  * Left-join in DuckDB onto `s3://data-sink/active/sam_master_entities` (UEI, NAICS, CAGE, federal registration & point-of-contact), `sos_normalized` (corporate formation & officers), `sba_dsbs` / `sba_7a` (small-business certifications & growth financing), `fmcsa_bulk` (fleet power units), and `osha` enforcement history.
  * Materialize `s3://data-sink/active/sled_vendor_profiles/` with actionable brand-neutral GTM segmentation flags:
    * `frequent_runner_up_flag`: `bid_rank IN (2, 3)` count $\ge 2$ (actively bidding and losing — highest-intent bid-desk prospects).
    * `single_portal_winner_flag`: won $\ge 1$ SLED contract in a high-margin sector (`it_telecom`, `professional_services`, `healthcare_medical`, `facilities_trades`, `environmental_waste`, `general_supplies`) on 1 portal while absent from adjacent portals in the same state/region.
    * `expiring_incumbent_flag`: holds an active term contract expiring within 180 days.
    * `federal_sam_not_in_sled_bridge`: links SAM-registered high-margin service/IT/medical/facilities firms in each state to open SLED solicitations matching their primary NAICS.
* **Phase 7 Exit Gate:** `sled_vendor_profiles` live on R2 Lance v2.1 with `BTREE` indices on `normalized_company_name`, `sam_uei`, and `primary_state`; verified spine join hit rates; PR squash-merged to `main`.

---

### Phase 8: All-Vertical Opportunity Intelligence, Imputed Valuation & Winnability Mart (`sled_opportunity_intelligence`)

* **Workstream 8.1 — Historical Comparable Award Valuation & Bidder-Density Calibration:**
  * Build empirical valuation and bidder-count lookup distributions from `sled_bidders_and_awards` and `sled_active_and_expiring_contracts` grouped by `(state, jurisdiction_level, broad_sector, nigp_or_naics_prefix)` with national sector fallbacks.
* **Workstream 8.2 — Open Opportunity Capture & Winnability Projection (`s3://data-sink/active/sled_opportunity_intelligence/`):**
  * For every currently `open` solicitation in `sled_solicitations`, project:
    * `stated_or_imputed_value_usd`, `valuation_source` (`stated_estimate` vs. `imputed_agency_sector_median` vs. `imputed_national_sector_median`), and `value_tier` (`micro_under_50k`, `mid_50k_250k`, `major_250k_1m`, `enterprise_over_1m`).
    * `contract_duration_type` (`multi_year_term`, `annual_term`, `idiq_master`, `one_time_project`, `spot_order`) and `is_remote_deliverable` (`BOOLEAN`).
    * `expected_bidder_density_bucket` (`low_1_2_bidders`, `moderate_3_5_bidders`, `high_6_plus_bidders`).
    * `matched_expiring_incumbent_name` and `prior_incumbent_amount_usd` (fuzzy/commodity match at the same buyer within $\pm 180$ days of contract expiration).
    * `packet_completeness_score` (`0`–`100` based on downloadable RFP/pricing docs in `sled_solicitation_documents`, direct buyer email/phone, commodity code, and lead time $\ge 10$ days).
* **Phase 8 Exit Gate:** `sled_opportunity_intelligence` live on R2 Lance v2.1 covering 100% of open solicitations across all 9 sectors; verified distribution audits and scalar indices; PR squash-merged to `main`.
