# Query-Sidecar — Agent Navigation Map

**Read this before scanning Lance.** A warm, read-only DuckDB endpoint serves the GTM analytical
substrate — 1,851,616,363 rows across 137 sorted tables as of 2026-08-02; live truth is always
`GET /healthz` (stamp + table count) and `SELECT * FROM _sidecar_manifest` (per-table rows) —
in milliseconds-to-seconds per SQL statement.
If your question is answerable from the tables below, USE THIS. Do not open Lance datasets, do
not register Lance into DuckDB, do not scan `usaspending_fpds_canonical_txn` (392 cols, 108M
rows) for a question `gtm_txn_events_slim` answers in 50 ms.

Provenance: built by [pipelines/query_sidecar/build_query_sidecar.py](../../pipelines/query_sidecar/build_query_sidecar.py)
from the frozen manifest ([SIDECAR_PHASE0_MART_MANIFEST.md](../plans/SIDECAR_PHASE0_MART_MANIFEST.md));
program record + runbook: [QUERY_SIDECAR_PROGRAM.md](../plans/QUERY_SIDECAR_PROGRAM.md);
full-stack onboarding (platform-app → phrase → this artifact): [PHRASE_QUERY_STACK_ONBOARDING.md](PHRASE_QUERY_STACK_ONBOARDING.md).

---

## 1. Connect (copy-paste)

```bash
TOKEN=$(doppler secrets get QUERY_SIDECAR_TOKEN -p core-x -c prd --plain)
curl -s -X POST https://query-sidecar-api.onrender.com/api/v1/sql \
  -H "Authorization: Bearer $TOKEN" -H 'content-type: application/json' \
  -d '{"sql": "SELECT count(*) FROM gtm_txn_events_slim WHERE uei = '\''ABC123DEF456'\''", "limit": 1000}'
```

- `POST /api/v1/sql` `{"sql", "limit"?, "require_artifact"?}` — ONE statement,
  `SELECT`/`WITH`/`DESCRIBE`/`SHOW` only. Default limit 1000, max 50000, 120 s timeout,
  rows returned as `{columns, rows, elapsed_ms, artifact, instance}`.
  **Multi-statement analyses that must reconcile to the dollar:** pin
  `require_artifact` to the first response's `artifact`; a 409 means the snapshot
  moved mid-session — re-run the batch against the new stamp instead of mixing states.
- `GET /api/v1/tables` (bearer) — live table catalog: every table with source dataset, tier,
  sort key, pinned Lance version, row count.
- `DESCRIBE <table>` (via the sql endpoint) — full column list for any table. **Introspect
  instead of guessing column names.**
- `GET /healthz` (no auth) — `artifact` key = the snapshot stamp you are reading.

## 2. Decision rule — sidecar vs Lance

| Question | Where |
|---|---|
| GTM analytics: entities, awards, transactions-by-recipient, teaming, lanes, capabilities, expiry, people/POC lookups | **Sidecar** |
| Per-ACTION description text (`transaction_description`), canonical txn columns beyond `txn_rows`' 16, the full 392-col canonical, `gtm_subaward_recipient_code_evidence` | Lance (not in artifact). Award-grain descriptions ARE here: `award_descriptions` |
| Enrichment identity coverage: PDL match, LinkedIn URLs, icypeas profiles (see §3 Identity/enrichment) | **Sidecar** |
| Secured-debt posture: UCC liens, lenders, collateral, win-then-borrow timing (CA/CO; see §3 Debt/UCC) | **Sidecar** |
| Labor wage floor/market + union exposure: SCA/DBA WD rates per county, OEWS state wage envelope, SCA↔SOC bridge, CBA expiry by uei (see §3 Labor) | **Sidecar** |
| SLED & State DOT procurement: open solicitations, imputed valuations, winnability & bidder density, 0–180d expiring state/local contracts, DOT pay-item schedules, bid tabs/planholders, RFP packet links/compliance checklists/pricing lines, and SLED↔SAM vendor profiles (see §3 SLED & State DOT) | **Sidecar** |
| Niche competition & margin economics: empirical federal offer-count percentiles (`number_of_offers_received`), open-standalone vs closed-IDV (`MAFO`) lockout %, FAR Part 12 %, CR4/HHI, new-entrant win %, SCA/DBA wage-floor %, BEA operating surplus %, 6-digit SUSB/ECEC loaded labor %, and SLED 1st-vs-2nd bid spreads (see §3 Empirical niche economics) | **Sidecar** |
| Non-GTM domains (EPA, CMS raw, MSHA, SoS…) | Lance (not in artifact) |
| Ingest verification / anything needing LIVE data | Lance — the sidecar is a snapshot (see §6) |

## 3. Table catalog (grain · rows · sorted by)

**Join key almost everywhere: `uei` (12-char SAM identifier).**

### Entity spine
| Table | Grain · rows | Sorted | Load-bearing columns |
|---|---|---|---|
| `gtm_sam_entities` | 1/uei · 2.0M | uei | legal_business_name, physical_state/city/zip, primary_naics, in_dsbs, sam_is_active, normalized_domain, cage_code, business_types |
| `gtm_entity_behavior_rollup` | 1/uei · 262k (only entities with award behavior) | uei | prime_obl_12/24/36/60mo/lifetime, prime_award_ct_*, active_award_ct, active_obl, pop_expiring_180d_ct, sub_amt_24/60mo/lifetime, sub_ct_lifetime, is_prime_24mo, is_sub_60mo, prime_and_sub, top_naics, top_agency_code, last_action_date |
| `gtm_entity_geo` | 1/uei · 1.5M | uei | latitude, longitude, geo_precision (HQ, not place of performance) |
| `gtm_audience_entities` | 1/uei · 2.0M | uei | THE audience-spec spine (2026-07-15 cycle): primary_pop_state/county + physical_state, sub_amt_12/24/60mo/lifetime, prime_obl_12/24/60mo/lifetime, **total_amt_12/24/60mo/lifetime (sub+prime combined, derived)**, all *_band cols, dsbs_*/fsrs_* designation flags, n_dialable/n_emailable people coverage, naics_2..6 rollups. One-table audience counts — no 3-way join. |

### Capability lanes (verb doctrine: demonstrated vs inferred)
| Table | Grain · rows | Sorted | Semantics |
|---|---|---|---|
| `gtm_entity_code_lanes` | 1/(uei, side, code_type, code) · 1.7M | uei, code | DEMONSTRATED: side='prime' (primed in) or 'sub' (subbed under); code_type 'naics'\|'psc'; obl_12/24/60mo/lifetime, action_ct |
| `gtm_prime_code_signature` | 1/(uei, code_type, code), prime side only · 1.18M | uei, code_type, rank_lifetime | The allocation/signature primitive: per-firm ranked prime record — `rank_24mo`, `rank_lifetime`, `share_24mo`, `share_lifetime` precomputed per (uei, code_type); floors/top-N applied at query time (`WHERE rank_lifetime <= 5 AND share_lifetime >= 0.05`). Never re-derive ranks with window functions over code lanes |
| `gtm_entity_inferred_primeable_codes` | 1/(uei, code_type, code) · 263M | code_type, code | INFERRED could-prime (cooccurrence evidence). Filter by code first — that's the sort |
| `gtm_entity_inferred_subbable_codes` | 1/(uei, code_type, code) · 160M | code_type, code | mirror, could-sub |

### Award/transaction facts
| Table | Grain · rows | Sorted | Notes |
|---|---|---|---|
| `gtm_txn_events_slim` | 1/FPDS action · 108M | uei, action_date | Columns: uei, action_date, action_type_code (A–Y mod events), subcontracting_plan, naics_code, psc_code, awarding_agency_code, **obligation** (≠ federal_action_obligation), action_key, award_key |
| `usaspending_fpds_prime_award_state` | 1/contract_award_unique_key · 83M | current_end_date | 52 cols: award_topology, recipient_uei/name, life_to_date_obligated, current_end_date (expiry queries prune HARD on this), naics/psc, agency, PIIDs, **window state** (own `ordering_period_end_date` + resolved-parent `parent_ordering_period_end_date`/`parent_current_end_date`/`parent_potential_end_date`) **and parent attribution** (`parent_awarding_agency_code`/`parent_awarding_sub_agency_code` = whose vehicle, `parent_idv_type_code`/`parent_award_type_code` = what instrument, `parent_type_of_set_aside_code`). Parent cols populated only when `parent_match_flag='resolved'`; 'self'/'dangling' rows stay NULL. Position/active ladders and "agency behind the parent instrument" are ONE pass, never a self-join. **Since 2026-07-16 also carries the pricing latest-state** (`latest_plan`, `latest_pricing_code`, `latest_financing_code`, `latest_business_size`) — billing shapes are single-table. DESCRIBE it |
| `award_ordering_windows` | 1/award with an ordering window · 982k | contract_award_unique_key | `ordering_period_end_date` (latest-action `arg_max`) + `latest_action_date` — IDV/vehicle ordering-window universe ("which vehicles' windows close in N days") |
| `gtm_position_orders` | 1/order with OPEN window (as of build date) · ~17M | contract_award_unique_key | The position-ladder substrate: contract_award_unique_key, recipient_uei, parent_award_key_resolved, `window_end` (own-else-parent ordering end). **Position rungs join ring keys to THIS, never to the 83M award_state** — any 83M-side join saturates the 2-thread serving box (measured 17–22s) |
| `subaward_canonical_slim` | 1/subaward · 1.3M | prime_awardee_uei | 38 cols incl. `subaward_description`, `prime_award_base_transaction_description`, `subawardee_business_types` (designation flags); `subaward_amount` is VARCHAR — use `subaward_amount_num` |
| `subaward_canonical_slim_by_sub` | same rows | subawardee_uei | second copy, sub-side clustering |
| `gtm_open_awards` | 1/open award · 163k | recipient_uei | active-PoP/open-IDV universe, centroid geo pre-joined |
| `txn_rows` | 1/FPDS action · 108M | action_date | The wire-contract row serving with CANONICAL names (recipient_name, award_id_piid, action_type_description, subcontracting_plan_desc, federal_action_obligation, base_and_all_options_value, awarding_agency_name…) + `type_of_contract_pricing_code`/`type_of_contract_pric_desc` (2026-07-15) — use when you need names/descriptions per action; `gtm_txn_events_slim` for uei-first aggregation |
| `usaspending_award_pop_centroids` | 1/award PoP centroid · 30.7M | state_code, zip5 | Place-of-performance lat/lon per award (zip5→ZCTA). Ad-hoc geo: bounding-box prefilter on state/zip5 (the sort), then haversine; joins awards on generated_unique_award_id. ⚠ **PoP coverage is only ~31% of active awards (topology-biased: vehicles 11%)** — for award-grain geo use `award_geo_state` (below), not this |
| `award_geo_state` | 1/contract_award_unique_key · 82.87M | pop_state, pop_county_fips, current_end_date | **THE award-grain geography mart** (2026-07-24 geo cycle). PoP derived by **per-field `arg_max` over `txn_events_combo`** — each geo field independently pins the latest txn CARRYING it (coverage-maximizing, NOT strict latest-txn-per-award), giving 100% award-key coverage and ~62% county fill on the active set (1.5× the centroid route). Columns: `pop_state`/`pop_county_fips`/`pop_county_name`/`pop_zip5`/`pop_city_name`/`pop_congressional_code`/`pop_country_code`, `recipient_state_latest`, `hq_state` (SAM `physical_state`), `is_nonlocal` (`pop_state<>hq_state`), `obligated` (life-to-date) + `obligated_snapshot`, `current_value`, `remaining_ceiling_headroom`, `award_topology`, naics/psc, agency+sub-agency, set_aside/award_type/idv_type, dates, `days_to_expiry`, `is_terminated`. County-exact sector cuts + non-local share are single-predicate here. ⚠ county fill is honest-**partial** (~62% active; worse on IDVs) — the number is honest, not complete |
| `pop_place_fy` | 1/(fy, pop_state, county_fips, zip5) · 486k | fy, pop_state, pop_county_fips, pop_zip5 | Place × FY rollup (2026-07-24). `count(DISTINCT pop_zip5) WHERE fy BETWEEN 2021 AND 2025 AND pop_zip5 IS NOT NULL` = distinct-places-of-work (23,296 zips / 3,101 counties FY21-25, 16 ms — was a serving OOM). Also `n_actions`, `obligation_sum`, first/last_action_date |
| `pop_combo_fy` | 1/(pop_state, pop_county_fips, naics, psc, fy) · 9.15M | pop_state, pop_county_fips, naics_code, psc_code, fy | **Region $ by industry × work × FY** (2026-07-26 region-grain cycle). `obligation_sum`, `n_actions`, `award_ct`, `obl_set_aside`, first/last_action_date. PSC is IN THE GRAIN, so archetype/work-category cuts answer here. National = drop the geo predicate |
| `pop_entity_fy` | 1/(pop_state, pop_county_fips, uei, fy) · 9.00M | pop_state, pop_county_fips, uei, fy | **The region FIRM atom.** Same measures + `first_action_date` (first-time-winner metric), `hq_state` + `is_nonlocal` (local vs imported). Unfloored — every firm, every award size. Firm counts/medians/growth are NOT additive across places: `GROUP BY uei` over the region's places FIRST, then apply the threshold |
| `pop_award_fy` | 1/(pop_state, pop_county_fips, naics, psc, award_key, fy), awards ≥$100K · 8.91M | pop_state, pop_county_fips, naics_code, psc_code, award_key | **Award-grain, floored.** `obligation_sum` + uei, pop_city_name, recipient_state, award_topology, awarding_agency_code, type_of_set_aside_code, and **`award_pop_state`/`award_pop_county_fips`** (award-level PoP alongside transaction-level — one mart, both semantics). Median-award and top-N archetype picks. ⚠ the ≥$100K floor is why this is 8.9M and not **100.2M** (probe-measured unfloored — zero compression vs the fact); it is exact for anything flooring above $100K and WRONG for firm counts (−49…−55%) or first-time winners (−53…−57%) — use `pop_entity_fy` for those |
| `award_geo_active` | 1/active award · 263k | pop_state, pop_county_fips, naics_code, psc_code | **The live book, place-sorted** (2026-07-26). `award_geo_state` filtered to `is_terminated=FALSE AND days_to_expiry>0`, full width. Region active $ / distinct firms / per-NAICS-PSC / expiry / set-aside / agency cuts are exact and ms-class. Award-level PoP (inherited), snapshot as of the build |
| `gtm_award_novation_events` | 1/(J/S/T action) · 88k | action_date, to_uei | **Change-of-hands events** (2026-07-24 novation cycle). The predecessor→successor identity FPDS carries in no column, derived via a `lag()` window over `txn_rows_by_award`: `action_type_code` (J=novation, S=change PIID, T=transfer), `from_uei`/`from_name` → `to_uei`/`to_name`, `is_uei_change` (true change-of-hands vs same-UEI re-paper), `prev_action_date`, award $ context. Use for M&A/novation GTM triggers — the accurate complement to the `sam_master_profile_deltas` proxy |

### The combo-portrait layer (industry × work × time × geo × agency × sub-out, zoomable)

| Table | Grain · rows | Sorted | Semantics |
|---|---|---|---|
| `txn_events_combo` | 1/FPDS action · 108M | naics_code, psc_code, action_date | **THE portrait fact.** Every dial as a column: `fy` (federal FY precomputed), `action_type_code`, `subcontracting_plan`, `award_topology` (task orders = 'vehicle_order'), `award_type_code`, `pop_state`, `pop_county_fips`, `pop_county_name`, **`pop_country_code`** (ISO3 — splits the no-US-state bucket into overseas vs unstated; names via `country_vocab`), **`type_of_set_aside_code`** (the set-aside dial), `awarding_agency_code`, `awarding_sub_agency_code`, **`funding_agency_code`, `funding_sub_agency_code`** (who pays vs who signs — `funding_agency_code <> awarding_agency_code` is the split; names via `agency_vocab`/`agency_sub_vocab`), **the pricing-terms dials (2026-07-15 cycle): `pricing_code`** (type of contract pricing — J=FFP, U=CPFF, Y=T&M…; the cash-flow-shape signal), **`financing_code`** (progress/performance-based payments), **`pba_code`**, **`co_business_size`** (CO size determination S/O — the effective net-15 tier), **`labor_standards_code`** (SCA/DBA applies) — names for all five via `fpds_code_vocab`, `obligation`, `uei`, `award_key`. Zoom = `substr()`: NAICS3/4/6 via `substr(naics_code,1,n)`, PSC letter via `substr(psc_code,1,1)`, family = `substr(naics_code,1,4)||'x'||substr(psc_code,1,1)` |
| `txn_events_combo_by_geo` | same rows | pop_state, pop_county_fips, action_date | Second copy — **state/county-anchored** questions prune here. Since 2026-07-24 also carries `pop_zip5` (guarded 5-digit), `pop_congressional_code` (as-acted district), `pop_city_name`, `recipient_state` (holder state as of action) — the same 4 columns added to `txn_events_combo`/`_by_award` |
| `txn_events_combo_by_award` | same rows | **award_key_pfx**, award_key, action_date | **Award-key point-read copy** (2026-07-21 award-key cycle): per-award FY/ledger reads. See the award-key-pfx note below — probe `WHERE award_key_pfx = substr('<key>',10,12) AND award_key = '<key>'` |
| `txn_rows_by_award` | same rows as `txn_rows` · 108M | **award_key_pfx**, contract_award_unique_key, action_date | Award-key copy of the wire-row serving — per-award "recent actions". Same pfx probe shape |
| `award_subout_rollup` | 1/prime award with subs · ~197k | prime_award_unique_key | `sub_ct`, `distinct_subs`, `sub_amount_total`, first/last sub date. Join on `award_key` → "is this work getting subbed out". GROUP-BY aggregate (197k rows, not the 6.3M raw subawards) — a bare `WHERE prime_award_unique_key = '<key>'` scan is already cheap; no award-key-pfx copy needed |
| `prime_award_state_by_key` | 1/award · 83M | **award_key_pfx**, contract_award_unique_key | **Award-key point-read copy** of `usaspending_fpds_prime_award_state` (full 56-col width). The award-drawer anchor read: was 4.8s on the `current_end_date`-sorted spine, ms-class here. Probe `WHERE award_key_pfx = substr('<key>',10,12) AND contract_award_unique_key = '<key>'` |
| `award_pop_centroids_by_key` | 1/award centroid | **award_key_pfx**, generated_unique_award_id | Award-key copy of `usaspending_award_pop_centroids` — per-award PoP point-read. Same pfx probe shape |
| `agency_sub_vocab` | 1/sub-agency code | code | code → majority name (agency trends display) |
| `award_descriptions` | 1/award · 30.7M | recipient_uei | Award requirement `description` + `solicitation_identifier`/`solicitation_date` (PDF-handoff join keys) + PIID + both award keys. **History tabs:** a UEI's awards + descriptions (or the glaring lack) = one pruned read. Sub-side: `subaward_canonical_slim.subaward_description` AND the prime's `prime_award_base_transaction_description` on the same row |
| `award_plan_state` | 1/award · ~40M | contract_award_unique_key | Latest-action state per award: `latest_plan`, `latest_pricing_code`, `latest_financing_code`, `latest_business_size`. **Since 2026-07-16 these are ALSO denormalized onto `usaspending_fpds_prime_award_state` — never join this to award_state at query time** (32–49 s measured; the 83M-join saturation class). Billing shapes read award_state single-table; entity-level mix reads `gtm_entity_pricing_mix` |
| `gtm_entity_fy_won` | 1/(uei, federal FY) | uei, fy | **Market-composition cycle (2026-07-17): the FY-window won measure as a pruned leg.** `won_obl` (Σ obligations), `action_ct`, `award_ct`, and the set-aside WIN family — `won_obl_set_aside` (any) + `won_obl_8a/sdvosb/wosb/hubzone`. "Won FY23–25" = `SUM(won_obl) WHERE fy IN (2023,2024,2025)` per uei — the window stays a query-time dial deliberately. Replaces the 790ms 108M group-by |
| `gtm_entity_award_book` | 1/uei | uei | **The ontology's committed/vehicle book as named columns** (doctrine pinned once: active = PoP live AND NOT terminated; committed = topology ≠ vehicle; every $ floored 0/award): `committed_award_ct/value/obligated/runway`, `committed_award_median/avg` (size texture), `committed_value_set_aside`, `vehicle_ct/ceiling/headroom` (NEVER blended with committed), `next_committed_end_date`, `active_agency_ct` |
| `gtm_entity_firmographics` | 1/uei bridged · ~464k | uei | **The employee-size/industry predicate, ms-class** (was a 10.0s query-time bridge⋈PDL join): employee_size_range, industry, locality/region/country, year_founded, linkedin_slug, normalized_domain + is_generic_domain, company_name, duns, pdl_company_id. Best-row-per-uei (prefers employee_size, then non-generic domain). Coverage = the bridge (~464k of 2.0M registrants) — disclose |
| `gtm_entity_pricing_flow` | 1/uei · 163k | uei | **The trailing-window pricing/labor FLOW** (complement to `gtm_entity_pricing_mix`'s active STOCK; 2026-07-21 cycle): 12/24/48-month windows of pricing-class transition (FFP→cost/T&M shift) + SCA/DBA labor exposure. Windows anchored to the data's max(action_date) watermark. "Who is shifting into cash-intensive contract types" = one uei-sorted read |
| `gtm_entity_pricing_mix` | 1/uei · 767k · **71 cols** | uei | **The billing/capital-provider lens** (2026-07-16; combo matrix 2026-07-17 operator directive): active vs total book by pricing class — `active_obl_fixed/cost/tm_lh/other` (class map: fixed A,B,J,K,L,M · cost R,S,T,U,V · tm_lh Y,Z), FFP-unfinanced pair + `active_obl_small_determined` + `active_fixed_share`/`active_ffp_unfinanced_share`. **Financing classes** (`unfin` NULL/Z/NA · `prog` A,B,E+text twins · `perf` C · `comm` D · `othfin` rest incl. undocumented F): `active_obl_fin_{cls}`/`active_fin_{cls}_ct` + `active_financed_share`. **Full pricing×financing matrix**: `active_obl_{fixed,cost,tm_lh,other}_{unfin,prog,perf,comm,othfin}` + `active_{pc}_{fc}_ct` (20 cells ×2). **Instrument riders** (standalone split D vs B): `lifetime/active_definitive_ct`, `lifetime/active_purchase_order_ct`, `active_obl_definitive/purchase_order`. "Primes ≥X% progress-payment-financed" = one uei-sorted read, ms-class |
| `action_type_vocab` | 1/action_type_code · 22 (21 codes + NULL base row) | — | **The action-type language layer** (2026-07-15): `source_description` (empirical majority — source pairs are messy: 102 raw tuples), `plain_english` (subject-first query phrase: "received additional funding", "had an option year exercised"), `family` (new_award\|more_work\|funding_only\|termination\|definitization\|closeout\|admin), `is_more_work` (A,B,D,G,L), `is_funding_released` (C,G — G carries BOTH: option exercise turns on work AND its money; C is the only pure-money event). NULL code row = base/initial award (FPDS stamps action type on mods only) |
| `fpds_code_vocab` | 1/(field, code) · ~100 | field, code | Name resolution for the five pricing-terms code spaces: `field` ∈ pricing \| financing \| performance_based \| business_size_determination \| labor_standards, majority name per code |
| `naics_psc_labor_profile` / `naics_psc_deliverable` | 1/(naics, psc) · 16.3k / 21k | naics_code, psc_code | The combo-grain LANGUAGE layers: `work_summary` + labor-play/OEWS mapping; `what_was_done` + work_type/regime/confidence — plain-language rendering joins these onto any sidecar code set (letters, on-page copy). Complements the code-grain to-verb vocabulary in the phrase compiler |
| `naics_psc_labor_profile_categories` | 1/(naics, psc, rank) · 54k | naics_code, psc_code, rank | Ranked SOC/SCA occupational categories per combo (the "additional ___" candidates), wage medians, growth |
| `naics_psc_vertical_map` | 1/(naics, psc) · 279 | naics_code, psc_code | Curated vertical + **equipment_intensity** + regime per anchor combo |
| `naics_psc_equipment_needs` | 1/(naics, psc) · 9,693 | naics_code, psc_code | **Equipment demand per combo.** LLM verdict `proposed_equipment_needs` (comma-joined phrases; explode via `v_equipment_needs_phrases`) + `reasoning`/`confidence`, and the deterministic heavy-iron slice: `in_scope` (5,729 true), `equipment_buckets` (LIST — `list_contains(...,'material_handling_cranes')`), `primary_bucket` (industrial_power_support\|material_handling_cranes\|heavy_earthmoving_civil\|trucks_heavy_haul\|aerial_access; NULL when out-of-scope), `core_phrase_count`/`other_phrase_count`. Join combo demand ($/geo) on (naics, psc) |
| `combo_award_active_state` | 1/(naics, psc) · ~20k | naics_code, psc_code | **Combo-grain award-lifecycle mart** (snapshot, from the 83M award_state). Active (`days_to_expiry>0 AND is_terminated=FALSE`) split — `active_award_ct`, `active_recipients`, `active_obligated`, `active_current_value`, `active_ceiling_headroom` — alongside totals (`award_ct`, `recipients`, `obligated_total`) and the `terminated_*`/`expired_no_followon_ct` denominators. "Active $ where the work needs [bucket]" = this ⋈ `naics_psc_equipment_needs` (or `v_combo_active_equipment`). Zoom to family via `substr()` re-aggregation |
| `v_combo_fy` / `v_family_fy` / `v_award_subout` | views | — | Baked portrait queries: combo×FY measures (prime $, plan-attached share, task-order share); family grain; award×sub-out join |
| `v_combo_active_equipment` / `v_equipment_needs_phrases` | views | — | Product surface: `combo_award_active_state` ⋈ equipment verdict on (naics, psc) — "active $ of [bucket]-needing work" is one GROUP BY; and the phrase-grain vocabulary explode of `proposed_equipment_needs` (per-combo phrase profile / head coverage) |
| `v_psc_names` / `v_naics_names` / `v_sam_declared_codes` | views | — | Vintage-safe reference names (active-else-latest, 1 row/code); SAM declarations unnested to (uei, is_active, code_type, code) |
| `v_staffing_absorption` | view | — | **The staffed-out residual** (2026-07-15, directional v1): per (uei, naics, psc) prime lane — `implied_labor_dollars_60mo` (prime $ × `loaded_labor_share`), `implied_fte_per_year_60mo` (÷ combo avg SOC wage ÷ 5 — methodology is visible in the view SQL, a query-time dial, deliberately not a baked mart), `farmout_amt_60mo`/`farmout_share_60mo` (reported farm-out), `employees_on_linkedin`/`pdl_employee_size_range` (observable headcount via SAM↔PDL bridge). Big implied labor + small headcount + little reported farm-out = invisible staffing arrangements (the Optum-nurses shape). Seconds-class (~9 s even filtered — the headcount CTE walks the full SAM↔PDL bridge): fine for directional pulls, not for hot paths |

### Rollups & expiry
| Table | Grain · rows | Sorted |
|---|---|---|
| `gtm_txn_recipient_month_rollup` | uei × action_type × plan_class × month · 34M | uei |
| `txn_recipient_month_by_type` | same fact re-sorted · 34M | action_type_code, month — cross-entity "actions of type X in window Y" prunes here (9.6ms vs 2.0s on the uei-sorted copy) |
| `txn_recipient_month_pop` | uei × action_type × pop_state × pop_county_fips × **naics × psc** × month · 37M | action_type_code, pop_state, pop_county_fips, month — **the entity-event-GEO rollup**. Since 2026-07-16 the grain carries naics/psc, so event verb × state × job/need combo composes in one statement (SUM to the coarser grain stays correct). "Entities that had action X in state S in window W" prunes on (type, state) |
| `gtm_construction_lane_months` | construction work-lane × uei × month · ~1M | lane, uei, month — **the growth-lane mart** (2026-07-19 cycle): the 5 surety work-typed pair-sets (544 pairs, vertical-building / building-repair-alteration / building-maintenance / civil-infrastructure / industrial-defense-facilities) pre-joined to month grain. Columns: obligation_sum, n_actions, n_awards, n_new_awards + new_award_obligation_sum (base-award rows — "new work vs mods"), n_agencies. Growth windows are QUERY-TIME dials over month ranges (never baked); anchor to `max(month)` (FPDS publication lag: the freshest ~1 month is empty, months 2–3 half-reported — DoD ~90-day embargo) |
| `gtm_award_recipient_rollup` | uei × naics × psc × agency × topology · 6.3M | uei |
| `gtm_award_expiry_months` | uei × end_month · 221k | uei, end_month |
| `gtm_prime_pop_lanes` | 1/(uei, pop_state, county) · 547k | uei |

### Entity change & signal events (the "structural change in the last N days" layer)
| Table | Grain · rows | Sorted | Semantics |
|---|---|---|---|
| `sam_master_profile_deltas` | 1/(uei, field, to_label) · ~5.8M | uei, to_date | SAM vintage-diff CHANGE events. `field` ∈ {cage_code, entity_structure, primary_naics, purpose_of_registration, registration_status, legal_business_name, naics_added, naics_removed, naics_sb_flag_changed, bus_type_added/removed, psc_added/removed}. `old_value`/`new_value`; NAICS carries `sb_flag_old`/`sb_flag_new` (small-business Y/N/E). Bounded to `(from_date, to_date]` with `window_days`. A row exists only when the UEI is in BOTH adjacent vintages (whole-vintage absence = churn). **Net-new CAGE** = `field='cage_code' AND coalesce(old_value,'')=''`; **high-liability NAICS add** = `field='naics_added' AND new_value IN (...)`; **sizing-posture flip** = `field='naics_sb_flag_changed'`. Filter `to_label`/`to_date` for the window (latest MEANINGFUL transition is `2026_MAY`; `20260503` is a near-dup of it → ~empty). |
| `gtm_fpds_entity_signal_events` | 1/(uei, signal_type, signal_value) · ~285k | uei | FPDS day-precision demonstrated signals. `signal_type='cage_txn'` → `signal_value`=cage, `first_action_date`/`last_action_date`/`action_ct`/`obl_sum` (the exact day a UEI's CAGE first transacts — cross-ref a net-new CAGE from the delta mart). Flag types `jv_8a_certified`, `jv_econ_disadv`, `jv_women_owned`, `c8a_participant` = verified structured JV/8(a) events (replaces the polluted SAM name-pattern JV heuristic). |

### Teaming / relationship substrate
| Table | Grain · rows | Sorted |
|---|---|---|
| `gtm_prime_sub_pairs` / `gtm_prime_sub_pairs_by_sub` | 1/(prime_uei, sub_uei) · 269k | prime_uei / sub_uei |
| `gtm_prime_combo_lanes` | 1/(uei, naics, psc) · 5.1M | uei |
| `gtm_sub_combo_lanes` | 1/(uei, naics, psc) · 339k | uei |
| `gtm_prime_farmout_combo_lanes` | 1/(uei, naics, psc) with farm-out · 38k | uei | **carries its denominators + shares** (2026-07-15): `prime_obl_24mo/60mo/lifetime`, `prime_txns_lifetime`, `farmout_share_24mo/60mo/lifetime` (farm-out ÷ prime obligations; NULL when the prime has no obligations in the combo). "Primes that sub out >N% of X-shaped work" = one pruned read |
| `gtm_prime_vehicle_lanes` | 16k | uei |
| `gtm_prime_demand_events` | event/prime uei (24mo) · 11.3M | uei |
| `gtm_primes_by_recipient_code` | 1/(code_type, code) marginal · 1.7M | recipient_code |
| `gtm_prime_subout_by_recipient_code` | prime × context_code × recipient_code cube · 11.8M | prime_awardee_uei | **Farm-out characterized by the RECIPIENT's shape** — `recipient_code_source` ∈ awarded_prime_contracts_in_code (the sub's own prime history) \| delivered_subawards_under_code \| sam_registered_naics \| sam_primary_naics \| subaward_reported_naics. ⚠ lenses OVERLAP — filter ONE source per query, never sum across. Since 2026-07-15: `prime_obl_24/60mo/lifetime_in_context` + `prime_action_ct/last_action_in_context` (denominator family), **`subout_rate_lifetime`** (subaward $ ÷ prime obl in context; can exceed 1 on pass-throughs), **`share_of_context_subout`** (within-lens: of what this prime subs out in context X, the fraction going to shape Y) |
| `gtm_prime_subout_by_code` | same 11.8M rows | recipient_code_source, recipient_code_type, recipient_code | Second copy — **recipient-shape-anchored** reads ("primes that route ≥N% of X work to subs who prime in Y") prune here |
| `gtm_subbed_under_to_primed_in_cooccurrence` | code × code matrix · 589k | subbed_under_code |
| `gtm_sub_profiles` · `govcon_subawardee_profiles` | 1/sub uei · 105k · 25k | uei / sub_uei |
| `gtm_sub_universe_pairs` / `_targets` | pair-grain recipe precompute · 30k | target_uei |

### Identity / enrichment layer (gap-pass-4: "does population X have coverage" in one statement)
| Table | Grain · rows | Sorted | Semantics |
|---|---|---|---|
| `bridge_sam_pdl` | 1/uei matched · 802k | uei | SAM↔PDL identity bridge: uei, duns, pdl_company_id, normalized_domain — THE coverage join for "what % of this firm set has a PDL match" |
| `pdl_normalized_companies` | 1/pdl_company_id · 35.4M | pdl_company_id | Canonical PDL company: names, normalized_domain, **linkedin_slug** (the company LinkedIn URL), locality/region/country, industry, employee_size_range, year_founded. Hydrate matches via the bridge; domain-anchored matching joins `normalized_domain` (unsorted — seconds-class scan) |
| `icypeas_company_scrapes` / `icypeas_dsbs_company_profiles` | 1/uei scraped · 6.6k / 5.8k | uei | Scraped company LinkedIn profiles (URL, headcount, industry, description); raw blobs excluded |
| `icypeas_person_profiles` / `icypeas_person_profile_scrapes` | 14.8k / 9.5k | uei / person_linkedin_url_norm | Person-profile scrape ledger (status/found per input) and the scraped profile content (title, summary, company block, education); raw blobs excluded |
| `pdl_slug_lookup` | 1/(linkedin_slug, pdl_company_id) · 35.4M | linkedin_slug | **LinkedIn-URL resolution hop** (2026-07-17): slug (lowercased at build) → pdl_company_id, company_name, normalized_domain, is_generic_domain. Slug probes prune to ms (unsorted probe on the base measured 18.4s). Registrants via `bridge_sam_pdl` (DISTINCT — the bridge carries dup rows) or the domain leg |
| `entity_hierarchy` | 1/uei · 148,766 | uei | SAM parent hierarchy: immediate + **ultimate** parent uei/name, hierarchy_depth, in_cycle. THE family disambiguator for shared-domain/slug resolution and the rollup dimension for family analysis |
| `bridge_dsbs_pdl_linkedin` | 1/uei · 53k | uei | DSBS→PDL/LinkedIn resolution (best_domain + matched pdl id + company_linkedin_url) |
| `dsbs_poc_linkedin` · `exa_person_linkedin_candidates` | 821 · 33k | uei | Person-side LinkedIn resolution candidates (raw JSON excluded) |
| `us_software_companies` | 1/domain · 173,119 | domain | **US software/SaaS commercial universe** (2026-07-20 compliance-friction cycle). "Is this domain a commercial software vendor" as a warm join — 27 firmographic cols: company_name, `industry` (Software Development / IT Services / Technology-Internet dominant), employee_size_range, founded, total_funding_range, annual_revenue_clay/hubspot, specialties, description, linkedin_url, slug, `country` (~94% US). **Federal bridge: `JOIN gtm_sam_entities s ON s.normalized_domain = us_software_companies.domain`** (uei↔domain; ~73% of registrants resolve a domain) — commercial-software ∩ federal-behavior is ONE native join (measured 162 ms; was a Lance+Python cross-system hand-join). ~6% non-US present — add `country='United States'` when the population must be US-only |

### Debt / UCC layer (CA + CO; SAM∩UCC via the SoS crosswalk hub)
| Table | Grain · rows | Sorted | Semantics |
|---|---|---|---|
| `sam_ucc_debtor_overlap` | 1/(uei, sos_entity_key) · 87k | uei | "Carries debt?" — n_ucc_financing, n_active_ucc_liens, `has_active_lien`, `has_tax_lien` (involuntary liens kept SEPARATE from "taking $"), officer corroboration, `overlap_confidence` (very_high…low). CA/CO registrants only — coverage is the federal∩state-registered intersection, not all debtors |
| `sam_ucc_filings` | 1/(uei, ucc_state, filing_id) · 376k | uei, first_filing_date | "When / from whom / against what" — first/last filing dates (recency = fresh borrowing), lapse/terminated, `filing_class` financing\|tax_or_judgment, `is_active_financing`, `is_lease` (CA Lessee/Lessor = true equipment leases), **`secured_parties`** (who holds the paper), `collateral_text` (CO). Interleaves with `gtm_txn_events_slim` on uei for award→borrow sequencing |
| `ucc_filings_all` | 1/(ucc_state, filing_id, debtor_key) | ucc_state, debtor_name_norm | The FULL CA/CO corpus — every debtor (org AND individual, `is_org`), not just SAM registrants; `uei`/`sos_entity_key` NULLABLE enrichment + `in_sam` flag; debtor identity/geo (`debtor_name`, `debtor_name_norm`, `debtor_city/state/zip`); same filing attributes as sam_ucc_filings. Use for lender-book and non-SAM debtor questions; use sam_ucc_filings for uei-first joins |

### Lender surface (CA/CO secured parties, classified)
| Table | Grain · rows | Sorted | Semantics |
|---|---|---|---|
| `sam_ucc_lenders` | 1/normalized lender · ~17k | lender_key | Secured parties on SAM-firm financing filings, classified `lender_class` = bank_or_cu (FDIC/NCUA authority match + token) \| filing_agent \| government_sba \| **non_bank**; `in_efc` = name-matched to equipment_finance_candidates (incumbent vs whitespace); sam_firms/filings/active_filings, CA/CO firm splits, first/last filing dates. Known residual: vendor/trade creditors (equipment makers filing their own paper) classify non_bank — curate on use |
| `ucc_lenders_all` | 1/normalized lender | lender_key | Full-corpus analogue of sam_ucc_lenders (same class brackets + `in_efc`): counts over ALL CA/CO debtors — **`total_firms`** (every distinct debtor) alongside `sam_firms` (SAM-registered subset; the ratio = federal-exposure share), filings/active_filings, CA/CO firm splits, first/last filing dates |
| `ucc_lender_filings` | 1/(lender_key, ucc_state, filing_id, debtor_key) · ~9M | lender_key, uei | **The lender→book bridge** (lender-book cycle 2026-07-17): `secured_parties` exploded + normalized at build (lockstep with `_LK` in sam_ucc_debtor_overlap.py), so one lender's FULL debtor book is a pruned probe (was a ~4s corpus scan that also row-capped mega-lenders). Carries raw `lender_name` as filed + full debtor identity/geo (`debtor_name/_norm/_city/_state/_zip`, `is_org`, `uei`/`sos_entity_key`/`in_sam` nullable) + all filing attributes (`filing_class`, `terminated`, `is_active_financing`, `is_lease`, first/last/lapse dates, `n_secured_parties`). Blobs (`secured_parties`, `collateral_text`) deliberately absent — join back to `ucc_filings_all` on `(ucc_state, filing_id, debtor_key)` when needed. `lender_class` at read time: join `ucc_lenders_all` on `lender_key` |
| `fdic_institutions` | 1/bank · 27.8k | name | Slim authority: name, cert, active, city/state, webaddr, asset |
| `ncua_credit_unions` | 1/CU · 4.3k | cu_name | Slim NCUA FOICU Call Report authority: `cu_name` (aliased `credit_union_name`), `charter_number`, `cu_number`, `rssd`, `city`/`state`/`zip_code` (plus legacy `*_mailing_address` aliases), `cu_type`, `peer_group`, `year_opened`, `snapshot_date` |
| `equipment_finance_candidates` | 1/candidate · 429 | company_name | The GTM candidate list (name, domain, LinkedIn; verdict unset — another lane's dataset, read-only here). Reconcile: join `sam_ucc_lenders.in_efc` or name-match |

### Equipment supply (the shop side of the equipment GTM — classify · inventory · award-overlap)
Keyed on domain; join `firmographics_blitz` on `domain_norm` for name/geo. The `supported_pscs`/`qualified_pscs` LISTs join combo demand (`naics_psc_equipment_needs`, `combo_award_active_state`) on the shared PSC taxonomy — supply ⋈ demand.

| Table | Grain · rows | Sorted | Semantics |
|---|---|---|---|
| `equipment_provider` | 1/(record) · 4,700 (**not** unique on domain — 4,499 domains; dedup via `v_equipment_supply`) | domain_norm | Classifier verdict: `is_equipment_provider` (2,269 true), `mode`, `confidence`, `reasoning`/`steps_taken`/`evidence_url`/`evidence_snippet` (the evidence trail); raw_payload excluded |
| `equipment_matchmaking` | 1/domain · 3,096 | domain_norm | Scraped inventory → PSC: `verified_inventory_matches` (LIST of inventory phrases), `supported_pscs` (LIST), `matched_psc_count`. "Which shops carry [PSC/bucket]" = `list_contains(supported_pscs, ...)` |
| `equipment_rental_golden_overlap` | 1/firm · 879 | firm_domain | Award-overlap capability score (`firm_domain` == domain_norm): `qualified_pscs` (LIST), `qualified_psc_count`, `qualified_value_exposure`, `capability_capture_ratio` (qualified vs all nearby award count), `qualified_nearby_award_count`/`all_nearby_award_count` |
| `v_equipment_supply` | view | — | Shop profile in one read: `equipment_provider` (deduped to best row/domain — is_equipment_provider TRUE first, then latest `materialized_at`) ⋈ inventory ⋈ golden-overlap on domain |

### Labor occupation-grain layer (gap-pass-6: market-vs-floor wage, per-county, + union exposure)

The connected subgraph: award `(naics, psc)` → the combo labor layer (`naics_psc_labor_profile_categories`) → SCA/SOC bridge → wage (statutory **floor** via WD rates + county coverage + FIPS crosswalk; **market** via `soc_state_wage`) → uei union exposure. Every market-vs-floor wage answer for a staffing GTM pitch lives here.

| Table | Grain · rows | Sorted | Semantics |
|---|---|---|---|
| `sam_wd_rates_structured` | 1/(wd_id, occupation_code, classification) · 522k | wd_id, occupation_code | The priced statutory **floor**: parsed SCA/DBA wage determination rates. `wage_rate`, `fringe`, `fringe_is_pct`, `hw_rate`, `hw_rates_all`, `wd_type`, `revision_number`, `classification_title`, `footnote_ref`. Probe `wd_id` (the sort) or `occupation_code` |
| `sam_wd_county_coverage` | 1/(wd_id, county) · 33k | wd_id | Which counties a WD covers: `state_code`, `state_name`, `county_code`, `county_name`. The hop that binds a WD's rates to geography |
| `sam_county_fips_crosswalk` | 1/(state, county) · 3.3k | state_code, sam_county_name | `(state_code, sam_county_name)` → `county_fips` (98.5% resolved). `sam_is_city_flag`, `gazetteer_name`, `resolution_status`. Bridges WD locality to award-spine PoP county FIPS |
| `soc_state_wage` | 1/(soc_code, state) · 35k | soc_code, prim_state | The **market** half: OEWS state wage envelope per SOC. `a_median`/`a_pct25`/`a_pct75` (annual), `h_median`/`h_pct25`/`h_pct75` (hourly), `tot_emp`, `a_mean`, `state_fips`, `soc_vintage` |
| `sca_soc_crosswalk` | 1/occupation_code · 424 | occupation_code | The bridge both halves meet on: SCA `occupation_code` → `soc_code` with `tier`/`method`/`confidence`/`dominance_ratio`/`primary_dollar_weight`. Also carries `occupation_title`/`family_code`/`family_title` (its own name layer) |
| `dol_sca_occupations` | 1/occupation_code · 502 | occupation_code | SCA occupation taxonomy — the name/display layer (analog of `v_psc_names` for PSC): `occupation_title`, `occupation_definition`, `family_code`, `family_title`, `edition` |
| `olms_cba_crosswalk` | 1/(doc_id) uei-matched · 4.8k | uei | Union exposure column for any target list: `uei` → `union_name`, `exp_date` (CBA expiration), `emp_name`, `tier`/`score`/`on_spine`/`is_active`/`geo_corroborated`. Join warm award tables on `uei` for §4(c) successorship exposure |
| `v_wd_county_rates` | view | — | The county-priced floor in one SELECT: `sam_wd_rates_structured` ⋈ `sam_wd_county_coverage` ⋈ `sam_county_fips_crosswalk`. Columns: wd_id, revision_number, wd_type, occupation_code, classification_title, wage_rate, fringe, fringe_is_pct, hw_rate, state_code, state_name, county_name, county_fips, resolution_status. Predicates on wd_id / occupation_code / county_fips prune the underlying sorted tables |
| `naics_labor_share` | 1/6-digit naics · 1.1k | naics_code | **The award-dollar pricing scalar** (labor-pricing cycle 2026-07-14): `loaded_labor_share = payroll_share × burden_multiplier` (SUSB × ECEC burden; BEA `bea_comp_share_of_output` cross-check) + provenance dials `payroll_share_level` (0 = sector-92 economy fallback) / `burden_match_level`. Closes `expected labor $ = award_$ × loaded_labor_share × pct_of_industry/100` — ⚠ `pct_of_industry` is PERCENT; prefer `v_role_priced_combos.category_award_share`, which bakes the /100 |
| `occupation_alias_lookup` | 1/(alias_norm, code_type, code) · 66.9k | alias_norm, code | **The role-name entry hop**: free text → normalized `alias_norm` probe → SOC/SCA. O*NET primary/reported/alternate + SCA titles, parenthetical variants split ("Travel RN" and "Travel Registered Nurse" both resolve); SCA rows carry `bridged_soc_code`/`bridge_tier` inline; `in_combo_layer` = reachable through the ranked combo profiles. Ambiguous aliases (~8k map to >1 code): rank by `source_priority` then `in_combo_layer` |
| `v_role_priced_combos` | view | — | The pre-call composite in one SELECT: alias → (soc leg ∪ sca leg) → `naics_psc_labor_profile_categories` ⋈ `naics_labor_share`. Probe `alias_norm` (prunes the sorted alias table); carries combo rank, soc/sca titles, cast `a_median`, growth, labor-share provenance, and precomputed `category_award_share = loaded_labor_share × pct_of_industry/100` |
| `bls_ecec_costs` | CM series universe · 627k | ownership, industry_group, occupation_group, subcell, area, datatype, year, period, estimate_code | **ECEC compensation-component decomposition** (2026-07-24). Series key already decoded into columns (`ownership`/`component`/`industry_group`/`occupation_group`/`subcell`/`area`/`datatype` + their `*_code` pairs), `value` + `value_raw` (5,257 suppressed cells). ⚠ **MANDATORY predicates or the number is silently wrong: pin `area` (31 levels — national+regions+divisions+metro), `datatype` (8, mixes percent and $/hr), `(year, period)` explicit (a discontinued component last seen 2006 Q03 else contaminates a 2026 ladder), and the industry hierarchy level (`industry_group` nests).** Health insurance (estimate 15) exists only at supersector level (59% of NAICS) — below it degrade to `component='Insurance'` (estimate 13) |
| `bls_ecec_burden` | national grid · 321 | ownership, industry_group, occupation_group, subcell, quarter | Provenance behind `naics_labor_share.burden_multiplier` + raw `total_comp`/`wages_salaries` dollars. Single-quarter snapshot; `area` cardinality 1 (National only — no geo cut) |
| `bea_naics_concordance` | 1/naics · 499 (Tier A) | naics_code_clean | NAICS↔BEA code bridge (2026-07-24). Sole warm path to `bea_detail_code`; full 73-code BEA summary vocabulary (`bea_summary_code`/`_desc`, `bea_sector_code`, `bea_detail_code`). ⚠ `naics_code_clean` NOT unique (`naics_multi_io` flag; '23' fans 12×) — dedupe at detail grain |
| `bea_bls_klems` | 1/(production_code, sheet, year) · 52.8k | production_code, sheet, year | **Industry cost recipe**: Service/Materials/Energy/Capital-IT Compensation ÷ Gross Output, 59 BEA summary industries × 1997-2024, `value_num`. Pivot on `sheet` (30 sheets). ⚠ TFP/TFP% sheets carry NULL `production_code` — route TFP questions to the `Integrated TFP Index` sheet |
| `bea_contingent_labor_intake` | 1/(industry_code, grain, year) · 3.1k | industry_code, grain, year | Contingent-labor intake share, both grains, both denominators. ⚠ **summary grain is a FLAGGED PROXY** (BEA dissolves NAICS 5613 into all of 561 — upper bound); the detail grain is unproxied. Grains occupy disjoint code spaces (detail→`bea_detail_code`, summary→`bea_summary_code`) — pin `grain` |
| `bea_io_use_summary_annual` | 1/(industry_code, commodity_code, year) · 206k | industry_code, commodity_code, year | "Purchased services — **of what?**" — the IO use matrix. ⚠ 40.8% suppressed on `value_musd`; the share **denominators** (T005/T018/V001/V003/VABAS/VAPRO) are clean |

### People / identity / reference
| Table | Grain · rows | Sorted |
|---|---|---|
| `gtm_sam_people` | 1/(uei, name_key) · 2.3M | uei |
| `gtm_sam_person_contactability` | 1/sam_person_id · 152k | sam_person_id |
| `gtm_person_channels` | 1/(uei, sam_person_id) · 2.25M | uei | **SAM people ⋈ enrichment contactability, pre-joined at uei grain** (2026-07-21 cycle): `display_name`, `first_name`, `last_name`, `best_title`, `email`, `email_verification_status`, `phone`, `phone_status`, `person_linkedin_url_norm`, `is_govt_poc`, `is_ebiz_poc`, `n_sources`. One uei-sorted point-read for "the people at firm X + how to reach them". Channel coverage is thin (~10% have email/phone) — email/phone/linkedin where enrichment resolved, name/title otherwise (LEFT JOIN, every SAM person preserved) |
| `sam_pocs` | 1/(uei, role, slot) · 8.1M | uei |
| `sam_master_entities` | 1/uei SAM registration master · 1.5M | uei | ⚠ declaration columns: use the LIST columns `naics_codes`/`psc_codes` (VARCHAR[]) — or `v_sam_declared_codes`, which unnests them. The `*_counter`/`*_string` near-duplicates are raw ingest artifacts; counting on them produced a retracted figure (84% vs the true ~21% PSC declaration rate). Measured semantics: NAICS declarations near-universal among registrants, PSC sparse/optional |
| `people_canonical` | 1/canonical_person_id · 132k | canonical_person_id |
| `firmographics_blitz` | 1/domain · 255k | domain_norm |
| `federal_sites_lance` | 1/federal site · 300k | state_code, zip5 |
| `military_installations` | 1/DoD MIRTA site point · 831 (792 USA-active) | state_code | Installation overlay: `site_name`, `feature_name`/`feature_description`, `component` (usa/usn/usaf/…), `operational_status` (`act` = active), `is_joint_base`, `latitude`/`longitude`. Filter `country='USA' AND operational_status='act'` for the serving overlay; join territory cuts via state or lat/lon distance |
| `naics_reference` · `psc_reference` · `gtm_naics_psc_pairs` · `agency_vocab` · `country_vocab` | code refs · 2.1k/6.1k/321k/75/~250 | code | ⚠ vintages: both reference tables carry multiple `source_vintage` rows per code; `psc_reference WHERE is_active` returns NULL names for retired-vintage codes that still carry award dollars. **Display names: join `v_psc_names` / `v_naics_names`** (active-else-latest-vintage, one row per code) |
| `national_county2020` · `census_county_gazetteer_2023` · `census_county_cbsa_2023` · `census_county_adjacency` | county refs · 3.2k/3.2k/1.9k/22.2k | county_fips | County authorities (2026-07-24 geo cycle), all keyed `county_fips`. `national_county2020` + gazetteer = county name/state authority + centroid geometry (ship both — CT dual FIPS vintage). `census_county_cbsa_2023` = county→metro (CBSA/CSA) rollup for zoom-out. **`census_county_adjacency` (`county_fips`→`neighbor_fips`) = the honest county-neighbors sector envelope** that replaces the deprecated 45-mile haversine radius |
| `demo_region_catalog` · `state_region_county_map` | region membership · 3,222 / 1,398 | demo_region, county_fips / state_region, county_fips | **Region-membership authorities** (2026-07-26). `demo_region_catalog` = the named drill regions ("southern california"); `state_region_county_map` = intra-state directional regions ("western TX"). JOIN these instead of shipping a 300-county `IN`-list from the client. ⚠ the 14 MACRO regions are NOT here — they live in `reference/macro_region_catalog` on Lance and are state unions, so `pop_state IN (…)` covers them |
| `equipment_flowdown_factors` | 1/production_code · 60 | production_code | Per-industry equipment share (`equipment_related_share` = purchase + bare rental + operated-rental est) keyed by KLEMS `production_code` — the flow-down weight the demo cards apply per NAICS. Map NAICS6→production_code via `bea_bls_klems` |
| `_sidecar_manifest` · `_sidecar_meta` | provenance: per-table pinned Lance version, build stamp | — |

### Healthcare provider/practice tier (NPPES · PECOS · 360 layer, snapshot 2026-07)
The PE roll-up / practice-intelligence substrate (2026-08-02 cycle, HEALTHCARE_GTM_SIDECAR_TIER_SCOPE.md). Keys: `npi` (provider), `group_enrlmt_id`/`enrlmt_id` (PECOS practice), `taxonomy_code` (specialty), `pecos_asct_cntl_id` (owner control id — the platform-absorption anchor). Cross-mart moves are all in-tier equality joins: practice screen row → roster (members) → provider screen (each member's book). Sources pinned to `snapshot=2026-07` (NPPES bedrock + 360 layer, internally consistent).
| Table | Grain · rows | Sorted | Semantics |
|---|---|---|---|
| `hc_practice_screen` | 1/group_enrlmt_id · 253,740 | group_state, top_specialty, group_enrlmt_id | **The PE-screen anchor** — practice_group_360 (all non-list cols: `org_name`, `member_count`, `active_member_count`, `independent_member_count`, `total_medicare_paid_usd`, `total_rx_cost_usd`, `avg_panel_risk_score`, `avg_dual_share`, `top_specialty`, `distinct_specialties`, `avg_mips_score`, `total_op_payments_usd`, `n_states`, `avg_pymt_yoy_pct`, `avg_pymt_cagr_3yr_pct`) + PECOS location riders `city_name`/`state_cd`/`zip_cd` (ZIP3 cuts = `substr(zip_cd,1,3)`). "Independent practices, specialty X, state Y, 2–9 providers, ranked by Medicare $" is a single-table predicate |
| `hc_provider_screen` | 1/npi · 9,671,888 | practice_state, primary_taxonomy_code, npi | Provider grain + **the mail cut** in one: identity (`provider_name`/`organization_name`, `credential`, `name_prefix`/`suffix`), full practice + mailing address blocks (`practice_address_line1/2`, `practice_phone`, `mailing_address_line1/2`), `authorized_official_first/last_name` + title/phone, vintage (`enumeration_date`/`year` — "owner vintage 15+yr" = `enumeration_year <= 2011 AND entity_type_code='1'`), Medicare headline (`med_a1_latest_mdcr_pymt`, `med_a1_lifetime_mdcr_pymt`, growth pcts, panel risk/dual), Rx/DME/OP/MIPS riders, group linkage (`pecos_asct_cntl_id`, `practice_group_count`, `largest_practice_group_*`, `is_independent_candidate`, `parent_organization_lbn`), taxonomy-ref names (`taxonomy_display_name`/`classification`/`grouping`/`specialization`/`section`). Mail dedup key: `(organization_name, practice_address_line1, practice_zip5)` |
| `hc_provider_taxonomy` | 1/(npi, taxonomy_rank) · 12,101,810 | taxonomy_code, license_state, npi | Full multi-specialty membership (not just primary): `taxonomy_code`, `is_primary`, `license_number`/`license_state`, `taxonomy_group` + ref names + prune riders `practice_state`/`entity_type_code`/`is_active`. "Every NPI holding taxonomy T in state S" prunes on the sort |
| `hc_practice_roster` | 1/reassignment edge · 3,857,023 | group_enrlmt_id, member_npi | PECOS reassignment edges, both sides resolved to 1/enrlmt_id: `member_enrlmt_id`/`member_npi`/names/`member_provider_type_desc`/`member_state_cd` → `group_enrlmt_id`/`group_npi`/`group_org_name`/`group_state_cd`/`group_city_name`/`group_zip_cd`, with `pecos_asct_cntl_id` + `multiple_npi_flag` on BOTH sides. Consolidation monitoring: roster GROUP BY vs `hc_practice_screen.member_count`; platform footprint = one `group_pecos_asct_cntl_id` across many groups/states |

### VA veteran demand-side cluster (county-grain, FIPS-keyed)
Demand denominator for the VA C&P exam lane (naics `621111` × psc `Q403`): rank where clinician-staffing demand outruns local medical-labor supply. Both key on 5-char county `fips` → join `txn_events_combo_by_geo.pop_county_fips` (the award-spine geo grain) or SAM `physical_state`. VA `state` is the full name ("Alabama"); for 2-letter joins derive via `substr(fips,1,2)` → `sam_county_fips_crosswalk`.
| Table | Grain · rows | Sorted | Semantics |
|---|---|---|---|
| `va_vetpop_county_total` | 1/(fips, snapshot_year) · 98k | fips, snapshot_year | Veteran population per county, **31 projection years FY2023→FY2053** (VetPop2023). `veterans_total`, `county_state`, `state`. Filter `snapshot_year=2023` for the current denominator; range it for the per-county veteran **trend**. FY2023 national = 18,266,748 |
| `va_disability_comp_county` | 1/(fiscal_year, fips) · 16k | fips, fiscal_year | Disability-compensation **recipients** by county, FY2019/21/23/24/25 — the PACT-Act-driven exam-demand signal. `recipients` + SCD-severity bands `scd_0_20`…`scd_100` (higher rating → re-exam intensity) + `age_17_44`/`age_45_64`/`age_65_plus` + `male`/`female`. 8 "Unknown"/foreign rows carry null `fips` (kept so totals stay whole — filter `fips IS NOT NULL` for county joins). Parked Lance-only: `va_vetpop_county` (781k age×sex×year population detail) |

### SLED & State DOT procurement, incumbency & opportunity tier (all 9 commodity verticals)
The national state, local, special-authority, and State DOT procurement subgraph (2026-12-27 cycle). Covers all 9 commodity sectors (`it_telecom`, `professional_services`, `healthcare_medical`, `facilities_trades`, `environmental_waste`, `general_supplies`, `fleet_equipment`, `construction_civil`, `other`). In-tier join keys: `solicitation_uid` (connects opportunity intelligence, raw solicitations, documents, DOT pay items, and bidders/awards), `source_uid` (connects to `sled_agency_portals`), and `matched_expiring_contract_uid = contract_uid`. **Cross-spine bridges to the federal & commercial sidecar marts:** `sled_vendor_profiles.sam_uei = gtm_sam_entities.uei` (and `gtm_person_channels.uei`, `gtm_entity_award_book.uei`, `sam_ucc_debtor_overlap.uei`) and `sled_vendor_profiles.company_domain = firmographics_blitz.domain_norm` / `us_software_companies.domain`.

| Table | Grain · rows | Sorted | Semantics |
|---|---|---|---|
| `sled_opportunity_intelligence` | 1/open solicitation · 36.3k | state, broad_sector, capture_priority_tier, solicitation_uid | **THE open SLED bid-desk & opportunity screen.** 100% valuation coverage via hierarchical empirical award calibration (`stated_or_imputed_value_usd`, `imputed_p25_value_usd`, `imputed_p75_value_usd`, `valuation_source`, `value_tier`, `estimated_total_contract_ltv_usd`), `contract_duration_type`, `is_remote_deliverable`, `expected_bidder_count` / `expected_bidder_density_bucket` (`low_1_2_bidders`…), ±180d incumbent recompete match (`matched_expiring_contract_uid`, `matched_expiring_incumbent_name`, `prior_incumbent_amount_usd`), `has_downloadable_rfp_or_specs`, `has_pricing_sheet`, `primary_packet_url`, `winnability_score` (0–100), `capture_priority_tier` (`tier_1_immediate_capture`…) |
| `sled_vendor_profiles` | 1/vendor or SAM bridge prospect · 193.3k | primary_state, primary_sector, vendor_origin, vendor_uid | **Cross-spine SLED vendor & client-acquisition graph.** `61.8k` observed SLED bidders/awardees/incumbents (`in_sled_observed=TRUE`) + `131.5k` high-margin federal-only SAM prospects (`federal_sam_not_in_sled_bridge=TRUE`) matched to open in-state SLED demand (`matched_open_sled_solicitations_count`). GTM segment flags: `frequent_runner_up_flag` (2+ 2nd/3rd-place finishes), `single_portal_winner_flag`, `expiring_incumbent_flag`. Enriched with `sam_uei`, `sam_cage_code`, `sam_federal_lifetime_obligations_usd`, SoS standing, SBA DSBS certs + 7(a)/504 loans, FMCSA `fmcsa_power_units`, OSHA inspections/penalties, and `best_contact_name/title/email/phone/linkedin_url` |
| `sled_active_and_expiring_contracts` | 1/term contract · 40.5k | recompete_window_bucket, state, broad_sector, expiration_date | Statewide cooperative/blanket & metro active term contracts (`raw_json` excluded). `incumbent_vendor_name` / `normalized_incumbent_name`, `buyer_name`, `award_or_ceiling_amount`, `spend_to_date_amount`, `effective_date`, `expiration_date`, `days_until_expiration`, `recompete_window_bucket` (`expiring_0_90d`, `expiring_91_180d`, `expiring_181_365d`, `multi_year_active`, `recently_expired`), `renewal_options_text` |
| `sled_solicitations` | 1/solicitation · 220.9k | status, state, broad_sector, solicitation_uid | Full open + closed/awarded SLED & State DOT solicitation spine (`raw_json` excluded). Carries `description_excerpt`, `naics_code`/`nigp_codes`/`unspsc_codes`, `county_fips` (joins county authorities), `dot_district`/`route_or_location`, `dbe_goal_pct`, `prequalification_classes`, `contact_name/email/phone`, `has_pay_items`, `has_planholders` |
| `sled_bidders_and_awards` | 1/(solicitation, vendor, kind) · 153.8k | state, record_kind, normalized_company_name, solicitation_uid | Pre-bid `planholder` lists, ranked `bid_tab_bidder` rows (`bid_rank`, `bid_amount`, `engineer_estimate`, `pct_over_under_estimate`, `is_apparent_low_or_winner`), and `awardee` records (`raw_json` excluded) |
| `state_dot_pay_items` | 1/pay item line · 41.2k | state, solicitation_uid, item_code | Itemized State DOT civil/highway/bridge takeoff quantities (`item_code`, `item_description`, `quantity`, `unit_of_measure`, `engineer_unit_price`, `engineer_extended_amount`, `letting_date`) |
| `sled_solicitation_documents` | 1/attachment · 5.3k | state, broad_sector, doc_role, solicitation_uid | Harvested solicitation attachment & packet URLs classified by `doc_role` (`rfp_or_bid_packet`, `pricing_or_cost_sheet`, `addendum_or_amendment`, `qa_clarification`, `bid_tab_or_award`, `portal_detail_packet`) and `file_format` (`pdf`, `xlsx`, `docx`, `zip`, `html_portal`) |
| `sled_bid_packet_extractions` | 1/extracted packet · 2.16k | state, broad_sector, capture_priority_tier, solicitation_uid, doc_uid | **Bid-desk RFP/IFB compliance checklists** extracted from open PDF, DOCX, ZIP-bundle, XLSX, and portal detail packets: `bid_bond_required`/`bid_bond_pct_or_amount`, `performance_bond_required`, `payment_bond_required`, `insurance_required`, `general_liability_min_usd`, `auto_liability_min_usd`, `professional_eo_or_cyber_min_usd`, `workers_comp_required`, `prevailing_wage_or_davis_bacon`, `background_check_or_security_clearance`, `mandatory_certifications_csv` (`SOC2`, `HIPAA_BAA`, `ISO_27001`, `CJIS`, `WCAG_SECTION_508`, `PE_OR_ARCHITECT_LICENSE`…), `dbe_mwbe_goal_pct`, `qa_deadline_text`, `submission_method`/`submission_portal_or_email`, `evaluation_type`/`evaluation_criteria_summary`, `contract_term_text`, `pricing_structure_type`, `scope_of_work_excerpt` |
| `sled_bid_pricing_lines` | 1/pricing worksheet line · 4.33k | state, broad_sector, solicitation_uid, doc_uid, line_uid | **Structured bid pricing & cost-proposal worksheet lines** parsed from Excel (`.xlsx`), CSV, DOCX rate tables, multi-file ZIP bid bundles, and PDF bid schedules: `source_file_name`, `sheet_or_section_name`, `line_number`, `item_or_clin_code`, `line_description`, `quantity`, `unit_of_measure`, `benchmark_or_ceiling_unit_price`, `extended_or_budget_amount`, `option_or_period_label`, `is_bidder_fill_blank` (`TRUE` = blank bidder-entry price slot) |
| `sled_agency_portals` | 1/source portal · 2.65k | state, adapter_family, source_uid | National SLED & State DOT portal registry (`agency_name`, `adapter_family`, `jurisdiction_level`, `authority_type`, `state`, `county_fips`, `portal_url`, `last_status`, `last_open_count`, `rolling_7d_open_avg`) |

### Empirical niche-economics & competition tier (Federal FY22–FY26 + SLED)
Zero-opinion empirical measurement substrate (2026-12-27 cycle, [GOVCON_NICHE_ECONOMICS_AND_MIRAGES.md](../analysis/GOVCON_NICHE_ECONOMICS_AND_MIRAGES.md)). Every column is an auditable count, share, percentile, concentration ratio, or national-accounts operating-surplus/cost ratio — zero qualitative composite scores.

| Table | Grain · rows | Sorted | Semantics |
|---|---|---|---|
| `govcon_federal_combo_economics` | 1/(naics_code, psc_code) · 24,596 | naics_code, psc_code | **Granular deliverable-grain federal competition & margin ledger** (`23.67M` classified FY22–FY26 positive-obligation awards, master IDV ceilings excluded). Mutually exclusive 3-way access split: `open_standalone_dollar_pct` vs `closed_vehicle_dollar_pct` (`parent_award_id_piid` or `MAFO`) vs `sole_source_dollar_pct`. Empirical `number_of_offers_received` (`1..998`, pinned via earliest action `arg_min`) on both `>=$25K` and `$150K-$5M` open standalone contracts (`midmarket_offers_p25/p50/p75`, `midmarket_single_offer_pct`, `midmarket_1_to_2_offers_pct`, `midmarket_10_plus_offers_pct`), `open_far12_commercial_pct`, `open_negotiated_rfp_pct` vs `open_sealed_bid_ifb_pct`, `cr4_top4_open_winner_dollar_pct`, `fy24_26_new_entrant_open_award_pct`, `sca_service_wage_floor_dollar_pct`, `dba_construction_wage_floor_dollar_pct`, `ffp_unfinanced_dollar_pct`, official 2024 BEA `bea_gos_margin_pct` (`is_trade_margin_basis` flagged for NAICS `42/44/45`), KLEMS input shares, 6-digit `susb_ecec_loaded_labor_pct`, and `active_sam_never_primed_registrants` / `active_sam_sub_only_registrants` |
| `govcon_federal_naics_economics` | 1/6-digit naics_code · 1,087 | naics_code | **6-digit NAICS federal competition & margin ledger.** Computed directly from the `23.67M` award-grain spine (medians, percentiles, and `CR4` are exact at 6-digit NAICS grain, never averaged across sub-combos). Co-clusters with `naics_reference` and `naics_labor_share` |
| `govcon_sled_niche_economics` | 1/(slice_type, broad_sector, dimension_value) · 448 | slice_type, broad_sector, dimension_value | **Multi-grain SLED empirical competition & economics** across `slice_type` ∈ {`sector_national`, `sector_x_jurisdiction`, `sector_x_state`}: `observed_bidders_p25/p50/p75`, `observed_1_to_2_bidders_pct`, `observed_6_plus_bidders_pct`, **`median_1st_vs_2nd_bid_spread_pct`** (`(bid_2 - bid_1)/bid_1` from ranked bid tabulations), `empirical_award_p25/p50/p75_usd`, `expiring_0_180d_contracts_count/value_usd`, RFP packet compliance rates (`packet_bid_bond_required_pct`, `packet_performance_bond_required_pct`, `packet_prevailing_wage_pct`, `packet_best_value_rfp_pct`), `single_portal_winners`, `frequent_runners_up`, and `federal_sam_not_in_sled_prospects` |

## 4. Query patterns (proven shapes)

```sql
-- Entity point profile (ms)
SELECT * FROM gtm_entity_behavior_rollup WHERE uei = 'XXX';

-- "Companies that X and Y" = INTERSECT legs on uei, then hydrate
WITH f AS (
  SELECT DISTINCT uei FROM gtm_entity_code_lanes
   WHERE side='prime' AND code_type='naics' AND code='236220'
  INTERSECT
  SELECT uei FROM gtm_entity_behavior_rollup WHERE prime_obl_lifetime >= 1e7
)
SELECT e.legal_business_name, r.prime_obl_lifetime
FROM f JOIN gtm_sam_entities e USING(uei) JOIN gtm_entity_behavior_rollup r USING(uei)
ORDER BY r.prime_obl_lifetime DESC LIMIT 100;

-- Event collapse: "recipients who got a code-G mod in 90d", $-ranked
SELECT uei, count(*) n, sum(obligation) amt
FROM gtm_txn_events_slim
WHERE action_type_code='G' AND action_date >= current_date - 90
GROUP BY uei ORDER BY amt DESC LIMIT 50;

-- Expiring award universe (prunes on the sort key)
SELECT recipient_uei, recipient_name, life_to_date_obligated, current_end_date
FROM usaspending_fpds_prime_award_state
WHERE award_topology IN ('standalone','vehicle_order')
  AND current_end_date BETWEEN current_date AND current_date + 90;

-- Lookalikes: never-primed firms with inferred capability (filter code FIRST — it's the sort)
SELECT i.uei FROM gtm_entity_inferred_primeable_codes i
JOIN gtm_entity_behavior_rollup r USING(uei)
WHERE i.code_type='naics' AND i.code='541330'
  AND r.sub_ct_lifetime > 0 AND r.prime_award_ct_lifetime = 0;

-- Teaming: who subs under this prime
SELECT p.sub_uei, e.legal_business_name FROM gtm_prime_sub_pairs p
JOIN gtm_sam_entities e ON e.uei = p.sub_uei WHERE p.prime_uei = 'XXX';

-- INFLECTION: high-liability NAICS added to SAM profile in the latest window, w/ sizing posture
SELECT d.uei, e.legal_business_name, d.new_value AS naics, d.sb_flag_new, d.window_days
FROM sam_master_profile_deltas d JOIN gtm_sam_entities e USING(uei)
WHERE d.field='naics_added' AND d.new_value IN ('236220','541512','561612')
  AND d.to_label='2026_MAY'                     -- latest MEANINGFUL vintage transition
ORDER BY d.new_value;

-- INFLECTION: net-new CAGE (delta) → the exact day it first transacts (FPDS adjacency)
SELECT d.uei, d.new_value AS cage, s.first_action_date, s.obl_sum
FROM sam_master_profile_deltas d
JOIN gtm_fpds_entity_signal_events s
  ON s.uei = d.uei AND s.signal_type='cage_txn' AND s.signal_value = d.new_value
WHERE d.field='cage_code' AND coalesce(d.old_value,'')='' AND d.to_label='2026_MAY';

-- COMBO PORTRAIT: zoom out (family × FY, national) — one view
SELECT * FROM v_family_fy WHERE family = '5413xJ' ORDER BY fy;

-- Zoom in (exact combo × county × FY, with the event/plan dials)
SELECT fy, pop_county_name, sum(obligation) obl,
       avg((subcontracting_plan IN ('C','D','E','F','G','H'))::INT) plan_share,
       avg((award_topology = 'vehicle_order')::INT) task_order_share
FROM txn_events_combo_by_geo
WHERE pop_state = 'VA' AND naics_code = '541330' AND psc_code LIKE 'J%'
GROUP BY 1, 2 ORDER BY 1, obl DESC;

-- Sub-out trend: is rising prime work in a category being subbed out more?
SELECT c.fy, sum(c.obligation) prime_obl,
       sum(s.sub_amount_total) FILTER (WHERE s.prime_award_unique_key IS NOT NULL) subbed_amt,
       count(DISTINCT c.award_key) awards,
       count(DISTINCT s.prime_award_unique_key) subbed_awards
FROM txn_events_combo c
LEFT JOIN award_subout_rollup s ON s.prime_award_unique_key = c.award_key
WHERE c.naics_code LIKE '5413%' AND c.psc_code LIKE 'J%'
GROUP BY 1 ORDER BY 1;

-- POSITION LADDER (agency-lens): firms with an IDV seat whose ordering window is
-- open at snapshot, carrying <agency> orders in a PSC ring — ONE pass, no self-join.
-- NOTE: Navy '1700' is a SUB-agency code (top-tier DoD = '097'); ring on
-- awarding_sub_agency_code. Join gtm_position_orders (17M narrow, open-window
-- only), NOT the 83M award_state — big-side joins saturate the serving box.
SELECT count(DISTINCT p.recipient_uei)
FROM txn_events_combo c
JOIN gtm_position_orders p ON p.contract_award_unique_key = c.award_key
WHERE c.awarding_sub_agency_code = '1700'
  AND (substr(c.psc_code,1,1) IN ('J','N') OR substr(c.psc_code,1,2) = '42');  -- the ring

-- Overseas vs unstated: name the no-US-state bucket (geo map legend / market share)
SELECT coalesce(v.name, 'UNSTATED') AS country,
       count(DISTINCT c.award_key) awards, sum(c.obligation) obl
FROM txn_events_combo c
LEFT JOIN country_vocab v ON v.code = c.pop_country_code
WHERE c.pop_state IS NULL AND c.awarding_agency_code = '1700'
GROUP BY 1 ORDER BY obl DESC;

-- Signature allocation seed: each receiver's top-5 prime PSC lanes with shares —
-- ranks are PRECOMPUTED; floors/top-N are query-time dials
SELECT uei, code, share_24mo, v.psc_name
FROM gtm_prime_code_signature s
LEFT JOIN v_psc_names v ON v.psc_code = s.code
WHERE s.uei IN (/* receiver set */) AND s.code_type = 'psc'
  AND s.rank_24mo <= 5 AND s.obl_24mo > 0;

-- Declaration coverage of a firm set (never count the *_counter/*_string columns)
SELECT code_type, count(DISTINCT uei) declaring_firms
FROM v_sam_declared_codes WHERE uei IN (/* set */) GROUP BY 1;

-- WIN-THEN-BORROW timing trigger: firms with fresh money now, a history of
-- borrowing after winning, and no new filing since the award (the loan window).
-- ALWAYS pre-prune the 108M event stream to the debt-layer UEIs first — the
-- unbounded interval join saturates the serving box; pruned it runs ~5s.
WITH debt_ueis AS (SELECT DISTINCT uei FROM sam_ucc_filings),
evts AS (SELECT t.uei, t.action_date, t.action_type_code, t.obligation
         FROM gtm_txn_events_slim t JOIN debt_ueis USING(uei)),
fresh AS (
  SELECT uei, sum(obligation) new_money, max(action_date) last_award
  FROM evts WHERE action_type_code IN ('A','C','G')
    AND action_date >= current_date - 90
  GROUP BY 1 HAVING sum(obligation) >= 250000),
borrow_hist AS (
  SELECT f.uei, count(*) paired
  FROM sam_ucc_filings f JOIN evts t
    ON t.uei = f.uei AND f.first_filing_date BETWEEN t.action_date AND t.action_date + 90
  WHERE f.filing_class = 'financing' GROUP BY 1 HAVING count(*) >= 2)
SELECT e.legal_business_name, fr.new_money, b.paired, o.has_active_lien
FROM fresh fr JOIN borrow_hist b USING(uei)
JOIN gtm_sam_entities e USING(uei)
LEFT JOIN (SELECT uei, max(has_active_lien) has_active_lien
           FROM sam_ucc_debtor_overlap GROUP BY 1) o USING(uei)
WHERE NOT EXISTS (SELECT 1 FROM sam_ucc_filings x
                  WHERE x.uei = fr.uei AND x.first_filing_date > fr.last_award)
ORDER BY fr.new_money DESC;

-- LENDER BOOK (lender-book cycle 2026-07-17): a lender's full CA/CO debtor
-- book as a pruned probe — never scan ucc_filings_all for this. lender_key =
-- the normalized key from ucc_lenders_all (probe that table by name first).
SELECT count(DISTINCT debtor_key)                                    AS debtors,
       count(DISTINCT uei)                                           AS sam_ueis,
       count(*) FILTER (WHERE filing_class='financing'
                          AND is_active_financing)                   AS active_financings
FROM ucc_lender_filings WHERE lender_key = 'CITY NATIONAL BANK';
-- ...then hydrate the federal slice: DISTINCT uei -> gtm_sam_entities /
-- gtm_entity_award_book / gtm_entity_fy_won / gtm_award_expiry_months.
-- Collateral text (CO) or the co-lender list for specific filings: equality
-- join back to ucc_filings_all ON (ucc_state, filing_id, debtor_key).

-- Enrichment coverage funnel: PDL / LinkedIn / profile coverage of a firm set, one pass
SELECT count(*) firms,
       count(b.pdl_company_id)                       pdl_matched,
       count(p.linkedin_slug)                        with_linkedin,
       count(ic.uei)                                 icypeas_scraped
FROM (SELECT DISTINCT uei FROM gtm_sam_entities WHERE /* population */) f
LEFT JOIN bridge_sam_pdl b USING(uei)
LEFT JOIN pdl_normalized_companies p ON p.pdl_company_id = b.pdl_company_id
LEFT JOIN icypeas_company_scrapes ic USING(uei);

-- LABOR MARKET-VS-FLOOR SPREAD: for an SCA occupation, the statutory floor per
-- county alongside the OEWS state market envelope. Bridge (occ→soc) meets both halves.
SELECT x.occupation_code, o.occupation_title, x.soc_code,
       f.county_name, f.county_fips, f.wage_rate AS floor_hourly, f.fringe,
       w.h_pct25 AS mkt_p25, w.h_median AS mkt_median, w.h_pct75 AS mkt_p75
FROM sca_soc_crosswalk x
JOIN dol_sca_occupations o ON o.occupation_code = x.occupation_code
JOIN v_wd_county_rates f ON f.occupation_code = x.occupation_code
LEFT JOIN soc_state_wage w ON w.soc_code = x.soc_code AND w.prim_state = f.state_code
WHERE x.occupation_code = '23130' AND f.state_code = 'VA';

-- ROLE TEXT → PRICED COMBOS (the pre-call entry hop, labor-pricing cycle).
-- Normalize the free text like the table does (lowercase, punctuation → space),
-- probe alias_norm, take the top-ranked combos with the precomputed
-- expected-labor share of the award dollar. NEVER multiply pct_of_industry
-- yourself — it is PERCENT; category_award_share already divides by 100.
SELECT alias, code_type, code, occupation_title, naics_code, psc_code, rank,
       a_median, loaded_labor_share, category_award_share
FROM v_role_priced_combos
WHERE alias_norm = 'travel rn' AND rank <= 3
ORDER BY category_award_share DESC NULLS LAST LIMIT 25;

-- Ambiguous role text: resolve the alias FIRST, pick the code, then price
SELECT DISTINCT code_type, code, occupation_title, title_source, in_combo_layer
FROM occupation_alias_lookup WHERE alias_norm = 'superintendent'
ORDER BY in_combo_layer DESC;   -- then rank by source_priority

-- EXPECTED LABOR $ for a target's award: award (naics) → the one-join scalar
SELECT naics_code, payroll_share, burden_multiplier, loaded_labor_share,
       payroll_share_level, burden_match_level
FROM naics_labor_share WHERE naics_code = '541512';

-- COUNTY-PRICED STATUTORY FLOOR for a given WD (the recurring Entry-2 shape)
SELECT occupation_code, classification_title, wage_rate, fringe, hw_rate,
       county_name, county_fips
FROM v_wd_county_rates WHERE wd_id = 'XXX' ORDER BY occupation_code;

-- UNION EXPOSURE column for a target list: incumbent workforce unionized + CBA expiry
SELECT e.legal_business_name, c.union_name, c.exp_date, c.is_active
FROM (SELECT DISTINCT uei FROM gtm_entity_code_lanes
       WHERE side='prime' AND code_type='naics' AND code='561720') f
JOIN gtm_sam_entities e USING(uei)
JOIN olms_cba_crosswalk c USING(uei);   -- inner join = union-exposed subset only

-- EQUIPMENT DEMAND × ACTIVE $: national active obligated $ by heavy-iron bucket
-- (the geo product's national roll; add a geo/agency predicate to localize)
SELECT primary_bucket,
       sum(active_obligated)   AS active_obl,
       sum(active_award_ct)    AS active_awards,
       sum(obligated_total)    AS all_obl
FROM v_combo_active_equipment
WHERE in_scope                               -- the heavy-iron slice
GROUP BY 1 ORDER BY active_obl DESC;

-- ONE specific bucket, active $ + how many primes hold a seat (LIST membership)
SELECT sum(active_obligated) active_obl, sum(active_recipients) primes
FROM v_combo_active_equipment
WHERE list_contains(equipment_buckets, 'material_handling_cranes');

-- EQUIPMENT VOCABULARY rollup: distinct phrases + head coverage across in-scope combos
SELECT lower(phrase) AS phrase, count(*) instances,
       count(DISTINCT naics_code || psc_code) combos
FROM v_equipment_needs_phrases WHERE in_scope
GROUP BY 1 ORDER BY instances DESC LIMIT 200;

-- SUPPLY ⋈ DEMAND on the shared PSC taxonomy: shops whose inventory covers a
-- PSC that carries active crane-needing demand (the matchmaking join)
WITH crane_pscs AS (
  SELECT DISTINCT psc_code FROM v_combo_active_equipment
   WHERE list_contains(equipment_buckets, 'material_handling_cranes') AND active_obligated > 0)
SELECT s.domain_norm, s.is_equipment_provider, s.matched_psc_count, s.capability_capture_ratio
FROM v_equipment_supply s, crane_pscs c
WHERE list_contains(s.supported_pscs, c.psc_code)
GROUP BY ALL ORDER BY s.capability_capture_ratio DESC NULLS LAST;
```

**(g) VA exam-demand geography — veteran density × disability recipients, per county.** The exam lane (`621111`×`Q403`) has no real place-of-performance; rank demand by where veterans live. Both VA tables key on `fips` → the same county grain as `txn_events_combo_by_geo`:
```sql
SELECT v.fips, v.county_state, v.veterans_total,
       d.recipients, d.scd_100 AS severe_recipients
FROM va_vetpop_county_total v
LEFT JOIN va_disability_comp_county d
  ON v.fips = d.fips AND d.fiscal_year = 2025
WHERE v.snapshot_year = 2023
ORDER BY d.recipients DESC NULLS LAST;
-- cross to local medical-labor supply: join gtm_sam_entities on physical_state
-- (2-letter) via substr(v.fips,1,2) → sam_county_fips_crosswalk.state_code, or
-- to award geography directly on txn_events_combo_by_geo.pop_county_fips = v.fips.
```

### Growth-lane windows (2026-07-19 cycle)

Firm growth per construction work-lane: recent-vs-baseline month windows are dials at
query time; ALWAYS anchor to the mart's `max(month)` watermark, never `current_date`
(FPDS publication lag — the freshest month is empty, months 2–3 ~half-reported under
DoD's ~90-day embargo; short windows systematically understate and must be labeled).
Per-lane qualification only — never blend a firm's lanes (operator ruling 2026-07-19).

```sql
-- "vertical-building firms whose last 12 months run >= 4x their prior-24 pace,
--  recent window $1M-$1B" (annualize: recent/12 vs baseline/24 -> factor 0.5)
WITH edge AS (SELECT max(month) AS mx FROM gtm_construction_lane_months),
w AS (
  SELECT uei,
         sum(obligation_sum) FILTER (WHERE month >  (SELECT mx FROM edge) - INTERVAL '12 months') AS recent,
         sum(obligation_sum) FILTER (WHERE month <= (SELECT mx FROM edge) - INTERVAL '12 months'
                                 AND month >  (SELECT mx FROM edge) - INTERVAL '36 months') AS baseline,
         sum(new_award_obligation_sum) FILTER (WHERE month > (SELECT mx FROM edge) - INTERVAL '12 months') AS recent_new_work
  FROM gtm_construction_lane_months
  WHERE lane = 'construction-vertical-building'
    AND month > (SELECT mx FROM edge) - INTERVAL '36 months'
  GROUP BY 1
)
SELECT count(*) FROM w
WHERE recent >= 1e6 AND recent <= 1e9 AND baseline > 0 AND recent >= 4 * baseline * 0.5
-- lane prunes (sort key); per-firm monthly series = the mart rows themselves
-- (sparklines); new entrants = recent > 0 AND baseline IS NULL;
-- "new work or mods" = new_award_obligation_sum / obligation_sum;
-- "one buyer or many" = n_agencies. Whole-universe (no lane) growth: use
-- txn_recipient_month_by_type (ms-class short windows) — this mart is
-- lane-scoped only.
```

### Market-composition legs (2026-07-17 cycle)

Composed market = AND of predicate legs intersected on uei, ONE statement. The three
entity-grain marts make the common legs ms-class:

```sql
-- "Won FY23-25 > $5M AND active committed book AND based in CO AND 11-200 people"
WITH won AS (
  SELECT uei, sum(won_obl) AS won
  FROM gtm_entity_fy_won WHERE fy IN (2023, 2024, 2025)
  GROUP BY 1 HAVING sum(won_obl) > 5e6)
SELECT count(*)
FROM won
JOIN gtm_entity_award_book  bk USING(uei)
JOIN gtm_sam_entities       e  USING(uei)
JOIN gtm_entity_firmographics f USING(uei)
WHERE bk.committed_award_ct > 0
  AND e.physical_state = 'CO'
  AND f.employee_size_range IN ('11-50', '51-200');

-- set-aside WINNERS (not merely certified): actually won 8(a) work in the window
SELECT uei, sum(won_obl_8a) FROM gtm_entity_fy_won
WHERE fy IN (2024, 2025) GROUP BY 1 HAVING sum(won_obl_8a) > 0;

-- award-size texture: firms whose typical committed award is $1-10M
SELECT uei FROM gtm_entity_award_book
WHERE committed_award_median BETWEEN 1e6 AND 1e7 AND committed_award_ct >= 3;
```

### Award-key point-reads — the award_key_pfx pruning leg (2026-07-21 cycle)

Per-award drawer reads (anchor row, FY ledger, recent actions, PoP) hit the four award-key
copies: `prime_award_state_by_key`, `txn_events_combo_by_award`, `txn_rows_by_award`,
`award_pop_centroids_by_key`. **Every probe MUST carry the `award_key_pfx` leg** or it
full-scans:

```sql
-- the award drawer's FY ledger, ms-class (was 11.5s)
SELECT fy, sum(obligation) FROM txn_events_combo_by_award
WHERE award_key_pfx = substr('CONT_AWD_N0001922F2503_9700_N0001919G0029_9700', 10, 12)
  AND award_key = 'CONT_AWD_N0001922F2503_9700_N0001919G0029_9700'
GROUP BY 1 ORDER BY 1;
```

**Why the pfx leg is load-bearing (durable substrate lesson):** every FPDS award key opens the
literal 9-char prefix `CONT_AWD_` or `CONT_IDV_`, and DuckDB's string min/max zone-map statistics
**truncate to an 8-byte prefix**. So a table sorted by the full award key alone has an *identical*
zone-map min/max on every row group (`CONT_AWD`) → the scan cannot prune → it reads all 108M/83M
rows (measured 8.6–11.5s, ∝ row count). The fix: materialize `award_key_pfx = substr(key, 10, 12)`
(the PIID region, selective in its first bytes) as the **leading** sort key; probes filter on it
first, then the full key for exactness. This applies to ANY future table sorted by a key with a
long shared prefix (award keys, `CONT_*` PIIDs, prefixed transaction ids). `award_subout_rollup` is
exempt only because it is a 197k-row aggregate where a full scan is already cheap.

### Audience-spec counts (2026-07-15 cycle)

"How many entities fit: <geo> × <$ window> × <designations>" — ONE table, no joins:

```sql
SELECT COUNT(*), ROUND(SUM(total_amt_24mo)/1e9,1) AS bn
FROM gtm_audience_entities
WHERE primary_pop_state = 'TX' AND total_amt_24mo >= 1000000;   -- 43 ms
```

Laser-in clause — "entities with N actions of type X in window Y" — use the
type/month-sorted copy, NOT the uei-sorted base:

```sql
SELECT COUNT(DISTINCT uei) FROM txn_recipient_month_by_type
WHERE action_type_code = 'C' AND month >= DATE '2026-04-01';    -- 9.6 ms (209x vs base)
```

### Pricing-terms cycle (2026-07-15)

**(h) Event verb × PoP state — the phrase layer's former refusal.** "Entities that had an
option year exercised in Virginia this quarter" prunes on (type, state):

```sql
SELECT uei, SUM(n_actions) AS actions, SUM(obligation_sum) AS obl
FROM txn_recipient_month_pop
WHERE action_type_code = 'G' AND pop_state = 'VA' AND month >= DATE '2026-04-01'
GROUP BY 1 ORDER BY obl DESC;
```

**(i) Action-type semantics — phrase → codes via the vocab, never hardcode.**
"more work" / "funding released" aggregations read the flags:

```sql
SELECT t.uei, SUM(t.obligation_sum) AS more_work_obl
FROM txn_recipient_month_by_type t
JOIN action_type_vocab v ON v.action_type_code = t.action_type_code
WHERE v.is_more_work AND t.month >= DATE '2026-01-01'
GROUP BY 1;
-- NULL action_type_code on facts = the base award itself (vocab's NULL row).
```

**(j) Cash-stress shape — pricing × financing × size, single-table (never join plan_state).**
Pricing latest-state is denormalized onto award_state (2026-07-16); entity-level mix is
pre-aggregated:

```sql
-- award grain: active FFP, unfinanced, small-determined — one pruned read
SELECT recipient_uei, count(*) AS ffp_awards, sum(life_to_date_obligated) AS obl
FROM usaspending_fpds_prime_award_state
WHERE latest_pricing_code = 'J'
  AND coalesce(latest_financing_code, 'Z') IN ('Z', 'NOT APPLICABLE')
  AND latest_business_size = 'S'
  AND current_end_date >= current_date AND is_terminated = FALSE
GROUP BY 1;

-- entity grain: "primes whose active book is predominantly FFP-unfinanced" — ms-class
SELECT uei, active_obl, active_ffp_unfinanced_share
FROM gtm_entity_pricing_mix
WHERE active_ffp_unfinanced_share >= 0.70 AND active_obl >= 1e6;
```

**(k) Farm-out share — propensity to sub out a shape of work, pre-divided:**

```sql
SELECT uei, naics_code, psc_code, farmout_share_60mo, farmout_amt_60mo, prime_obl_60mo
FROM gtm_prime_farmout_combo_lanes
WHERE farmout_share_60mo >= 0.30 AND prime_obl_60mo >= 1e6;
```

**(l) Staffing absorption (directional) — implied labor the entity can't absorb W2:**

```sql
SELECT * FROM v_staffing_absorption
WHERE naics_code = '561612' AND implied_fte_per_year_60mo > 50
  AND coalesce(employees_on_linkedin, 0) < implied_fte_per_year_60mo / 2
  AND coalesce(farmout_share_60mo, 0) < 0.10;
-- methodology (wage divisor, annualization) lives in the view SQL — a query-time dial
```

**(m) Farm-out by recipient shape — "routes X-shaped work to Y-shaped subs".** The
recipient's identity comes from its own record (`awarded_prime_contracts_in_code` = the
sub's own prime-award history). Filter ONE `recipient_code_source` — lenses overlap:

```sql
-- primes routing ≥30% of their 541712 work to subs who themselves prime in 541330
SELECT prime_awardee_uei, subaward_amt_total, subout_rate_lifetime, share_of_context_subout
FROM gtm_prime_subout_by_code               -- recipient-anchored sort copy (25 ms)
WHERE recipient_code_source = 'awarded_prime_contracts_in_code'
  AND recipient_code_type = 'naics' AND recipient_code = '541330'
  AND context_code = '541712' AND subout_rate_lifetime >= 0.30;
-- prime-anchored portrait: same columns on gtm_prime_subout_by_recipient_code (uei sort)
```

-- Installations near a work territory (military_installations, 831 rows):
-- active US installations within ~40km of a point (deg approx; fine at overlay grain)
SELECT site_name, component, state_code
FROM military_installations
WHERE country = 'USA' AND operational_status = 'act'
  AND abs(latitude - 32.72) < 0.36 AND abs(longitude - (-117.16)) < 0.44;

### Commercial-software membership (2026-07-20 compliance-friction cycle)

**(n) "Is this federal entity a commercial software vendor" — native, no Lance hand-join.**
`us_software_companies` is the 173k-domain US software/SaaS universe; bridge to any federal
population through `gtm_sam_entities.normalized_domain`. This replaces the sidecar→Lance→Python
cross-system intersect used across the SBIR/GWAC/compliance analyses (measured 162 ms warm):

```sql
-- commercial-software vendors newly subbing under Tier-1 primes, with POC (SecurityPal shape)
SELECT g.sub_uei, g.sub_name, u.domain, u.employee_size_range, g.n_teaming_primes, g.poc_full_name
FROM govcon_subawardee_profiles g
JOIN gtm_sam_entities s     ON s.uei = g.sub_uei
JOIN us_software_companies u ON u.domain = s.normalized_domain   -- the membership test
WHERE g.n_teaming_primes >= 3 AND g.poc_available
  AND g.teaming_last_action_date >= DATE '2024-01-20';
-- domain resolves for ~73% of registrants (gtm_sam_entities.normalized_domain coverage) —
-- the join is a FLOOR on true membership; disclose it. ~6% of the universe is non-US
-- (add u.country='United States' to force US-only).
```

### Award-grain geography & sector membership (2026-07-24 geo cycle)

**Sector = a county_fips SET, never a radius.** The old 45-mile haversine envelope under-counted
a real sector by **94%** (172 vs 2,912 awards) — it is deprecated. Two correct forms:

```sql
-- county-exact sector, single predicate on the award-grain mart (59 ms):
SELECT count(*), count(DISTINCT uei), sum(obligated), sum(current_value)
FROM award_geo_state
WHERE pop_state = 'VA'
  AND pop_county_fips IN ('51550','51650','51700','51710','51735','51740',
                          '51800','51810','51830','51093','51095','51199','51073')
  AND current_end_date >= current_date AND is_terminated = FALSE;
-- sector = a county PLUS its neighbors: JOIN census_county_adjacency ON county_fips.

-- non-local share of the active universe (100%-keyed; NOT the ~31%-covered centroid route):
SELECT pop_state, sum(current_value) AS work_value,
       sum(current_value) FILTER (WHERE is_nonlocal) AS imported_value
FROM award_geo_state
WHERE current_end_date >= current_date AND is_terminated = FALSE AND pop_country_code='USA'
GROUP BY 1;   -- national: $561B of $2.76T = 20.3% non-local, 1.6 s

-- distinct places of work over a FY window (was a serving OOM; now 16 ms):
SELECT count(DISTINCT pop_zip5) FROM pop_place_fy
WHERE fy BETWEEN 2021 AND 2025 AND pop_zip5 IS NOT NULL;
```
⚠ county fill tops out ~62% on the active universe (source-bounded, worse on IDVs) — the number
is honest-**partial**, not complete. Per-field `arg_max` means each geo field pins the latest txn
that CARRIES it (coverage-maximizing), not one single latest transaction.

### Region-grain rollups — compose regions from places (2026-07-26 demo-region-grain cycle)

**A region is a set of places, never a baked row.** Macro regions are state unions, drill regions
are county-FIPS sets (`demo_region_catalog`), and a new deal invents new ones. The four marts
below are keyed by place, so any region — including one named on a call — is a `WHERE` clause.
Never scan `txn_events_combo` per region for these shapes again.

Grain carries `pop_state` **and** `pop_county_fips`: 16.8% of actions have no county, so a
state-scoped region MUST filter on `pop_state`, not on a county list, or it silently drops them.

```sql
-- region $ by industry x work x FY (was: 2.7-3.4 s/region full-mart GROUP BY):
SELECT naics_code, sum(obligation_sum) AS obl
FROM pop_combo_fy
WHERE pop_state IN ('OH','MI','IN','IL','WI','MN') AND fy BETWEEN 2023 AND 2025
GROUP BY 1;
-- national = drop the geo predicate. Work-category cut = add psc_code (or the
-- (naics_code, psc_code) IN (...) archetype pair-list) — PSC is in the grain.

-- drill region by county, membership joined in-sidecar (no client IN-list):
SELECT sum(f.obligation_sum)
FROM pop_combo_fy f JOIN demo_region_catalog r ON f.pop_county_fips = r.county_fips
WHERE r.demo_region = 'southern california' AND f.fy BETWEEN 2023 AND 2025;

-- the firm metrics (was: 99.9 s/region, and it 502'd the serving instance cold):
WITH r AS (SELECT * FROM pop_entity_fy WHERE pop_state IN ('OH','MI','IN','IL','WI','MN'))
SELECT
  count(*) FILTER (WHERE won_23_25 >= 500000)                    AS firms_500k,
  count(*) FILTER (WHERE first_action >= DATE '2024-10-01')      AS first_time_fy25,
  sum(won_25) / nullif(sum(won_23), 0) - 1                       AS book_growth
FROM (SELECT uei,
             sum(obligation_sum) FILTER (WHERE fy BETWEEN 2023 AND 2025) AS won_23_25,
             sum(obligation_sum) FILTER (WHERE fy = 2023)                AS won_23,
             sum(obligation_sum) FILTER (WHERE fy = 2025)                AS won_25,
             min(first_action_date)                                      AS first_action
      FROM r GROUP BY uei);
-- firm counts / medians / growth are NOT additive across places — that is exactly why the
-- atom is per-firm. GROUP BY uei over the region's places first, THEN apply the threshold.

-- median award + archetype picks, off the >=$100K award atom:
SELECT median(t) FROM (
  SELECT award_key, sum(obligation_sum) t FROM pop_award_fy
  WHERE pop_state IN ('OH','MI','IN','IL','WI','MN') AND fy BETWEEN 2023 AND 2025
  GROUP BY award_key HAVING sum(obligation_sum) >= 250000);

SELECT award_key, sum(obligation_sum) tot, any_value(uei), any_value(pop_city_name),
       any_value(pop_state), any_value(recipient_state)
FROM pop_award_fy
WHERE (naics_code, psc_code) IN (('237310','Y1LB'),('237990','Y1KA'),('237990','Y1KB'),
                                 ('237990','Y1PZ'),('237310','Z2LB'))
  AND pop_state IN ('OH','MI','IN','IL','WI','MN') AND fy BETWEEN 2023 AND 2025
GROUP BY award_key HAVING sum(obligation_sum) BETWEEN 25000000 AND 250000000
ORDER BY tot DESC;                                  -- was 8.1-8.3 s per archetype x region

-- the live book in a region (active $, distinct firms, per-NAICS flow-down input):
SELECT naics_code, sum(obligated) AS active_obl, count(DISTINCT uei) AS firms
FROM award_geo_active
WHERE pop_state IN ('OH','MI','IN','IL','WI','MN')
GROUP BY 1;   -- flow-down: JOIN equipment_flowdown_factors on the KLEMS production_code
```

**Two place-of-performance semantics, one mart.** `pop_combo_fy` / `pop_entity_fy` /
`pop_award_fy`'s `pop_state`/`pop_county_fips` are **transaction-level** — where each action
happened. `pop_award_fy` additionally carries `award_pop_state`/`award_pop_county_fips`, the
**award-level** PoP from `award_geo_state`'s per-field `arg_max` (one place per award, all its
money counted there) — the semantics the demo bakes key on today. Filter whichever the question
means; do not mix them in one aggregate.

⚠ `pop_award_fy` holds only awards with life-to-date obligated **or** current value ≥ $100K
(unfloored the grain is 100.2M rows — no compression at all vs the 108M fact). Both metrics it
serves floor higher ($250K median, $5M archetypes), so they are exact; a question about awards
below $100K must go back to `txn_events_combo`.

⚠ `award_ct` in `pop_combo_fy`/`pop_entity_fy` is a per-cell `count(DISTINCT award_key)`. Summing
it across places double-counts awards that span places — `sum(obligation_sum)` is additive,
`sum(award_ct)` is not. For an exact regional award count, `count(DISTINCT award_key)` over
`pop_award_fy`.

### Novation / change-of-hands — `action_type_code`, NOT `reason_for_modification`

**There is no `reason_for_modification` column** anywhere (USAspending renames the FPDS element to
`action_type_code`). The change-of-hands codes ship warm on 11 tables and are glossed in
`action_type_vocab`: **`J`=NOVATION AGREEMENT, `S`=CHANGE PIID, `T`=TRANSFER ACTION** (`M`=OTHER
ADMINISTRATIVE = the ordinary admin mod; `V`=UEI/legal-name change NON-novation = exclude benign
renames). Do NOT proxy novation from `sam_master_profile_deltas` (over-counts ~2×).

```sql
-- who changed hands since a date (0.9 s; fastest carrier, uei-sorted, carries the description):
SELECT count(DISTINCT uei), count(DISTINCT award_key), count(*)
FROM gtm_prime_demand_events
WHERE action_type_code IN ('J','S','T') AND action_date >= DATE '2024-07-01';

-- with predecessor→successor identity + true-change flag (the leg FPDS carries in no column):
SELECT to_uei, to_name, from_uei, from_name, action_date, is_uei_change, obligation
FROM gtm_award_novation_events
WHERE action_date >= DATE '2024-07-01' AND is_uei_change;   -- 9 ms

-- novation share by dimension: FILTER over txn_events_combo (1.8 s, no new column needed).
```

### Industry cost structure — ECEC compensation split & BEA purchased-services (2026-07-24)

```sql
-- ECEC component split of total comp (pin area+datatype+year/period+level or it's WRONG):
SELECT component, value AS pct_of_total_comp
FROM bls_ecec_costs
WHERE ownership='Private industry workers' AND industry_group='All industries'
  AND occupation_group='All occupations' AND subcell='All workers'
  AND area='United States (National)' AND datatype='Percent of total compensation'
  AND year=2026 AND period='Q01' ORDER BY estimate_code;   -- Health insurance = 7.3%, 19 ms

-- BEA purchased-services / M/E/S cost recipe for an FPDS NAICS (join carries bea_summary_code):
WITH k AS (
  SELECT production_code,
         max(CASE WHEN sheet='Service Compensation'   THEN value_num END) AS services,
         max(CASE WHEN sheet='Gross Output'           THEN value_num END) AS gross_output
  FROM bea_bls_klems WHERE year=2024 GROUP BY 1)
SELECT l.naics_code, k.services / k.gross_output AS purchased_services_share
FROM naics_labor_share l JOIN k ON k.production_code = l.bea_summary_code;   -- 5415 = 25.6%
-- "purchased services of WHAT?" -> bea_io_use_summary_annual (pin denominators; 40.8% suppressed).
```

### Healthcare GTM tier (2026-08-02 cycle)

```sql
-- PE screen: independent dermatology practices in TX, 2-9 providers, ranked by Medicare $
SELECT group_enrlmt_id, org_name, city_name, member_count, independent_member_count,
       total_medicare_paid_usd, avg_pymt_cagr_3yr_pct
FROM hc_practice_screen
WHERE group_state = 'TX' AND top_specialty = 'Dermatology'
  AND member_count BETWEEN 2 AND 9
  AND independent_member_count >= 0.5 * member_count
ORDER BY total_medicare_paid_usd DESC LIMIT 100;

-- Mail cut: deduped mail-ready file for a specialty x ZIP3 slice (sort prunes on state)
SELECT organization_name, provider_name, credential,
       practice_address_line1, practice_address_line2, practice_city,
       practice_state, practice_zip5, practice_phone,
       authorized_official_first_name, authorized_official_last_name, authorized_official_title
FROM hc_provider_screen
WHERE practice_state = 'FL' AND substr(practice_zip5, 1, 3) = '331'
  AND taxonomy_classification = 'Dermatology' AND is_active
QUALIFY row_number() OVER (
  PARTITION BY organization_name, practice_address_line1, practice_zip5
  ORDER BY npi) = 1;

-- Specialty membership (full, not just primary): every active MD holding taxonomy T in CA
SELECT t.npi, t.is_primary, t.license_number, s.provider_name, s.med_a1_latest_mdcr_pymt
FROM hc_provider_taxonomy t
JOIN hc_provider_screen s USING (npi)
WHERE t.taxonomy_code = '207N00000X' AND t.license_state = 'CA' AND t.is_active;

-- Consolidation: platform footprint (one PACID, many groups) + roster vs screen member_count
SELECT group_pecos_asct_cntl_id, count(DISTINCT group_enrlmt_id) AS groups,
       count(DISTINCT group_state_cd) AS states, count(*) AS billing_members
FROM hc_practice_roster
GROUP BY 1 HAVING count(DISTINCT group_enrlmt_id) > 3
ORDER BY billing_members DESC LIMIT 50;
-- who bills through platform anchor X: WHERE group_enrlmt_id = 'O2003...' -> member_npi
-- -> hydrate each member via hc_provider_screen (npi IN-list, all in-tier equality).
```

### SLED & State DOT procurement tier (2026-12-27 cycle)

```sql
-- Bid-desk capture screen: Tier-1 open SLED opportunities in high-margin service sectors
-- with low expected bidder competition (1-2 bidders) and downloadable RFP packets
SELECT state, broad_sector, buyer_name, title, stated_or_imputed_value_usd,
       expected_bidder_count, matched_expiring_incumbent_name, winnability_score,
       response_deadline, primary_packet_url
FROM sled_opportunity_intelligence
WHERE broad_sector IN ('it_telecom', 'professional_services', 'healthcare_medical', 'environmental_waste')
  AND capture_priority_tier = 'tier_1_immediate_capture'
ORDER BY winnability_score DESC, stated_or_imputed_value_usd DESC LIMIT 100;

-- Expiring incumbent radar (0-180d) bridged to vendor contactability & federal SAM Award Book
SELECT c.state, c.broad_sector, c.buyer_name, c.title, c.incumbent_vendor_name,
       c.award_or_ceiling_amount, c.expiration_date,
       v.best_contact_name, v.best_contact_email, v.best_contact_phone,
       bk.committed_value AS federal_active_book_usd
FROM sled_active_and_expiring_contracts c
LEFT JOIN sled_vendor_profiles v
  ON v.normalized_company_name = c.normalized_incumbent_name AND v.primary_state = c.state
LEFT JOIN gtm_entity_award_book bk
  ON bk.uei = v.sam_uei
WHERE c.recompete_window_bucket IN ('expiring_0_90d', 'expiring_91_180d')
ORDER BY c.award_or_ceiling_amount DESC NULLS LAST LIMIT 100;

-- Managed bid-desk outbound prospects: federal SAM primes NOT yet bidding in SLED
-- who have matching open in-state SLED solicitations and direct decision-maker channels
SELECT v.company_display_name, v.primary_state, v.primary_sector, v.sam_uei,
       v.sam_federal_lifetime_obligations_usd, v.matched_open_sled_solicitations_count,
       v.sample_open_sled_solicitation_title, v.best_contact_name, v.best_contact_email
FROM sled_vendor_profiles v
WHERE v.federal_sam_not_in_sled_bridge
  AND v.primary_sector IN ('it_telecom', 'professional_services', 'facilities_trades')
  AND v.best_contact_email IS NOT NULL
ORDER BY v.matched_open_sled_solicitations_count DESC, v.sam_federal_lifetime_obligations_usd DESC
LIMIT 100;
```

## 5. Performance model

Tables are physically clustered by their sort key — filter on it and DuckDB reads only matching
row groups (a `uei=` probe on the 108M-row table is ~ms). Filters off the sort key still work
(full-column scan, seconds-class on the giants). First touch of a cold table pays Render disk
page-cache (one-time seconds); repeats are fast. Queries serialize — keep single statements
tight; you have `elapsed_ms` in every response.

## 6. Caveats

1. **Snapshot, not live.** `/healthz` → `artifact` stamp; `_sidecar_meta`/`_sidecar_manifest`
   carry the build time and per-table pinned Lance versions. Rebuild via the `/sidecar-build`
   skill — spawn `build` on the deployed `query-sidecar` app
   (`modal.Function.from_name("query-sidecar","build").spawn(...)`; never
   `modal run …::run`, which is client-tethered). Auto-refreshes serving on publish.
   Serving instances converge on the newest artifact within ~60 s of a publish (LATEST
   poll); across that window, cross-statement totals can mix states — pin
   `require_artifact` (§1) when numbers must reconcile.
2. **Read-only by construction** — write/DDL statements are rejected; don't try.
3. **Not everything is here** (§2). If a needed table/column is absent, say so rather than
   silently falling back to a spine scan — absence is signal for the next manifest revision.
4. SQL parse quirk: a bare column alias immediately after a closing `)` fails — write
   `) AS alias`. Sub-PoP county codes are 3-digit-in-state; prime PoP county fips are
   5-digit — stitch with the state FIPS before joining the two. **The 45-mile haversine
   sector envelope is DEPRECATED** (under-counted a real sector by 94%) — use
   `award_geo_state` county-FIPS-set membership or `census_county_adjacency` (§4).
5. `gtm_txn_events_slim` renames: `obligation` (not federal_action_obligation), `psc_code`
   (not product_or_service_code), `uei` (not recipient_uei).

## 7. Gap reporting (demand capture — MANDATORY when you fall back)

Whenever you answer a data question WITHOUT the sidecar (Lance scan, pylance probe,
catalyst endpoint, DuckDB-over-Lance, or a degraded answer), append an entry AS YOU GO to
`docs/sidecar_gaps/SIDECAR_GAP_REPORT_<YYYY-MM-DD>-<short-slug>.md` (one file per
session/topic; header = date + `/healthz` artifact stamp + topic). Five fields, exact:

1. **Intent** — the question in plain English, as asked.
2. **Why not the sidecar** — `missing table` / `missing column(s)` / `wrong grain` /
   `missing sort (too slow unpruned)` / `freshness required` / `didn't know it was there`
   — plus the specific dataset/columns involved.
3. **What I ran instead** — exact query/scan, dataset hit, ONLY the columns actually needed.
4. **Cost** — wall time; rows scanned vs returned.
5. **Recurrence** — one-off vs recurring shape (honest).

Footer: rank gaps by recurrence × cost. Report demand only — no solutions. The promotion
cycle gates every entry (promote / routing fix / correctly-on-Lance) and archives the file
to `docs/sidecar_gaps/processed/` with a Disposition. This is how the artifact grows —
silent fallbacks are lost demand signal.
