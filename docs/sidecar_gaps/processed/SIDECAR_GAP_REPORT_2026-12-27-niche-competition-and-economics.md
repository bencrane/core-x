# Sidecar Gap Report — 2026-12-27 — Niche Competition & Empirical Economics

- **Date:** 2026-12-27
- **Serving Artifact Stamp (`/healthz`):** `query-sidecar/query_sidecar_20261227T011712Z.duckdb` (`147` tables)
- **Session Topic:** Empirical federal and SLED contract niche attractiveness, offer-count competition distributions, closed-vehicle lockout share, and industry operating-surplus vs loaded-labor economics

---

## Gap 1 — Federal Award Offer Counts, Extent Competed, Solicitation Procedures, FAR Part 12 & Davis-Bacon Wage Flags

1. **Intent:** Measure empirical bidder competition (`number_of_offers_received` percentiles and `1-2 offer` share) strictly on genuinely open-market standalone federal awards (`$150K-$5M` and `>=$25K`), separated from closed-IDV fair-opportunity task orders (`MAFO` / `parent_award_id_piid`), sole-source awards (`SSS` / non-competed `extent_competed`), FAR Part 12 commercial-item procedures, and Davis-Bacon (`construction_wage_rate_requirements_code`) prevailing-wage coverage across every `naics_code` and `(naics_code, psc_code)`.
2. **Why not the sidecar:** `missing column(s)` — neither `usaspending_fpds_prime_award_state`, `txn_events_combo`, nor `txn_rows` in the serving artifact carries `number_of_offers_received`, `extent_competed`, `solicitation_procedures`, `commercial_item_acquisition_procedures_code`, or `construction_wage_rate_requirements_code` from `usaspending_fpds_canonical_txn` (and on `usaspending_award_canonical`, those columns are 0% populated except `extent_competed`).
3. **What I ran instead:** Streamed `s3://data-sink/active/usaspending_fpds_canonical_txn/` (`action_date >= DATE '2021-10-01'`) projected to 20 columns (`contract_award_unique_key`, `recipient_uei`, `action_date`, `action_type_code`, `federal_action_obligation`, `naics_code`, `product_or_service_code`, `parent_award_id_piid`, `award_type_code`, `idv_type_code`, `extent_competed`, `solicitation_procedures`, `number_of_offers_received`, `commercial_item_acquisition_procedures_code`, `type_of_set_aside_code`, `type_of_contract_pricing_code`, `contract_financing`, `labor_standards_code`, `construction_wage_rate_requirements_code`, `contracting_officers_determination_of_business_size`) joined with `bea_industry_value_added`, `bea_bls_klems`, `naics_labor_share`, `census_susb_naics_payroll_receipts`, `gtm_entity_behavior_rollup`, and `gtm_sam_entities` via `pipelines/govcon_economics/niche_economics.py` into `s3://data-sink/active/govcon_federal_combo_economics/` and `s3://data-sink/active/govcon_federal_naics_economics/`.
4. **Cost:** ~3 minutes on a 16-CPU / 64-GiB Modal worker scanning ~28M FY22-FY26 FPDS transactions down to ~20k combo rows and ~1.05k 6-digit NAICS rows.
5. **Recurrence:** Recurring shape across all market-selection, bid-desk economics, and vertical attractiveness queries.

---

## Ranking (`recurrence x cost`)

1. **Gap 1** — High recurrence x high raw-scan cost without pre-materialized `govcon_federal_combo_economics` / `govcon_federal_naics_economics` / `govcon_sled_niche_economics` marts.

---

## Disposition (2026-12-27 Mode 2 Build Cycle)

| Entry | Gate Verdict | Adjacency Sweep & Action |
|---|---|---|
| **Gap 1** | **Promote** | Promoted all three connected empirical economics tables (`govcon_federal_combo_economics` `24,596` rows sorted `naics_code, psc_code`; `govcon_federal_naics_economics` `1,087` rows sorted `naics_code`; `govcon_sled_niche_economics` `448` rows sorted `slice_type, broad_sector, dimension_value`) as row-preserving `SELECT *` Tier-`D` marts (`147 -> 150` serving tables, exact row-count parity gate). |
