# Empirical GovCon & SLED Niche-Economics Substrate

Zero-opinion empirical measurement substrate for evaluating federal and SLED procurement segments without qualitative scoring weights.

## 1. Canonical R2 Lance v2.1 Datasets

Built by [pipelines/govcon_economics/niche_economics.py](../../pipelines/govcon_economics/niche_economics.py) (Modal app `govcon-niche-economics`, ledger `ops.govcon_economics_runs`):

| Dataset | R2 URI | Grain & Rows | Core Empirical Axes |
|---|---|---|---|
| `govcon_federal_combo_economics` | `s3://data-sink/active/govcon_federal_combo_economics/` | `naics_code x psc_code` (`24,596` rows, `82` cols) | FY22-FY26 3-way access split (`open_standalone` vs `closed_vehicle_order` vs `sole_source_noncomp`), `$150K-$5M` mid-market offer-count percentiles (`p25/p50/p75`, `1-2 offer %`, `10+ offer %`), FAR Part 12 %, negotiated RFP vs sealed IFB %, CR4 & HHI, FY24-26 new-entrant win %, SCA/DBA wage-floor %, FFP-unfinanced %, BEA 2024 operating surplus %, KLEMS input shares, 6-digit SUSB/ECEC loaded labor %, SAM unprimed registrant supply |
| `govcon_federal_naics_economics` | `s3://data-sink/active/govcon_federal_naics_economics/` | `naics_code` 6-digit (`1,087` rows, `74` cols) | Computed directly from the `23,672,839` classified FY22-FY26 positive-obligation awards (medians, percentiles, and CR4 are exact at 6-digit NAICS grain, never averaged across sub-combos) |
| `govcon_sled_niche_economics` | `s3://data-sink/active/govcon_sled_niche_economics/` | `slice_type x broad_sector x dimension_value` (`448` rows, `55` cols) | `sector_national`, `sector_x_jurisdiction`, and `sector_x_state` across all 10 SLED marts: empirical bid-tab bidder percentiles (`p25/p50/p75`), `1-2 bidder %`, `6+ bidder %`, empirical 1st-vs-2nd bidder price spread %, priced award `p25/p50/p75`, `0-180d` expiring contracts, RFP packet bonding/insurance/prevailing-wage/scored-RFP rates, single-portal winners, frequent runners-up, and federal-SAM-not-in-SLED bridge prospects |

## 2. Accounting & Methodological Guardrails

1. **Mutually Exclusive 3-Way Federal Access Partition:**
   - Master IDV ceiling records (`CONT_IDV_%`, or `idv_type_code` set without `award_type_code`) are excluded from committed awards so vehicle ceilings are never blended with committed obligations.
   - Every positive-obligation committed award (`23,672,839` awards totaling `\$3,327.29B` in FY22-FY26) is partitioned into:
     - `closed_vehicle_order` (`\$1,935.97B`, `58.2%`): orders with `parent_award_id_piid`, `award_type_code IN ('A','C')`, or `solicitation_procedures = 'MAFO'` (Multiple Award Fair Opportunity). Non-holders of the parent vehicle cannot bid.
     - `open_standalone` (`\$785.30B`, `23.6%`): standalone competed awards (`extent_competed IN ('A','D','F','CDO','E')`, not `MAFO`/`SSS`). Within this lane, `$150K-$5M` mid-market awards represent `105,544` open contracts totaling `\$76.23B`.
     - `sole_source_noncomp` (`\$606.02B`, `18.2%`): non-competed standalone awards.
2. **FPDS Sentinel & Modification Hygiene:**
   - `number_of_offers_received` is pinned from the earliest non-null action on each award (`arg_min`) restricted to `1..998` so `0` (missing) and `999` (open-continuous schedule sentinel) never distort medians.
3. **Wholesale / Retail Trade-Margin Flag (`is_trade_margin_basis`):**
   - For NAICS `42`, `44`, and `45`, BEA defines Gross Output as *gross trade margin* (sales less cost of goods resold) rather than gross invoice value. `is_trade_margin_basis = TRUE` flags these sectors so queries comparing operating surplus as a percentage of gross contract value can filter `NOT is_trade_margin_basis` and inspect Census SUSB `susb_ecec_loaded_labor_pct` of gross receipts separately.

## 3. CLI Query Explorer

Use [scripts/niche_economics_query.py](../../scripts/niche_economics_query.py) (auto-caches version-pinned Parquet snapshots in `/tmp/corex_niche_econ_cache/` for ~15 ms repeat queries):

```bash
# Schema inspection
doppler run -p core-x -c prd -- .venv/bin/python scripts/niche_economics_query.py --describe fed_naics
doppler run -p core-x -c prd -- .venv/bin/python scripts/niche_economics_query.py --describe fed_combo
doppler run -p core-x -c prd -- .venv/bin/python scripts/niche_economics_query.py --describe sled

# Explicit objective threshold query (no hidden weights)
doppler run -p core-x -c prd -- .venv/bin/python scripts/niche_economics_query.py \
    --table fed_naics \
    --min-gos-pct 18 \
    --max-loaded-labor-pct 55 \
    --exclude-trade-margin \
    --max-midmarket-p50-offers 2.5 \
    --min-midmarket-vol-m 50 \
    --min-open-standalone-pct 35 \
    --max-cr4-pct 40

# Empirical >=$2B headline mirages classified by structural failure mode
doppler run -p core-x -c prd -- .venv/bin/python scripts/niche_economics_query.py --mirages

# Arbitrary DuckDB SQL across fed_combo, fed_naics, and sled
doppler run -p core-x -c prd -- .venv/bin/python scripts/niche_economics_query.py \
    --sql "SELECT * FROM sled WHERE slice_type = 'sector_national' ORDER BY open_pipeline_imputed_total_usd DESC"
```
