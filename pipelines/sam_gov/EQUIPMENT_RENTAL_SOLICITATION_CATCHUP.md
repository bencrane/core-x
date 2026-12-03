# SAM.gov Equipment-Rental Solicitation Catch-Up & Market Reference (`2026-12-02`)

## 1. Objective & Business Context

This document chronicles the end-to-end analytical audit and data-plane catch-up executed on **December 2, 2026** for federal equipment-rental procurements across SAM.gov Contract Opportunities (`NAICS 532412, 532490, 532310, 532120` and `PSC W0%` — Lease or Rental of Equipment).

Prior to this catch-up:
- `s3://data-sink/sam-gov-opps/active/` was paused as of **July 19, 2026** (`76,326` rows, version `51`).
- `s3://data-sink/sam-gov-opps/archived/` was built on **June 7, 2026** (`2,839,948` rows across `FY2019–FY2026`, missing June–September 2026 `FY2026` additions and all of federal `FY2027` starting October 1, 2026).
- `s3://data-sink/active/sam_opps_attachment_manifest_equipment_rental/shard_000/` held **6,994** attachment pointer URLs (`3,721` distinct public files) from June 7, 2026, with only **242** files downloaded and **zero** equipment-rental text or pricing chunks extracted.

---

## 2. Federal Equipment-Rental Market Findings (Verified via Query-Sidecar)

Evaluated against `query-sidecar/query_sidecar_20260923T080646Z.duckdb` (`gtm_sam_entities`, `gtm_txn_events_slim`, `txn_events_combo`, `subaward_canonical_slim_by_sub`, `award_descriptions`):

### 2.1 Active SAM.gov Rental Firms vs. Direct Prime Contract Reality
- **1,609** active firms on SAM.gov declare one of the four core equipment-rental codes (`532490`, `532412`, `532120`, `532310`) as their **primary NAICS**.
- **807 (50.2%)** have ever won a direct federal prime contract; **423 (26.3%)** won a direct prime contract in **FY2024–FY2026** (`$755.3M` total, of which `$373.0M` is a single medical-equipment outlier, **Agiliti Health Inc**).
- **Excluding Agiliti Health**, the entire US direct federal prime market to primary equipment-rental yards is **$130M–$176M per year** (`FY2021: $130.8M`, `FY2022: $117.4M`, `FY2023: $142.1M`, `FY2024: $175.7M`, `FY2025: $151.7M`) across ~300–360 winning yards (`3,000–4,300` awards/year).
- **Top-heavy concentration:** Out of `1,608` active non-Agiliti primary rental firms, **1,186 (73.8%) won $0** directly in FY24–FY26, and **just 47 firms captured 84.2% ($321.6M)** of all direct dollars (`19` firms at `$5M+` over 3 years = `$254.5M`; `28` firms at `$1M–$5M` = `$67.1M`).
- **NAICS crossover:** When agencies post contracts directly under `NAICS 532412` (`$215.4M` in FY24–FY26), only **11.5%** of dollars go to firms whose primary NAICS is equipment rental; the remainder goes to forestry/wildfire support firms (`115310`), site-prep contractors (`238910`), and resellers/brokers.

### 2.2 Mechanics of the `< $250K` Simplified Acquisition / PO Lane (`W038` & `W039`)
- **99.96% Firm Fixed Price (`pricing_code = J`):** Out of `2,779` heavy/material-handling rental awards (`W038` earthmoving/construction + `W039` forklifts/lifts) between `$10K` and `$250K` in FY24–FY26, `2,778` were Firm Fixed Price.
- **Schedule Orders vs. Open-Market Purchase Orders:**
  - `1,945` awards (`$83.7M`) were Delivery Orders (`C`) or BPA Calls (`A`) off pre-existing GSA Schedules or base BPAs (not open to walk-in bidders).
  - **819 awards (`$59.8M`, median `$49,170`, `29.1%` Small Business Set-Aside)** were **open-market Purchase Orders (`B`)** where walk-in small-business bidders win and fulfill via local yards (verified examples in FY25–FY26 include non-fleet firms under `541611`, `423430`, and `561730` winning `$164K–$204K` forklift and loader/grader rental POs).
- **Subcontracting & Payment Rules:**
  - **FAR 52.219-14 (Limitations on Subcontracting):** On Small Business Set-Asides (`532412`/`532490` are service NAICS with a `$40M` size standard), a small-business prime cannot pass `> 50%` of the award value to a large national chain (United Rentals, Sunbelt, Herc), **but subcontracting to a similarly situated independent local small-business yard (`< $40M`) counts toward the prime's 50% share and is compliant**. Unrestricted POs (`~71%`) carry no FAR 52.219-14 restriction.
  - **Accelerated Payment vs. Statutory Ceiling:** Under **NDAA FY2020 § 873 / FY2021 § 815** (`FAR 32.009` and `FAR 52.232-40`), agencies target **15-day accelerated payments** to small-business primes (and require passing 15-day payment down to small-business subcontractors), while the statutory **Prompt Payment Act** interest clock remains **30 days** after proper invoice + acceptance (normally billed monthly in arrears).
  - **Deterministic Winning Rate Math:** On single-machine / single-CLIN awards, joining the solicitation's extracted `quantity × duration` to the Award Notice / FPDS `obligation` yields an **exact, deterministic** winning unit rate; only multi-CLIN mixed-fleet awards or bundled mobilization CLINs cannot be deterministically split from the single FPDS award total alone.

---

## 3. Data-Preservation Rules & Pipeline Fixes

### 3.1 Non-Negotiable Data-Preservation Rules Enforced
1. **Raw bytes landed first in `s3://data-sink/landing/`:** Every upstream CSV and raw `/resources` JSON response was persisted untouched under a date-stamped `2026-12-02` key before any transformation.
2. **Zero deletion or overwriting of historical data:** Existing datasets (`sam-gov-opps/archived/`, `sam_opps_attachment_manifest_equipment_rental/shard_000/`, `sam_attachment_blobs/`, `sam_attachment_files/`, and the construction `govcon_*` tables) were never wiped or overwritten.
3. **Zero invented taxonomy:** All **47** original SAM CSV columns are preserved in `landing/` and mirrored in `s3://data-sink/active/sam_opps_raw_fy26_fy27/` (with only `Department/Ind.Agency` renamed `Department/Ind_Agency` in Lance because Lance reserves `.` for nested struct field paths).

### 3.2 Four Pipeline Traps Identified & Resolved
1. **Destructive R2 Prefix Wipe + `FY2027` Rollover + R2 Multipart Constraint (`sam_opps_archived_delta.py`):**
   - `sam_opps_archived_bulk.py`'s `_publish_to_r2()` wipes the entire `sam-gov-opps/archived/` prefix (`2.84M` rows) before uploading `/tmp` output, and federal `FY2027` began October 1, 2026.
   - Built `pipelines/sam_gov/sam_opps_archived_delta.py` to land raw `FY2026` + `FY2027` + active CSVs in `landing/`, build `sam_opps_raw_fy26_fy27/`, and append **only** unseen `NoticeId`s (`+213,547` rows) into `sam-gov-opps/archived/` using `max_rows_per_file=10_000` (keeping each `.lance` file small enough for single-PUT R2 writes so Lance's variable-size multipart bug never triggers R2 `400 InvalidPart`).
2. **Equipment-Rental + `W0%` Cohort Manifest Harvest (`sam_attachment_manifest_equipment_rental.py`):**
   - Built `pipelines/sam_gov/sam_attachment_manifest_equipment_rental.py` to union refreshed `sam-gov-opps/active/` and `FY2026`/`FY2027` archived equipment-rental notices (`NAICS 532412, 532490, 532310, 532120` or `PSC W0%`), skip `notice_id`s already in `shard_000`, save every raw `/resources` JSON response to `landing/`, and publish the unified `18,135`-row manifest to `sam_opps_attachment_manifest_equipment_rental_full/`.
3. **Construction Scope-Gate Bypass (`--resource-ids-file` + Isolated `equip_rental_*` Sinks):**
   - `sam_attachment_extract.py`'s default `SAM_SCOPE_GATE_URI` (`sam_attachment_gtm_scope`) rejects non-construction NAICS and awards below `$500K`. Passing `--resource-ids-file` with the `8,014` downloaded equipment-rental `resource_id`s bypassed that gate cleanly (`skipped_out_of_scope: 0`) into dedicated `equip_rental_*` Lance sinks.
4. **Retaining `SF-1449` and `SF-18` Solicitation Forms (`SAM_DROP_RX` in `sam_attachment_extract.py`):**
   - On `< $250K` equipment rentals, contracting officers frequently place the entire CLIN schedule, rental duration, delivery site, and salient equipment specs inside the `SF-1449` or `SF-18` PDF rather than a separate `SOW.pdf`.
   - Added backward-compatible `os.environ.get("SAM_DROP_RX", ...)` in `pipelines/sam_gov/sam_attachment_extract.py` so `SF-1449`, `SF-18`, `SF-30`, and `SF-33` forms were routed to extraction rather than dropped as boilerplate.

---

## 4. Verified Data Inventory (`2026-12-02`)

### 4.1 Raw Artifacts in `s3://data-sink/landing/` & Blob CAS

| Artifact | R2 Location | Verified Size / Count |
| --- | --- | ---: |
| **FY2026 Archived Opportunities CSV** (byte-identical, 47 cols) | `s3://data-sink/landing/sam-gov/contract-opportunities/archived-data/2026-12-02/FY2026_archived_opportunities.csv` | `1,071,341,557` bytes (`1.07 GB`) |
| **FY2027 Archived Opportunities CSV** (byte-identical, 47 cols) | `s3://data-sink/landing/sam-gov/contract-opportunities/archived-data/2026-12-02/FY2027_archived_opportunities.csv` | `55,548,694` bytes (`55.5 MB`) |
| **Active Contract Opportunities CSV** (byte-identical, 47 cols) | `s3://data-sink/landing/sam-gov/contract-opportunities/datagov/2026-12-02/ContractOpportunitiesFullCSV.csv` | `232,199,228` bytes (`232.2 MB`) |
| **Raw SAM `/resources` JSONL** (`3,731` notices verbatim) | `s3://data-sink/landing/sam-gov/contract-opportunities/resources_raw/2026-12-02/equipment_rental_resources.jsonl` | `8,321,351` bytes (`8.3 MB`) |
| **Downloaded Attachment Blobs** (`7,579` new + `435` cached) | `s3://data-sink/active/sam_attachment_blobs/<resource_id>` | `+5,688,346,125` bytes (`5.69 GB` new; `8,014` total files) |

### 4.2 R2 Lance Datasets

| Stage | Dataset URI | Version | Rows | Cols | Description |
| --- | --- | ---: | ---: | ---: | --- |
| **1A** | `s3://data-sink/sam-gov-opps/active/` | `52` | `73,873` | `26` | Active SAM.gov opportunities (`snapshot_date = 2026-12-02`; `407` in rental cohort, `275` open biddable; Trigger run `run_06h3hju6pv4uvv4s0frvf33ma2`, `ops.sam_opps_canonical_runs` `#54`) |
| **1B** | `s3://data-sink/active/sam_opps_raw_fy26_fy27/` | `2` | `399,774` | `49` | Verbatim 47-col SAM archived mirror (`376,436` FY26 + `23,338` FY27) + `source_fy` + `snapshot_date` |
| **1B** | `s3://data-sink/sam-gov-opps/archived/` | `15` | `3,053,495` | `38` | Historical archived universe (`2,839,948` prior + `213,547` newly appended FY26/FY27 notices) |
| **2** | `s3://data-sink/active/sam_opps_attachment_manifest_equipment_rental/shard_000/` | `12` | `6,994` | `20` | Original `2026-06-07` equipment-rental manifest shard (preserved untouched) |
| **2** | `s3://data-sink/active/sam_opps_attachment_manifest_equipment_rental_full/` | `4` | `18,135` | `20` | Unified equipment-rental attachment manifest (`6,994` prior + `11,141` new across `6,140` total notices) |
| **3** | `s3://data-sink/active/sam_attachment_worklist_equipment_rental/` | `1` | `8,473` | `10` | Deduplicated public file worklist (`~6.44 GB` declared lower-bound) |
| **3** | `s3://data-sink/active/sam_attachment_files/` | `308` | `135,645` | `22` | Shared file download ledger (`+8,038` attempted in `equip-rental-catchup-20261202`: `7,579` downloaded, `459` gone upstream, `0` failed, `0` WAF blocks) |
| **4** | `s3://data-sink/active/equip_rental_attachment_extraction/` | `21` | `15,579` | `21` | Append-only extraction state ledger (`7,538` files processed: `2,633` scope, `418` pricing, `2,545` unknown, `582` `requires_ocr`, `93` marked, `8` failed) |
| **4** | `s3://data-sink/active/equip_rental_scope_chunks/` | `15` | `61,143` | `16` | Chunked SOW / PWS / salient equipment specs / SF-1449 & SF-18 text |
| **4** | `s3://data-sink/active/equip_rental_pricing/` | `15` | `13,399` | `16` | Chunked CLIN schedules, rental durations, and spreadsheet pricing tables |
| **4** | `s3://data-sink/active/equip_rental_unknown/` | `15` | `60,047` | `17` | Chunked general solicitation attachments (`134,589` total chunks / `226,211,323` chars across all 3 chunk sinks) |
| **4** | `s3://data-sink/active/equip_rental_content_dedup/` | `3` | `8,022` | `6` | SHA-256 content-canonical deduplication map (`333` duplicate files skipped) |
| **4** | `s3://data-sink/active/equip_rental_inner_files/` | `1` | `8` | `13` | Expanded inner documents from `3` ZIP attachment containers |

---

## 5. Reproduction & Future Refresh Commands

```bash
# Stage 1A — Refresh active SAM.gov Contract Opportunities (Modal + Trigger.dev Free Tier)
# Trigger `sam-opps-bulk-dispatcher` in Trigger.dev or spawn `sam-gov-pipelines/ingest_sam_opps_bulk`

# Stage 1B — Land raw CSVs in landing/ + non-destructive archived delta
doppler run --project core-x --config prd -- \
  .venv/bin/python3 pipelines/sam_gov/sam_opps_archived_delta.py --fy-list 2026,2027

# Stage 2 — Harvest new equipment-rental / W0% attachment URLs + raw /resources JSONs
doppler run --project core-x --config prd -- \
  .venv/bin/python3 pipelines/sam_gov/sam_attachment_manifest_equipment_rental.py

# Stage 3 — Download pending public attachment bytes to R2 CAS (residential IP, 6 threads @ 8 req/s)
doppler run --project core-x --config prd -- \
  .venv/bin/python3 pipelines/sam_gov/sam_attachment_download.py \
  --resume \
  --manifest-uri s3://data-sink/active/sam_opps_attachment_manifest_equipment_rental_full/ \
  --worklist-uri s3://data-sink/active/sam_attachment_worklist_equipment_rental/ \
  --ledger-uri s3://data-sink/active/sam_attachment_files/ \
  --blob-prefix s3://data-sink/active/sam_attachment_blobs/ \
  --ckpt /tmp/sam_equip_dl_ckpt.jsonl \
  --concurrency 6 --req-per-sec 8.0 --checkpoint-every 250

# Stage 4 — Route, expand, and extract text/pricing chunks (keeping SF-1449 & SF-18)
SAM_DROP_RX='(^|[^a-z])(ppq|past performance questionnaire|representations? and certifications?|cdrl)([^a-z]|$)' \
SOFFICE_BIN=/opt/homebrew/bin/soffice \
doppler run --project core-x --config prd -- \
  uv run --no-project \
    --with pylance --with pyarrow --with 'duckdb>=1.5,<2' --with boto3 \
    --with 'psycopg[binary]' --with pypdfium2 --with python-docx \
    --with openpyxl --with xlrd --with pdfplumber --with striprtf --with charset-normalizer \
  python3 pipelines/sam_gov/sam_attachment_extract.py \
    --phase extract --lane all --resume \
    --resource-ids-file /tmp/equip_rental_resource_ids.txt \
    --extraction-uri s3://data-sink/active/equip_rental_attachment_extraction/ \
    --scope-uri s3://data-sink/active/equip_rental_scope_chunks/ \
    --pricing-uri s3://data-sink/active/equip_rental_pricing/ \
    --unknown-uri s3://data-sink/active/equip_rental_unknown/ \
    --dedup-uri s3://data-sink/active/equip_rental_content_dedup/ \
    --inner-uri s3://data-sink/active/equip_rental_inner_files/
```
