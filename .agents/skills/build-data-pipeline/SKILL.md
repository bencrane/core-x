---
name: build-data-pipeline
description: >-
  End-to-end procedural runbook to design, build, test, index, schedule on
  Trigger.dev, register in ops.data_source_registry and watchdog, and deploy a
  brand-neutral scraper or public/API data pipeline into Cloudflare R2 Lance
  v2.1 in core-x. Activate when asked to build, add, extend, fix, or schedule a
  data ingestion pipeline, scraper, or derived R2 Lance mart.
---

# Build & Ship a Data Pipeline (`core-x`)

Follow this exact 7-step procedure whenever creating, extending, or scheduling a scraper, bulk/API ingestion pipeline, or derived R2 Lance mart in `core-x`.

For broader platform context (what domains already exist), read `docs/ops/DATA_PLATFORM_OVERVIEW.md` and `ARCHITECTURE.md`. For copy-pasteable Modal worker, R2 Lance writer, Postgres `ops.*_runs` ledger, and Trigger.dev waitpoint code skeletons, read [references/pipeline-templates.md](./references/pipeline-templates.md).

---

## Step 1 — Preflight Discovery & Brand-Neutrality Gate

1. **Check existing feeds first** so you extend a domain app instead of duplicating one:
   ```bash
   doppler run -p core-x -c prd -- .venv/bin/python scripts/data_source_status.py
   ```
2. **Enforce 100% Brand Neutrality:** Zero downstream brand or product names anywhere in directory names, Modal app names, R2 dataset names, column names, comments, or commit messages. Name everything strictly by data domain (e.g., `pipelines/sec_bdc/`, `s3://data-sink/active/sec_bdc_investments/`).
3. **Never touch parked/frozen directories:** Ignore `apps/edge_api/`, `apps/catalyst_api/`, and `harness/`.

---

## Step 2 — Scraping, HTTP & Source Acquisition Rules

- Run local commands under Doppler: `doppler run -p core-x -c prd -- .venv/bin/python ...`.
- **Use `httpx.Client` (or `httpx.AsyncClient`)** with explicit timeouts and a clear `User-Agent` — avoid stdlib `urllib` inside `.venv` (SSL cert bundle issues on macOS Python 3.12).
- **Fail closed on anti-bot / CAPTCHA / WAF gates:** Never solve, click through, or bypass CAPTCHAs, Cloudflare Turnstile, or WAF `403` walls. If a host blocks automated fetches, log the block cleanly and pivot to an official bulk export, API, or open-data endpoint (Socrata/ArcGIS/EDGAR/FOIA ZIP).
- **Adapter isolation & monotonic preservation (multi-source scrapers):** Catch per-source exceptions so 1 broken portal never aborts 49 healthy ones. When scraping volatile portals where listings age off or endpoints intermittently fail, union newly scraped rows with existing R2 rows (`QUALIFY row_number() OVER (PARTITION BY primary_uid ORDER BY ingested_at DESC) = 1`) before overwrite so row history never regresses on partial runs.
- **Source-specific traps:**
  - *BLS bulk TSVs:* Strip trailing whitespace from TSV column headers (`[h.strip() for h in reader.fieldnames]`).
  - *Socrata:* Paginate `/resource/<id>.json` with deterministic `$order`, `$limit=50000`, and `$offset`.

---

## Step 3 — DuckDB Transform -> Arrow -> R2 Lance + Scalar Indices

1. **Python is I/O only; DuckDB does 100% of transformation:** Stream raw CSV/JSON/Parquet/HTML-extracted rows into `/tmp` (or an Arrow batch), run `TRY_CAST`, normalization, and deduplication inside DuckDB SQL, and export via `.fetch_arrow_table()` aligned to an explicit `pyarrow.Schema` (`schemas.py`).
2. **Write directly to Cloudflare R2 (`s3://data-sink/active/<dataset_name>/`):**
   - Use `import lance` (`pylance`, NOT `lancedb`; verify signatures in `docs/canonical/README.md` if unsure).
   - `data_storage_version="2.1"` for all deduplicated/reconciled Silver & Gold tables (`"2.0"` only for raw append-only Bronze).
3. **Build Scalar Indices on Every Load-Bearing Key:**
   - High-cardinality join/lookup keys (`uei`, `normalized_domain`, `solicitation_uid`, `crd_number`, `cik`, `naics_code`): `ds.create_scalar_index(col, "BTREE", replace=True)`.
   - Low-cardinality filter dimensions (`state`, `status`, `broad_sector`): `ds.create_scalar_index(col, "BITMAP", replace=True)`.
   - *100M+ row giant index exception:* Stage on a Modal Volume (never large `ephemeral_disk`), build index locally, and upload new `_indices/` + `_versions/` + `_transactions/` files via `boto3` per `ARCHITECTURE.md`.
4. **Mandatory R2 Read-Back Verification:** Re-open `lance.dataset(uri, storage_options=...)` after write and assert `ds.count_rows() > 0`, expected `ds.version`, index list (`ds.list_indices()`), and non-null key rates.

---

## Step 4 — HQX Postgres Run Ledger & Trigger.dev Callback

Every Modal pipeline worker (`pipelines/<domain>/pipeline.py`) owns its terminal state (see skeleton in [references/pipeline-templates.md](./references/pipeline-templates.md)):
1. No per-feed Modal web endpoints and **no `modal.Cron`**. Accept `trigger_callback_url: str | None = None`.
2. Insert a `status='running'` row into `ops.<domain>_runs` (`HQX_DB_URL_DIRECT` / `HQX_DB_URL_POOLED` via `psycopg`) at start, update to `'success'` or `'failed'` with row counts, R2 versions, and `error_message` on exit, and **in `finally:` POST `{status, run_id, ...}` to `trigger_callback_url`** so Trigger.dev never hangs waiting on a failed worker.

---

## Step 5 — Trigger.dev Schedule, Governance Registry & Watchdog

If the pipeline runs on a recurring schedule:
1. **Trigger.dev v4 task (`src/trigger/<domain>_schedules.ts`):** Declare `schedules.task({ id, cron, run })`, mint a waitpoint token via `wait.createToken({ timeout: "2h" })`, POST `{ app_name, function_name, kwargs, trigger_callback_url: token.url }` to `MODAL_DISPATCHER_URL` (`Modal-Key` / `Modal-Secret` headers), and suspend with `await wait.forToken(token)`.
2. **Governance Registry (`scripts/data_source_status.py`):** Register the source metadata (domain, Modal app, `ops.<domain>_runs` table, R2 URIs, expected cron) and run `--sync` so `ops.data_source_registry` and `s3://data-sink/active/data_source_registry/` stay current.
3. **Watchdog (`pipelines/ops_watchdog/watchdog.py`):** Add `ops.<domain>_runs` to `IN_SCOPE_RUNS_TABLES` so hung runs (`>90m`) are monitored automatically.

---

## Step 6 — Lint, Deploy, Smoke-Run & Explicit-Path PR Merge

1. **Static & Brand-Neutrality Checks:**
   ```bash
   .venv/bin/python -m py_compile pipelines/<domain>/*.py
   .venv/bin/ruff check pipelines/<domain>/
   ```
2. **Deploy Compute & Control Plane:**
   ```bash
   doppler run -p core-x -c prd -- .venv/bin/modal deploy pipelines/<domain>/pipeline.py
   npx trigger.dev@latest deploy   # only when src/trigger/*.ts changed
   ```
3. **Execute & Verify Live Run:** Spawn or run the Modal function, verify `ops.<domain>_runs` shows `status='success'`, verify R2 Lance row counts/indices, and run `scripts/data_source_status.py --sync`.
4. **Git & PR Lifecycle (Explicit Paths Only):**
   - **NEVER run `git add -A` or `git add .`** (parallel workstreams share `/Users/benjamincrane/core-x`).
   - Branch -> `git add <explicit_file_paths>` -> commit -> push -> `gh pr create` against `main` -> `gh pr merge --squash --delete-branch` -> `git checkout main && git pull` -> verify `git log -1 --oneline`.

---

## Step 7 — Optional Warm Query-Sidecar Promotion

Leave raw/large domain tables in R2 Lance until sub-second cross-mart analytical joins need them. When a mart should be promoted into the warm DuckDB `query-sidecar`, hand off to `.agents/skills/sidecar-gaps/SKILL.md` and `.agents/skills/sidecar-build/SKILL.md` (never use `modal run` on `query-sidecar`; always `modal deploy` + untethered `spawn-deployed`).
