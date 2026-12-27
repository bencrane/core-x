# core-x — agent operating contract

The Gen-3 brand-neutral data and compute lakehouse: extraction/scraping pipelines on Modal,
DuckDB SQL transformations, the Lance system-of-record on Cloudflare R2 (`s3://data-sink/active/`),
and the warm read-only DuckDB `query-sidecar`.

## Context Docs vs. Procedural Skills (Read Intentionally)

Do not load everything upfront. Separate **context** (what exists) from **skills** (how to execute):

- **Platform Context (Nouns — read to understand the system and inventory):**
  1. `docs/ops/DATA_PLATFORM_OVERVIEW.md` — concise human- and agent-readable map of the entire data lake, domains, scrapers, live inspection commands, and pipeline archetypes.
  2. `ARCHITECTURE.md` — the 4-layer architecture (Trigger.dev v4 waitpoints -> Universal Modal Dispatcher -> Modal DuckDB workers -> R2 Lance v2.0/v2.1 + `ops.*_runs` ledgers).
  3. `docs/ops/DATA_SOURCE_GOVERNANCE.md` + `scripts/data_source_status.py` — live freshness, crons, and ledgers across all registered primary data sources.
  4. `docs/reference/QUERY_SIDECAR_AGENT_GUIDE.md` — catalog, grains, sort keys, and SQL traps for the warm DuckDB `query-sidecar`.
- **Procedural Skills (Verbs — load on-demand from `.agents/skills/` only when executing that task):**
  - `build-data-pipeline` — end-to-end runbook to build, index, register, schedule, and deploy a scraper or ingestion pipeline.
  - `sidecar-query` — query the warm read-only DuckDB `query-sidecar` (`scripts/sidecar_query.py`) in milliseconds.
  - `sidecar-gaps` / `sidecar-build` / `sidecar-priority` — gate, promote, and parity-verify R2 Lance marts into the warm `query-sidecar`.

## Core Invariants

1. **100% Brand-Neutral Data Plane:** `core-x` serves multiple downstream products. Never place downstream product or brand names in `core-x` table names, schemas, pipeline directories, scripts, or docs.
2. **Gen-3 Ingest Chain:** Modal I/O (`/tmp`) -> DuckDB SQL (`100%` of casts, projections, dedup) -> Arrow -> `lance.write_dataset` directly to `s3://data-sink/active/<dataset>/` (`v2.0` raw Bronze; `v2.1` Silver/Gold) with `BTREE`/`BITMAP` scalar indices on join/filter keys. No Iceberg, no Polaris, no `modal.Cron`.
3. **Analytical Reads Go to `query-sidecar` FIRST:** Check `python3 scripts/sidecar_query.py --healthz` and `--tables` (live truth: `/healthz` + `_sidecar_manifest`). Do NOT scan raw Lance spines for analytical questions the warm sidecar already answers.

## OFF-LIMITS / Parked Legacy Vestiges (Do Not Touch)

The following directories are **parked legacy application vestiges** from earlier business-ops/UI cycles. Their Railway auto-deploys and containers are intentionally turned off:

- **`apps/edge_api/`** — OFF-LIMITS (legacy CRM, Documenso proposals, Stripe payments, Cal.com/Close webhooks, and vendored `_hqx` app, plus its 7 legacy July CRM Trigger tasks: `booking_enrich.ts`, `cal_book.ts`, `deal_materialize.ts`, `archetype_version_push.ts`, `equipment_outreach_push.ts`, `gtm-run-*.ts`).
- **`apps/catalyst_api/`** — OFF-LIMITS (legacy UI drawer/map read BFF; disconnected on Railway).
- **`harness/`** — FROZEN global hook scripts wired across every repo on the operator machine.

**Rule:** Never read, run tests in, refactor, redeploy, or wire new data pipelines into `apps/edge_api/`, `apps/catalyst_api/`, or `harness/` unless the operator explicitly names them in the prompt.

Active read-only services in `apps/` are strictly:
- **`apps/query_sidecar_api/`** — Warm read-only DuckDB HTTP-SQL service on Render (`LATEST.json` blue-green pointer).
- **`apps/gtm_mcp/`** — Read-only MCP gateway on Render (Lance `BTREE` pushdown + DuckDB SQL).

## Sidecar Build Rules

Read `pipelines/query_sidecar/build_query_sidecar.py` docstring and `.agents/skills/sidecar-build/SKILL.md` before touching the sidecar:
- Blue-green `LATEST.json` pointer with strict row-count parity (`ds.count_rows()` == DuckDB rows).
- Pure equality join keys verified via `python3 -m pytest pipelines/query_sidecar/test_fixture_explain.py -q`.
- Launch ONLY via `modal deploy` followed by untethered `modal.Function.from_name("query-sidecar", "build").spawn(..., launch_mode="spawn-deployed")`. Never run `modal run ...::run` (client-tethered; dies on disconnect). Ledger: `ops.query_sidecar_runs`.

## Git Workflow

- **Commit by explicit path only** (`git add <path1> <path2>`, NEVER `git add -A` or `git add .`) — parallel workstreams share this checkout.
- **Full self-driven PR lifecycle:** branch -> explicit-path commit -> push -> PR against `main` -> verify checks -> `gh pr merge N --squash --delete-branch` -> `git checkout main && git pull` -> verify `git log -1 --oneline`.
