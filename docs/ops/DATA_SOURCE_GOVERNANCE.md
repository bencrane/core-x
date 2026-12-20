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

The registry tracks **70** sources across federal, healthcare, entity/geo, regulatory/labor, financial, and Universal Cleanup domains.

### `universal_cleanup` (12 sources)

Net-new environmental/hazmat/remediation/demolition demand, supply, underwriting, and leading-indicator sources deployed across 5 Modal apps and Trigger.dev v4 Hobby schedules (`src/trigger/universal_cleanup_schedules.ts`):

- `nrc-spills-pipelines` (`ops.nrc_spill_runs`, weekly) — USCG National Response Center spill reports, materials, mobile, rail, and vessel incidents.
- `epa-cleanup-pipelines` (`ops.epa_cleanup_runs`, monthly) — EPA Superfund (`SEMS`/`NPL`), Brownfields (`ACRES`), 50-state `LUST`/`UST`, and refreshed ECHO `RCRAInfo`/`ICIS-Air`/sewer-overflow datasets.
- `osha-bulk-pipelines` (`ops.osha_bulk_runs`, weekly) — DOL/OSHA full bulk inspections, violations, accidents/injuries, Severe Injury Reports (`SIR`), and `ITA` 300A/case-detail underwriting datasets.
- `state-cleanup-pipelines` (`ops.state_cleanup_runs`, daily) — Multi-state spill logs, remediation/brownfield/tank registries, and the unified specialty contractor supply registry (state boards + CA CSLB + SAM.gov + FMCSA hazmat carriers).
- `cleanup-leading-indicators` (`ops.cleanup_leading_indicator_runs`, daily) — CourtListener US Bankruptcy Court dockets, WARN Act notices, municipal demolition/asbestos/UST permits, and cleanup RFPs/solicitations.

## Watchdog Integration

`pipelines/ops_watchdog/watchdog.py` reads `ops.data_source_registry` directly:
- Active cadence checks run **only** for rows where `is_enabled = TRUE AND cron_expr IS NOT NULL`.
- Disabled sources (`uspto_trademarks`, `sec_form_adv`, `sec_edgar`) never generate cadence-miss alerts.
- Sidecar `/healthz` staleness checks are gated on `derived_marts_and_sidecars.is_enabled`.
- Fleet-wide hung-ingest check (`_check_hung_ingests()`) scans all `IN_SCOPE_RUNS_TABLES` (including all 5 `ops.*_runs` Universal Cleanup ledgers) and alerts on any row stuck in `status = 'running'` for more than **90 minutes**.
