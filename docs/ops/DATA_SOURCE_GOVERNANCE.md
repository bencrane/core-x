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

## Watchdog Integration

`pipelines/ops_watchdog/watchdog.py` reads `ops.data_source_registry` directly:
- Active cadence checks run **only** for rows where `is_enabled = TRUE AND cron_expr IS NOT NULL`.
- Disabled sources (`uspto_trademarks`, `sec_form_adv`, `sec_edgar`) never generate cadence-miss alerts.
- Sidecar `/healthz` staleness checks are gated on `derived_marts_and_sidecars.is_enabled`.
