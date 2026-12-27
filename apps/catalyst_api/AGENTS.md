# PARKED LEGACY VESTIGE — OFF-LIMITS

`apps/catalyst_api` is a **parked legacy UI gateway vestige** from earlier web-application cycles. Its Railway service and GitHub auto-deploy triggers are intentionally disabled.

## Mandatory Agent Rule
- **STOP.** Do NOT read, edit, test, redeploy, or wire new data pipelines into `apps/catalyst_api/` unless the user's prompt **explicitly names `catalyst_api` or `catalyst-api`**.
- Analytical and agent queries use the active Render `query-sidecar` (`apps/query_sidecar_api/`, `scripts/sidecar_query.py`) and R2 Lance datasets (`s3://data-sink/active/`). See root `CLAUDE.md` / `AGENTS.md` and `docs/ops/DATA_PLATFORM_OVERVIEW.md`.
