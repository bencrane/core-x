# PARKED LEGACY VESTIGE — OFF-LIMITS

`apps/edge_api` is a **parked legacy business-operations vestige** (proposals, Documenso e-signatures, Stripe payments, Cal.com/Close webhooks, and vendored `_hqx` routes). Its Railway service and GitHub auto-deploy triggers are intentionally disabled.

## Mandatory Agent Rule
- **STOP.** Do NOT read, edit, test, redeploy, or wire new data pipelines into `apps/edge_api/` unless the user's prompt **explicitly names `edge_api` or `edge-api`**.
- `core-x` operates as the brand-neutral data ingestion and lakehouse plane (`pipelines/`, `s3://data-sink/active/`, and `apps/query_sidecar_api/`). See root `CLAUDE.md` / `AGENTS.md` and `docs/ops/DATA_PLATFORM_OVERVIEW.md`.
