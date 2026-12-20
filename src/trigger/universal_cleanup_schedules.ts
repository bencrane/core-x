import { schedules, wait, logger } from "@trigger.dev/sdk";

/**
 * Control plane — Universal Cleanup scheduled Modal ingestions.
 *
 * Uses the exact same Trigger.dev v4 durable waitpoint pattern as fmcsa_daily.ts:
 *   1. Mint a waitpoint token per Modal function,
 *   2. POST the Universal Dispatcher with app_name + function_name + trigger_callback_url,
 *   3. Suspend on wait.forToken (zero compute, immune to HTTP timeouts).
 */

interface IngestCallback {
  status: "success" | "error";
  rows: number;
  feed: string;
  error?: string | null;
}

interface DispatchSpec {
  app_name: string;
  function_name: string;
  kwargs?: Record<string, unknown>;
}

async function dispatchAndCollect(tag: string, specs: DispatchSpec[], timeout = "1h"): Promise<void> {
  const inflight: Array<{ label: string; tokenId: string }> = [];
  for (const spec of specs) {
    const label = `${spec.app_name}::${spec.function_name}`;
    const token = await wait.createToken({ timeout, tags: [tag, spec.function_name] });
    const res = await fetch(requireEnv("MODAL_DISPATCHER_URL"), {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
        "Modal-Key": requireEnv("MODAL_KEY"),
        "Modal-Secret": requireEnv("MODAL_SECRET"),
      },
      body: JSON.stringify({
        app_name: spec.app_name,
        function_name: spec.function_name,
        kwargs: spec.kwargs ?? {},
        trigger_callback_url: token.url,
      }),
    });
    if (!res.ok) {
      const body = await res.text();
      throw new Error(`dispatcher ${res.status} for ${label}: ${body.slice(0, 300)}`);
    }
    inflight.push({ label, tokenId: token.id });
  }

  const failures: string[] = [];
  for (const { label, tokenId } of inflight) {
    const out = await wait.forToken<IngestCallback>(tokenId);
    if (!out.ok) {
      failures.push(`${label}: timed out waiting for Modal callback`);
      continue;
    }
    if (out.output.status !== "success") {
      failures.push(`${label}: ${JSON.stringify(out.output)}`);
      continue;
    }
    logger.info("universal cleanup job succeeded", { label, rows: out.output.rows });
  }
  if (failures.length > 0) {
    throw new Error(`${tag}: ${failures.length}/${specs.length} failed -> ${failures.join(" | ")}`);
  }
}

export const nrcSpillsWeekly = schedules.task({
  id: "nrc-spills-weekly",
  cron: { pattern: "0 7 * * 1", timezone: "UTC" },
  maxDuration: 3600,
  run: async () => {
    await dispatchAndCollect("nrc-spills-weekly", [
      { app_name: "nrc-spills-pipelines", function_name: "ingest_nrc_spills" },
    ]);
  },
});

export const epaCleanupMonthly = schedules.task({
  id: "epa-cleanup-monthly",
  cron: { pattern: "0 8 2 * *", timezone: "UTC" },
  maxDuration: 5400,
  run: async () => {
    await dispatchAndCollect("epa-cleanup-monthly", [
      { app_name: "epa-cleanup-pipelines", function_name: "ingest_epa_superfund_and_brownfields" },
      { app_name: "epa-cleanup-pipelines", function_name: "ingest_epa_lust_and_ust" },
      { app_name: "epa-cleanup-pipelines", function_name: "refresh_echo_rcra_air_sewer" },
    ]);
  },
});

export const oshaBulkWeekly = schedules.task({
  id: "osha-bulk-weekly",
  cron: { pattern: "0 9 * * 0", timezone: "UTC" },
  maxDuration: 5400,
  run: async () => {
    await dispatchAndCollect("osha-bulk-weekly", [
      { app_name: "osha-bulk-pipelines", function_name: "ingest_osha_inspections" },
      { app_name: "osha-bulk-pipelines", function_name: "ingest_osha_violations" },
      { app_name: "osha-bulk-pipelines", function_name: "ingest_osha_accidents" },
      { app_name: "osha-bulk-pipelines", function_name: "ingest_osha_sir" },
      { app_name: "osha-bulk-pipelines", function_name: "ingest_osha_ita" },
    ]);
  },
});

export const stateCleanupDaily = schedules.task({
  id: "state-cleanup-daily",
  cron: { pattern: "30 11 * * *", timezone: "UTC" },
  maxDuration: 5400,
  run: async () => {
    await dispatchAndCollect("state-cleanup-daily", [
      { app_name: "state-cleanup-pipelines", function_name: "ingest_state_spills" },
      { app_name: "state-cleanup-pipelines", function_name: "ingest_state_remediation_sites" },
      { app_name: "state-cleanup-pipelines", function_name: "ingest_remediation_contractors" },
    ]);
  },
});

export const cleanupLeadingIndicatorsDaily = schedules.task({
  id: "cleanup-leading-indicators-daily",
  cron: { pattern: "0 12 * * *", timezone: "UTC" },
  maxDuration: 5400,
  run: async () => {
    await dispatchAndCollect("cleanup-leading-indicators-daily", [
      { app_name: "cleanup-leading-indicators", function_name: "ingest_warn_notices" },
      { app_name: "cleanup-leading-indicators", function_name: "ingest_municipal_cleanup_permits" },
      { app_name: "cleanup-leading-indicators", function_name: "ingest_cleanup_procurement_opps" },
    ]);
  },
});

function requireEnv(name: string): string {
  const value = process.env[name];
  if (!value) throw new Error(`Missing required env var: ${name}`);
  return value;
}
