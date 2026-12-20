import { schedules, wait, logger } from "@trigger.dev/sdk";

/**
 * Control plane — scheduled Modal ingestions for Census ABS/NES-D, Census CBP/ZBP,
 * Federal Reserve SCF/SBCS, and free open-data Secretary of State registries (NY, CO, CT, OR, TX).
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

async function dispatchAndCollect(tag: string, specs: DispatchSpec[], timeout = "2h"): Promise<void> {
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
    logger.info("scheduled ingest job succeeded", { label, rows: out.output.rows });
  }
  if (failures.length > 0) {
    throw new Error(`${tag}: ${failures.length}/${specs.length} failed -> ${failures.join(" | ")}`);
  }
}

export const censusAbsNesdAnnual = schedules.task({
  id: "census-abs-nesd-annual",
  cron: { pattern: "0 7 15 11 *", timezone: "UTC" },
  maxDuration: 7200,
  run: async () => {
    await dispatchAndCollect("census-abs-nesd-annual", [
      { app_name: "census-abs-pipelines", function_name: "ingest_census_abs" },
      { app_name: "census-abs-pipelines", function_name: "ingest_census_nesd" },
    ]);
  },
});

export const censusCbpZbpAnnual = schedules.task({
  id: "census-cbp-zbp-annual",
  cron: { pattern: "0 8 20 6 *", timezone: "UTC" },
  maxDuration: 5400,
  run: async () => {
    await dispatchAndCollect("census-cbp-zbp-annual", [
      { app_name: "census-cbp-pipelines", function_name: "ingest_census_cbp" },
      { app_name: "census-cbp-pipelines", function_name: "ingest_census_zbp" },
    ]);
  },
});

export const fedSurveysAnnual = schedules.task({
  id: "fed-surveys-annual",
  cron: { pattern: "0 9 1 5 *", timezone: "UTC" },
  maxDuration: 3600,
  run: async () => {
    await dispatchAndCollect("fed-surveys-annual", [
      { app_name: "fed-surveys-pipelines", function_name: "ingest_fed_scf" },
      { app_name: "fed-surveys-pipelines", function_name: "ingest_fed_sbcs" },
    ]);
  },
});

export const nySosCorporationsMonthly = schedules.task({
  id: "ny-sos-corporations-monthly",
  cron: { pattern: "0 10 3 * *", timezone: "UTC" },
  maxDuration: 7200,
  run: async () => {
    await dispatchAndCollect("ny-sos-corporations-monthly", [
      { app_name: "ny-sos-corporations", function_name: "ingest_ny_sos", kwargs: { fetch_from_soda: true } },
    ]);
  },
});

export const coSosEntitiesMonthly = schedules.task({
  id: "co-sos-entities-monthly",
  cron: { pattern: "30 10 3 * *", timezone: "UTC" },
  maxDuration: 7200,
  run: async () => {
    await dispatchAndCollect("co-sos-entities-monthly", [
      { app_name: "co-sos-entities", function_name: "ingest_co_sos", kwargs: { fetch_from_soda: true } },
    ]);
  },
});

export const stateSosOpenMonthly = schedules.task({
  id: "state-sos-open-monthly",
  cron: { pattern: "0 11 3 * *", timezone: "UTC" },
  maxDuration: 7200,
  run: async () => {
    await dispatchAndCollect("state-sos-open-monthly", [
      { app_name: "state-sos-open-pipelines", function_name: "ingest_ct_sos_entities" },
      { app_name: "state-sos-open-pipelines", function_name: "ingest_or_sos_businesses" },
      { app_name: "state-sos-open-pipelines", function_name: "ingest_tx_sos_franchise" },
    ]);
  },
});

function requireEnv(name: string): string {
  const value = process.env[name];
  if (!value) throw new Error(`Missing required env var: ${name}`);
  return value;
}
