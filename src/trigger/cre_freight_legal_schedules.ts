import { schedules, wait, logger } from "@trigger.dev/sdk";

/**
 * Control plane — scheduled Modal ingestions for commercial real estate filings/mortgages,
 * banking call reports, parcels/benchmarking/hazard overlays, freight/hazmat feeds,
 * federal judicial databases, administrative tribunals/breaches, and legal spend/bar rosters.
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

export const edgarCmbsMonthly = schedules.task({
  id: "edgar-cmbs-monthly",
  cron: { pattern: "0 9 18 * *", timezone: "UTC" },
  maxDuration: 7200,
  run: async () => {
    await dispatchAndCollect("edgar-cmbs-monthly", [
      { app_name: "edgar-cmbs-pipelines", function_name: "ingest_cmbs_absee" },
    ]);
  },
});

export const edgarReitCreQuarterly = schedules.task({
  id: "edgar-reit-cre-quarterly",
  cron: { pattern: "0 10 18 2,5,8,11 *", timezone: "UTC" },
  maxDuration: 5400,
  run: async () => {
    await dispatchAndCollect("edgar-reit-cre-quarterly", [
      { app_name: "edgar-cmbs-pipelines", function_name: "ingest_reit_cre_xbrl" },
    ]);
  },
});

export const hudCreMonthly = schedules.task({
  id: "hud-cre-monthly",
  cron: { pattern: "0 8 7 * *", timezone: "UTC" },
  maxDuration: 5400,
  run: async () => {
    await dispatchAndCollect("hud-cre-monthly", [
      { app_name: "hud-cre-pipelines", function_name: "ingest_all" },
    ]);
  },
});

export const bankingCallReportsQuarterly = schedules.task({
  id: "banking-call-reports-quarterly",
  cron: { pattern: "0 7 25 2,5,8,11 *", timezone: "UTC" },
  maxDuration: 5400,
  run: async () => {
    await dispatchAndCollect("banking-call-reports-quarterly", [
      { app_name: "banking-call-reports-pipelines", function_name: "ingest_fdic_api" },
      { app_name: "banking-call-reports-pipelines", function_name: "ingest_ncua_bulk" },
    ]);
  },
});

export const nycAcrisMonthly = schedules.task({
  id: "nyc-acris-monthly",
  cron: { pattern: "0 6 12 * *", timezone: "UTC" },
  maxDuration: 7200,
  run: async () => {
    await dispatchAndCollect("nyc-acris-monthly", [
      { app_name: "cre-parcels-benchmarking-pipelines", function_name: "ingest_nyc_acris" },
    ]);
  },
});

export const creParcelsBenchmarkingQuarterly = schedules.task({
  id: "cre-parcels-benchmarking-quarterly",
  cron: { pattern: "0 7 14 1,4,7,10 *", timezone: "UTC" },
  maxDuration: 7200,
  run: async () => {
    await dispatchAndCollect("cre-parcels-benchmarking-quarterly", [
      { app_name: "cre-parcels-benchmarking-pipelines", function_name: "ingest_cook_benchmarking_fema" },
    ]);
  },
});

export const freightHazmatMonthly = schedules.task({
  id: "freight-hazmat-monthly",
  cron: { pattern: "0 9 9 * *", timezone: "UTC" },
  maxDuration: 7200,
  run: async () => {
    await dispatchAndCollect("freight-hazmat-monthly", [
      { app_name: "freight-hazmat-pipelines", function_name: "ingest_all" },
    ]);
  },
});

export const courtsJudicialQuarterly = schedules.task({
  id: "courts-judicial-quarterly",
  cron: { pattern: "0 8 15 1,4,7,10 *", timezone: "UTC" },
  maxDuration: 7200,
  run: async () => {
    await dispatchAndCollect("courts-judicial-quarterly", [
      { app_name: "courts-judicial-pipelines", function_name: "ingest_all" },
    ]);
  },
});

export const adminTribunalsBreachesWeekly = schedules.task({
  id: "admin-tribunals-breaches-weekly",
  cron: { pattern: "0 10 * * 2", timezone: "UTC" },
  maxDuration: 7200,
  run: async () => {
    await dispatchAndCollect("admin-tribunals-breaches-weekly", [
      { app_name: "admin-tribunals-pipelines", function_name: "ingest_all" },
    ]);
  },
});

export const legalSpendRostersMonthly = schedules.task({
  id: "legal-spend-rosters-monthly",
  cron: { pattern: "0 11 11 * *", timezone: "UTC" },
  maxDuration: 7200,
  run: async () => {
    await dispatchAndCollect("legal-spend-rosters-monthly", [
      { app_name: "legal-spend-rosters-pipelines", function_name: "ingest_fara_irs_olms_bar" },
      { app_name: "legal-spend-rosters-pipelines", function_name: "ingest_senate_lda" },
    ]);
  },
});

function requireEnv(name: string): string {
  const value = process.env[name];
  if (!value) throw new Error(`Missing required env var: ${name}`);
  return value;
}
