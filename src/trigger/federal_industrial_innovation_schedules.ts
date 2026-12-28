import { schedules, wait, logger } from "@trigger.dev/sdk";

/**
 * Control plane — scheduled Modal ingestions for USAspending account financials (File B/C)
 * and financial assistance (File D2), DoD daily contract announcements / Comptroller budget
 * exhibits / OTA-CSO awards, USPTO PatentsView bulk datasets, FCC/FAA hardware registries,
 * EIA/LBNL/USGS/Census/FRB energy & industrial macro feeds, and Treasury/EXIM/Surety/GAO feeds.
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

export const usaspendingAccountsAssistanceMonthly = schedules.task({
  id: "usaspending-accounts-assistance-monthly",
  cron: { pattern: "0 6 21 * *", timezone: "UTC" },
  maxDuration: 7200,
  run: async () => {
    await dispatchAndCollect("usaspending-accounts-assistance-monthly", [
      { app_name: "usaspending-accounts-assistance-pipelines", function_name: "ingest_account_financials" },
      { app_name: "usaspending-accounts-assistance-pipelines", function_name: "ingest_assistance_awards" },
    ]);
  },
});

export const dodContractsOtaDaily = schedules.task({
  id: "dod-contracts-ota-daily",
  // 23:00 UTC weekdays (after 5pm ET daily War.gov contract announcements release)
  cron: { pattern: "0 23 * * 1-5", timezone: "UTC" },
  maxDuration: 5400,
  run: async () => {
    await dispatchAndCollect("dod-contracts-ota-daily", [
      { app_name: "dod-budget-contracts-pipelines", function_name: "ingest_all", kwargs: { only: "announcements,ota" } },
    ]);
  },
});

export const dodBudgetExhibitsMonthly = schedules.task({
  id: "dod-budget-exhibits-monthly",
  cron: { pattern: "0 7 5 * *", timezone: "UTC" },
  maxDuration: 5400,
  run: async () => {
    await dispatchAndCollect("dod-budget-exhibits-monthly", [
      { app_name: "dod-budget-contracts-pipelines", function_name: "ingest_all", kwargs: { only: "r1,p1,c1" } },
    ]);
  },
});

export const usptoPatentsOdpWeekly = schedules.task({
  id: "uspto-patents-odp-weekly",
  // Friday 09:00 UTC — captures Tuesday grants/maintenance, Thursday pre-grant applications, and daily assignments
  cron: { pattern: "0 9 * * 5", timezone: "UTC" },
  maxDuration: 14400,
  run: async () => {
    await dispatchAndCollect(
      "uspto-patents-odp-weekly",
      [{ app_name: "uspto-patents-pipelines", function_name: "ingest_odp_weekly_sync" }],
      "4h",
    );
  },
});

export const fccFaaHardwareWeekly = schedules.task({
  id: "fcc-faa-hardware-weekly",
  cron: { pattern: "0 9 * * 3", timezone: "UTC" },
  maxDuration: 5400,
  run: async () => {
    await dispatchAndCollect("fcc-faa-hardware-weekly", [
      { app_name: "fcc-faa-hardware-pipelines", function_name: "ingest_all" },
    ]);
  },
});

export const energyIndustrialMacroMonthly = schedules.task({
  id: "energy-industrial-macro-monthly",
  cron: { pattern: "0 10 26 * *", timezone: "UTC" },
  maxDuration: 5400,
  run: async () => {
    await dispatchAndCollect("energy-industrial-macro-monthly", [
      { app_name: "energy-industrial-macro-pipelines", function_name: "ingest_all" },
    ]);
  },
});

export const govconCreditDisputesWeekly = schedules.task({
  id: "govcon-credit-disputes-weekly",
  cron: { pattern: "0 11 * * 4", timezone: "UTC" },
  maxDuration: 3600,
  run: async () => {
    await dispatchAndCollect("govcon-credit-disputes-weekly", [
      { app_name: "govcon-credit-disputes-pipelines", function_name: "ingest_all" },
    ]);
  },
});

function requireEnv(name: string): string {
  const value = process.env[name];
  if (!value) throw new Error(`Missing required env var: ${name}`);
  return value;
}
