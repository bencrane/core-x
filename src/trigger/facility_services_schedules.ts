import { schedules, wait, logger } from "@trigger.dev/sdk";

/**
 * Control plane — scheduled Modal ingestions for commercial & institutional Hard and Soft
 * Facility Services data domains:
 *   1. Statutory building mechanical equipment (boilers, elevators, cooling towers), exterior
 *      facade / scaffold inspections, and multi-metro commercial MEP permits.
 *   2. Building Performance Standards (BPS) carbon/CapEx fine exposure, EPA/DOE HVAC &
 *      refrigerant phase-down rules/enforcement, and CMS HCRIS hospital plant maintenance.
 *   3. Multi-state Hard & Soft trade contractor licensing, surety bonding, and insurance rosters.
 *   4. DOL OFLC H-2B seasonal labor disclosures, multi-metro commercial sanitary/pest/ventilation
 *      violations, and federal + SLED facility-services contracts & expirations mart.
 *   5. NOAA storm property damage, county degree-day (HDD/CDD) & climate anomalies, OpenFEMA
 *      commercial flood & public-building damage, and BLS commercial insurance & equipment PPIs.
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

function requireEnv(name: string): string {
  const value = process.env[name];
  if (!value) throw new Error(`Missing required env var: ${name}`);
  return value;
}

async function dispatchAndCollect(tag: string, specs: DispatchSpec[], timeout = "3h"): Promise<void> {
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
    logger.info("scheduled facility-services ingest succeeded", { label, rows: out.output.rows });
  }
  if (failures.length > 0) {
    throw new Error(`${tag}: ${failures.length}/${specs.length} failed -> ${failures.join(" | ")}`);
  }
}

export const buildingEquipmentInspectionsWeekly = schedules.task({
  id: "building-equipment-inspections-weekly",
  cron: { pattern: "0 8 * * 1", timezone: "UTC" },
  maxDuration: 10800,
  run: async () => {
    await dispatchAndCollect("building-equipment-inspections-weekly", [
      { app_name: "building-equipment-inspections-pipelines", function_name: "ingest_all" },
    ]);
  },
});

export const tradeContractorRegistriesWeekly = schedules.task({
  id: "trade-contractor-registries-weekly",
  cron: { pattern: "0 8 * * 2", timezone: "UTC" },
  maxDuration: 10800,
  run: async () => {
    await dispatchAndCollect("trade-contractor-registries-weekly", [
      { app_name: "trade-contractor-registries-pipelines", function_name: "ingest_all" },
    ]);
  },
});

export const softFacilityOperationsWeekly = schedules.task({
  id: "soft-facility-operations-weekly",
  cron: { pattern: "0 8 * * 3", timezone: "UTC" },
  maxDuration: 10800,
  run: async () => {
    await dispatchAndCollect("soft-facility-operations-weekly", [
      { app_name: "soft-facility-operations-pipelines", function_name: "ingest_all" },
    ]);
  },
});

export const facilityComplianceCapexMonthly = schedules.task({
  id: "facility-compliance-capex-monthly",
  cron: { pattern: "0 8 14 * *", timezone: "UTC" },
  maxDuration: 10800,
  run: async () => {
    await dispatchAndCollect("facility-compliance-capex-monthly", [
      { app_name: "facility-compliance-capex-pipelines", function_name: "ingest_all" },
    ]);
  },
});

export const facilityRiskInsuranceMonthly = schedules.task({
  id: "facility-risk-insurance-monthly",
  cron: { pattern: "0 8 16 * *", timezone: "UTC" },
  maxDuration: 10800,
  run: async () => {
    await dispatchAndCollect("facility-risk-insurance-monthly", [
      { app_name: "facility-risk-insurance-pipelines", function_name: "ingest_all" },
    ]);
  },
});
