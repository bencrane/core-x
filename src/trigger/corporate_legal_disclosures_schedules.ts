import { schedules, wait, logger } from "@trigger.dev/sdk";

/**
 * Control plane — SEC EDGAR corporate narrative disclosures (8-K / 10-Q / 10-K),
 * Federal District PACER RSS + Delaware Court of Chancery / CCLD commercial dockets,
 * and derived docket-to-entity crosswalk + corporate legal signal events mart.
 */

interface IngestCallback {
  status: "success" | "error";
  rows: number;
  feed: string;
  error?: string | null;
}

function requireEnv(name: string): string {
  const value = process.env[name];
  if (!value) {
    throw new Error(`Missing required env var: ${name}`);
  }
  return value;
}

async function runModalStep(
  tag: string,
  appName: string,
  functionName: string,
  kwargs: Record<string, unknown> = {},
  timeout = "2h",
): Promise<IngestCallback> {
  const label = `${appName}::${functionName}`;
  const token = await wait.createToken({ timeout, tags: [tag, functionName] });
  const res = await fetch(requireEnv("MODAL_DISPATCHER_URL"), {
    method: "POST",
    headers: {
      "Content-Type": "application/json",
      "Modal-Key": requireEnv("MODAL_KEY"),
      "Modal-Secret": requireEnv("MODAL_SECRET"),
    },
    body: JSON.stringify({
      app_name: appName,
      function_name: functionName,
      kwargs,
      trigger_callback_url: token.url,
    }),
  });
  if (!res.ok) {
    const body = await res.text();
    throw new Error(`dispatcher ${res.status} for ${label}: ${body.slice(0, 300)}`);
  }
  const out = await wait.forToken<IngestCallback>(token.id);
  if (!out.ok) {
    throw new Error(`${label}: timed out waiting for Modal callback`);
  }
  if (out.output.status !== "success") {
    throw new Error(`${label}: ${JSON.stringify(out.output)}`);
  }
  logger.info("corporate/docket pipeline step succeeded", { label, rows: out.output.rows });
  return out.output;
}

export const corporateDisclosuresAndDocketsDaily = schedules.task({
  id: "corporate-disclosures-and-dockets-daily",
  cron: { pattern: "30 11 * * *", timezone: "UTC" },
  maxDuration: 5400,
  run: async () => {
    await Promise.all([
      runModalStep("edgar-disclosures-daily", "edgar-disclosures-pipelines", "ingest_edgar_disclosures", {
        lookback_days: 14,
      }),
      runModalStep("commercial-dockets-daily", "commercial-dockets-pipelines", "ingest_commercial_dockets", {
        delaware_period: "30",
        delaware_max_pages: 2,
        include_courtlistener_bulk: false,
      }),
    ]);

    return await runModalStep(
      "corporate-disclosure-signals-daily",
      "corporate-disclosure-signals-pipelines",
      "materialize_corporate_disclosure_signals",
      {},
    );
  },
});
