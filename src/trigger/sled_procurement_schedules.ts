import { schedules, wait, logger } from "@trigger.dev/sdk";

/**
 * Control plane — National SLED Procurement & State DOT Letting Ingest Schedules.
 *
 * Uses Trigger.dev v4 durable waitpoints (zero compute while suspended):
 *   1. Mint a pre-signed waitpoint callback token,
 *   2. POST the proxy-authed Universal Dispatcher with `trigger_run_id` and `trigger_callback_url`,
 *   3. Suspend on `wait.forToken()` until the Modal worker writes `ops.sled_batch_runs` +
 *      `ops.sled_source_runs` + all canonical SLED & DOT R2 Lance v2.1 datasets and posts
 *      terminal status back.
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

export const sledProcurementDaily = schedules.task({
  id: "sled-procurement-daily",
  cron: { pattern: "45 12 * * *", timezone: "UTC" },
  maxDuration: 3900,
  run: async (_payload, { ctx }) => {
    const token = await wait.createToken({
      timeout: "2h",
      tags: ["sled-procurement-daily", "modal-dispatch"],
    });

    const res = await fetch(requireEnv("MODAL_DISPATCHER_URL"), {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
        "Modal-Key": requireEnv("MODAL_KEY"),
        "Modal-Secret": requireEnv("MODAL_SECRET"),
      },
      body: JSON.stringify({
        app_name: "sled-procurement-pipelines",
        function_name: "ingest_sled_procurement_all",
        kwargs: {
          trigger_run_id: ctx.run.id,
          run_discovery: false,
        },
        trigger_callback_url: token.url,
      }),
    });

    if (!res.ok) {
      const body = await res.text();
      throw new Error(`dispatcher ${res.status}: ${body.slice(0, 500)}`);
    }

    logger.info("Dispatched SLED & State DOT daily ingest to Modal; suspending on waitpoint", {
      tokenId: token.id,
      triggerRunId: ctx.run.id,
    });

    const out = await wait.forToken<IngestCallback>(token.id);
    if (!out.ok) {
      throw new Error(`sled-procurement-daily timed out waiting for Modal callback (token ${token.id})`);
    }
    if (out.output.status !== "success") {
      throw new Error(`sled-procurement-daily failed in Modal: ${JSON.stringify(out.output)}`);
    }

    logger.info("sled-procurement-daily complete", { ...out.output });
    return out.output;
  },
});

export const sledPortalDiscoveryWeekly = schedules.task({
  id: "sled-portal-discovery-weekly",
  cron: { pattern: "30 6 * * 0", timezone: "UTC" },
  maxDuration: 2400,
  run: async (_payload, { ctx }) => {
    const token = await wait.createToken({
      timeout: "45m",
      tags: ["sled-portal-discovery-weekly", "modal-dispatch"],
    });

    const res = await fetch(requireEnv("MODAL_DISPATCHER_URL"), {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
        "Modal-Key": requireEnv("MODAL_KEY"),
        "Modal-Secret": requireEnv("MODAL_SECRET"),
      },
      body: JSON.stringify({
        app_name: "sled-procurement-pipelines",
        function_name: "refresh_sled_portal_discovery",
        kwargs: {
          max_bonfire_verify: 250,
        },
        trigger_callback_url: token.url,
      }),
    });

    if (!res.ok) {
      const body = await res.text();
      throw new Error(`dispatcher ${res.status}: ${body.slice(0, 500)}`);
    }

    logger.info("Dispatched SLED portal discovery refresh to Modal; suspending on waitpoint", {
      tokenId: token.id,
      triggerRunId: ctx.run.id,
    });

    const out = await wait.forToken<IngestCallback>(token.id);
    if (!out.ok) {
      throw new Error(`sled-portal-discovery-weekly timed out waiting for Modal callback (token ${token.id})`);
    }
    if (out.output.status !== "success") {
      throw new Error(`sled-portal-discovery-weekly failed in Modal: ${JSON.stringify(out.output)}`);
    }

    logger.info("sled-portal-discovery-weekly complete", { ...out.output });
    return out.output;
  },
});
