import { schedules, wait, logger } from "@trigger.dev/sdk";

/**
 * Control plane — openFDA fast + FDA Orange/Purple Book refresh.
 * Parked cron (Trigger free-plan 10-schedule cap). Heavy FAERS/MAUDE are triggered separately.
 */
export const openFdaFastRefresh = schedules.task({
  id: "openfda-fast-refresh",
  // cron: { pattern: "0 3 * * 1", timezone: "UTC" },
  maxDuration: 7200,
  run: async (_payload, { ctx }) => {
    const token = await wait.createToken({
      timeout: "2h",
      tags: ["openfda", "modal-dispatch"],
    });

    const res = await fetch(requireEnv("MODAL_DISPATCHER_URL"), {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
        "Modal-Key": requireEnv("MODAL_KEY"),
        "Modal-Secret": requireEnv("MODAL_SECRET"),
      },
      body: JSON.stringify({
        app_name: "openfda-pipelines",
        function_name: "ingest_openfda_fast",
        kwargs: {},
        trigger_callback_url: token.url,
      }),
    });

    if (!res.ok) {
      const body = await res.text();
      throw new Error(`dispatcher ${res.status}: ${body.slice(0, 500)}`);
    }

    logger.info("Dispatched openFDA fast refresh to Modal", {
      tokenId: token.id,
      triggerRunId: ctx.run.id,
    });

    const result = await wait.forToken<Record<string, unknown>>(token.id);
    if (!result.ok) {
      throw new Error(`openFDA fast refresh timed out (token ${token.id})`);
    }
    if (result.output.status === "error") {
      throw new Error(`openFDA fast refresh failed: ${JSON.stringify(result.output)}`);
    }
    return result.output;
  },
});

function requireEnv(name: string): string {
  const value = process.env[name];
  if (!value) {
    throw new Error(`Missing required env var: ${name}`);
  }
  return value;
}
