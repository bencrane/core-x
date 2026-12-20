import { schedules, wait, logger } from "@trigger.dev/sdk";

/**
 * Control plane — NIH RePORTER / ExPORTER bulk ingest (5 Lance datasets).
 * Parked cron (Trigger free-plan 10-schedule cap).
 */
export const nihReporterRefresh = schedules.task({
  id: "nih-reporter-exporter-refresh",
  // cron: { pattern: "0 5 1 * *", timezone: "UTC" },
  maxDuration: 14400,
  run: async (_payload, { ctx }) => {
    const token = await wait.createToken({
      timeout: "4h",
      tags: ["nih-reporter", "modal-dispatch"],
    });

    const res = await fetch(requireEnv("MODAL_DISPATCHER_URL"), {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
        "Modal-Key": requireEnv("MODAL_KEY"),
        "Modal-Secret": requireEnv("MODAL_SECRET"),
      },
      body: JSON.stringify({
        app_name: "nih-reporter-pipelines",
        function_name: "refresh_all",
        kwargs: {},
        trigger_callback_url: token.url,
      }),
    });

    if (!res.ok) {
      const body = await res.text();
      throw new Error(`dispatcher ${res.status}: ${body.slice(0, 500)}`);
    }

    logger.info("Dispatched NIH RePORTER ExPORTER refresh to Modal", {
      tokenId: token.id,
      triggerRunId: ctx.run.id,
    });

    const result = await wait.forToken<Record<string, unknown>>(token.id);
    if (!result.ok) {
      throw new Error(`NIH RePORTER refresh timed out (token ${token.id})`);
    }
    if (result.output.status === "error") {
      throw new Error(`NIH RePORTER refresh failed: ${JSON.stringify(result.output)}`);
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
