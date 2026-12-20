import { schedules, wait, logger } from "@trigger.dev/sdk";

/**
 * Control plane — ClinicalTrials.gov v2 full-corpus ingest (~617k studies, 9 Lance datasets).
 * Parked cron (Trigger free-plan 10-schedule cap). Restore cron to schedule weekly refresh.
 */
export const clinicalTrialsRefresh = schedules.task({
  id: "clinicaltrials-v2-refresh",
  // cron: { pattern: "0 4 * * 0", timezone: "UTC" },
  maxDuration: 14400,
  run: async (_payload, { ctx }) => {
    const token = await wait.createToken({
      timeout: "4h",
      tags: ["clinicaltrials", "modal-dispatch"],
    });

    const res = await fetch(requireEnv("MODAL_DISPATCHER_URL"), {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
        "Modal-Key": requireEnv("MODAL_KEY"),
        "Modal-Secret": requireEnv("MODAL_SECRET"),
      },
      body: JSON.stringify({
        app_name: "clinicaltrials-pipelines",
        function_name: "refresh_all",
        kwargs: {},
        trigger_callback_url: token.url,
      }),
    });

    if (!res.ok) {
      const body = await res.text();
      throw new Error(`dispatcher ${res.status}: ${body.slice(0, 500)}`);
    }

    logger.info("Dispatched ClinicalTrials.gov v2 refresh to Modal", {
      tokenId: token.id,
      triggerRunId: ctx.run.id,
    });

    const result = await wait.forToken<Record<string, unknown>>(token.id);
    if (!result.ok) {
      throw new Error(`ClinicalTrials.gov v2 refresh timed out (token ${token.id})`);
    }
    if (result.output.status === "error") {
      throw new Error(`ClinicalTrials.gov v2 refresh failed: ${JSON.stringify(result.output)}`);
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
