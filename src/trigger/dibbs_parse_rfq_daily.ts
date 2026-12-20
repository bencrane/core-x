import { schedules, wait, logger } from "@trigger.dev/sdk";

/**
 * Control plane — DIBBS RFQ PDF parser safety-net schedule.
 *
 * `capture_rfq_daily` (16:00 UTC) chain-spawns `dibbs-pdf-parser::backfill_all_days`
 * on success, and this 16:45 UTC schedule catches any missed days or re-publishes
 * Lance datasets if the chain-spawn was skipped or failed transiently.
 */
interface ParseCallback {
  status: "success" | "error";
  feed: string;
  rows?: number;
  days_parsed?: number;
  days_failed?: number;
}

export const dibbsParseRfqDaily = schedules.task({
  id: "dibbs-parse-rfq-daily",
  cron: { pattern: "45 16 * * *", timezone: "UTC" },
  maxDuration: 3900,
  run: async (_payload, { ctx }) => {
    const token = await wait.createToken({
      timeout: "4h",
      tags: ["dibbs-rfq-parsed", "modal-dispatch"],
    });

    const res = await fetch(requireEnv("MODAL_DISPATCHER_URL"), {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
        "Modal-Key": requireEnv("MODAL_KEY"),
        "Modal-Secret": requireEnv("MODAL_SECRET"),
      },
      body: JSON.stringify({
        app_name: "dibbs-pdf-parser",
        function_name: "backfill_all_days",
        kwargs: { publish_lance: true },
        trigger_callback_url: token.url,
      }),
    });

    if (!res.ok) {
      const body = await res.text();
      throw new Error(`dispatcher ${res.status}: ${body.slice(0, 500)}`);
    }

    logger.info("Dispatched DIBBS RFQ PDF parser to Modal; suspending on waitpoint", {
      tokenId: token.id,
      triggerRunId: ctx.run.id,
    });

    const result = await wait.forToken<ParseCallback>(token.id);
    if (!result.ok) {
      throw new Error(`DIBBS PDF parser timed out before Modal callback (token ${token.id})`);
    }
    if (result.output.status !== "success") {
      throw new Error(`DIBBS PDF parser failed in Modal: ${JSON.stringify(result.output)}`);
    }

    logger.info("DIBBS PDF parser complete", { ...result.output });
    return result.output;
  },
});

function requireEnv(name: string): string {
  const value = process.env[name];
  if (!value) throw new Error(`Missing required env var: ${name}`);
  return value;
}
