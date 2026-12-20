import { schedules, wait, logger } from "@trigger.dev/sdk";

/**
 * Control plane — SAM.gov Entity Registrations Public V2 monthly extract ingest.
 *
 * Syncs any new keyless SAM_PUBLIC_UTF-8_MONTHLY_V2_YYYYMMDD.ZIP from SAM's public
 * fileextractservices API into R2 landing/entity_registrations_raw_public-v2/ and
 * rebuilds s3://data-sink/active/entity_registrations/ on Modal.
 */
interface EntityCallback {
  status: "success" | "error";
  rows?: number;
  feed?: string;
  files?: number;
}

export const samEntityRegistrationsMonthly = schedules.task({
  id: "sam-entity-registrations-monthly",
  cron: { pattern: "0 13 8 * *", timezone: "UTC" },
  maxDuration: 7200,
  run: async (_payload, { ctx }) => {
    const token = await wait.createToken({
      timeout: "2h",
      tags: ["sam-entity-registrations", "modal-dispatch"],
    });

    const res = await fetch(requireEnv("MODAL_DISPATCHER_URL"), {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
        "Modal-Key": requireEnv("MODAL_KEY"),
        "Modal-Secret": requireEnv("MODAL_SECRET"),
      },
      body: JSON.stringify({
        app_name: "sam-gov-entity-pipelines",
        function_name: "run_backfill",
        kwargs: { sync_upstream: true },
        trigger_callback_url: token.url,
      }),
    });

    if (!res.ok) {
      const body = await res.text();
      throw new Error(`dispatcher ${res.status}: ${body.slice(0, 500)}`);
    }

    logger.info("Dispatched SAM entity registrations monthly → Modal", {
      tokenId: token.id,
      triggerRunId: ctx.run.id,
    });

    const result = await wait.forToken<EntityCallback>(token.id);
    if (!result.ok) {
      throw new Error(`SAM entity registrations timed out (token ${token.id})`);
    }
    if (result.output.status !== "success") {
      throw new Error(`SAM entity registrations failed: ${JSON.stringify(result.output)}`);
    }
    return result.output;
  },
});

function requireEnv(name: string): string {
  const value = process.env[name];
  if (!value) throw new Error(`Missing required env var: ${name}`);
  return value;
}
