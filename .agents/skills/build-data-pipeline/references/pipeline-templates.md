# Core-X Pipeline Code Templates

Minimal, copy-pasteable skeletons matching `ARCHITECTURE.md` for:
1. Domain Modal worker (`pipelines/<domain>/pipeline.py`) writing R2 Lance v2.1 + `BTREE`/`BITMAP` indices + `ops.<domain>_runs` ledger + Trigger waitpoint callback.
2. Trigger.dev v4 scheduled task (`src/trigger/<domain>_schedules.ts`) routing through `MODAL_DISPATCHER_URL`.

---

## 1. Modal Compute Worker (`pipelines/<domain>/pipeline.py`)

```python
from __future__ import annotations

import datetime as dt
import os
from typing import Any

import duckdb
import httpx
import lance
import modal
import psycopg
import pyarrow as pa

APP_NAME = "<domain>-pipelines"
app = modal.App(APP_NAME)

image = (
    modal.Image.debian_slim(python_version="3.12")
    .pip_install(
        "boto3>=1.35.0",
        "duckdb>=1.1.3",
        "httpx>=0.27.2",
        "psycopg[binary]>=3.2.0",
        "pyarrow>=18.0.0",
        "pylance>=0.20.0",
    )
)

SECRETS = [
    modal.Secret.from_name("r2-data-sink"),
    modal.Secret.from_name("hqx-postgres"),
]

TARGET_SCHEMA = pa.schema([
    pa.field("record_uid", pa.string(), nullable=False),
    pa.field("state", pa.string()),
    pa.field("event_date", pa.date32()),
    pa.field("ingested_at", pa.timestamp("us", tz="UTC")),
])


def _r2_storage_options() -> dict[str, str]:
    endpoint = os.environ.get("R2_ENDPOINT") or os.environ.get("R2_ENDPOINT_URL")
    if not endpoint and os.environ.get("R2_ACCOUNT_ID"):
        endpoint = f"https://{os.environ['R2_ACCOUNT_ID']}.r2.cloudflarestorage.com"
    return {
        "aws_endpoint": endpoint,
        "aws_access_key_id": os.environ["R2_ACCESS_KEY_ID"],
        "aws_secret_access_key": os.environ["R2_SECRET_ACCESS_KEY"],
        "aws_region": "auto",
    }


def _db_dsn() -> str:
    return os.environ.get("HQX_DB_URL_DIRECT") or os.environ["HQX_DB_URL_POOLED"]


def _ensure_ledger_and_start(job_name: str) -> int:
    with psycopg.connect(_db_dsn()) as conn, conn.cursor() as cur:
        cur.execute("""
            CREATE TABLE IF NOT EXISTS ops.<domain>_runs (
                id BIGSERIAL PRIMARY KEY,
                job_name TEXT NOT NULL,
                status TEXT NOT NULL,
                rows_written BIGINT,
                lance_version BIGINT,
                error_message TEXT,
                started_at TIMESTAMPTZ NOT NULL DEFAULT now(),
                completed_at TIMESTAMPTZ
            )
        """)
        cur.execute(
            "INSERT INTO ops.<domain>_runs (job_name, status) VALUES (%s, 'running') RETURNING id",
            (job_name,),
        )
        run_id = int(cur.fetchone()[0])
        conn.commit()
        return run_id


def _finish_ledger(run_id: int, status: str, rows: int | None, version: int | None, err: str | None) -> None:
    with psycopg.connect(_db_dsn()) as conn, conn.cursor() as cur:
        cur.execute(
            """
            UPDATE ops.<domain>_runs
               SET status = %s,
                   rows_written = %s,
                   lance_version = %s,
                   error_message = %s,
                   completed_at = now()
             WHERE id = %s
            """,
            (status, rows, version, err, run_id),
        )
        conn.commit()


def _notify_trigger(callback_url: str | None, payload: dict[str, Any]) -> None:
    if not callback_url:
        return
    with httpx.Client(timeout=20.0) as client:
        client.post(callback_url, json=payload)


@app.function(image=image, secrets=SECRETS, cpu=4.0, memory=16384, timeout=3600)
def ingest_main(trigger_callback_url: str | None = None) -> dict[str, Any]:
    run_id = _ensure_ledger_and_start("ingest_main")
    result: dict[str, Any] = {"run_id": run_id, "status": "failed"}
    try:
        # 1. Python I/O only -> write raw input to /tmp/raw.json (or .csv / .parquet)
        # 2. DuckDB 100% SQL transform & deduplication
        con = duckdb.connect()
        arrow_tbl = con.execute("""
            SELECT
                CAST(id AS VARCHAR) AS record_uid,
                upper(trim(state)) AS state,
                TRY_CAST(event_date AS DATE) AS event_date,
                current_timestamp AS ingested_at
            FROM read_json_auto('/tmp/raw.json')
            WHERE id IS NOT NULL
            QUALIFY row_number() OVER (PARTITION BY id ORDER BY event_date DESC NULLS LAST) = 1
        """).fetch_arrow_table().cast(TARGET_SCHEMA)

        uri = "s3://data-sink/active/<dataset_name>/"
        so = _r2_storage_options()
        ds = lance.write_dataset(
            arrow_tbl,
            uri,
            mode="overwrite",
            data_storage_version="2.1",
            storage_options=so,
        )
        ds.create_scalar_index("record_uid", "BTREE", replace=True)
        ds.create_scalar_index("state", "BITMAP", replace=True)

        # 3. Mandatory R2 read-back verification
        verify_ds = lance.dataset(uri, storage_options=so)
        rows = verify_ds.count_rows()
        ver = verify_ds.version
        assert rows == arrow_tbl.num_rows and rows > 0

        _finish_ledger(run_id, "success", rows, ver, None)
        result = {"run_id": run_id, "status": "success", "rows": rows, "lance_version": ver}
        return result
    except Exception as exc:
        _finish_ledger(run_id, "failed", None, None, str(exc)[:2000])
        result = {"run_id": run_id, "status": "failed", "error": str(exc)[:1000]}
        raise
    finally:
        _notify_trigger(trigger_callback_url, result)
```

---

## 2. Trigger.dev v4 Scheduled Task (`src/trigger/<domain>_schedules.ts`)

```typescript
import { schedules, wait } from "@trigger.dev/sdk";

function requireEnv(name: string): string {
  const val = process.env[name];
  if (!val) throw new Error(`Missing required env var: ${name}`);
  return val;
}

export const domainIngestSchedule = schedules.task({
  id: "<domain>-ingest-schedule",
  cron: "0 7 * * *", // UTC cadence
  run: async () => {
    const dispatcherUrl = requireEnv("MODAL_DISPATCHER_URL");
    const modalKey = requireEnv("MODAL_PROXY_KEY");
    const modalSecret = requireEnv("MODAL_PROXY_SECRET");

    const token = await wait.createToken({ timeout: "2h" });

    const resp = await fetch(dispatcherUrl, {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
        "Modal-Key": modalKey,
        "Modal-Secret": modalSecret,
      },
      body: JSON.stringify({
        app_name: "<domain>-pipelines",
        function_name: "ingest_main",
        kwargs: {},
        trigger_callback_url: token.url,
      }),
    });

    if (!resp.ok) {
      const body = await resp.text();
      throw new Error(`Dispatcher HTTP ${resp.status}: ${body}`);
    }

    const completion = await wait.forToken<Record<string, unknown>>(token);
    if (!completion.ok) {
      throw new Error(`Waitpoint timed out or failed: ${JSON.stringify(completion.error)}`);
    }
    if (completion.output?.status !== "success") {
      throw new Error(`Modal worker reported failure: ${JSON.stringify(completion.output)}`);
    }
    return completion.output;
  },
});
```
