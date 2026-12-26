"""Two-level HQX Postgres operational registry and per-source execution ledger for SLED & DOT ingests.

Maintains:
  1. `ops.sled_sources`      — Master Source Registry & current health / silent-zero drift state
  2. `ops.sled_source_runs`  — Append-only per-source execution audit log linked to batch & Trigger runs
  3. R2 Lance v2.1 mirror    — `s3://data-sink/active/sled_agency_portals/`
"""

from __future__ import annotations

import datetime as dt
import os
from dataclasses import dataclass
from typing import Any

from core.name_norm import name_norm
from pipelines._shared.public_ingest_common import publish_duckdb_query_to_lance, safe_alert
from pipelines.sled_procurement.schemas import (
    PORTALS_BITMAP_COLS,
    PORTALS_BTREE_COLS,
    PORTALS_URI,
)

SLED_LEDGER_DDL = """
CREATE SCHEMA IF NOT EXISTS ops;

CREATE TABLE IF NOT EXISTS ops.sled_sources (
    source_uid              text PRIMARY KEY,
    adapter_family          text NOT NULL,
    tenant_slug             text NOT NULL,
    agency_name             text NOT NULL,
    normalized_agency_name  text,
    jurisdiction_level      text NOT NULL,
    authority_type          text NOT NULL,
    state                   text,
    county_fips             text,
    city                    text,
    portal_url              text NOT NULL,
    is_enabled              boolean NOT NULL DEFAULT true,
    cadence_hours           int NOT NULL DEFAULT 24,
    watermark_cursor        text,
    last_attempted_at       timestamptz,
    last_succeeded_at       timestamptz,
    last_batch_run_id       bigint,
    last_trigger_run_id     text,
    last_status             text,
    last_http_status        int,
    last_open_count         int DEFAULT 0,
    rolling_7d_open_avg     double precision DEFAULT 0,
    consecutive_failures    int NOT NULL DEFAULT 0,
    last_error              text,
    created_at              timestamptz NOT NULL DEFAULT now(),
    updated_at              timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_sled_sources_due
    ON ops.sled_sources (adapter_family, is_enabled, last_succeeded_at);
CREATE INDEX IF NOT EXISTS idx_sled_sources_status
    ON ops.sled_sources (last_status, consecutive_failures);

CREATE TABLE IF NOT EXISTS ops.sled_source_runs (
    id                      bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    batch_run_id            bigint,
    trigger_run_id          text,
    source_uid              text NOT NULL REFERENCES ops.sled_sources(source_uid),
    started_at              timestamptz NOT NULL,
    completed_at            timestamptz NOT NULL,
    duration_ms             int NOT NULL,
    status                  text NOT NULL,
    http_status             int,
    rows_fetched            int NOT NULL DEFAULT 0,
    rows_open               int NOT NULL DEFAULT 0,
    rows_new_delta          int NOT NULL DEFAULT 0,
    pay_items_rows          int NOT NULL DEFAULT 0,
    bidders_rows            int NOT NULL DEFAULT 0,
    watermark_before        text,
    watermark_after         text,
    error_detail            text
);

CREATE INDEX IF NOT EXISTS idx_sled_source_runs_source_time
    ON ops.sled_source_runs (source_uid, started_at DESC);
CREATE INDEX IF NOT EXISTS idx_sled_source_runs_batch
    ON ops.sled_source_runs (batch_run_id);

CREATE TABLE IF NOT EXISTS ops.sled_civicplus_probes (
    domain          text PRIMARY KEY,
    probed_at       timestamptz NOT NULL DEFAULT now(),
    http_status     int,
    is_civicplus    boolean NOT NULL DEFAULT false
);
"""


@dataclass
class SourceSpec:
    source_uid: str
    adapter_family: str
    tenant_slug: str
    agency_name: str
    normalized_agency_name: str | None
    jurisdiction_level: str
    authority_type: str
    state: str | None
    county_fips: str | None
    city: str | None
    portal_url: str
    is_enabled: bool = True
    cadence_hours: int = 24
    watermark_cursor: str | None = None


@dataclass
class SourceRunReceipt:
    source_uid: str
    started_at: dt.datetime
    completed_at: dt.datetime
    status: str  # 'ok' | 'empty_valid' | 'silent_zero_suspect' | 'blocked_waf' | 'throttled' | 'maintenance' | 'http_error' | 'parse_error'
    http_status: int | None = None
    rows_fetched: int = 0
    rows_open: int = 0
    rows_new_delta: int = 0
    pay_items_rows: int = 0
    bidders_rows: int = 0
    watermark_before: str | None = None
    watermark_after: str | None = None
    error_detail: str | None = None

    @property
    def duration_ms(self) -> int:
        return max(0, int((self.completed_at - self.started_at).total_seconds() * 1000))


def _dsn() -> str | None:
    return os.environ.get("HQX_DB_URL_POOLED") or os.environ.get("HQX_DB_URL")


def ensure_sled_ledgers() -> None:
    import psycopg

    dsn = _dsn()
    if not dsn:
        return
    with psycopg.connect(dsn) as conn, conn.cursor() as cur:
        cur.execute(SLED_LEDGER_DDL)
        conn.commit()


def load_probed_civicplus_domains() -> set[str]:
    """Return all `.gov` domains already fingerprinted for CivicPlus `/Bids.aspx`."""
    import psycopg

    dsn = _dsn()
    if not dsn:
        return set()
    ensure_sled_ledgers()
    with psycopg.connect(dsn) as conn, conn.cursor() as cur:
        cur.execute("SELECT domain FROM ops.sled_civicplus_probes")
        return {str(r[0]).lower() for r in cur.fetchall() if r[0]}


def record_civicplus_probes(probe_results: list[tuple[str, int | None, bool]]) -> int:
    """Persist CivicPlus domain-fingerprinting outcomes so non-CivicPlus `.gov` hosts are not re-probed."""
    import psycopg

    if not probe_results:
        return 0
    dsn = _dsn()
    if not dsn:
        return 0
    ensure_sled_ledgers()
    with psycopg.connect(dsn) as conn, conn.cursor() as cur:
        cur.executemany(
            """
            INSERT INTO ops.sled_civicplus_probes (domain, probed_at, http_status, is_civicplus)
            VALUES (%s, now(), %s, %s)
            ON CONFLICT (domain) DO UPDATE SET
                probed_at    = now(),
                http_status  = EXCLUDED.http_status,
                is_civicplus = EXCLUDED.is_civicplus
            """,
            probe_results,
        )
        conn.commit()
    return len(probe_results)


def upsert_sources(specs: list[SourceSpec]) -> int:
    """Idempotently register or refresh discovered/configured SLED & DOT sources in ops.sled_sources."""
    import psycopg

    if not specs:
        return 0
    dsn = _dsn()
    if not dsn:
        return 0
    ensure_sled_ledgers()
    rows = [
        (
            s.source_uid,
            s.adapter_family,
            s.tenant_slug,
            s.agency_name,
            s.normalized_agency_name,
            s.jurisdiction_level,
            s.authority_type,
            s.state,
            s.county_fips,
            s.city,
            s.portal_url,
            s.is_enabled,
            s.cadence_hours,
        )
        for s in specs
    ]
    with psycopg.connect(dsn) as conn, conn.cursor() as cur:
        cur.executemany(
            """
            INSERT INTO ops.sled_sources (
                source_uid, adapter_family, tenant_slug, agency_name, normalized_agency_name,
                jurisdiction_level, authority_type, state, county_fips, city, portal_url,
                is_enabled, cadence_hours, updated_at
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, now())
            ON CONFLICT (source_uid) DO UPDATE SET
                adapter_family = EXCLUDED.adapter_family,
                tenant_slug = EXCLUDED.tenant_slug,
                agency_name = EXCLUDED.agency_name,
                normalized_agency_name = COALESCE(EXCLUDED.normalized_agency_name, ops.sled_sources.normalized_agency_name),
                jurisdiction_level = EXCLUDED.jurisdiction_level,
                authority_type = EXCLUDED.authority_type,
                state = COALESCE(EXCLUDED.state, ops.sled_sources.state),
                county_fips = COALESCE(EXCLUDED.county_fips, ops.sled_sources.county_fips),
                city = COALESCE(EXCLUDED.city, ops.sled_sources.city),
                portal_url = EXCLUDED.portal_url,
                cadence_hours = EXCLUDED.cadence_hours,
                updated_at = now()
            """,
            rows,
        )
        conn.commit()
    return len(rows)


def load_enabled_sources(adapter_families: tuple[str, ...] | list[str] | None = None) -> list[SourceSpec]:
    """Load active sources from ops.sled_sources for the requested adapter families."""
    import psycopg

    dsn = _dsn()
    if not dsn:
        return []
    ensure_sled_ledgers()
    with psycopg.connect(dsn) as conn, conn.cursor() as cur:
        if adapter_families:
            cur.execute(
                """
                SELECT source_uid, adapter_family, tenant_slug, agency_name, normalized_agency_name,
                       jurisdiction_level, authority_type, state, county_fips, city, portal_url,
                       is_enabled, cadence_hours, watermark_cursor
                FROM ops.sled_sources
                WHERE is_enabled = true AND adapter_family = ANY(%s)
                ORDER BY source_uid
                """,
                (list(adapter_families),),
            )
        else:
            cur.execute(
                """
                SELECT source_uid, adapter_family, tenant_slug, agency_name, normalized_agency_name,
                       jurisdiction_level, authority_type, state, county_fips, city, portal_url,
                       is_enabled, cadence_hours, watermark_cursor
                FROM ops.sled_sources
                WHERE is_enabled = true
                ORDER BY source_uid
                """
            )
        return [SourceSpec(*row) for row in cur.fetchall()]


def record_source_receipts(
    receipts: list[SourceRunReceipt],
    *,
    batch_run_id: int | None = None,
    trigger_run_id: str | None = None,
) -> dict[str, int]:
    """Bulk-write per-source execution receipts to ops.sled_source_runs, evaluate 7-day rolling
    baselines for silent-zero DOM drift, and update ops.sled_sources live status."""
    import psycopg

    if not receipts:
        return {}
    dsn = _dsn()
    if not dsn:
        return {}
    ensure_sled_ledgers()

    uids = [r.source_uid for r in receipts]
    status_counts: dict[str, int] = {}
    silent_zero_alerts: list[str] = []

    with psycopg.connect(dsn) as conn, conn.cursor() as cur:
        cur.execute(
            """
            SELECT source_uid, COALESCE(rolling_7d_open_avg, 0.0), COALESCE(consecutive_failures, 0)
            FROM ops.sled_sources
            WHERE source_uid = ANY(%s)
            """,
            (uids,),
        )
        prior_map: dict[str, tuple[float, int]] = {row[0]: (float(row[1]), int(row[2])) for row in cur.fetchall()}

        run_rows: list[tuple[Any, ...]] = []
        update_rows: list[tuple[Any, ...]] = []

        for r in receipts:
            prev_avg, prev_fails = prior_map.get(r.source_uid, (0.0, 0))
            eff_status = r.status

            # Silent-zero DOM drift evaluation on HTTP 200 ok/empty responses
            if eff_status in ("ok", "empty_valid"):
                if prev_avg >= 10.0 and r.rows_open < (prev_avg * 0.30):
                    eff_status = "silent_zero_suspect"
                    silent_zero_alerts.append(
                        f"{r.source_uid}: open_bids={r.rows_open} vs 7d_avg={prev_avg:.1f}"
                    )
                elif r.rows_open == 0 and r.rows_fetched == 0:
                    eff_status = "empty_valid"
                else:
                    eff_status = "ok"

            is_ok = eff_status in ("ok", "empty_valid")
            new_avg = (
                r.rows_open
                if prev_avg <= 0.0 and is_ok
                else ((0.80 * prev_avg + 0.20 * r.rows_open) if is_ok else prev_avg)
            )
            new_fails = 0 if is_ok else (prev_fails + 1)
            err_trim = (r.error_detail or "")[:1500] or None

            status_counts[eff_status] = status_counts.get(eff_status, 0) + 1

            run_rows.append(
                (
                    batch_run_id,
                    trigger_run_id,
                    r.source_uid,
                    r.started_at,
                    r.completed_at,
                    r.duration_ms,
                    eff_status,
                    r.http_status,
                    r.rows_fetched,
                    r.rows_open,
                    r.rows_new_delta,
                    r.pay_items_rows,
                    r.bidders_rows,
                    r.watermark_before,
                    r.watermark_after,
                    err_trim,
                )
            )
            update_rows.append(
                (
                    r.completed_at,
                    r.completed_at if is_ok else None,
                    batch_run_id,
                    trigger_run_id,
                    eff_status,
                    r.http_status,
                    r.rows_open,
                    new_avg,
                    new_fails,
                    err_trim,
                    r.watermark_after if is_ok and r.watermark_after else r.watermark_before,
                    r.source_uid,
                )
            )

        cur.executemany(
            """
            INSERT INTO ops.sled_source_runs (
                batch_run_id, trigger_run_id, source_uid, started_at, completed_at,
                duration_ms, status, http_status, rows_fetched, rows_open, rows_new_delta,
                pay_items_rows, bidders_rows, watermark_before, watermark_after, error_detail
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """,
            run_rows,
        )
        cur.executemany(
            """
            UPDATE ops.sled_sources
            SET last_attempted_at    = %s,
                last_succeeded_at    = COALESCE(%s, last_succeeded_at),
                last_batch_run_id    = %s,
                last_trigger_run_id  = COALESCE(%s, last_trigger_run_id),
                last_status          = %s,
                last_http_status     = %s,
                last_open_count      = %s,
                rolling_7d_open_avg  = %s,
                consecutive_failures = %s,
                last_error           = %s,
                watermark_cursor     = COALESCE(%s, watermark_cursor),
                updated_at           = now()
            WHERE source_uid = %s
            """,
            update_rows,
        )
        conn.commit()

    if silent_zero_alerts:
        safe_alert(
            "[sled_procurement] Silent-zero drift suspected on "
            f"{len(silent_zero_alerts)} source(s): " + "; ".join(silent_zero_alerts[:8])
        )
    return status_counts


def mirror_sources_to_r2_lance(stage_root: str = "/tmp") -> tuple[int, list[str]]:
    """Materialize ops.sled_sources into s3://data-sink/active/sled_agency_portals/ Lance v2.1."""
    import duckdb
    import pyarrow as pa
    import psycopg

    dsn = _dsn()
    if not dsn:
        raise RuntimeError("HQX_DB_URL_POOLED is required to mirror ops.sled_sources to R2")
    ensure_sled_ledgers()

    with psycopg.connect(dsn) as conn, conn.cursor() as cur:
        cur.execute(
            """
            SELECT
                source_uid,
                adapter_family,
                tenant_slug,
                agency_name,
                jurisdiction_level,
                authority_type,
                state,
                county_fips,
                city,
                portal_url,
                is_enabled,
                last_attempted_at::text,
                last_succeeded_at::text,
                COALESCE(last_status, 'registered') AS last_status,
                COALESCE(last_open_count, 0)        AS last_open_count,
                COALESCE(rolling_7d_open_avg, 0.0)  AS rolling_7d_open_avg,
                updated_at::text                    AS verified_at
            FROM ops.sled_sources
            ORDER BY source_uid
            """
        )
        cols = [d.name for d in cur.description]
        fetched = cur.fetchall()

    pydict = {c: [r[i] for r in fetched] for i, c in enumerate(cols)}
    tbl = pa.Table.from_pydict(pydict)

    con = duckdb.connect(":memory:")
    con.register("raw_sources", tbl)
    sql = f"""
    SELECT
        CAST(source_uid AS VARCHAR)                         AS source_uid,
        CAST(adapter_family AS VARCHAR)                     AS adapter_family,
        CAST(tenant_slug AS VARCHAR)                        AS tenant_slug,
        CAST(agency_name AS VARCHAR)                        AS agency_name,
        {name_norm("agency_name")}                          AS normalized_agency_name,
        CAST(jurisdiction_level AS VARCHAR)                 AS jurisdiction_level,
        CAST(authority_type AS VARCHAR)                     AS authority_type,
        NULLIF(UPPER(TRIM(CAST(state AS VARCHAR))), '')     AS state,
        NULLIF(TRIM(CAST(county_fips AS VARCHAR)), '')      AS county_fips,
        NULLIF(TRIM(CAST(city AS VARCHAR)), '')             AS city,
        CAST(portal_url AS VARCHAR)                         AS portal_url,
        CAST(is_enabled AS BOOLEAN)                         AS is_enabled,
        TRY_CAST(last_attempted_at AS TIMESTAMPTZ)          AS last_attempted_at,
        TRY_CAST(last_succeeded_at AS TIMESTAMPTZ)          AS last_succeeded_at,
        CAST(last_status AS VARCHAR)                        AS last_status,
        CAST(last_open_count AS BIGINT)                     AS last_open_count,
        CAST(rolling_7d_open_avg AS DOUBLE)                 AS rolling_7d_open_avg,
        TRY_CAST(verified_at AS TIMESTAMPTZ)                AS verified_at
    FROM raw_sources
    """
    return publish_duckdb_query_to_lance(
        con,
        sql,
        PORTALS_URI,
        btree_cols=list(PORTALS_BTREE_COLS),
        bitmap_cols=list(PORTALS_BITMAP_COLS),
        stage_root=stage_root,
    )
