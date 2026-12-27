#!/usr/bin/env python3
"""Zero-Opinion Empirical GovCon & SLED Niche-Economics Query Explorer.

Queries the three brand-neutral R2 Lance v2.1 empirical economics marts:
  - `fed_combo` -> `s3://data-sink/active/govcon_federal_combo_economics/` (`naics_code x psc_code`)
  - `fed_naics` -> `s3://data-sink/active/govcon_federal_naics_economics/` (`naics_code` 6-digit)
  - `sled`      -> `s3://data-sink/active/govcon_sled_niche_economics/`    (`slice_type x broad_sector x dimension_value`)

Design principles:
  - Zero subjective scores or hidden qualitative weights. Every filter is an explicit, transparent
    empirical threshold (BEA operating-surplus %, SUSB/ECEC loaded labor %, open-standalone dollar %,
    closed-vehicle lockout %, median offer count on $150K-$5M open competitions, CR4 top-4 winner %,
    FY24-26 new-entrant win %, statutory wage-floor %, or 1st-vs-2nd SLED bid spread %).
  - Caches Parquet snapshots in `/tmp/corex_niche_econ_cache/` keyed by pinned R2 Lance `version`
    so follow-up queries run in ~15 ms locally and auto-invalidate whenever R2 updates.

Examples:
  # 1. Inspect schemas of all 3 empirical tables
  doppler run -p core-x -c prd -- .venv/bin/python scripts/niche_economics_query.py --describe fed_naics

  # 2. Filter 6-digit federal NAICS niches by explicit objective thresholds
  doppler run -p core-x -c prd -- .venv/bin/python scripts/niche_economics_query.py \
      --table fed_naics \
      --min-gos-pct 18 \
      --max-loaded-labor-pct 55 \
      --exclude-trade-margin \
      --max-midmarket-p50-offers 2.5 \
      --min-midmarket-vol-m 50 \
      --min-open-standalone-pct 35 \
      --max-cr4-pct 35

  # 3. Surface empirical "mirages" (large headline volume that fails on margin, vehicle lockout, or crowding)
  doppler run -p core-x -c prd -- .venv/bin/python scripts/niche_economics_query.py --mirages

  # 4. Run arbitrary SQL across `fed_combo`, `fed_naics`, and `sled`
  doppler run -p core-x -c prd -- .venv/bin/python scripts/niche_economics_query.py \
      --sql "SELECT broad_sector, open_pipeline_imputed_total_usd, observed_bidders_p50, median_1st_vs_2nd_bid_spread_pct, benchmark_bea_gos_margin_pct FROM sled WHERE slice_type = 'sector_national' ORDER BY open_pipeline_imputed_total_usd DESC"
"""

from __future__ import annotations

import argparse
import json
import os
import time
from typing import Any

CACHE_DIR = "/tmp/corex_niche_econ_cache"
DATASETS = {
    "fed_combo": "s3://data-sink/active/govcon_federal_combo_economics/",
    "fed_naics": "s3://data-sink/active/govcon_federal_naics_economics/",
    "sled": "s3://data-sink/active/govcon_sled_niche_economics/",
}


def _r2_options() -> dict[str, str]:
    endpoint = os.environ.get("R2_ENDPOINT") or os.environ.get("R2_ENDPOINT_URL")
    if not endpoint and os.environ.get("R2_ACCOUNT_ID"):
        endpoint = f"https://{os.environ['R2_ACCOUNT_ID']}.r2.cloudflarestorage.com"
    if not endpoint:
        raise RuntimeError("Set R2_ENDPOINT / R2_ENDPOINT_URL (run under `doppler run -p core-x -c prd -- ...`)")
    return {
        "aws_access_key_id": os.environ["R2_ACCESS_KEY_ID"],
        "aws_secret_access_key": os.environ["R2_SECRET_ACCESS_KEY"],
        "aws_endpoint": endpoint,
        "aws_region": "auto",
    }


def _ensure_cached_views(con, *, tables_needed: tuple[str, ...], refresh_cache: bool = False) -> dict[str, int]:
    import lance
    import pyarrow.parquet as pq

    os.makedirs(CACHE_DIR, exist_ok=True)
    so = _r2_options()
    versions: dict[str, int] = {}

    for alias in tables_needed:
        uri = DATASETS[alias]
        ds = lance.dataset(uri, storage_options=so)
        ver = int(ds.version)
        versions[alias] = ver
        cache_file = os.path.join(CACHE_DIR, f"{alias}_v{ver}.parquet")
        if refresh_cache or not os.path.exists(cache_file):
            for fname in os.listdir(CACHE_DIR):
                if fname.startswith(f"{alias}_v") and fname.endswith(".parquet"):
                    try:
                        os.remove(os.path.join(CACHE_DIR, fname))
                    except OSError:
                        pass
            pq.write_table(ds.to_table(), cache_file)
        con.execute(f"CREATE OR REPLACE VIEW {alias} AS SELECT * FROM read_parquet('{cache_file}')")
    return versions


def _print_table(cols: list[str], rows: list[tuple[Any, ...]], *, as_json: bool = False) -> None:
    if as_json:
        payload = [dict(zip(cols, r)) for r in rows]
        print(json.dumps(payload, indent=2, default=str))
        return
    if not rows:
        print("(0 rows)")
        return
    str_rows = [["" if v is None else str(v) for v in r] for r in rows]
    widths = [max(len(c), *(len(sr[i]) for sr in str_rows)) for i, c in enumerate(cols)]
    widths = [min(w, 54) for w in widths]
    hdr = " | ".join(c[: widths[i]].ljust(widths[i]) for i, c in enumerate(cols))
    sep = "-+-".join("-" * w for w in widths)
    print(hdr)
    print(sep)
    for sr in str_rows:
        print(" | ".join(sr[i][: widths[i]].ljust(widths[i]) for i in range(len(cols))))


def _build_filtered_sql(args: argparse.Namespace) -> str:
    if args.table == "sled":
        wheres = [f"slice_type = '{args.sled_slice}'"]
        if args.min_gos_pct is not None:
            wheres.append(f"benchmark_bea_gos_margin_pct >= {args.min_gos_pct}")
        if args.max_midmarket_p50_offers is not None:
            wheres.append(f"observed_bidders_p50 <= {args.max_midmarket_p50_offers}")
        if args.min_1to2_offers_pct is not None:
            wheres.append(f"observed_1_to_2_bidders_pct >= {args.min_1to2_offers_pct}")
        where_sql = " AND ".join(wheres)
        return f"""
        SELECT
            broad_sector,
            dimension_value AS geo_or_jur,
            open_solicitations_count AS open_n,
            ROUND(open_pipeline_imputed_total_usd / 1e6, 1) AS open_vol_m,
            empirical_award_p50_usd AS award_p50,
            observed_bid_tab_competitions AS comp_n,
            observed_bidders_p50 AS bids_p50,
            observed_1_to_2_bidders_pct AS pct_1_2_bids,
            median_1st_vs_2nd_bid_spread_pct AS spread_1v2_pct,
            benchmark_bea_gos_margin_pct AS bea_gos_pct,
            packet_bid_bond_required_pct AS bid_bond_pct,
            packet_best_value_rfp_pct AS rfp_pct,
            federal_sam_not_in_sled_prospects AS sam_bridge_pool
        FROM sled
        WHERE {where_sql}
        ORDER BY open_pipeline_imputed_total_usd DESC
        LIMIT {int(args.limit)}
        """

    tbl = args.table
    wheres = ["n_midmarket_with_offers >= 15"]
    if args.exclude_trade_margin:
        wheres.append("NOT COALESCE(is_trade_margin_basis, false)")
    if args.min_gos_pct is not None:
        wheres.append(f"bea_gos_margin_pct >= {args.min_gos_pct}")
    if args.max_loaded_labor_pct is not None:
        wheres.append(f"COALESCE(susb_ecec_loaded_labor_pct, bea_emp_comp_pct, 0) <= {args.max_loaded_labor_pct}")
    if args.max_midmarket_p50_offers is not None:
        wheres.append(f"midmarket_offers_p50 <= {args.max_midmarket_p50_offers}")
    if args.min_1to2_offers_pct is not None:
        wheres.append(f"midmarket_1_to_2_offers_pct >= {args.min_1to2_offers_pct}")
    if args.min_midmarket_vol_m is not None:
        wheres.append(f"midmarket_150k_5m_open_obligated_usd >= {args.min_midmarket_vol_m * 1e6}")
    if args.min_open_standalone_pct is not None:
        wheres.append(f"open_standalone_dollar_pct >= {args.min_open_standalone_pct}")
    if args.max_vehicle_lockout_pct is not None:
        wheres.append(f"closed_vehicle_dollar_pct <= {args.max_vehicle_lockout_pct}")
    if args.max_cr4_pct is not None:
        wheres.append(f"COALESCE(cr4_top4_open_winner_dollar_pct, 0) <= {args.max_cr4_pct}")
    if args.max_wage_floor_pct is not None:
        wheres.append(f"COALESCE(any_statutory_wage_floor_dollar_pct, 0) <= {args.max_wage_floor_pct}")
    if args.min_new_entrant_pct is not None:
        wheres.append(f"COALESCE(fy24_26_new_entrant_open_award_pct, 0) >= {args.min_new_entrant_pct}")
    if args.min_far12_pct is not None:
        wheres.append(f"COALESCE(open_far12_commercial_pct, 0) >= {args.min_far12_pct}")
    if args.min_rfp_pct is not None:
        wheres.append(f"COALESCE(open_negotiated_rfp_pct, 0) >= {args.min_rfp_pct}")

    id_cols = (
        "naics_code, psc_code, LEFT(COALESCE(deliverable_summary, psc_name, naics_title), 46) AS niche_label"
        if tbl == "fed_combo"
        else "naics_code, LEFT(naics_title, 46) AS naics_title"
    )
    where_sql = " AND ".join(wheres)
    return f"""
    SELECT
        {id_cols},
        ROUND(committed_obligated_fy22_26_usd / 1e9, 2) AS tot_bn,
        open_standalone_dollar_pct AS open_pct,
        closed_vehicle_dollar_pct AS idv_lock_pct,
        ROUND(midmarket_150k_5m_open_obligated_usd / 1e6, 1) AS mid_open_m,
        midmarket_150k_5m_open_awards AS mid_n,
        midmarket_offers_p50 AS offers_p50,
        midmarket_1_to_2_offers_pct AS pct_1_2_off,
        ROUND(open_10k_plus_award_p50_usd, 0) AS p50_usd,
        bea_gos_margin_pct AS gos_pct,
        susb_ecec_loaded_labor_pct AS load_lab_pct,
        any_statutory_wage_floor_dollar_pct AS wage_flr_pct,
        cr4_top4_open_winner_dollar_pct AS cr4_pct,
        fy24_26_new_entrant_open_award_pct AS entrant_pct,
        active_sam_never_primed_registrants AS sam_unprimed
    FROM {tbl}
    WHERE {where_sql}
    ORDER BY midmarket_150k_5m_open_obligated_usd DESC
    LIMIT {int(args.limit)}
    """


def _mirages_sql() -> str:
    return """
    SELECT
        CASE
            WHEN closed_vehicle_dollar_pct >= 55.0 THEN '1_CLOSED_IDV_VEHICLE_LOCKOUT'
            WHEN COALESCE(bea_gos_margin_pct, 100) <= 10.0 OR COALESCE(susb_ecec_loaded_labor_pct, 0) >= 62.0 THEN '2_THIN_MARGIN_LABOR_PASSTHROUGH'
            WHEN midmarket_offers_p50 >= 5.0 OR midmarket_10_plus_offers_pct >= 20.0 THEN '3_HYPER_CROWDED_BID_SHOOTOUT'
            WHEN any_statutory_wage_floor_dollar_pct >= 55.0 AND open_sealed_bid_ifb_pct >= 25.0 THEN '4_WAGE_FLOOR_SEALED_BID_SQUEEZE'
            WHEN cr4_top4_open_winner_dollar_pct >= 65.0 THEN '5_OLIGOPOLY_PRIME_CAPTURE'
            WHEN open_micro_under_25k_award_pct >= 80.0 THEN '6_MICRO_TICKET_TREADMILL'
        END AS mirage_archetype,
        naics_code,
        LEFT(naics_title, 44) AS naics_title,
        ROUND(committed_obligated_fy22_26_usd / 1e9, 2) AS headline_bn,
        open_standalone_dollar_pct AS open_pct,
        closed_vehicle_dollar_pct AS idv_lock_pct,
        midmarket_offers_p50 AS offers_p50,
        midmarket_10_plus_offers_pct AS pct_10plus_off,
        bea_gos_margin_pct AS gos_pct,
        susb_ecec_loaded_labor_pct AS load_lab_pct,
        any_statutory_wage_floor_dollar_pct AS wage_flr_pct,
        cr4_top4_open_winner_dollar_pct AS cr4_pct,
        open_micro_under_25k_award_pct AS micro_25k_pct
    FROM fed_naics
    WHERE committed_obligated_fy22_26_usd >= 2000000000.0
      AND (
          closed_vehicle_dollar_pct >= 55.0
          OR COALESCE(bea_gos_margin_pct, 100) <= 10.0
          OR COALESCE(susb_ecec_loaded_labor_pct, 0) >= 62.0
          OR midmarket_offers_p50 >= 5.0
          OR midmarket_10_plus_offers_pct >= 20.0
          OR (any_statutory_wage_floor_dollar_pct >= 55.0 AND open_sealed_bid_ifb_pct >= 25.0)
          OR cr4_top4_open_winner_dollar_pct >= 65.0
          OR open_micro_under_25k_award_pct >= 80.0
      )
    ORDER BY committed_obligated_fy22_26_usd DESC
    LIMIT 40
    """


def main() -> None:
    ap = argparse.ArgumentParser(description="Zero-Opinion Empirical GovCon & SLED Niche-Economics Explorer")
    ap.add_argument("--table", choices=("fed_combo", "fed_naics", "sled"), default="fed_naics")
    ap.add_argument("--sled-slice", choices=("sector_national", "sector_x_jurisdiction", "sector_x_state"), default="sector_national")
    ap.add_argument("--describe", choices=("fed_combo", "fed_naics", "sled"), help="Show full column list for a table")
    ap.add_argument("--sql", type=str, help="Run custom DuckDB SQL across `fed_combo`, `fed_naics`, and `sled`")
    ap.add_argument("--mirages", action="store_true", help="Surface >=$2B federal industries classified by empirical mirage trap")
    ap.add_argument("--min-gos-pct", type=float)
    ap.add_argument("--max-loaded-labor-pct", type=float)
    ap.add_argument("--exclude-trade-margin", action="store_true", help="Exclude NAICS 42/44/45 where BEA Gross Output is trade margin")
    ap.add_argument("--max-midmarket-p50-offers", type=float)
    ap.add_argument("--min-1to2-offers-pct", type=float)
    ap.add_argument("--min-midmarket-vol-m", type=float)
    ap.add_argument("--min-open-standalone-pct", type=float)
    ap.add_argument("--max-vehicle-lockout-pct", type=float)
    ap.add_argument("--max-cr4-pct", type=float)
    ap.add_argument("--max-wage-floor-pct", type=float)
    ap.add_argument("--min-new-entrant-pct", type=float)
    ap.add_argument("--min-far12-pct", type=float)
    ap.add_argument("--min-rfp-pct", type=float)
    ap.add_argument("--limit", type=int, default=30)
    ap.add_argument("--json", action="store_true")
    ap.add_argument("--refresh-cache", action="store_true")
    args = ap.parse_args()

    import duckdb

    t0 = time.monotonic()
    con = duckdb.connect(":memory:")

    if args.describe:
        vers = _ensure_cached_views(con, tables_needed=(args.describe,), refresh_cache=args.refresh_cache)
        cur = con.execute(f"DESCRIBE {args.describe}")
        cols = [d[0] for d in cur.description]
        rows = cur.fetchall()
        print(f"# table={args.describe} | lance_v={vers[args.describe]} | cols={len(rows)}")
        _print_table(cols, rows, as_json=args.json)
        return

    if args.sql:
        needed = tuple(k for k in DATASETS if k in args.sql) or ("fed_combo", "fed_naics", "sled")
        vers = _ensure_cached_views(con, tables_needed=needed, refresh_cache=args.refresh_cache)
        sql_to_run = args.sql
    elif args.mirages:
        vers = _ensure_cached_views(con, tables_needed=("fed_naics",), refresh_cache=args.refresh_cache)
        sql_to_run = _mirages_sql()
    else:
        vers = _ensure_cached_views(con, tables_needed=(args.table,), refresh_cache=args.refresh_cache)
        sql_to_run = _build_filtered_sql(args)
        if not args.json:
            print("#Executed SQL:", " ".join(sql_to_run.split()))

    cur = con.execute(sql_to_run)
    cols = [d[0] for d in cur.description]
    rows = cur.fetchall()
    elapsed_ms = round((time.monotonic() - t0) * 1000.0, 1)
    if not args.json:
        print(f"# versions={vers} | elapsed_ms={elapsed_ms} | rows={len(rows)}")
    _print_table(cols, rows, as_json=args.json)


if __name__ == "__main__":
    main()
