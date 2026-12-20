"""Modal pipeline — USCG National Response Center (NRC) spill & emergency release reports.

Downloads annual FOIA Excel workbooks (CY20–CY26) from https://nrc.uscg.mil/FOIAFiles/
and materializes 5 Lance v2.1 datasets under s3://data-sink/active/:
  - nrc_spill_reports/       (CALLS ⟕ INCIDENT_COMMONS ⟕ INCIDENTS ⟕ INCIDENT_DETAILS ⟕ materials agg)
  - nrc_materials_involved/
  - nrc_mobile_incidents/
  - nrc_rail_incidents/
  - nrc_vessel_incidents/
"""

from __future__ import annotations

import os
import shutil
import tempfile

import modal

from core.name_norm import name_norm
from pipelines._shared.public_ingest_common import (
    ACTIVE_BASE,
    MODAL_SECRETS,
    build_ingest_image,
    download_to_file,
    ledger_finish,
    ledger_start,
    post_trigger_callback,
    publish_duckdb_query_to_lance,
    sql_ident,
    utc_watermark,
)

FEED = "nrc_spills"
LEDGER_TABLE = "nrc_spill_runs"
NRC_BASE = "https://nrc.uscg.mil/FOIAFiles"

app = modal.App("nrc-spills-pipelines", image=build_ingest_image(local_packages=("pipelines.nrc",)))


def _arrow_stringify(tbl, calendar_year: str):
    import pyarrow as pa

    cols = {}
    for field in tbl.schema:
        name = field.name.strip()
        col = tbl.column(field.name)
        cols[name] = col.cast(pa.string(), safe=False)
    cols["calendar_year"] = pa.array([calendar_year] * tbl.num_rows, type=pa.string())
    return pa.table(cols)


def _concat_sheet_tables(tables: list):
    import pyarrow as pa

    if not tables:
        return None
    if len(tables) == 1:
        return tables[0]
    return pa.concat_tables(tables, promote_options="default")


def _select_coalesce_cols(present: set[str], target_alias: str, cols_to_skip: set[str], prefix: str = "") -> list[str]:
    out = []
    for col in sorted(present):
        if col in cols_to_skip:
            continue
        expr = f"{target_alias}.{sql_ident(col)}"
        if prefix:
            out.append(f"{expr} AS {sql_ident(prefix + col)}")
        else:
            out.append(f"{expr} AS {sql_ident(col)}")
    return out


@app.function(
    secrets=MODAL_SECRETS,
    cpu=4,
    memory=16384,
    ephemeral_disk=524288,
    timeout=2700,
    retries=0,
)
def ingest_nrc_spills(
    start_cy: int = 20,
    end_cy: int = 26,
    trigger_callback_url: str | None = None,
) -> dict:
    import duckdb
    import fastexcel

    sheets_want = [
        "CALLS",
        "INCIDENT_COMMONS",
        "INCIDENT_DETAILS",
        "INCIDENTS",
        "MATERIAL_INVOLVED",
        "MOBILE_DETAILS",
        "TRAINS_DETAIL",
        "VESSELS_DETAIL",
    ]
    stage = tempfile.mkdtemp(prefix="nrc_spills_")
    run_ids: dict[str, int | None] = {}
    results: dict[str, int] = {}
    wm = utc_watermark()
    status = "error"
    err_msg: str | None = None

    try:
        sheet_buckets: dict[str, list] = {s: [] for s in sheets_want}
        loaded_years: list[str] = []

        for yy in range(start_cy, end_cy + 1):
            cy_str = f"20{yy:02d}"
            url = f"{NRC_BASE}/CY{yy:02d}.xlsx"
            dest = os.path.join(stage, f"CY{yy:02d}.xlsx")
            nbytes = download_to_file(url, dest, timeout=(20, 300), retries=3, allow_404=True)
            if nbytes is None:
                print(f"[nrc] CY{yy:02d}.xlsx not published (404); skipping", flush=True)
                continue
            print(f"[nrc] downloaded CY{yy:02d}.xlsx ({nbytes / 1e6:.1f} MB)", flush=True)
            wb = fastexcel.read_excel(dest)
            available = {s.upper(): s for s in wb.sheet_names}
            for sname in sheets_want:
                actual = available.get(sname)
                if not actual:
                    continue
                try:
                    tbl = wb.load_sheet(actual, dtypes="string").to_arrow()
                except Exception:  # noqa: BLE001 — fallback if fastexcel dtype override rejects mixed cells
                    tbl = wb.load_sheet(actual).to_arrow()
                if tbl.num_rows > 0:
                    sheet_buckets[sname].append(_arrow_stringify(tbl, cy_str))
                    print(f"  [nrc] CY{yy:02d} {sname}: {tbl.num_rows:,} rows", flush=True)
            loaded_years.append(cy_str)
            try:
                os.unlink(dest)
            except OSError:
                pass

        if not loaded_years:
            raise RuntimeError("No NRC FOIA workbooks downloaded")
        wm = f"CY{loaded_years[0][-2:]}-CY{loaded_years[-1][-2:]}_{wm}"

        con = duckdb.connect(":memory:")
        con.execute("PRAGMA threads=4;")
        con.execute(f"PRAGMA temp_directory='{os.path.join(stage, 'spill')}';")
        os.makedirs(os.path.join(stage, "spill"), exist_ok=True)

        registered: dict[str, set[str]] = {}
        for sname in sheets_want:
            merged = _concat_sheet_tables(sheet_buckets[sname])
            if merged is None:
                continue
            con.register(sname.lower(), merged)
            registered[sname] = set(merged.schema.names)
            print(f"[nrc] merged {sname}: {merged.num_rows:,} rows × {len(merged.schema.names)} cols", flush=True)

        # 1. Unified nrc_spill_reports (1 row per SEQNOS)
        ds_name = "nrc_spill_reports"
        uri = ACTIVE_BASE + ds_name + "/"
        rid = ledger_start(LEDGER_TABLE, FEED, ds_name, uri)
        run_ids[ds_name] = rid
        try:
            seen_cols: set[str] = set()
            select_parts: list[str] = []

            calls_cols = registered["CALLS"]
            for col in sorted(calls_cols):
                select_parts.append(f"c.{sql_ident(col)} AS {sql_ident(col)}")
                seen_cols.add(col)

            norm_co = name_norm("c.RESPONSIBLE_COMPANY") if "RESPONSIBLE_COMPANY" in calls_cols else "NULL"
            select_parts.append(f"{norm_co} AS normalized_company_name")
            seen_cols.add("normalized_company_name")

            joins = ["FROM calls c"]
            if "INCIDENT_COMMONS" in registered:
                ic_cols = registered["INCIDENT_COMMONS"] - seen_cols - {"SEQNOS", "calendar_year"}
                select_parts.extend(_select_coalesce_cols(ic_cols, "ic", set()))
                seen_cols.update(ic_cols)
                joins.append("LEFT JOIN (SELECT * FROM incident_commons QUALIFY row_number() OVER (PARTITION BY SEQNOS) = 1) ic ON c.SEQNOS = ic.SEQNOS")

            if "INCIDENTS" in registered:
                inc_cols = registered["INCIDENTS"] - seen_cols - {"SEQNOS", "calendar_year"}
                select_parts.extend(_select_coalesce_cols(inc_cols, "inc", set()))
                seen_cols.update(inc_cols)
                joins.append("LEFT JOIN (SELECT * FROM incidents QUALIFY row_number() OVER (PARTITION BY SEQNOS) = 1) inc ON c.SEQNOS = inc.SEQNOS")

            if "INCIDENT_DETAILS" in registered:
                det_cols = registered["INCIDENT_DETAILS"] - seen_cols - {"SEQNOS", "calendar_year"}
                select_parts.extend(_select_coalesce_cols(det_cols, "det", set()))
                seen_cols.update(det_cols)
                joins.append("LEFT JOIN (SELECT * FROM incident_details QUALIFY row_number() OVER (PARTITION BY SEQNOS) = 1) det ON c.SEQNOS = det.SEQNOS")

            if "MATERIAL_INVOLVED" in registered:
                select_parts.extend(
                    [
                        "mat.materials_spilled",
                        "mat.material_cas_numbers",
                        "mat.material_count",
                        "mat.reached_water",
                    ]
                )
                joins.append(
                    """
                    LEFT JOIN (
                        SELECT
                            SEQNOS,
                            string_agg(NULLIF(TRIM(NAME_OF_MATERIAL), ''), '; ') AS materials_spilled,
                            string_agg(DISTINCT NULLIF(TRIM(CAS_NUMBER), ''), '; ') AS material_cas_numbers,
                            CAST(count(*) AS VARCHAR) AS material_count,
                            max(UPPER(TRIM(IF_REACHED_WATER))) AS reached_water
                        FROM material_involved
                        GROUP BY SEQNOS
                    ) mat ON c.SEQNOS = mat.SEQNOS
                    """
                )

            sql = f"SELECT {', '.join(select_parts)} {' '.join(joins)}"
            n_rows, idxs = publish_duckdb_query_to_lance(
                con,
                sql,
                uri,
                btree_cols=["SEQNOS", "normalized_company_name", "INCIDENT_DATE_TIME", "RESPONSIBLE_ZIP"],
                bitmap_cols=["calendar_year", "RESPONSIBLE_STATE", "TYPE_OF_INCIDENT"],
                stage_root=stage,
            )
            results[ds_name] = n_rows
            ledger_finish(LEDGER_TABLE, rid, feed=FEED, dataset=ds_name, dataset_uri=uri, status="success", rows_written=n_rows, indices_built=idxs, watermark=wm)
        except Exception as exc:
            ledger_finish(LEDGER_TABLE, rid, feed=FEED, dataset=ds_name, dataset_uri=uri, status="error", rows_written=0, indices_built=[], watermark=wm, error=f"{type(exc).__name__}: {exc}")
            raise

        # 2–5. Detail tables
        detail_specs = [
            ("nrc_materials_involved", "MATERIAL_INVOLVED", ["SEQNOS", "CAS_NUMBER", "UN_NUMBER", "NAME_OF_MATERIAL"], ["calendar_year", "IF_REACHED_WATER"]),
            ("nrc_mobile_incidents", "MOBILE_DETAILS", ["SEQNOS"], ["calendar_year", "HAZMAT_CARRIER"]),
            ("nrc_rail_incidents", "TRAINS_DETAIL", ["SEQNOS", "RAILROAD_NAME"], ["calendar_year"]),
            ("nrc_vessel_incidents", "VESSELS_DETAIL", ["SEQNOS", "VESSEL_NAME"], ["calendar_year"]),
        ]
        for ds_name, sheet_key, btree, bitmap in detail_specs:
            if sheet_key not in registered:
                continue
            uri = ACTIVE_BASE + ds_name + "/"
            rid = ledger_start(LEDGER_TABLE, FEED, ds_name, uri)
            try:
                n_rows, idxs = publish_duckdb_query_to_lance(
                    con,
                    f"SELECT * FROM {sheet_key.lower()}",
                    uri,
                    btree_cols=btree,
                    bitmap_cols=bitmap,
                    stage_root=stage,
                )
                results[ds_name] = n_rows
                ledger_finish(LEDGER_TABLE, rid, feed=FEED, dataset=ds_name, dataset_uri=uri, status="success", rows_written=n_rows, indices_built=idxs, watermark=wm)
            except Exception as exc:
                ledger_finish(LEDGER_TABLE, rid, feed=FEED, dataset=ds_name, dataset_uri=uri, status="error", rows_written=0, indices_built=[], watermark=wm, error=f"{type(exc).__name__}: {exc}")
                raise

        status = "success"
        return {"status": "success", "feed": FEED, "watermark": wm, "datasets": results}
    except Exception as exc:
        err_msg = f"{type(exc).__name__}: {exc}"
        raise
    finally:
        shutil.rmtree(stage, ignore_errors=True)
        post_trigger_callback(
            trigger_callback_url,
            {"status": status, "feed": FEED, "rows": sum(results.values()), "error": err_msg},
        )
