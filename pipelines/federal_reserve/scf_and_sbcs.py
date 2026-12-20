"""Modal pipeline — Federal Reserve Survey of Consumer Finances (SCF) summary extract
(2010–2025 triennial waves) and Small Business Credit Survey (SBCS) appendix tables
(2024–2025 employer, nonemployer, and trend workbooks).

Publishes 2 Gen-3 Lance v2.1 datasets under ``s3://data-sink/active/``:
  - fed_scf_summary_extract/
  - fed_sbcs_survey_tables/
"""

from __future__ import annotations

import os
import shutil
import tempfile
import zipfile

import modal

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

FEED = "fed_surveys"
LEDGER_TABLE = "fed_survey_runs"
SCF_BASE = "https://www.federalreserve.gov/econres/files"
SCF_YEARS = (2010, 2013, 2016, 2019, 2022, 2025)

SBCS_WORKBOOKS = [
    ("2025", "employer", "https://www.fedsmallbusiness.org/-/media/project/clevelandfedtenant/fsbsite/reports/2026/sbcs-employer-firms-appendix-2025.xlsx"),
    ("2025", "nonemployer", "https://www.fedsmallbusiness.org/-/media/project/clevelandfedtenant/fsbsite/reports/2026/2026-nonemployer-firms/sbcs-nonemployer-firms-appendix-2025.xlsx"),
    ("2025", "nonemployer_trends", "https://www.fedsmallbusiness.org/-/media/project/clevelandfedtenant/fsbsite/reports/2026/2026-nonemployer-firms/sbcs-nonemployer-firms-trends-over-time-2025.xlsx"),
    ("2024", "employer", "https://www.fedsmallbusiness.org/-/media/project/clevelandfedtenant/fsbsite/reports/2025/sbcs-employer-firms-appendix-2024.xlsx"),
    ("2024", "nonemployer", "https://www.fedsmallbusiness.org/-/media/project/clevelandfedtenant/fsbsite/reports/2025/sbcs-nonemployer-firms-appendix-2024.xlsx"),
]

app = modal.App("fed-surveys-pipelines", image=build_ingest_image(local_packages=("pipelines.federal_reserve",)))


@app.function(
    secrets=MODAL_SECRETS,
    cpu=4,
    memory=16384,
    ephemeral_disk=524288,
    timeout=1800,
    retries=0,
)
def ingest_fed_scf(trigger_callback_url: str | None = None) -> dict:
    import duckdb

    ds_name = "fed_scf_summary_extract"
    uri = ACTIVE_BASE + ds_name + "/"
    rid = ledger_start(LEDGER_TABLE, FEED, ds_name, uri)
    stage = tempfile.mkdtemp(prefix="fed_scf_")
    wm = f"2010-2025_{utc_watermark()}"
    status = "error"
    err_msg: str | None = None
    rows = 0

    try:
        con = duckdb.connect(":memory:")
        con.execute("PRAGMA threads=4;")
        os.makedirs(os.path.join(stage, "spill"), exist_ok=True)
        con.execute(f"PRAGMA temp_directory='{os.path.join(stage, 'spill')}';")

        wave_sqls: list[str] = []
        for yr in SCF_YEARS:
            zp = os.path.join(stage, f"scfp{yr}excel.zip")
            download_to_file(f"{SCF_BASE}/scfp{yr}excel.zip", zp, timeout=(20, 180), retries=4)
            with zipfile.ZipFile(zp) as zf:
                members = [m for m in zf.namelist() if m.lower().endswith(".csv")]
                if not members:
                    raise RuntimeError(f"No CSV member inside scfp{yr}excel.zip")
                csv_path = os.path.join(stage, f"SCFP{yr}.csv")
                with zf.open(members[0]) as src, open(csv_path, "wb") as dst:
                    shutil.copyfileobj(src, dst, length=2 * 1024 * 1024)
            os.unlink(zp)
            tbl = f"r_scf_{yr}"
            con.execute(
                f"""
                CREATE OR REPLACE TEMP TABLE {tbl} AS
                SELECT '{yr}' AS survey_year, *
                FROM read_csv('{csv_path}', all_varchar=true, header=true, normalize_names=true, sample_size=-1)
                """
            )
            n_w = con.execute(f"SELECT count(*) FROM {tbl}").fetchone()[0]
            print(f"[fed_scf] {yr}: {n_w:,} implicate rows", flush=True)
            wave_sqls.append(f"SELECT * FROM {tbl}")

        con.execute("CREATE OR REPLACE TEMP TABLE scf_all AS " + " UNION ALL BY NAME ".join(wave_sqls))
        all_cols = [r[0] for r in con.execute("DESCRIBE scf_all").fetchall()]

        def c(name: str) -> str:
            return f"NULLIF(TRIM(CAST({sql_ident(name)} AS VARCHAR)), '')" if name in all_cols else "NULL::VARCHAR"

        promoted = {
            "survey_year", "yy1", "y1", "wgt", "age", "agecl", "networth",
            "bus", "actbus", "nonactbus", "hbus", "kgbus", "bussefarminc",
            "income", "asset", "debt", "liq", "fin", "nfin", "indcat", "occat1", "occat2",
        }
        rest = ", ".join(
            f"NULLIF(TRIM(CAST({sql_ident(col)} AS VARCHAR)), '') AS {sql_ident(col)}"
            for col in all_cols
            if col not in promoted
        )
        sql = f"""
            SELECT
                {c('survey_year')} AS survey_year,
                {c('yy1')} AS household_id,
                {c('y1')} AS implicate_id,
                {c('wgt')} AS wgt,
                {c('age')} AS age,
                {c('agecl')} AS agecl,
                {c('networth')} AS networth,
                {c('bus')} AS bus,
                {c('actbus')} AS actbus,
                {c('nonactbus')} AS nonactbus,
                {c('hbus')} AS hbus,
                {c('kgbus')} AS kgbus,
                {c('bussefarminc')} AS bussefarminc,
                {c('income')} AS income,
                {c('asset')} AS asset,
                {c('debt')} AS debt,
                {c('liq')} AS liq,
                {c('fin')} AS fin,
                {c('nfin')} AS nfin,
                {c('indcat')} AS indcat,
                {c('occat1')} AS occat1,
                {c('occat2')} AS occat2,
                CASE
                    WHEN TRY_CAST({c('networth')} AS DOUBLE) > 0
                    THEN CAST(ROUND(TRY_CAST(COALESCE({c('bus')}, '0') AS DOUBLE) / TRY_CAST({c('networth')} AS DOUBLE), 6) AS VARCHAR)
                END AS bus_share_of_networth,
                {rest}
            FROM scf_all
        """
        rows, idxs = publish_duckdb_query_to_lance(
            con,
            sql,
            uri,
            btree_cols=["household_id", "age"],
            bitmap_cols=["survey_year", "agecl", "hbus"],
            stage_root=stage,
        )
        ledger_finish(
            LEDGER_TABLE, rid, feed=FEED, dataset=ds_name, dataset_uri=uri,
            status="success", rows_written=rows, indices_built=idxs, watermark=wm,
        )
        status = "success"
        return {"status": "success", "dataset": ds_name, "rows": rows, "watermark": wm}
    except Exception as exc:
        err_msg = f"{type(exc).__name__}: {exc}"
        ledger_finish(
            LEDGER_TABLE, rid, feed=FEED, dataset=ds_name, dataset_uri=uri,
            status="error", rows_written=0, indices_built=[], watermark=wm, error=err_msg,
        )
        raise
    finally:
        shutil.rmtree(stage, ignore_errors=True)
        post_trigger_callback(trigger_callback_url, {"status": status, "feed": ds_name, "rows": rows, "error": err_msg})


@app.function(
    secrets=MODAL_SECRETS,
    cpu=4,
    memory=16384,
    ephemeral_disk=524288,
    timeout=1800,
    retries=0,
)
def ingest_fed_sbcs(trigger_callback_url: str | None = None) -> dict:
    import duckdb
    import fastexcel
    import pyarrow as pa

    ds_name = "fed_sbcs_survey_tables"
    uri = ACTIVE_BASE + ds_name + "/"
    rid = ledger_start(LEDGER_TABLE, FEED, ds_name, uri)
    stage = tempfile.mkdtemp(prefix="fed_sbcs_")
    wm = f"2024-2025_{utc_watermark()}"
    status = "error"
    err_msg: str | None = None
    rows = 0

    try:
        records: list[dict[str, str | None]] = []
        seq = 0
        for survey_year, firm_universe, url in SBCS_WORKBOOKS:
            wb_name = os.path.basename(url)
            xp = os.path.join(stage, wb_name)
            try:
                download_to_file(url, xp, timeout=(20, 120), retries=3)
            except Exception as exc:  # noqa: BLE001
                print(f"WARN [fed_sbcs] {wb_name} skipped: {exc}", flush=True)
                continue
            wb = fastexcel.read_excel(xp)
            wb_rows = 0
            for sname in wb.sheet_names:
                sl = sname.strip().lower()
                if sl in ("intro", "contents", "table of contents", "notes", "readme"):
                    continue
                raw = wb.load_sheet(sname, header_row=None).to_arrow()
                if raw.num_rows < 2:
                    continue
                py_rows = [[None if v is None else str(v).strip() for v in r.values()] for r in raw.to_pylist()]

                # Detect header row within top 10 rows
                hdr_idx = None
                for i, vals in enumerate(py_rows[:10]):
                    joined = " ".join(v for v in vals if v).lower()
                    non_empty = sum(1 for v in vals if v)
                    if "survey question" in joined or ("question" in joined and non_empty >= 3):
                        hdr_idx = i
                        break
                if hdr_idx is None:
                    for i, vals in enumerate(py_rows[:10]):
                        if sum(1 for v in vals if v) >= 3:
                            hdr_idx = i
                            break
                if hdr_idx is None:
                    continue

                headers = [v or f"col_{idx}" for idx, v in enumerate(py_rows[hdr_idx])]
                hl = [h.lower() for h in headers]

                # Locate question & response columns
                q_idx = next((i for i, h in enumerate(hl) if "question" in h and "sample" not in h and "size" not in h), None)
                r_idx = next((i for i, h in enumerate(hl) if "response" in h or "option" in h), None)
                ss_idx = next((i for i, h in enumerate(hl) if "sample size" in h), None)
                ci_idx = next((i for i, h in enumerate(hl) if "confidence" in h), None)
                pct_idx = next((i for i, h in enumerate(hl) if h == "percent" or "percent" in h), None)

                cut_dim = headers[0] if headers else sname
                seg_idx = 0 if q_idx != 0 else None

                # Multi-year trend sheets vs standard 6-col appendix sheets
                if pct_idx is not None and len(headers) <= 8:
                    for vals in py_rows[hdr_idx + 1 :]:
                        def _g(idx: int | None, vals=vals) -> str | None:
                            if idx is None or idx >= len(vals):
                                return None
                            v = vals[idx]
                            return v if v != "" else None

                        q_val = _g(q_idx)
                        val_raw = _g(pct_idx)
                        if not q_val and not val_raw:
                            continue
                        seq += 1
                        wb_rows += 1
                        records.append({
                            "row_uid": f"{survey_year}:{firm_universe}:{seq}",
                            "survey_year": survey_year,
                            "firm_universe": firm_universe,
                            "source_workbook": wb_name,
                            "source_sheet": sname,
                            "cut_dimension": cut_dim,
                            "cut_segment": _g(seg_idx),
                            "survey_question": q_val,
                            "response_option": _g(r_idx),
                            "metric_name": headers[pct_idx],
                            "value_raw": val_raw,
                            "sample_size": _g(ss_idx),
                            "confidence_interval": _g(ci_idx),
                        })
                else:
                    # Wide/trend sheet: unpivot every value column beyond the leading identifier columns
                    id_idxs = {i for i in (seg_idx, q_idx, r_idx, ss_idx, ci_idx) if i is not None}
                    for vals in py_rows[hdr_idx + 1 :]:
                        def _g(idx: int | None, vals=vals) -> str | None:
                            if idx is None or idx >= len(vals):
                                return None
                            v = vals[idx]
                            return v if v != "" else None

                        q_val = _g(q_idx)
                        r_val = _g(r_idx)
                        if not q_val and not r_val:
                            continue
                        for ci, hdr in enumerate(headers):
                            if ci in id_idxs:
                                continue
                            val_raw = _g(ci)
                            if val_raw is None:
                                continue
                            seq += 1
                            wb_rows += 1
                            records.append({
                                "row_uid": f"{survey_year}:{firm_universe}:{seq}",
                                "survey_year": survey_year,
                                "firm_universe": firm_universe,
                                "source_workbook": wb_name,
                                "source_sheet": sname,
                                "cut_dimension": cut_dim,
                                "cut_segment": _g(seg_idx),
                                "survey_question": q_val,
                                "response_option": r_val,
                                "metric_name": hdr,
                                "value_raw": val_raw,
                                "sample_size": _g(ss_idx),
                                "confidence_interval": _g(ci_idx),
                            })
            print(f"[fed_sbcs] {wb_name}: {wb_rows:,} normalized rows", flush=True)
            os.unlink(xp)

        if not records:
            raise RuntimeError("No SBCS survey rows extracted")

        cols_out = {k: pa.array([r[k] for r in records], type=pa.string()) for k in records[0]}
        tbl = pa.table(cols_out)
        con = duckdb.connect(":memory:")
        con.register("sbcs_tbl", tbl)
        rows, idxs = publish_duckdb_query_to_lance(
            con,
            "SELECT * FROM sbcs_tbl",
            uri,
            btree_cols=["row_uid", "survey_question"],
            bitmap_cols=["survey_year", "firm_universe", "source_sheet"],
            stage_root=stage,
        )
        ledger_finish(
            LEDGER_TABLE, rid, feed=FEED, dataset=ds_name, dataset_uri=uri,
            status="success", rows_written=rows, indices_built=idxs, watermark=wm,
        )
        status = "success"
        return {"status": "success", "dataset": ds_name, "rows": rows, "watermark": wm}
    except Exception as exc:
        err_msg = f"{type(exc).__name__}: {exc}"
        ledger_finish(
            LEDGER_TABLE, rid, feed=FEED, dataset=ds_name, dataset_uri=uri,
            status="error", rows_written=0, indices_built=[], watermark=wm, error=err_msg,
        )
        raise
    finally:
        shutil.rmtree(stage, ignore_errors=True)
        post_trigger_callback(trigger_callback_url, {"status": status, "feed": ds_name, "rows": rows, "error": err_msg})
