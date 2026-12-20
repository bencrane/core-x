"""HUD Multifamily Mortgages, Assisted Properties, LIHTC, REAC Inspections & CDFI Opportunity Zones.

Modal app: ``hud-cre-pipelines`` (ledger: ``ops.hud_cre_runs``).
Outputs (Gen-3 Lance v2.1 on Cloudflare R2):
  - ``s3://data-sink/active/hud_insured_multifamily_mortgages/``
  - ``s3://data-sink/active/hud_assisted_multifamily_properties/``
  - ``s3://data-sink/active/hud_lihtc_projects/``
  - ``s3://data-sink/active/hud_reac_inspection_scores/``
  - ``s3://data-sink/active/cdfi_opportunity_zones/``
"""

from __future__ import annotations

import json
import os
import re
import shutil
import tempfile
import zipfile

import modal

from pipelines._shared.public_ingest_common import (
    ACTIVE_BASE,
    BROWSER_UA,
    MODAL_SECRETS,
    build_ingest_image,
    download_to_file,
    fetch_arcgis_layer_jsonl,
    ledger_finish,
    ledger_start,
    post_trigger_callback,
    publish_duckdb_query_to_lance,
    sql_ident,
    utc_watermark,
)

FEED = "hud_cre"
LEDGER_TABLE = "hud_cre_runs"

ARCGIS_DATASETS = [
    (
        "hud_insured_multifamily_mortgages",
        "https://services.arcgis.com/VTyQ9soqVukalItT/arcgis/rest/services/HUD_Insured_Multifamily_Properties/FeatureServer/0",
        ["PROPERTY_ID", "FHA_NUM", "STD_ZIP5", "ZIP_CODE"],
        ["STD_ST", "STATE_CODE", "SOAC_DESC"],
    ),
    (
        "hud_assisted_multifamily_properties",
        "https://services.arcgis.com/VTyQ9soqVukalItT/arcgis/rest/services/MULTIFAMILY_PROPERTIES_ASSISTED/FeatureServer/0",
        ["PROPERTY_ID", "STD_ZIP5", "ZIP_CODE"],
        ["STD_ST", "STATE_CODE", "IS_SEC8_IND"],
    ),
    (
        "hud_lihtc_projects",
        "https://services.arcgis.com/VTyQ9soqVukalItT/arcgis/rest/services/LIHTC/FeatureServer/0",
        ["HUD_ID", "PROJ_ZIP", "YR_PIS", "YR_ALLOC"],
        ["PROJ_ST", "TYPE", "CREDIT"],
    ),
]

image = build_ingest_image(local_packages=("pipelines.hud_cre",))
app = modal.App("hud-cre-pipelines", image=image)


def _snake(name: str) -> str:
    s = re.sub(r"[^0-9a-z]+", "_", str(name).strip().lower())
    return re.sub(r"_+", "_", s).strip("_") or "col"


def _xlsx_to_jsonl(xlsx_path: str, out_jsonl: str, *, extra_fields: dict[str, str] | None = None) -> int:
    import fastexcel

    wb = fastexcel.read_excel(xlsx_path)
    total = 0
    with open(out_jsonl, "w", encoding="utf-8") as fh:
        for sname in wb.sheet_names:
            try:
                sheet = wb.load_sheet(sname)
                df = sheet.to_arrow()
            except Exception as exc:  # noqa: BLE001
                print(f"  WARN xlsx sheet {sname}: {exc}", flush=True)
                continue
            if df.num_rows == 0:
                continue
            col_map = []
            seen: dict[str, int] = {}
            for c in df.schema.names:
                nc = _snake(c)
                if nc in seen:
                    seen[nc] += 1
                    nc = f"{nc}_{seen[nc]}"
                else:
                    seen[nc] = 0
                col_map.append((c, nc))
            rows = df.to_pylist()
            for r in rows:
                out = {"_sheet_name": sname}
                if extra_fields:
                    out.update(extra_fields)
                for orig, clean in col_map:
                    v = r.get(orig)
                    out[clean] = None if v is None else str(v).strip() or None
                fh.write(json.dumps(out, separators=(",", ":")) + "\n")
                total += 1
    return total


def _resolve_reac_url() -> str:
    import requests

    fallback = "https://www.huduser.gov/portal/sites/default/files/xls/multifamily_physical_inspection_scores_04082026.xlsx"
    try:
        r = requests.get("https://www.huduser.gov/portal/datasets/pis.html", headers={"User-Agent": BROWSER_UA}, timeout=(15, 45))
        r.raise_for_status()
        links = re.findall(r"(/portal/sites/default/files/xls/multifamily_physical_inspection_scores[^\"'\s<>]*\.xlsx)", r.text, re.I)
        if links:
            # Prefer dated newest filename (e.g. _04082026.xlsx)
            def _key(p: str) -> tuple[int, str]:
                m = re.search(r"_(\d{2})(\d{2})(\d{4})\.xlsx$", p)
                if m:
                    return (int(m.group(3) + m.group(1) + m.group(2)), p)
                m2 = re.search(r"_(\d{2})(\d{2})\.xlsx$", p)
                if m2:
                    return (int("20" + m2.group(2) + m2.group(1) + "01"), p)
                return (0, p)

            links.sort(key=_key, reverse=True)
            return "https://www.huduser.gov" + links[0]
    except Exception as exc:  # noqa: BLE001
        print(f"WARN REAC scrape fallback: {exc}", flush=True)
    return fallback


def _publish_jsonl(con, ds_name: str, jsonl_path: str, btree: list[str], bitmap: list[str], stage: str, wm: str) -> int:
    uri = ACTIVE_BASE + ds_name + "/"
    rid = ledger_start(LEDGER_TABLE, FEED, ds_name, uri)
    try:
        con.execute(f"CREATE OR REPLACE TEMP TABLE t_{ds_name} AS SELECT * FROM read_json_auto('{jsonl_path}', maximum_object_size=33554432, sample_size=-1)")
        cols = [r[0] for r in con.execute(f"DESCRIBE t_{ds_name}").fetchall()]
        proj = ", ".join(f"NULLIF(TRIM(CAST({sql_ident(c)} AS VARCHAR)), '') AS {sql_ident(_snake(c))}" for c in cols)
        rows, idxs = publish_duckdb_query_to_lance(
            con,
            f"SELECT {proj} FROM t_{ds_name}",
            uri,
            btree_cols=[_snake(c) for c in btree],
            bitmap_cols=[_snake(c) for c in bitmap],
            stage_root=stage,
        )
        ledger_finish(LEDGER_TABLE, rid, feed=FEED, dataset=ds_name, dataset_uri=uri, status="success", rows_written=rows, indices_built=idxs, watermark=wm)
        return rows
    except Exception as exc:
        ledger_finish(LEDGER_TABLE, rid, feed=FEED, dataset=ds_name, dataset_uri=uri, status="error", rows_written=0, indices_built=[], watermark=wm, error=f"{type(exc).__name__}: {exc}")
        raise


@app.function(
    secrets=MODAL_SECRETS,
    cpu=8,
    memory=32768,
    ephemeral_disk=524288,
    timeout=3600,
    retries=0,
)
def ingest_all(trigger_callback_url: str | None = None) -> dict:
    import duckdb

    stage = tempfile.mkdtemp(prefix="hud_cre_")
    wm = utc_watermark()
    con = duckdb.connect(":memory:")
    con.execute("PRAGMA threads=8;")
    con.execute(f"PRAGMA temp_directory='{stage}';")
    results: dict[str, int] = {}
    errors: dict[str, str] = {}

    try:
        # 1-3. HUD ArcGIS FeatureServers
        for ds_name, layer_url, btree, bitmap in ARCGIS_DATASETS:
            jp = os.path.join(stage, f"{ds_name}.jsonl")
            try:
                fetch_arcgis_layer_jsonl(layer_url, jp, workers=10, batch_size=1000)
                results[ds_name] = _publish_jsonl(con, ds_name, jp, btree, bitmap, stage, wm)
            except Exception as exc:  # noqa: BLE001
                errors[ds_name] = f"{type(exc).__name__}: {exc}"
                print(f"ERROR [{ds_name}]: {errors[ds_name]}", flush=True)
            finally:
                if os.path.exists(jp):
                    os.unlink(jp)

        # 4. HUD REAC Multifamily Physical Inspection Scores
        try:
            reac_url = _resolve_reac_url()
            print(f"[hud_cre] downloading REAC: {reac_url}", flush=True)
            xp = os.path.join(stage, "reac.xlsx")
            jp = os.path.join(stage, "reac.jsonl")
            download_to_file(reac_url, xp)
            _xlsx_to_jsonl(xp, jp, extra_fields={"source_url": reac_url})
            results["hud_reac_inspection_scores"] = _publish_jsonl(
                con,
                "hud_reac_inspection_scores",
                jp,
                ["property_id", "inspection_id", "zip"],
                ["state", "property_type"],
                stage,
                wm,
            )
            os.unlink(xp)
            os.unlink(jp)
        except Exception as exc:  # noqa: BLE001
            errors["hud_reac_inspection_scores"] = f"{type(exc).__name__}: {exc}"
            print(f"ERROR [hud_reac_inspection_scores]: {errors['hud_reac_inspection_scores']}", flush=True)

        # 5. CDFI Opportunity Zones
        try:
            oz_url = "https://www.cdfifund.gov/system/files/documents/opportunity-zones=8764.-9-10-2019.zip"
            zp = os.path.join(stage, "oz.zip")
            download_to_file(oz_url, zp)
            oz_dir = os.path.join(stage, "oz_extracted")
            os.makedirs(oz_dir, exist_ok=True)
            jp = os.path.join(stage, "oz.jsonl")
            with zipfile.ZipFile(zp) as zf:
                zf.extractall(oz_dir)
            excel_files = [
                os.path.join(root, f)
                for root, _d, fs in os.walk(oz_dir)
                for f in fs
                if f.lower().endswith((".xlsx", ".xls"))
            ]
            if not excel_files:
                raise RuntimeError("No Excel workbook found in Opportunity Zones ZIP")
            # Merge all workbooks into one JSONL
            with open(jp, "w", encoding="utf-8") as fh:
                for ef in excel_files:
                    tmp_j = ef + ".jsonl"
                    _xlsx_to_jsonl(ef, tmp_j, extra_fields={"source_file": os.path.basename(ef)})
                    with open(tmp_j, encoding="utf-8") as inf:
                        shutil.copyfileobj(inf, fh)
            results["cdfi_opportunity_zones"] = _publish_jsonl(
                con,
                "cdfi_opportunity_zones",
                jp,
                ["census_tract_number", "tract_fips", "geoid"],
                ["state", "designation_type"],
                stage,
                wm,
            )
        except Exception as exc:  # noqa: BLE001
            errors["cdfi_opportunity_zones"] = f"{type(exc).__name__}: {exc}"
            print(f"ERROR [cdfi_opportunity_zones]: {errors['cdfi_opportunity_zones']}", flush=True)

        total = sum(results.values())
        status = "success" if not errors else "error"
        payload = {"status": status, "feed": FEED, "rows": total, "datasets": results, "errors": errors}
        post_trigger_callback(trigger_callback_url, payload)
        if errors:
            raise RuntimeError(f"hud_cre had {len(errors)} failure(s): {errors}")
        return payload
    finally:
        con.close()
        shutil.rmtree(stage, ignore_errors=True)
