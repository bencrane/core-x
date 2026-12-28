"""On-demand high-resolution USPTO patent & pre-grant application drawing hydrator.

Fetches original applicant drawing filings (`DRW.NONBW` color/grayscale or `DRW` line art)
from the USPTO ODP File Wrapper API (backed by the 1.2M/week File Wrapper quota, paced at
1 req/s) with automatic zero-quota fallback to USPTO Public Search PDFs (`image-ppubs.uspto.gov`).

Renders per-sheet PNGs via `pypdfium2`, uploads PDFs + PNGs + `manifest.json` (paired with
`brief_description_of_drawings` and `figures_json` for downstream animation/rendering) to
`s3://data-sink/assets/uspto_patent_drawings/<document_uid>/`, and upserts an indexed
catalog dataset at `s3://data-sink/active/uspto_patent_drawing_assets/`.
"""

from __future__ import annotations

import datetime as dt
import json
import os
import re
import shutil
import tempfile
import time
from typing import Any

import pyarrow as pa

from pipelines._shared.public_ingest_common import (
    ACTIVE_BASE,
    BROWSER_UA,
    BUCKET,
    DATA_STORAGE_VERSION,
    MAX_ROWS_PER_FILE,
    r2_storage_options,
    s3_client,
)
from pipelines.uspto_patents.odp_client import (
    DRAWING_ASSETS_PREFIX,
    ODP_API_BASE,
    odp_request_with_backoff,
)

DRAWING_ASSETS_DATASET = "uspto_patent_drawing_assets"
DRAWING_ASSETS_URI = f"{ACTIVE_BASE}{DRAWING_ASSETS_DATASET}/"

DRAWING_ASSETS_SCHEMA = pa.schema(
    [
        pa.field("document_uid", pa.string(), nullable=False),
        pa.field("record_type", pa.string()),
        pa.field("document_id", pa.string()),
        pa.field("patent_id", pa.string()),
        pa.field("pgpub_id", pa.string()),
        pa.field("application_id", pa.string()),
        pa.field("published_date", pa.string()),
        pa.field("invention_title", pa.string()),
        pa.field("primary_assignee_name", pa.string()),
        pa.field("drawing_source", pa.string()),
        pa.field("is_color_or_grayscale", pa.bool_()),
        pa.field("pdf_r2_uri", pa.string()),
        pa.field("manifest_r2_uri", pa.string()),
        pa.field("rendered_page_count", pa.int32()),
        pa.field("png_r2_uris_json", pa.string()),
        pa.field("brief_description_of_drawings", pa.string()),
        pa.field("rendered_at_utc", pa.string()),
    ]
)


def _dataset_exists(uri: str, so: dict[str, str]) -> bool:
    import lance

    try:
        lance.dataset(uri, storage_options=so)
        return True
    except Exception:  # noqa: BLE001
        return False


def _sql_quote(val: str) -> str:
    return "'" + val.replace("'", "''") + "'"


def _resolve_targets(
    *,
    patent_ids: list[str] | None = None,
    pgpub_ids: list[str] | None = None,
    application_ids: list[str] | None = None,
    assignee_query: str = "",
    limit: int = 20,
) -> list[dict[str, Any]]:
    """Resolve requested documents from `uspto_patent_fulltext` (with fallback to `uspto_patent_grants`)."""
    import duckdb
    import lance

    so = r2_storage_options()
    ft_uri = f"{ACTIVE_BASE}uspto_patent_fulltext/"
    gr_uri = f"{ACTIVE_BASE}uspto_patent_grants/"
    targets: dict[str, dict[str, Any]] = {}

    cols_ft = [
        "document_uid",
        "record_type",
        "document_id",
        "patent_id",
        "pgpub_id",
        "application_id",
        "published_date",
        "invention_title",
        "primary_assignee_name",
        "num_figures",
        "num_drawing_sheets",
        "brief_description_of_drawings",
        "figures_json",
    ]

    if _dataset_exists(ft_uri, so):
        ds_ft = lance.dataset(ft_uri, storage_options=so)
        filters: list[str] = []
        if patent_ids:
            in_list = ", ".join(_sql_quote(str(x).strip()) for x in patent_ids if str(x).strip())
            if in_list:
                filters.append(f"patent_id IN ({in_list})")
        if pgpub_ids:
            in_list = ", ".join(_sql_quote(str(x).strip()) for x in pgpub_ids if str(x).strip())
            if in_list:
                filters.append(f"pgpub_id IN ({in_list})")
        if application_ids:
            in_list = ", ".join(_sql_quote(re.sub(r'[^0-9]', '', str(x))) for x in application_ids if str(x).strip())
            if in_list:
                filters.append(f"application_id IN ({in_list})")

        if filters:
            tbl = ds_ft.to_table(columns=cols_ft, filter=" OR ".join(filters), limit=max(limit, 100))
            for row in tbl.to_pylist():
                targets[row["document_uid"]] = row
        elif assignee_query.strip():
            # Scan light projection in DuckDB for substring match on primary_assignee_name
            q_pat = assignee_query.strip().upper().replace("'", "''")
            proj_tbl = ds_ft.to_table(
                columns=[
                    "document_uid",
                    "primary_assignee_name",
                    "published_date",
                    "num_figures",
                ],
                filter="num_figures > 0",
            )
            con = duckdb.connect(":memory:")
            try:
                con.register("ft_idx", proj_tbl)
                matched_uids = [
                    r[0]
                    for r in con.execute(
                        f"""
                        SELECT document_uid
                        FROM ft_idx
                        WHERE upper(coalesce(primary_assignee_name, '')) LIKE '%{q_pat}%'
                        ORDER BY published_date DESC NULLS LAST
                        LIMIT {int(limit)}
                        """
                    ).fetchall()
                ]
            finally:
                con.close()
            if matched_uids:
                uid_in = ", ".join(_sql_quote(u) for u in matched_uids)
                tbl = ds_ft.to_table(columns=cols_ft, filter=f"document_uid IN ({uid_in})")
                for row in tbl.to_pylist():
                    targets[row["document_uid"]] = row

    # Fallback to pre-2025 grants in uspto_patent_grants when specific historical patent_ids were passed
    if patent_ids:
        missing_pids = [
            str(p).strip()
            for p in patent_ids
            if str(p).strip() and f"grant:{str(p).strip()}" not in targets
        ]
        if missing_pids and _dataset_exists(gr_uri, so):
            ds_gr = lance.dataset(gr_uri, storage_options=so)
            in_list = ", ".join(_sql_quote(p) for p in missing_pids)
            gtbl = ds_gr.to_table(
                columns=["patent_id", "application_id", "patent_date", "patent_title"],
                filter=f"patent_id IN ({in_list})",
            )
            for r in gtbl.to_pylist():
                uid = f"grant:{r['patent_id']}"
                targets[uid] = {
                    "document_uid": uid,
                    "record_type": "grant",
                    "document_id": r["patent_id"],
                    "patent_id": r["patent_id"],
                    "pgpub_id": None,
                    "application_id": r["application_id"],
                    "published_date": r["patent_date"],
                    "invention_title": r["patent_title"],
                    "primary_assignee_name": None,
                    "num_figures": 0,
                    "num_drawing_sheets": 12,
                    "brief_description_of_drawings": None,
                    "figures_json": None,
                }

    return list(targets.values())[: max(1, int(limit))]


def _try_download_odp_file_wrapper_drawings(
    sess,
    application_id: str | None,
    dest_pdf: str,
) -> tuple[str | None, bool]:
    """Try downloading original applicant drawing PDF (`DRW.NONBW` or `DRW`) from USPTO ODP File Wrapper."""
    clean_app = re.sub(r"[^0-9]", "", application_id or "")
    if len(clean_app) < 6:
        return None, False

    try:
        resp = odp_request_with_backoff(
            sess,
            f"{ODP_API_BASE}/patent/applications/{clean_app}/documents",
            stream=False,
            timeout=(15, 45),
            max_attempts=3,
        )
    except Exception as exc:  # noqa: BLE001
        print(f"  [drawings] File wrapper lookup skipped for app {clean_app}: {exc}", flush=True)
        return None, False

    docs = resp.json().get("documentBag") or []
    candidates: list[tuple[int, str, str, str]] = []
    for d in docs:
        code = (d.get("documentCode") or "").strip().upper()
        if code not in ("DRW.NONBW", "DRW"):
            continue
        off_dt = d.get("officialDate") or ""
        for opt in d.get("downloadOptionBag") or []:
            if (opt.get("mimeTypeIdentifier") or "").upper() == "PDF" and opt.get("downloadUrl"):
                prio = 2 if code == "DRW.NONBW" else 1
                candidates.append((prio, off_dt, code, opt["downloadUrl"]))

    if not candidates:
        return None, False

    candidates.sort(reverse=True)
    _prio, _dt, chosen_code, dl_url = candidates[0]
    time.sleep(0.75)
    try:
        dl_resp = odp_request_with_backoff(sess, dl_url, stream=True, timeout=(20, 180), max_attempts=3)
        try:
            with open(dest_pdf, "wb") as fh:
                for chunk in dl_resp.iter_content(chunk_size=1024 * 1024):
                    if chunk:
                        fh.write(chunk)
        finally:
            dl_resp.close()
        if os.path.getsize(dest_pdf) > 500:
            is_color = chosen_code == "DRW.NONBW"
            src = "odp_file_wrapper_drw_nonbw" if is_color else "odp_file_wrapper_drw"
            return src, is_color
    except Exception as exc:  # noqa: BLE001
        print(f"  [drawings] ODP DRW download fallback for app {clean_app}: {exc}", flush=True)
    return None, False


def _try_download_ppubs_pdf(sess, document_id: str, dest_pdf: str) -> str | None:
    """Zero-ODP-quota fallback: download published patent/application PDF from `image-ppubs.uspto.gov`."""
    clean_doc = document_id.strip()
    if not clean_doc:
        return None
    url = f"https://image-ppubs.uspto.gov/dirsearch-public/print/downloadPdf/{clean_doc}"
    try:
        resp = sess.get(url, headers={"User-Agent": BROWSER_UA}, stream=True, timeout=(15, 180))
        if resp.status_code >= 400:
            resp.close()
            return None
        try:
            with open(dest_pdf, "wb") as fh:
                for chunk in resp.iter_content(chunk_size=1024 * 1024):
                    if chunk:
                        fh.write(chunk)
        finally:
            resp.close()
        if os.path.getsize(dest_pdf) > 1000:
            return "ppubs_published_pdf"
    except Exception as exc:  # noqa: BLE001
        print(f"  [drawings] PPubs download failed for {clean_doc}: {exc}", flush=True)
    return None


def hydrate_drawings_batch(
    *,
    patent_ids: list[str] | None = None,
    pgpub_ids: list[str] | None = None,
    application_ids: list[str] | None = None,
    assignee_query: str = "",
    limit: int = 20,
    dpi: int = 200,
    max_pages_per_doc: int = 25,
    force: bool = False,
) -> dict[str, Any]:
    """Fetch drawing PDFs, render high-res PNG sheets, upload to R2, and upsert catalog Lance dataset."""
    import lance
    import pypdfium2 as pdfium  # type: ignore[import-not-found]
    import requests

    so = r2_storage_options()
    s3 = s3_client()
    targets = _resolve_targets(
        patent_ids=patent_ids,
        pgpub_ids=pgpub_ids,
        application_ids=application_ids,
        assignee_query=assignee_query,
        limit=limit,
    )
    if not targets:
        return {"resolved": 0, "hydrated": 0, "skipped_existing": 0, "assets": []}

    existing_uids: set[str] = set()
    if not force and _dataset_exists(DRAWING_ASSETS_URI, so):
        ds_existing = lance.dataset(DRAWING_ASSETS_URI, storage_options=so)
        uid_in = ", ".join(_sql_quote(t["document_uid"]) for t in targets)
        existing_uids = {
            r["document_uid"]
            for r in ds_existing.to_table(
                columns=["document_uid"],
                filter=f"document_uid IN ({uid_in})",
            ).to_pylist()
        }

    stage = tempfile.mkdtemp(prefix="uspto_drw_")
    now_iso = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    asset_rows: list[dict[str, Any]] = []
    skipped = 0

    try:
        with requests.Session() as sess:
            for item in targets:
                uid = item["document_uid"]
                if uid in existing_uids:
                    skipped += 1
                    continue

                safe_uid = uid.replace(":", "_")
                doc_stage = os.path.join(stage, safe_uid)
                os.makedirs(doc_stage, exist_ok=True)
                local_pdf = os.path.join(doc_stage, "source.pdf")

                drw_source, is_color = _try_download_odp_file_wrapper_drawings(
                    sess, item.get("application_id"), local_pdf
                )
                if not drw_source:
                    drw_source = _try_download_ppubs_pdf(sess, item["document_id"], local_pdf)
                    is_color = False

                if not drw_source:
                    print(f"  [drawings] WARN no drawing PDF available for {uid}", flush=True)
                    shutil.rmtree(doc_stage, ignore_errors=True)
                    continue

                # Determine page cap: File Wrapper DRW PDFs contain ONLY drawing sheets;
                # PPubs published PDFs have cover (page 1) + drawing sheets (pages 2..1+num_sheets) before text.
                pdf = pdfium.PdfDocument(local_pdf)
                total_pdf_pages = len(pdf)
                if drw_source.startswith("odp_file_wrapper"):
                    pages_to_render = min(total_pdf_pages, max_pages_per_doc)
                else:
                    declared_sheets = int(item.get("num_drawing_sheets") or 0)
                    sheet_window = (1 + declared_sheets) if declared_sheets > 0 else 12
                    pages_to_render = min(total_pdf_pages, max_pages_per_doc, sheet_window)

                scale = float(dpi) / 72.0
                r2_folder = f"{DRAWING_ASSETS_PREFIX}{safe_uid}"
                pdf_key = f"{r2_folder}/source.pdf"
                s3.upload_file(local_pdf, BUCKET, pdf_key, ExtraArgs={"ContentType": "application/pdf"})

                png_uris: list[str] = []
                page_meta: list[dict[str, Any]] = []
                for pno in range(pages_to_render):
                    page = pdf[pno]
                    pil_img = page.render(scale=scale).to_pil()
                    w_px, h_px = pil_img.size
                    png_name = f"page_{pno + 1:03d}.png"
                    local_png = os.path.join(doc_stage, png_name)
                    pil_img.save(local_png, format="PNG", optimize=True)
                    png_key = f"{r2_folder}/{png_name}"
                    s3.upload_file(local_png, BUCKET, png_key, ExtraArgs={"ContentType": "image/png"})
                    uri = f"s3://{BUCKET}/{png_key}"
                    png_uris.append(uri)
                    page_meta.append({"page": pno + 1, "r2_uri": uri, "width_px": w_px, "height_px": h_px})
                pdf.close()

                manifest_obj = {
                    "document_uid": uid,
                    "record_type": item.get("record_type"),
                    "document_id": item.get("document_id"),
                    "patent_id": item.get("patent_id"),
                    "pgpub_id": item.get("pgpub_id"),
                    "application_id": item.get("application_id"),
                    "published_date": item.get("published_date"),
                    "invention_title": item.get("invention_title"),
                    "primary_assignee_name": item.get("primary_assignee_name"),
                    "drawing_source": drw_source,
                    "is_color_or_grayscale": is_color,
                    "dpi": dpi,
                    "total_pdf_pages": total_pdf_pages,
                    "rendered_page_count": len(png_uris),
                    "pdf_r2_uri": f"s3://{BUCKET}/{pdf_key}",
                    "brief_description_of_drawings": item.get("brief_description_of_drawings"),
                    "figures": json.loads(item["figures_json"]) if item.get("figures_json") else [],
                    "pages": page_meta,
                    "rendered_at_utc": now_iso,
                }
                local_manifest = os.path.join(doc_stage, "manifest.json")
                with open(local_manifest, "w", encoding="utf-8") as mfh:
                    json.dump(manifest_obj, mfh, ensure_ascii=False, indent=2)
                manifest_key = f"{r2_folder}/manifest.json"
                s3.upload_file(local_manifest, BUCKET, manifest_key, ExtraArgs={"ContentType": "application/json"})

                asset_rows.append(
                    {
                        "document_uid": uid,
                        "record_type": item.get("record_type"),
                        "document_id": item.get("document_id"),
                        "patent_id": item.get("patent_id"),
                        "pgpub_id": item.get("pgpub_id"),
                        "application_id": item.get("application_id"),
                        "published_date": item.get("published_date"),
                        "invention_title": item.get("invention_title"),
                        "primary_assignee_name": item.get("primary_assignee_name"),
                        "drawing_source": drw_source,
                        "is_color_or_grayscale": bool(is_color),
                        "pdf_r2_uri": f"s3://{BUCKET}/{pdf_key}",
                        "manifest_r2_uri": f"s3://{BUCKET}/{manifest_key}",
                        "rendered_page_count": len(png_uris),
                        "png_r2_uris_json": json.dumps(png_uris),
                        "brief_description_of_drawings": item.get("brief_description_of_drawings"),
                        "rendered_at_utc": now_iso,
                    }
                )
                print(
                    f"  [drawings] Hydrated {uid} ({drw_source}, color={is_color}, pages={len(png_uris)})",
                    flush=True,
                )
                shutil.rmtree(doc_stage, ignore_errors=True)
                time.sleep(0.8)

        if asset_rows:
            arrow_tbl = pa.Table.from_pylist(asset_rows, schema=DRAWING_ASSETS_SCHEMA)
            if not _dataset_exists(DRAWING_ASSETS_URI, so):
                ds = lance.write_dataset(
                    arrow_tbl,
                    DRAWING_ASSETS_URI,
                    mode="overwrite",
                    data_storage_version=DATA_STORAGE_VERSION,
                    max_rows_per_file=MAX_ROWS_PER_FILE,
                    storage_options=so,
                )
                for col in ("document_uid", "patent_id", "pgpub_id", "application_id", "primary_assignee_name"):
                    ds.create_scalar_index(col, index_type="BTREE", replace=True)
                for col in ("record_type", "drawing_source", "is_color_or_grayscale"):
                    ds.create_scalar_index(col, index_type="BITMAP", replace=True)
            else:
                ds = lance.dataset(DRAWING_ASSETS_URI, storage_options=so)
                (
                    ds.merge_insert("document_uid")
                    .when_matched_update_all()
                    .when_not_matched_insert_all()
                    .execute(arrow_tbl)
                )
                try:
                    ds.optimize.optimize_indices()
                except Exception:  # noqa: BLE001
                    pass

        return {
            "resolved": len(targets),
            "hydrated": len(asset_rows),
            "skipped_existing": skipped,
            "dataset_uri": DRAWING_ASSETS_URI,
            "assets": [
                {
                    "document_uid": r["document_uid"],
                    "drawing_source": r["drawing_source"],
                    "is_color_or_grayscale": r["is_color_or_grayscale"],
                    "rendered_page_count": r["rendered_page_count"],
                    "manifest_r2_uri": r["manifest_r2_uri"],
                }
                for r in asset_rows
            ],
        }
    finally:
        shutil.rmtree(stage, ignore_errors=True)
