"""Federal Judicial Center Integrated Database (IDB) & CourtListener judicial metadata/disclosures.

Modal app: ``courts-judicial-pipelines`` (ledger: ``ops.courts_judicial_runs``).
Decompresses Free Law Project S3 ``.csv.bz2`` bulk snapshots via 8-thread ``lbzip2`` on local NVMe.
Outputs (Gen-3 Lance v2.1 on Cloudflare R2):
  - ``s3://data-sink/active/fjc_integrated_database/``
  - ``s3://data-sink/active/courtlistener_courts/``
  - ``s3://data-sink/active/courtlistener_judges/``
  - ``s3://data-sink/active/courtlistener_judge_positions/``
  - ``s3://data-sink/active/courtlistener_judicial_disclosures/``
  - ``s3://data-sink/active/courtlistener_judicial_investments/``
"""

from __future__ import annotations

import os
import re
import shutil
import subprocess
import tempfile
import xml.etree.ElementTree as ET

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

FEED = "courts_judicial"
LEDGER_TABLE = "courts_judicial_runs"
CL_S3_BASE = "https://com-courtlistener-storage.s3-us-west-2.amazonaws.com"

DATASETS = [
    ("fjc-integrated-database", "fjc_integrated_database", ["docket", "district", "nature_of_suit", "date_filed"], ["circuit", "origin", "jurisdiction", "class_action"]),
    ("courts", "courtlistener_courts", ["id"], []),
    ("people-db-people", "courtlistener_judges", ["id", "name_last", "fjc_id"], []),
    ("people-db-positions", "courtlistener_judge_positions", ["id", "person_id", "court_id"], ["position_type"]),
    ("financial-disclosures", "courtlistener_judicial_disclosures", ["id", "person_id"], ["year"]),
    ("financial-disclosure-investments", "courtlistener_judicial_investments", ["id", "disclosure_id", "description"], []),
]

image = build_ingest_image(local_packages=("pipelines.courts_judicial",), apt_packages=("lbzip2",))
app = modal.App("courts-judicial-pipelines", image=image)


def _snake(name: str) -> str:
    s = re.sub(r"[^0-9a-z]+", "_", str(name).strip().lower())
    return re.sub(r"_+", "_", s).strip("_") or "col"


def _discover_latest_cl_keys() -> dict[str, tuple[str, str]]:
    import requests

    ns = {"s3": "http://s3.amazonaws.com/doc/2006-03-01/"}
    latest: dict[str, tuple[str, str]] = {}
    token: str | None = None
    while True:
        params: dict[str, str] = {"list-type": "2", "prefix": "bulk-data/", "max-keys": "1000"}
        if token:
            params["continuation-token"] = token
        r = requests.get(f"{CL_S3_BASE}/", params=params, timeout=(15, 60))
        r.raise_for_status()
        root = ET.fromstring(r.text)
        for c in root.findall("s3:Contents", ns):
            k_el = c.find("s3:Key", ns)
            if k_el is None or not k_el.text:
                continue
            k = k_el.text
            m = re.match(r"bulk-data/([a-z0-9-]+?)-(\d{4}-\d{2}-\d{2})\.csv\.bz2$", k)
            if not m:
                continue
            dtype, dstr = m.group(1), m.group(2)
            if dtype not in latest or dstr > latest[dtype][0]:
                latest[dtype] = (dstr, k)
        nxt = root.find("s3:NextContinuationToken", ns)
        if nxt is None or not nxt.text:
            break
        token = nxt.text
    return latest


@app.function(
    secrets=MODAL_SECRETS,
    cpu=8,
    memory=32768,
    ephemeral_disk=524288,
    timeout=5400,
    retries=0,
)
def ingest_all(trigger_callback_url: str | None = None) -> dict:
    import duckdb

    stage = tempfile.mkdtemp(prefix="courts_judicial_")
    con = duckdb.connect(":memory:")
    con.execute("PRAGMA threads=8;")
    con.execute(f"PRAGMA temp_directory='{stage}';")
    results: dict[str, int] = {}
    errors: dict[str, str] = {}

    try:
        latest = _discover_latest_cl_keys()
        for src_prefix, ds_name, btree, bitmap in DATASETS:
            if src_prefix not in latest:
                errors[ds_name] = f"missing prefix {src_prefix} in CourtListener S3"
                continue
            snap_date, key = latest[src_prefix]
            url = f"{CL_S3_BASE}/{key}"
            uri = ACTIVE_BASE + ds_name + "/"
            rid = ledger_start(LEDGER_TABLE, FEED, ds_name, uri)
            bz_path = os.path.join(stage, f"{ds_name}.csv.bz2")
            csv_path = os.path.join(stage, f"{ds_name}.csv")
            try:
                print(f"[courts] downloading {key} ...", flush=True)
                download_to_file(url, bz_path, timeout=(20, 600))
                with open(csv_path, "wb") as out_fh:
                    subprocess.run(["lbzip2", "-dc", "-n", "8", bz_path], stdout=out_fh, check=True)
                os.unlink(bz_path)

                con.execute(
                    f"""
                    CREATE OR REPLACE TEMP TABLE t_{ds_name} AS
                    SELECT * FROM read_csv(
                        '{csv_path}',
                        header=true,
                        all_varchar=true,
                        quote='"',
                        escape='\\',
                        strict_mode=false,
                        null_padding=true,
                        parallel=false,
                        ignore_errors=true,
                        normalize_names=true,
                        sample_size=-1
                    )
                    """
                )
                cols = [r[0] for r in con.execute(f"DESCRIBE t_{ds_name}").fetchall()]
                proj = ", ".join(f"NULLIF(TRIM(CAST({sql_ident(c)} AS VARCHAR)), '') AS {sql_ident(_snake(c))}" for c in cols)
                rows, idxs = publish_duckdb_query_to_lance(
                    con,
                    f"SELECT {proj}, '{snap_date}' AS snapshot_date, now() AS ingested_at FROM t_{ds_name}",
                    uri,
                    btree_cols=[_snake(c) for c in btree],
                    bitmap_cols=[_snake(c) for c in bitmap],
                    stage_root=stage,
                )
                results[ds_name] = rows
                ledger_finish(LEDGER_TABLE, rid, feed=FEED, dataset=ds_name, dataset_uri=uri, status="success", rows_written=rows, indices_built=idxs, watermark=snap_date)
            except Exception as exc:  # noqa: BLE001
                err = f"{type(exc).__name__}: {exc}"
                errors[ds_name] = err
                ledger_finish(LEDGER_TABLE, rid, feed=FEED, dataset=ds_name, dataset_uri=uri, status="error", rows_written=0, indices_built=[], watermark=snap_date, error=err)
                print(f"ERROR [{ds_name}]: {err}", flush=True)
            finally:
                for p in (bz_path, csv_path):
                    if os.path.exists(p):
                        os.unlink(p)

        payload = {"status": "success" if not errors else "error", "feed": FEED, "rows": sum(results.values()), "datasets": results, "errors": errors, "watermark": utc_watermark()}
        post_trigger_callback(trigger_callback_url, payload)
        if errors:
            raise RuntimeError(f"courts_judicial errors: {errors}")
        return payload
    finally:
        con.close()
        shutil.rmtree(stage, ignore_errors=True)
