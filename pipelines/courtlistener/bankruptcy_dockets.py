"""Modal pipeline — CourtListener US Bankruptcy Court dockets (2018-present).

Downloads CourtListener's bulk S3 ``courts`` and ``dockets`` archives, decompresses with
8-thread ``lbzip2``, parses PostgreSQL CSV dumps with ``escape='\'``, filters to federal
bankruptcy courts (``FB``/``FBP``) with ``2018-01-01 <= date_filed <= CURRENT_DATE``, and
publishes ``s3://data-sink/active/us_bankruptcy_dockets/``.

Note: CourtListener's public bulk S3 export omits ``public.search_bankruptcyinformation``,
so bankruptcy chapter numbers are not present in ``dockets`` and are intentionally omitted.
"""

from __future__ import annotations

import os
import re
import shutil
import tempfile

import modal

from core.name_norm import name_norm
from pipelines._shared.public_ingest_common import (
    ACTIVE_BASE,
    BROWSER_UA,
    MODAL_SECRETS,
    build_ingest_image,
    download_to_file,
    ledger_finish,
    ledger_start,
    post_trigger_callback,
    publish_duckdb_query_to_lance,
    utc_watermark,
)

FEED = "courtlistener_bankruptcy"
LEDGER_TABLE = "courtlistener_bankruptcy_runs"
CL_S3_BASE = "https://com-courtlistener-storage.s3-us-west-2.amazonaws.com"

app = modal.App(
    "courtlistener-bankruptcy-pipelines",
    image=build_ingest_image(local_packages=("pipelines.courtlistener",), apt_packages=("lbzip2",)),
)


def _latest_cl_key(prefix: str, fallback: str) -> str:
    import requests

    try:
        r = requests.get(
            CL_S3_BASE + "/",
            params={"prefix": prefix},
            headers={"User-Agent": BROWSER_UA},
            timeout=(15, 30),
        )
        r.raise_for_status()
        keys = sorted(re.findall(r"<Key>(" + re.escape(prefix) + r"[^<]+\.csv\.bz2)</Key>", r.text))
        if keys:
            return keys[-1]
    except Exception as exc:  # noqa: BLE001
        print(f"WARN: CourtListener listing failed for {prefix}: {exc}; using fallback {fallback}", flush=True)
    return fallback


@app.function(
    secrets=MODAL_SECRETS,
    cpu=8,
    memory=32768,
    ephemeral_disk=524288,
    timeout=2700,
    retries=0,
)
def ingest_us_bankruptcy_dockets(trigger_callback_url: str | None = None) -> dict:
    import subprocess
    import time
    import duckdb

    ds_name = "us_bankruptcy_dockets"
    uri = ACTIVE_BASE + ds_name + "/"
    rid = ledger_start(LEDGER_TABLE, FEED, ds_name, uri)
    stage = tempfile.mkdtemp(prefix="cl_bk_")
    wm = utc_watermark()
    status = "error"
    err_msg: str | None = None
    rows = 0

    try:
        courts_key = _latest_cl_key("bulk-data/courts-", "bulk-data/courts-2026-09-30.csv.bz2")
        dockets_key = _latest_cl_key("bulk-data/dockets-", "bulk-data/dockets-2026-09-30.csv.bz2")
        wm = os.path.basename(dockets_key).replace("dockets-", "").replace(".csv.bz2", "")
        print(f"[bankruptcy] downloading {courts_key} and {dockets_key}", flush=True)

        courts_bz2 = os.path.join(stage, "courts.csv.bz2")
        courts_csv = os.path.join(stage, "courts.csv")
        dockets_bz2 = os.path.join(stage, "dockets.csv.bz2")
        dockets_csv = os.path.join(stage, "dockets.csv")

        download_to_file(f"{CL_S3_BASE}/{courts_key}", courts_bz2, timeout=(20, 120))
        subprocess.run(["lbzip2", "-d", "-f", "-n", "8", courts_bz2], check=True)

        t0 = time.monotonic()
        nb = download_to_file(f"{CL_S3_BASE}/{dockets_key}", dockets_bz2, timeout=(20, 1200))
        print(
            f"[bankruptcy] dockets.csv.bz2={(nb or 0) / 1e9:.2f} GB downloaded in {time.monotonic() - t0:.1f}s; decompressing with lbzip2 -n 8…",
            flush=True,
        )
        t_dec = time.monotonic()
        subprocess.run(["lbzip2", "-d", "-f", "-n", "8", dockets_bz2], check=True)
        if os.path.exists(dockets_bz2):
            os.unlink(dockets_bz2)
        print(
            f"[bankruptcy] decompressed dockets.csv={os.path.getsize(dockets_csv) / 1e9:.2f} GB in {time.monotonic() - t_dec:.1f}s",
            flush=True,
        )

        con = duckdb.connect(":memory:")
        con.execute("PRAGMA threads=8;")
        os.makedirs(os.path.join(stage, "spill"), exist_ok=True)
        con.execute(f"PRAGMA temp_directory='{os.path.join(stage, 'spill')}';")

        con.execute(
            f"""
            CREATE OR REPLACE TEMP TABLE bk_courts AS
            SELECT id AS court_id, full_name AS court_name, jurisdiction
            FROM read_csv('{courts_csv}', all_varchar=true, header=true, sep=',', quote='"', escape='\\', strict_mode=false, ignore_errors=true)
            WHERE jurisdiction IN ('FB', 'FBP')
            """
        )
        n_courts = con.execute("SELECT count(*) FROM bk_courts").fetchone()[0]
        print(f"[bankruptcy] filtering across {n_courts} US Bankruptcy Courts (2018-01-01 <= date_filed <= CURRENT_DATE)", flush=True)

        clean_expr = (
            "NULLIF(TRIM(regexp_replace("
            "COALESCE(d.case_name, d.case_name_short, ''), "
            "'^(?i)\\s*(in\\s+re:?\\s+|in\\s+the\\s+matter\\s+of:?\\s+)', '')), '')"
        )
        sql = f"""
            SELECT
                d.id,
                d.court_id,
                c.court_name,
                d.docket_number,
                d.docket_number_core,
                d.docket_number_raw,
                d.pacer_case_id,
                d.date_filed,
                d.date_terminated,
                d.date_last_filing,
                d.case_name,
                d.case_name_short,
                {clean_expr} AS clean_debtor_name,
                {name_norm(clean_expr)} AS normalized_debtor_name,
                d.cause,
                d.nature_of_suit,
                d.jurisdiction_type,
                d.slug,
                CASE
                    WHEN regexp_matches(
                        UPPER(COALESCE({clean_expr}, '')),
                        '\\b(LLC|L\\.L\\.C|INC|CORP|CORPORATION|CO\\.?|COMPANY|LTD|LP|LLP|HOLDINGS|GROUP|ENTERPRISES|INDUSTRIES|INDUSTRIAL|MANUFACTURING|CHEM|CHEMICAL|PETROLEUM|ENERGY|OIL|GAS|REFINERY|LOGISTICS|TRANSPORT|ENVIRONMENTAL|PLATING|FOUNDRY|MILL|PLANT|CONSTRUCTION|DEVELOPMENT|PROPERTIES|REALTY|PARTNERS)\\b'
                    ) THEN 'Y' ELSE 'N'
                END AS is_likely_commercial
            FROM read_csv('{dockets_csv}', all_varchar=true, header=true, sep=',',
                          quote='"', escape='\\', strict_mode=false, ignore_errors=true) d
            INNER JOIN bk_courts c ON d.court_id = c.court_id
            WHERE TRY_CAST(d.date_filed AS DATE) BETWEEN DATE '2018-01-01' AND CURRENT_DATE
        """
        rows, idxs = publish_duckdb_query_to_lance(
            con,
            sql,
            uri,
            btree_cols=["id", "docket_number", "normalized_debtor_name", "date_filed"],
            bitmap_cols=["court_id", "is_likely_commercial"],
            stage_root=stage,
        )
        ledger_finish(LEDGER_TABLE, rid, feed=FEED, dataset=ds_name, dataset_uri=uri, status="success", rows_written=rows, indices_built=idxs, watermark=wm)
        status = "success"
        return {"status": "success", "dataset": ds_name, "rows": rows, "watermark": wm}
    except Exception as exc:
        err_msg = f"{type(exc).__name__}: {exc}"
        ledger_finish(LEDGER_TABLE, rid, feed=FEED, dataset=ds_name, dataset_uri=uri, status="error", rows_written=0, indices_built=[], watermark=wm, error=err_msg)
        raise
    finally:
        shutil.rmtree(stage, ignore_errors=True)
        post_trigger_callback(trigger_callback_url, {"status": status, "feed": ds_name, "rows": rows, "error": err_msg})
