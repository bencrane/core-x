"""USAspending account financials (File B & File C) and financial assistance (File D2 / FAABS).

Modal app: ``usaspending-accounts-assistance-pipelines``
Ledger: ``ops.usaspending_accounts_assistance_runs``
Outputs (Gen-3 Lance v2.1 on Cloudflare R2):
  - ``s3://data-sink/active/usaspending_account_program_activities/`` (File B)
  - ``s3://data-sink/active/usaspending_account_award_financials/`` (File C)
  - ``s3://data-sink/active/usaspending_assistance_awards/`` (File D2 / FAABS)
"""

from __future__ import annotations

import concurrent.futures
import os
import re
import shutil
import tempfile
import threading
import time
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

FEED = "usaspending_accounts_assistance"
LEDGER_TABLE = "usaspending_accounts_assistance_runs"
JSON_HEADERS = {
    "Accept": "application/json",
    "Content-Type": "application/json",
    "User-Agent": "core-x-data-ingest/1.0",
}

# 22 federal contracting, defense, industrial, infrastructure & OBBBA agencies
# (excludes SSA/HHS/ED individual-entitlement transfer giants; historical File C
# remains in active/usaspending/financial_accounts_by_awards/).
FILE_C_AGENCY_SHARDS: tuple[tuple[str, str], ...] = (
    ("126", "DOD"),
    ("128", "USACE"),
    ("78", "DOE"),
    ("63", "DHS"),
    ("72", "NASA"),
    ("62", "DOT"),
    ("15", "DOC"),
    ("17", "DOJ"),
    ("16", "DOI"),
    ("40", "GSA"),
    ("61", "EPA"),
    ("46", "NSF"),
    ("66", "SBA"),
    ("22", "TREAS"),
    ("21", "STATE"),
    ("37", "VA"),
    ("14", "USDA"),
    ("76", "HUD"),
    ("18", "DOL"),
    ("31", "NRC"),
    ("9", "EOP"),
    ("54", "NEH"),
)

image = build_ingest_image(local_packages=("pipelines.usaspending_accounts",))
app = modal.App("usaspending-accounts-assistance-pipelines", image=image)


def _snake(name: str) -> str:
    s = re.sub(r"[^0-9a-z]+", "_", str(name).strip().lower())
    return re.sub(r"_+", "_", s).strip("_") or "col"


def _norm_select(con, src_table: str, *, extra_exprs: list[str] | None = None, wm: str) -> tuple[str, list[str]]:
    cols = [r[0] for r in con.execute(f"DESCRIBE {src_table}").fetchall()]
    seen: dict[str, int] = {}
    select_parts: list[str] = []
    norm_names: list[str] = []
    for c in cols:
        base = _snake(c)
        n = seen.get(base, 0) + 1
        seen[base] = n
        out = base if n == 1 else f"{base}_{n}"
        norm_names.append(out)
        select_parts.append(f"{sql_ident(c)} AS {sql_ident(out)}")
    for expr in extra_exprs or []:
        select_parts.append(expr)
    select_parts.append(f"'{wm}' AS ingested_at_utc")
    return f"SELECT {', '.join(select_parts)} FROM {src_table}", norm_names


def _latest_periods_by_fy(target_fys: tuple[int, ...] = (2025, 2026, 2027)) -> dict[int, int]:
    import requests

    r = requests.get(
        "https://api.usaspending.gov/api/v2/references/submission_periods/",
        headers=JSON_HEADERS,
        timeout=30,
    )
    r.raise_for_status()
    periods = r.json().get("available_periods", [])
    best: dict[int, int] = {}
    for p in periods:
        fy = int(p.get("submission_fiscal_year") or 0)
        mo = int(p.get("submission_fiscal_month") or 0)
        if fy in target_fys and mo > best.get(fy, 0):
            best[fy] = mo
    return best


_POST_LOCK = threading.Lock()


def _generate_and_download_account_zip(
    submission_type: str,
    fy: int,
    period: int,
    dest_zip: str,
    *,
    agency: str = "all",
    max_wait_sec: int = 2700,
) -> int:
    import requests

    payload = {
        "account_level": "treasury_account",
        "file_format": "csv",
        "filters": {
            "agency": agency,
            "fy": str(fy),
            "period": str(period),
            "submission_types": [submission_type],
        },
    }
    print(f"Requesting USAspending account download: type={submission_type} agency={agency} fy={fy} period={period}", flush=True)
    meta = None
    for attempt in range(4):
        with _POST_LOCK:
            time.sleep(2.0)
            r = requests.post(
                "https://api.usaspending.gov/api/v2/download/accounts/",
                json=payload,
                headers=JSON_HEADERS,
                timeout=60,
            )
        if r.status_code in (403, 429, 502, 503, 504) and attempt < 3:
            wait_s = 10 * (attempt + 1)
            print(f"  POST retry {attempt + 1}/4 agency={agency} HTTP {r.status_code}; sleeping {wait_s}s", flush=True)
            time.sleep(wait_s)
            continue
        if r.status_code >= 400:
            raise RuntimeError(f"accounts download POST HTTP {r.status_code} (agency={agency}): {r.text[:400]}")
        meta = r.json()
        break
    assert meta is not None
    status_url = meta.get("status_url")
    file_name = meta.get("file_name")
    if not status_url and file_name:
        status_url = f"https://api.usaspending.gov/api/v2/download/status?file_name={file_name}"
    if not status_url:
        raise RuntimeError(f"Missing status_url in response: {meta}")

    deadline = time.monotonic() + max_wait_sec
    last_status = None
    while time.monotonic() < deadline:
        with _POST_LOCK:
            time.sleep(0.6)
            sr = requests.get(status_url, headers=JSON_HEADERS, timeout=30)
        if sr.status_code in (403, 429, 502, 503, 504):
            print(f"  [{submission_type} ag={agency} FY{fy}P{period}] status poll HTTP {sr.status_code}; retrying", flush=True)
            time.sleep(15)
            continue
        sr.raise_for_status()
        sdata = sr.json()
        st = str(sdata.get("status") or "").lower()
        if st != last_status:
            print(f"  [{submission_type} ag={agency} FY{fy}P{period}] status={st} pct={sdata.get('percent_complete')} total_rows={sdata.get('total_rows')}", flush=True)
            last_status = st
        if st == "finished":
            total_rows = int(sdata.get("total_rows") or 0)
            if total_rows == 0:
                print(f"  [{submission_type} ag={agency} FY{fy}P{period}] finished with 0 rows; skipping download", flush=True)
                return 0
            file_url = sdata.get("file_url") or meta.get("file_url")
            if not file_url:
                raise RuntimeError(f"Finished without file_url: {sdata}")
            if file_url.startswith("/"):
                file_url = "https://api.usaspending.gov" + file_url
            nbytes = download_to_file(file_url, dest_zip, headers={"User-Agent": JSON_HEADERS["User-Agent"]}, timeout=(30, 900))
            print(f"  [{submission_type} ag={agency} FY{fy}P{period}] downloaded {int(nbytes or 0):,} bytes ({total_rows:,} rows)", flush=True)
            return int(nbytes or 0)
        if st == "failed":
            raise RuntimeError(f"USAspending download failed (agency={agency}): {sdata.get('message')}")
        time.sleep(10)
    raise RuntimeError(f"Timed out after {max_wait_sec}s waiting for {submission_type} agency={agency} FY{fy}P{period}")


def _extract_csvs(zip_path: str, out_dir: str, prefix: str) -> list[str]:
    os.makedirs(out_dir, exist_ok=True)
    paths: list[str] = []
    with zipfile.ZipFile(zip_path) as zf:
        for i, name in enumerate(zf.namelist()):
            if name.lower().endswith(".csv"):
                out_p = os.path.join(out_dir, f"{prefix}_{i}_{os.path.basename(name)}")
                with zf.open(name) as src, open(out_p, "wb") as dst:
                    shutil.copyfileobj(src, dst)
                paths.append(out_p)
    return paths


@app.function(
    secrets=MODAL_SECRETS,
    cpu=8,
    memory=32768,
    ephemeral_disk=524288,
    timeout=7200,
    retries=0,
)
def ingest_account_financials(trigger_callback_url: str | None = None, only: str = "") -> dict:
    import duckdb

    wanted = {x.strip() for x in only.split(",") if x.strip()}
    def _want(k: str) -> bool:
        return not wanted or k in wanted

    stage = tempfile.mkdtemp(prefix="usa_accts_")
    wm = utc_watermark()
    con = duckdb.connect(":memory:")
    con.execute("PRAGMA threads=8;")
    con.execute(f"PRAGMA temp_directory='{stage}';")
    results: dict[str, int] = {}
    errors: dict[str, str] = {}

    try:
        fy_periods = _latest_periods_by_fy((2025, 2026, 2027))
        print(f"Resolved USAspending closed periods: {fy_periods}", flush=True)
        if not fy_periods:
            raise RuntimeError("No USAspending submission periods returned for FY2025-2027")

        # 1A: File B — object_class_program_activity
        if _want("file_b"):
            ds = "usaspending_account_program_activities"
            uri = ACTIVE_BASE + ds + "/"
            rid = ledger_start(LEDGER_TABLE, FEED, ds, uri)
            csv_dir = os.path.join(stage, "file_b_csvs")
            try:
                all_csvs: list[str] = []
                for fy, period in sorted(fy_periods.items()):
                    zp = os.path.join(stage, f"file_b_fy{fy}.zip")
                    _generate_and_download_account_zip("object_class_program_activity", fy, period, zp)
                    extracted = _extract_csvs(zp, csv_dir, f"fy{fy}_p{period}")
                    os.unlink(zp)
                    all_csvs.extend(extracted)
                if not all_csvs:
                    raise RuntimeError("No CSVs extracted for File B")
                con.execute(
                    f"""
                    CREATE OR REPLACE TEMP TABLE t_file_b AS
                    SELECT * FROM read_csv(
                        '{os.path.join(csv_dir, "*.csv")}',
                        header=true,
                        all_varchar=true,
                        union_by_name=true,
                        null_padding=true,
                        parallel=false,
                        ignore_errors=true
                    )
                    """
                )
                sql, _ = _norm_select(con, "t_file_b", wm=wm)
                rows, idxs = publish_duckdb_query_to_lance(
                    con,
                    sql,
                    uri,
                    btree_cols=[
                        "treasury_account_symbol",
                        "federal_account_symbol",
                        "program_activity_code",
                        "object_class_code",
                    ],
                    bitmap_cols=[
                        "submission_period",
                        "funding_agency_code",
                        "disaster_emergency_fund_code",
                    ],
                    stage_root=stage,
                )
                ledger_finish(LEDGER_TABLE, rid, feed=FEED, dataset=ds, dataset_uri=uri, status="success", rows_written=rows, indices_built=idxs, watermark=wm)
                results[ds] = rows
                con.execute("DROP TABLE IF EXISTS t_file_b")
                shutil.rmtree(csv_dir, ignore_errors=True)
            except Exception as exc:  # noqa: BLE001
                errors[ds] = str(exc)
                ledger_finish(LEDGER_TABLE, rid, feed=FEED, dataset=ds, dataset_uri=uri, status="error", rows_written=0, indices_built=[], watermark=wm, error=str(exc))

        # 1B: File C — award_financial (parallel agency-sharded across 22 contracting/OBBBA agencies, FY2026+)
        if _want("file_c"):
            ds = "usaspending_account_award_financials"
            uri = ACTIVE_BASE + ds + "/"
            rid = ledger_start(LEDGER_TABLE, FEED, ds, uri)
            csv_dir = os.path.join(stage, "file_c_csvs")
            os.makedirs(csv_dir, exist_ok=True)
            try:
                target_fys = [fy for fy in sorted(fy_periods) if fy >= 2026]
                if not target_fys:
                    target_fys = [max(fy_periods)]
                shards = [
                    (fy, fy_periods[fy], ag_id, ag_tag)
                    for fy in target_fys
                    for ag_id, ag_tag in FILE_C_AGENCY_SHARDS
                ]
                print(f"Downloading File C across {len(shards)} agency shards (FYs={target_fys})", flush=True)

                def _fetch_shard(shard: tuple[int, int, str, str]) -> list[str]:
                    fy, period, ag_id, ag_tag = shard
                    zp = os.path.join(stage, f"file_c_fy{fy}_{ag_tag}.zip")
                    nbytes = _generate_and_download_account_zip(
                        "award_financial",
                        fy,
                        period,
                        zp,
                        agency=ag_id,
                    )
                    if nbytes <= 0 or not os.path.exists(zp):
                        return []
                    extracted = _extract_csvs(zp, csv_dir, f"fy{fy}_{ag_tag}")
                    os.unlink(zp)
                    return extracted

                all_csvs = []
                shard_errors: list[str] = []
                with concurrent.futures.ThreadPoolExecutor(max_workers=4) as ex:
                    futs = {ex.submit(_fetch_shard, sh): sh for sh in shards}
                    for fut in concurrent.futures.as_completed(futs):
                        sh = futs[fut]
                        try:
                            all_csvs.extend(fut.result())
                        except Exception as sh_exc:  # noqa: BLE001
                            msg = f"{sh[3]} FY{sh[0]}: {sh_exc}"
                            print(f"  ERROR shard {msg}", flush=True)
                            shard_errors.append(msg)
                if shard_errors:
                    raise RuntimeError(f"File C shard errors ({len(shard_errors)}/{len(shards)}): {'; '.join(shard_errors[:5])}")
                if not all_csvs:
                    raise RuntimeError("No CSVs extracted for File C")
                print(f"Extracted {len(all_csvs)} File C CSV shards; loading into DuckDB", flush=True)
                con.execute(
                    f"""
                    CREATE OR REPLACE TEMP TABLE t_file_c AS
                    SELECT * FROM read_csv(
                        '{os.path.join(csv_dir, "*.csv")}',
                        header=true,
                        all_varchar=true,
                        union_by_name=true,
                        null_padding=true,
                        parallel=false,
                        ignore_errors=true
                    )
                    """
                )
                raw_cols = { _snake(r[0]): r[0] for r in con.execute("DESCRIBE t_file_c").fetchall() }
                oblig_col = raw_cols.get("transaction_obligated_amount")
                outlay_col = raw_cols.get("gross_outlay_amount_by_award_cpe")
                extras: list[str] = []
                if oblig_col:
                    extras.append(f"TRY_CAST({sql_ident(oblig_col)} AS DOUBLE) AS obligated_amount_num")
                if outlay_col:
                    extras.append(f"TRY_CAST({sql_ident(outlay_col)} AS DOUBLE) AS gross_outlay_cpe_num")
                if oblig_col and outlay_col:
                    extras.append(
                        f"(COALESCE(TRY_CAST({sql_ident(oblig_col)} AS DOUBLE), 0.0) "
                        f"- COALESCE(TRY_CAST({sql_ident(outlay_col)} AS DOUBLE), 0.0)) AS unliquidated_ar_gap_usd"
                    )
                sql, _ = _norm_select(con, "t_file_c", extra_exprs=extras, wm=wm)
                rows, idxs = publish_duckdb_query_to_lance(
                    con,
                    sql,
                    uri,
                    btree_cols=[
                        "treasury_account_symbol",
                        "federal_account_symbol",
                        "award_id_piid",
                        "award_id_fain",
                        "recipient_uei",
                    ],
                    bitmap_cols=[
                        "funding_agency_code",
                        "awarding_agency_code",
                        "disaster_emergency_fund_code",
                    ],
                    stage_root=stage,
                )
                ledger_finish(LEDGER_TABLE, rid, feed=FEED, dataset=ds, dataset_uri=uri, status="success", rows_written=rows, indices_built=idxs, watermark=wm)
                results[ds] = rows
                con.execute("DROP TABLE IF EXISTS t_file_c")
                shutil.rmtree(csv_dir, ignore_errors=True)
            except Exception as exc:  # noqa: BLE001
                errors[ds] = str(exc)
                ledger_finish(LEDGER_TABLE, rid, feed=FEED, dataset=ds, dataset_uri=uri, status="error", rows_written=0, indices_built=[], watermark=wm, error=str(exc))

        status = "error" if errors else "success"
        payload = {"status": status, "feed": FEED, "rows": sum(results.values()), "datasets": results, "errors": errors}
        post_trigger_callback(trigger_callback_url, payload)
        if errors:
            raise RuntimeError(f"usaspending account financials errors: {errors}")
        return payload
    finally:
        con.close()
        shutil.rmtree(stage, ignore_errors=True)


@app.function(
    secrets=MODAL_SECRETS,
    cpu=8,
    memory=32768,
    ephemeral_disk=524288,
    timeout=7200,
    retries=0,
)
def ingest_assistance_awards(trigger_callback_url: str | None = None) -> dict:
    import duckdb
    import requests

    stage = tempfile.mkdtemp(prefix="usa_faabs_")
    wm = utc_watermark()
    con = duckdb.connect(":memory:")
    con.execute("PRAGMA threads=8;")
    con.execute(f"PRAGMA temp_directory='{stage}';")
    ds = "usaspending_assistance_awards"
    uri = ACTIVE_BASE + ds + "/"
    rid = ledger_start(LEDGER_TABLE, FEED, ds, uri)
    csv_dir = os.path.join(stage, "faabs_csvs")
    try:
        full_urls: list[tuple[int, str, str]] = []
        for fy in (2025, 2026, 2027):
            r = requests.post(
                "https://api.usaspending.gov/api/v2/bulk_download/list_monthly_files/",
                json={"agency": "all", "fiscal_year": fy, "type": "assistance"},
                headers=JSON_HEADERS,
                timeout=30,
            )
            r.raise_for_status()
            for item in r.json().get("monthly_files", []):
                fname = str(item.get("file_name") or "")
                url = str(item.get("url") or "")
                if "Delta" not in fname and "Full" in fname and url:
                    full_urls.append((fy, fname, url))
        if not full_urls:
            raise RuntimeError("No Full assistance ZIP files returned by USAspending list_monthly_files")

        all_csvs: list[str] = []
        for fy, fname, url in full_urls:
            print(f"Downloading assistance archive FY{fy}: {fname}", flush=True)
            zp = os.path.join(stage, fname)
            download_to_file(url, zp, headers={"User-Agent": JSON_HEADERS["User-Agent"]}, timeout=(30, 900))
            extracted = _extract_csvs(zp, csv_dir, f"fy{fy}")
            os.unlink(zp)
            all_csvs.extend(extracted)
        if not all_csvs:
            raise RuntimeError("No CSVs extracted from assistance archives")

        con.execute(
            f"""
            CREATE OR REPLACE TEMP TABLE t_faabs AS
            SELECT * FROM read_csv(
                '{os.path.join(csv_dir, "*.csv")}',
                header=true,
                all_varchar=true,
                union_by_name=true,
                null_padding=true,
                parallel=false,
                ignore_errors=true
            )
            """
        )
        raw_cols = { _snake(r[0]): r[0] for r in con.execute("DESCRIBE t_faabs").fetchall() }
        extras: list[str] = []
        for src_col, out_col in [
            ("federal_action_obligation", "federal_action_obligation_num"),
            ("total_obligated_amount", "total_obligated_amount_num"),
            ("face_value_of_loan", "face_value_of_loan_num"),
            ("non_federal_funding_amount", "non_federal_funding_amount_num"),
        ]:
            if src_col in raw_cols:
                extras.append(f"TRY_CAST({sql_ident(raw_cols[src_col])} AS DOUBLE) AS {out_col}")
        sql, _ = _norm_select(con, "t_faabs", extra_exprs=extras, wm=wm)
        rows, idxs = publish_duckdb_query_to_lance(
            con,
            sql,
            uri,
            btree_cols=[
                "assistance_transaction_unique_key",
                "award_id_fain",
                "recipient_uei",
                "cfda_number",
                "action_date",
            ],
            bitmap_cols=[
                "assistance_type_code",
                "awarding_agency_code",
                "funding_agency_code",
                "recipient_state_code",
            ],
            stage_root=stage,
        )
        ledger_finish(LEDGER_TABLE, rid, feed=FEED, dataset=ds, dataset_uri=uri, status="success", rows_written=rows, indices_built=idxs, watermark=wm)
        payload = {"status": "success", "feed": FEED, "rows": rows, "datasets": {ds: rows}}
        post_trigger_callback(trigger_callback_url, payload)
        return payload
    except Exception as exc:  # noqa: BLE001
        ledger_finish(LEDGER_TABLE, rid, feed=FEED, dataset=ds, dataset_uri=uri, status="error", rows_written=0, indices_built=[], watermark=wm, error=str(exc))
        post_trigger_callback(trigger_callback_url, {"status": "error", "feed": FEED, "rows": 0, "error": str(exc)})
        raise
    finally:
        con.close()
        shutil.rmtree(stage, ignore_errors=True)
