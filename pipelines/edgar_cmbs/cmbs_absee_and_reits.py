"""SEC EDGAR Form ABS-EE (CMBS loan/property XML disclosures) & Real Estate / REIT XBRL facts.

Modal app: ``edgar-cmbs-pipelines`` (ledger: ``ops.edgar_cmbs_runs``).
Outputs (Gen-3 Lance v2.1 on Cloudflare R2):
  - ``s3://data-sink/active/edgar_cmbs_loans/``
  - ``s3://data-sink/active/edgar_cmbs_properties/``
  - ``s3://data-sink/active/edgar_reit_cre_financials/``
"""

from __future__ import annotations

import concurrent.futures
import json
import os
import re
import shutil
import tempfile
import threading
import time
import xml.etree.ElementTree as ET
import zipfile

import modal

from pipelines._shared.public_ingest_common import (
    ACTIVE_BASE,
    MODAL_SECRETS,
    build_ingest_image,
    ledger_finish,
    ledger_start,
    post_trigger_callback,
    publish_duckdb_query_to_lance,
    utc_watermark,
)

FEED = "edgar_cmbs"
LEDGER_TABLE = "edgar_cmbs_runs"
SEC_UA = "CoreXDataEngine research-ingest@corex-ops.io"

# REITs, real-estate operators/developers, and commercial mortgage finance SICs
REIT_CRE_SICS = {
    "6798", "6500", "6510", "6512", "6513", "6519",
    "6531", "6532", "6552", "6159", "6199",
}

image = build_ingest_image(local_packages=("pipelines.edgar_cmbs",))
app = modal.App("edgar-cmbs-pipelines", image=image)


class _SecRateLimiter:
    """Thread-safe token-spacing limiter staying well under SEC's 10 req/s ceiling."""

    def __init__(self, rps: float = 7.0) -> None:
        self._interval = 1.0 / rps
        self._lock = threading.Lock()
        self._next = 0.0

    def acquire(self) -> None:
        with self._lock:
            now = time.monotonic()
            if now < self._next:
                sleep_for = self._next - now
                self._next += self._interval
            else:
                sleep_for = 0.0
                self._next = now + self._interval
        if sleep_for > 0:
            time.sleep(sleep_for)


def _sec_get_bytes(url: str, limiter: _SecRateLimiter, *, allow_404: bool = False, max_bytes: int | None = None) -> bytes | None:
    import requests

    hdrs = {"User-Agent": SEC_UA}
    if max_bytes is not None:
        hdrs["Range"] = f"bytes=0-{max_bytes - 1}"
    last_exc: Exception | None = None
    for attempt in range(4):
        limiter.acquire()
        try:
            r = requests.get(url, headers=hdrs, timeout=(15, 120))
            if allow_404 and r.status_code == 404:
                return None
            if r.status_code in (429, 500, 502, 503, 504):
                time.sleep(2 * (attempt + 1))
                last_exc = RuntimeError(f"HTTP {r.status_code}")
                continue
            r.raise_for_status()
            return r.content
        except Exception as exc:  # noqa: BLE001
            last_exc = exc
            time.sleep(2 * (attempt + 1))
    if allow_404:
        return None
    raise RuntimeError(f"SEC GET failed after retries: {url}: {last_exc}")


def _sec_download_file(url: str, dest: str, limiter: _SecRateLimiter) -> int:
    import requests

    os.makedirs(os.path.dirname(dest) or ".", exist_ok=True)
    hdrs = {"User-Agent": SEC_UA}
    last_exc: Exception | None = None
    for attempt in range(4):
        limiter.acquire()
        try:
            n = 0
            with requests.get(url, headers=hdrs, stream=True, timeout=(20, 300)) as r:
                if r.status_code in (429, 500, 502, 503, 504):
                    time.sleep(3 * (attempt + 1))
                    last_exc = RuntimeError(f"HTTP {r.status_code}")
                    continue
                r.raise_for_status()
                with open(dest, "wb") as fh:
                    for chunk in r.iter_content(chunk_size=1 << 20):
                        if chunk:
                            fh.write(chunk)
                            n += len(chunk)
            return n
        except Exception as exc:  # noqa: BLE001
            last_exc = exc
            time.sleep(3 * (attempt + 1))
    raise RuntimeError(f"SEC download failed: {url}: {last_exc}")


def _strip_ns(tag: str) -> str:
    return tag.rsplit("}", 1)[-1] if "}" in tag else tag


def _extract_cmbs_xml(xml_bytes: bytes, meta: dict[str, str]) -> tuple[list[dict], list[dict]]:
    """Parse one SEC ABS-EE CMBS XML exhibit into (loan_rows, property_rows)."""
    import io

    loans: list[dict] = []
    props: list[dict] = []
    try:
        it = ET.iterparse(io.BytesIO(xml_bytes), events=("end",))
        for _event, elem in it:
            if _strip_ns(elem.tag) != "assets":
                continue
            loan_kv: dict[str, str] = {}
            prop_elems: list[ET.Element] = []
            for child in list(elem):
                ctag = _strip_ns(child.tag)
                if ctag == "property":
                    prop_elems.append(child)
                elif child.text and child.text.strip():
                    loan_kv[ctag] = child.text.strip()

            asset_num = loan_kv.get("assetNumber")
            loan_row = {
                "cik10": meta["cik10"],
                "trust_name": meta["trust_name"],
                "accession_number": meta["accession_number"],
                "filing_date": meta["filing_date"],
                "reporting_period_begin": loan_kv.get("reportingPeriodBeginningDate"),
                "reporting_period_end": loan_kv.get("reportingPeriodEndDate"),
                "asset_number": asset_num,
                "originator_name": loan_kv.get("originatorName"),
                "origination_date": loan_kv.get("originationDate"),
                "original_loan_amount": loan_kv.get("originalLoanAmount"),
                "scheduled_principal_balance": loan_kv.get("scheduledPrincipalBalanceSecuritizationAmount") or loan_kv.get("scheduledPrincipalBalanceAmount"),
                "actual_ending_balance": loan_kv.get("reportPeriodEndActualBalanceAmount") or loan_kv.get("reportPeriodEndScheduledLoanBalanceAmount"),
                "maturity_date": loan_kv.get("maturityDate"),
                "original_interest_rate": loan_kv.get("originalInterestRatePercentage"),
                "current_interest_rate": loan_kv.get("reportPeriodInterestRatePercentage") or loan_kv.get("interestRateSecuritizationPercentage"),
                "interest_rate_type_code": loan_kv.get("originalInterestRateTypeCode"),
                "interest_only_indicator": loan_kv.get("interestOnlyIndicator"),
                "balloon_indicator": loan_kv.get("balloonIndicator"),
                "prepayment_lockout_end_date": loan_kv.get("prepaymentLockOutEndDate"),
                "yield_maintenance_end_date": loan_kv.get("yieldMaintenanceEndDate"),
                "defeasance_option_start_date": loan_kv.get("defeasanceOptionStartDate"),
                "payment_status_loan_code": loan_kv.get("paymentStatusLoanCode"),
                "most_recent_special_servicer_transfer_date": loan_kv.get("mostRecentSpecialServicerTransferDate"),
                "master_servicer_return_date": loan_kv.get("mostRecentMasterServicerReturnDate"),
                "primary_servicer_name": loan_kv.get("primaryServicerName"),
                "workout_strategy_code": loan_kv.get("workoutStrategyCode"),
                "modification_indicator": loan_kv.get("modifiedIndicator"),
                "number_properties": loan_kv.get("NumberProperties") or loan_kv.get("NumberPropertiesSecuritization"),
                "raw_loan_json": json.dumps(loan_kv, separators=(",", ":")),
            }
            loans.append(loan_row)

            def _emit_prop(pkv: dict[str, str]) -> None:
                props.append(
                    {
                        "cik10": meta["cik10"],
                        "trust_name": meta["trust_name"],
                        "accession_number": meta["accession_number"],
                        "filing_date": meta["filing_date"],
                        "asset_number": asset_num,
                        "reporting_period_end": loan_kv.get("reportingPeriodEndDate"),
                        "property_name": pkv.get("propertyName"),
                        "property_address": pkv.get("propertyAddress"),
                        "property_city": pkv.get("propertyCity"),
                        "property_state": pkv.get("propertyState"),
                        "property_zip": pkv.get("propertyZip"),
                        "property_county": pkv.get("propertyCounty"),
                        "property_type_code": pkv.get("propertyTypeCode"),
                        "net_rentable_sq_ft": pkv.get("netRentableSquareFeetNumber") or pkv.get("netRentableSquareFeetSecuritizationNumber"),
                        "units_beds_rooms": pkv.get("unitsBedsRoomsNumber") or pkv.get("unitsBedsRoomsSecuritizationNumber"),
                        "year_built": pkv.get("yearBuiltNumber"),
                        "year_renovated": pkv.get("yearLastRenovatedNumber"),
                        "valuation_securitization_amount": pkv.get("valuationSecuritizationAmount"),
                        "most_recent_valuation_amount": pkv.get("mostRecentValuationAmount"),
                        "most_recent_valuation_date": pkv.get("mostRecentValuationDate"),
                        "securitization_noi": pkv.get("netOperatingIncomeSecuritizationAmount"),
                        "most_recent_noi": pkv.get("mostRecentNetOperatingIncomeAmount"),
                        "securitization_ncf": pkv.get("netCashFlowFlowSecuritizationAmount") or pkv.get("netCashFlowSecuritizationAmount"),
                        "most_recent_ncf": pkv.get("mostRecentNetCashFlowAmount"),
                        "securitization_dscr_noi": pkv.get("DSCRNOISecuritizationPercentage") or pkv.get("dscrNOISecuritizationPercentage"),
                        "most_recent_dscr_noi": pkv.get("mostRecentDebtServiceCoverageNOIPercentage"),
                        "securitization_dscr_ncf": pkv.get("DSCRNCFSecuritizationPercentage") or pkv.get("dscrNCFSecuritizationPercentage"),
                        "most_recent_dscr_ncf": pkv.get("mostRecentDebtServiceCoverageNCFPercentage"),
                        "most_recent_physical_occupancy_pct": pkv.get("mostRecentPhysicalOccupancyPercentage") or pkv.get("physicalOccupancySecuritizationPercentage"),
                        "most_recent_revenue": pkv.get("mostRecentRevenueAmount"),
                        "most_recent_operating_expenses": pkv.get("mostRecentOperatingExpensesAmount"),
                        "largest_tenant": pkv.get("largestTenant"),
                        "largest_tenant_sq_ft": pkv.get("squareFeetLargestTenantNumber"),
                        "largest_tenant_lease_expiration": pkv.get("leaseExpirationLargestTenantDate"),
                        "raw_property_json": json.dumps(pkv, separators=(",", ":")),
                    }
                )

            if prop_elems:
                for pe in prop_elems:
                    pkv = {
                        _strip_ns(c.tag): c.text.strip()
                        for c in list(pe)
                        if c.text and c.text.strip()
                    }
                    _emit_prop(pkv)
            elif any(k in loan_kv for k in ("propertyName", "propertyAddress", "propertyTypeCode")):
                _emit_prop(loan_kv)
            elem.clear()
    except ET.ParseError as exc:
        print(f"  WARN XML parse {meta['accession_number']}: {exc}", flush=True)
    return loans, props


def _pick_asset_xml(items: list[dict]) -> str | None:
    xmls = [str(it.get("name", "")) for it in items if str(it.get("name", "")).lower().endswith(".xml")]
    if not xmls:
        return None
    for name in xmls:
        low = name.lower()
        if "102" in low or "exh_102" in low or "asset" in low:
            if "103" not in low and "schema" not in low:
                return name
    # Fallback: pick largest non-103 xml
    candidates = [it for it in items if str(it.get("name", "")).lower().endswith(".xml") and "103" not in str(it.get("name", "")).lower()]
    if not candidates:
        return xmls[0]
    candidates.sort(key=lambda x: int(x.get("size") or 0), reverse=True)
    return str(candidates[0]["name"])


@app.function(
    secrets=MODAL_SECRETS,
    cpu=8,
    memory=32768,
    ephemeral_disk=524288,
    timeout=5400,
    retries=0,
)
def ingest_cmbs_absee(trigger_callback_url: str | None = None) -> dict:
    import duckdb

    stage = tempfile.mkdtemp(prefix="edgar_cmbs_")
    wm = utc_watermark()
    loans_uri = ACTIVE_BASE + "edgar_cmbs_loans/"
    props_uri = ACTIVE_BASE + "edgar_cmbs_properties/"
    rid_l = ledger_start(LEDGER_TABLE, FEED, "edgar_cmbs_loans", loans_uri)
    rid_p = ledger_start(LEDGER_TABLE, FEED, "edgar_cmbs_properties", props_uri)
    limiter = _SecRateLimiter(rps=7.0)

    try:
        # 1. Scan full-index master.idx across 2017..2026 for ABS-EE / ABS-EE/A filings
        by_cik: dict[str, list[tuple[str, str, str]]] = {}
        for yr in range(2017, 2027):
            for q in (1, 2, 3, 4):
                url = f"https://www.sec.gov/Archives/edgar/full-index/{yr}/QTR{q}/master.idx"
                raw = _sec_get_bytes(url, limiter, allow_404=True)
                if not raw:
                    continue
                for line in raw.decode("latin-1", errors="ignore").splitlines():
                    if "|ABS-EE|" not in line and "|ABS-EE/A|" not in line:
                        continue
                    parts = line.split("|")
                    if len(parts) < 5:
                        continue
                    cik, trust_name, _ftype, fdate, fname = parts[0].strip(), parts[1].strip(), parts[2], parts[3].strip(), parts[4].strip()
                    by_cik.setdefault(cik, []).append((fdate, fname, trust_name))

        print(f"[edgar_cmbs] discovered {len(by_cik):,} distinct ABS-EE CIKs (2017-2026)", flush=True)

        # Keep latest 2 candidate filings per CIK (newest first)
        cik_candidates = []
        for cik, recs in by_cik.items():
            recs.sort(key=lambda t: (t[0], t[1]), reverse=True)
            cik_candidates.append((cik, recs[:2]))

        loans_path = os.path.join(stage, "loans.jsonl")
        props_path = os.path.join(stage, "properties.jsonl")
        write_lock = threading.Lock()
        stats = {"checked": 0, "cmbs_trusts": 0, "skipped_non_cmbs": 0, "errors": 0, "loans": 0, "props": 0}

        def _process_cik(item: tuple[str, list[tuple[str, str, str]]]) -> tuple[list[dict], list[dict], str]:
            cik, recs = item
            for fdate, fname, trust_name in recs:
                acc_dash = fname.split("/")[-1].replace(".txt", "")
                acc_nodash = acc_dash.replace("-", "")
                idx_url = f"https://www.sec.gov/Archives/edgar/data/{cik}/{acc_nodash}/index.json"
                idx_raw = _sec_get_bytes(idx_url, limiter, allow_404=True)
                if not idx_raw:
                    continue
                try:
                    items = json.loads(idx_raw).get("directory", {}).get("item", [])
                except Exception:  # noqa: BLE001
                    continue
                xml_name = _pick_asset_xml(items)
                if not xml_name:
                    continue
                xml_url = f"https://www.sec.gov/Archives/edgar/data/{cik}/{acc_nodash}/{xml_name}"
                # Quick header sniff: skip non-CMBS (auto, card, RMBS, equipment) immediately
                head = _sec_get_bytes(xml_url, limiter, allow_404=True, max_bytes=2048)
                if not head:
                    continue
                head_low = head.decode("utf-8", errors="ignore").lower()
                if "absee/cmbs/assetdata" not in head_low:
                    return [], [], "non_cmbs"
                full_xml = _sec_get_bytes(xml_url, limiter, allow_404=True)
                if not full_xml:
                    continue
                meta = {
                    "cik10": cik.zfill(10),
                    "trust_name": trust_name,
                    "accession_number": acc_dash,
                    "filing_date": fdate,
                }
                ls, ps = _extract_cmbs_xml(full_xml, meta)
                return ls, ps, "cmbs"
            return [], [], "no_xml"

        with open(loans_path, "w", encoding="utf-8") as lf, open(props_path, "w", encoding="utf-8") as pf:
            with concurrent.futures.ThreadPoolExecutor(max_workers=6) as ex:
                futs = {ex.submit(_process_cik, c): c[0] for c in cik_candidates}
                for fut in concurrent.futures.as_completed(futs):
                    stats["checked"] += 1
                    try:
                        ls, ps, kind = fut.result()
                    except Exception as exc:  # noqa: BLE001
                        stats["errors"] += 1
                        if stats["errors"] <= 10:
                            print(f"  WARN CIK {futs[fut]}: {exc}", flush=True)
                        continue
                    if kind == "cmbs":
                        stats["cmbs_trusts"] += 1
                        with write_lock:
                            for r in ls:
                                lf.write(json.dumps(r, separators=(",", ":")) + "\n")
                            for r in ps:
                                pf.write(json.dumps(r, separators=(",", ":")) + "\n")
                            stats["loans"] += len(ls)
                            stats["props"] += len(ps)
                    elif kind == "non_cmbs":
                        stats["skipped_non_cmbs"] += 1
                    if stats["checked"] % 150 == 0 or stats["checked"] == len(cik_candidates):
                        print(f"[edgar_cmbs] progress {stats['checked']}/{len(cik_candidates)} {stats}", flush=True)

        if stats["loans"] == 0:
            raise RuntimeError(f"Zero CMBS loans parsed across {stats['checked']} CIKs: {stats}")

        con = duckdb.connect(":memory:")
        con.execute("PRAGMA threads=8;")
        con.execute(f"PRAGMA temp_directory='{stage}';")
        try:
            n_loans, idx_l = publish_duckdb_query_to_lance(
                con,
                f"SELECT * FROM read_json_auto('{loans_path}', maximum_object_size=33554432, sample_size=-1)",
                loans_uri,
                btree_cols=["cik10", "accession_number", "maturity_date", "asset_number"],
                bitmap_cols=["payment_status_loan_code", "interest_only_indicator", "balloon_indicator", "modification_indicator"],
                stage_root=stage,
            )
            n_props, idx_p = publish_duckdb_query_to_lance(
                con,
                f"SELECT * FROM read_json_auto('{props_path}', maximum_object_size=33554432, sample_size=-1)",
                props_uri,
                btree_cols=["cik10", "accession_number", "property_zip", "asset_number"],
                bitmap_cols=["property_state", "property_type_code"],
                stage_root=stage,
            )
        finally:
            con.close()

        ledger_finish(LEDGER_TABLE, rid_l, feed=FEED, dataset="edgar_cmbs_loans", dataset_uri=loans_uri, status="success", rows_written=n_loans, indices_built=idx_l, watermark=wm)
        ledger_finish(LEDGER_TABLE, rid_p, feed=FEED, dataset="edgar_cmbs_properties", dataset_uri=props_uri, status="success", rows_written=n_props, indices_built=idx_p, watermark=wm)
        res = {"status": "success", "feed": FEED, "loans": n_loans, "properties": n_props, "cmbs_trusts": stats["cmbs_trusts"], "rows": n_loans + n_props}
        post_trigger_callback(trigger_callback_url, res)
        return res
    except Exception as exc:
        err = f"{type(exc).__name__}: {exc}"
        ledger_finish(LEDGER_TABLE, rid_l, feed=FEED, dataset="edgar_cmbs_loans", dataset_uri=loans_uri, status="error", rows_written=0, indices_built=[], watermark=wm, error=err)
        ledger_finish(LEDGER_TABLE, rid_p, feed=FEED, dataset="edgar_cmbs_properties", dataset_uri=props_uri, status="error", rows_written=0, indices_built=[], watermark=wm, error=err)
        post_trigger_callback(trigger_callback_url, {"status": "error", "feed": FEED, "rows": 0, "error": err[:400]})
        raise
    finally:
        shutil.rmtree(stage, ignore_errors=True)


@app.function(
    secrets=MODAL_SECRETS,
    cpu=8,
    memory=32768,
    ephemeral_disk=524288,
    timeout=3600,
    retries=0,
)
def ingest_reit_cre_xbrl(trigger_callback_url: str | None = None) -> dict:
    import duckdb

    stage = tempfile.mkdtemp(prefix="edgar_reit_xbrl_")
    wm = utc_watermark()
    uri = ACTIVE_BASE + "edgar_reit_cre_financials/"
    rid = ledger_start(LEDGER_TABLE, FEED, "edgar_reit_cre_financials", uri)
    limiter = _SecRateLimiter(rps=5.0)
    try:
        sub_zip = os.path.join(stage, "submissions.zip")
        print("[reit_xbrl] downloading submissions.zip ...", flush=True)
        _sec_download_file("https://www.sec.gov/Archives/edgar/daily-index/bulkdata/submissions.zip", sub_zip, limiter)

        target_ciks: dict[str, dict[str, str | None]] = {}
        with zipfile.ZipFile(sub_zip) as zf:
            for name in zf.namelist():
                if not re.fullmatch(r"CIK\d{10}\.json", name):
                    continue
                data = json.loads(zf.read(name))
                sic = str(data.get("sic") or "").strip()
                if sic in REIT_CRE_SICS:
                    tickers = data.get("tickers") or []
                    target_ciks[name] = {
                        "cik10": str(data.get("cik") or name[3:13]).zfill(10),
                        "entity_name": data.get("name"),
                        "sic": sic,
                        "sic_description": data.get("sicDescription"),
                        "ticker": tickers[0] if tickers else None,
                        "state_of_incorporation": data.get("stateOfIncorporation"),
                    }
        os.unlink(sub_zip)
        print(f"[reit_xbrl] matched {len(target_ciks):,} REIT/CRE/mortgage CIKs", flush=True)

        facts_zip = os.path.join(stage, "companyfacts.zip")
        print("[reit_xbrl] downloading companyfacts.zip ...", flush=True)
        _sec_download_file("https://www.sec.gov/Archives/edgar/daily-index/xbrl/companyfacts.zip", facts_zip, limiter)

        out_jsonl = os.path.join(stage, "reit_facts.jsonl")
        emitted = 0
        with zipfile.ZipFile(facts_zip) as zf, open(out_jsonl, "w", encoding="utf-8") as out:
            names_in_zip = set(zf.namelist())
            for fname, meta in target_ciks.items():
                if fname not in names_in_zip:
                    continue
                try:
                    payload = json.loads(zf.read(fname))
                except Exception:  # noqa: BLE001
                    continue
                facts = payload.get("facts") or {}
                for taxonomy, concepts in facts.items():
                    if taxonomy not in ("us-gaap", "dei", "ifrs-full"):
                        continue
                    for concept, cbody in concepts.items():
                        label = cbody.get("label")
                        units = cbody.get("units") or {}
                        for unit, entries in units.items():
                            for e in entries:
                                end_dt = e.get("end")
                                if not end_dt or str(end_dt) < "2018-01-01":
                                    continue
                                row = {
                                    "cik10": meta["cik10"],
                                    "entity_name": meta["entity_name"],
                                    "sic": meta["sic"],
                                    "sic_description": meta["sic_description"],
                                    "ticker": meta["ticker"],
                                    "state_of_incorporation": meta["state_of_incorporation"],
                                    "taxonomy": taxonomy,
                                    "concept": concept,
                                    "label": label,
                                    "unit": unit,
                                    "end_date": str(end_dt),
                                    "start_date": str(e.get("start")) if e.get("start") else None,
                                    "val": str(e.get("val")) if e.get("val") is not None else None,
                                    "fy": str(e.get("fy")) if e.get("fy") is not None else None,
                                    "fp": e.get("fp"),
                                    "form": e.get("form"),
                                    "frame": e.get("frame"),
                                    "accn": e.get("accn"),
                                    "filed": e.get("filed"),
                                }
                                out.write(json.dumps(row, separators=(",", ":")) + "\n")
                                emitted += 1
        os.unlink(facts_zip)
        print(f"[reit_xbrl] emitted {emitted:,} XBRL fact rows", flush=True)

        con = duckdb.connect(":memory:")
        con.execute("PRAGMA threads=8;")
        con.execute(f"PRAGMA temp_directory='{stage}';")
        try:
            rows, idxs = publish_duckdb_query_to_lance(
                con,
                f"SELECT * FROM read_json_auto('{out_jsonl}', maximum_object_size=33554432, sample_size=-1)",
                uri,
                btree_cols=["cik10", "concept", "end_date"],
                bitmap_cols=["sic", "form", "taxonomy"],
                stage_root=stage,
            )
        finally:
            con.close()

        ledger_finish(LEDGER_TABLE, rid, feed=FEED, dataset="edgar_reit_cre_financials", dataset_uri=uri, status="success", rows_written=rows, indices_built=idxs, watermark=wm)
        res = {"status": "success", "feed": FEED, "dataset": "edgar_reit_cre_financials", "rows": rows, "ciks": len(target_ciks)}
        post_trigger_callback(trigger_callback_url, res)
        return res
    except Exception as exc:
        err = f"{type(exc).__name__}: {exc}"
        ledger_finish(LEDGER_TABLE, rid, feed=FEED, dataset="edgar_reit_cre_financials", dataset_uri=uri, status="error", rows_written=0, indices_built=[], watermark=wm, error=err)
        post_trigger_callback(trigger_callback_url, {"status": "error", "feed": FEED, "rows": 0, "error": err[:400]})
        raise
    finally:
        shutil.rmtree(stage, ignore_errors=True)
