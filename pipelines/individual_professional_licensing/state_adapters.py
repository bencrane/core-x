"""Extended 50-state + DC Real Estate, Insurance Producer, and Coverage Audit adapters.

Implements zero-CAPTCHA bulk download and public REST/HTML API adapters uncovered during
the 50-state + DC licensing audit, plus pure-stdlib OpenXML (.xlsx) and OpenDocument (.ods)
streaming CSV converters and the 102-row (51 jurisdictions x 2 domains) coverage audit table.
"""

from __future__ import annotations

import asyncio
import concurrent.futures
import csv
import html
import io
import json
import os
import re
import time
import urllib.parse
import xml.etree.ElementTree as ET
import zipfile
from typing import Any

from pipelines._shared.public_ingest_common import (
    BROWSER_UA,
    curl_download_to_file,
    download_to_file,
)

# 29 non-bulk NAIC SBS jurisdictions (IL, IA, VT already have full-state bulk files)
NAIC_SBS_API_JURISDICTIONS: tuple[str, ...] = (
    "AL",
    "AK",
    "AZ",
    "AR",
    "CT",
    "DE",
    "DC",
    "HI",
    "ID",
    "KS",
    "MD",
    "MA",
    "MO",
    "MT",
    "NE",
    "NH",
    "NJ",
    "NM",
    "NC",
    "ND",
    "OK",
    "OR",
    "RI",
    "SC",
    "SD",
    "TN",
    "WV",
    "WI",
)

NAIC_SBS_ALL_US_JURISDICTIONS: frozenset[str] = frozenset(
    NAIC_SBS_API_JURISDICTIONS + ("IL", "IA", "VT")
)

NAIC_SBS_BASE_URL = "https://api.prod.naic.org/sbs-external-lookup-api"


# ---------------------------------------------------------------------------
# Shared SQL & File Conversion Helpers
# ---------------------------------------------------------------------------


def _alpha_token_sql(expr: str) -> str:
    return f"NULLIF(regexp_replace(upper(COALESCE(CAST({expr} AS VARCHAR), '')), '[^A-Z]+', '', 'g'), '')"


def _clean_str_sql(expr: str) -> str:
    return f"NULLIF(regexp_replace(trim(CAST({expr} AS VARCHAR)), '\\s+', ' ', 'g'), '')"


def clean_email_sql(expr: str) -> str:
    return (
        f"CASE "
        f"WHEN regexp_matches(lower(trim(COALESCE(CAST({expr} AS VARCHAR), ''))), '^[^@\\s]+@[^@\\s]+\\.[^@\\s]+$') "
        f"AND NOT regexp_matches(lower(trim(COALESCE(CAST({expr} AS VARCHAR), ''))), '^(none|na|n/a|noemail|null|test)@') "
        f"THEN lower(trim(CAST({expr} AS VARCHAR))) "
        f"ELSE NULL END"
    )


def clean_phone_sql(expr: str) -> str:
    digits = f"regexp_replace(trim(COALESCE(CAST({expr} AS VARCHAR), '')), '[^0-9]', '', 'g')"
    return (
        f"CASE "
        f"WHEN length({digits}) >= 7 AND NOT regexp_matches({digits}, '^(0+|9999999999|1111111111)$') "
        f"THEN {digits} ELSE NULL END"
    )


def excel_or_iso_date_sql(expr: str) -> str:
    s = f"trim(COALESCE(CAST({expr} AS VARCHAR), ''))"
    return (
        f"CASE "
        f"WHEN regexp_matches({s}, '^[0-9]+(\\.0+)?$') AND TRY_CAST({s} AS DOUBLE) BETWEEN 10000 AND 75000 "
        f"THEN strftime(DATE '1899-12-30' + CAST(TRY_CAST({s} AS DOUBLE) AS INTEGER), '%Y-%m-%d') "
        f"ELSE COALESCE("
        f"strftime(try_strptime(substr({s}, 1, 10), '%Y-%m-%d'), '%Y-%m-%d'), "
        f"strftime(try_strptime(split_part({s}, ' ', 1), '%m/%d/%Y'), '%Y-%m-%d'), "
        f"NULLIF(split_part({s}, ' ', 1), '')"
        f") END"
    )


def _download_with_fallback(url: str, dest: str, *, timeout: tuple[int, int] = (25, 300)) -> int:
    try:
        nb = download_to_file(url, dest, timeout=timeout, retries=2)
        if nb and nb > 0:
            return nb
    except Exception as exc:  # noqa: BLE001
        print(f"  WARN download fallback to curl_cffi for {url[:90]}: {exc}", flush=True)
    try:
        nb2 = curl_download_to_file(url, dest, timeout=timeout[1], retries=2)
        if nb2 and nb2 > 0:
            return int(nb2)
    except Exception as exc2:  # noqa: BLE001
        print(f"  WARN curl_cffi fallback to httpx(verify=False) for {url[:90]}: {exc2}", flush=True)
    import httpx

    total = 0
    with httpx.Client(
        timeout=float(timeout[1]),
        headers={"User-Agent": BROWSER_UA},
        follow_redirects=True,
        verify=False,
    ) as client:
        with client.stream("GET", url) as resp:
            resp.raise_for_status()
            with open(dest, "wb") as fh:
                for chunk in resp.iter_bytes(chunk_size=1024 * 1024):
                    fh.write(chunk)
                    total += len(chunk)
    return total


def _col_letters_to_idx(cell_ref: str) -> int:
    idx = 0
    for ch in cell_ref:
        if "A" <= ch <= "Z":
            idx = idx * 26 + (ord(ch) - ord("A") + 1)
        elif "a" <= ch <= "z":
            idx = idx * 26 + (ord(ch) - ord("a") + 1)
        else:
            break
    return max(0, idx - 1)


def xlsx_to_utf8_csv(xlsx_path: str, csv_path: str) -> int:
    """Stream-convert an .xlsx worksheet into clean RFC-4180 UTF-8 CSV with O(1) worksheet memory."""
    with zipfile.ZipFile(xlsx_path, "r") as zf:
        names = set(zf.namelist())
        shared: list[str] = []
        if "xl/sharedStrings.xml" in names:
            with zf.open("xl/sharedStrings.xml") as sf:
                for _event, elem in ET.iterparse(sf, events=("end",)):
                    if elem.tag.endswith("}si") or elem.tag == "si":
                        txt = "".join(
                            t.text or ""
                            for t in elem.iter()
                            if (t.tag.endswith("}t") or t.tag == "t")
                        )
                        shared.append(txt)
                        elem.clear()
        sheets = sorted(
            n for n in names if n.startswith("xl/worksheets/sheet") and n.endswith(".xml")
        )
        if not sheets:
            raise RuntimeError(f"No worksheet XML found inside {xlsx_path}")

        header: list[str] = []
        rows_written = 0
        with (
            zf.open(sheets[0]) as wf,
            open(csv_path, "w", encoding="utf-8", newline="") as out_fh,
        ):
            wtr = csv.writer(out_fh, quoting=csv.QUOTE_MINIMAL)
            for _event, elem in ET.iterparse(wf, events=("end",)):
                if not (elem.tag.endswith("}row") or elem.tag == "row"):
                    continue
                row_vals: list[str] = []
                for c in elem:
                    if not (c.tag.endswith("}c") or c.tag == "c"):
                        continue
                    ref = c.attrib.get("r", "")
                    c_idx = _col_letters_to_idx(ref) if ref else len(row_vals)
                    while len(row_vals) <= c_idx:
                        row_vals.append("")
                    ctype = c.attrib.get("t", "")
                    val = ""
                    if ctype == "inlineStr":
                        val = "".join(
                            t.text or ""
                            for t in c.iter()
                            if (t.tag.endswith("}t") or t.tag == "t")
                        )
                    else:
                        for sub in c:
                            if sub.tag.endswith("}v") or sub.tag == "v":
                                raw_v = sub.text or ""
                                if ctype == "s" and raw_v.isdigit():
                                    si_idx = int(raw_v)
                                    val = shared[si_idx] if 0 <= si_idx < len(shared) else ""
                                else:
                                    val = raw_v
                                break
                    row_vals[c_idx] = val.replace("\r", " ").replace("\n", " ").strip()
                elem.clear()
                if not any(row_vals):
                    continue
                if not header:
                    # Skip 1-cell title/banner rows (e.g. Ohio "As of 12/30/2026") before real table header
                    if sum(1 for x in row_vals if x) < 2:
                        continue
                    header = [
                        (h if h else f"col_{i}") for i, h in enumerate(row_vals)
                    ]
                    wtr.writerow(header)
                else:
                    if len(row_vals) < len(header):
                        row_vals.extend([""] * (len(header) - len(row_vals)))
                    wtr.writerow(row_vals[: len(header)])
                    rows_written += 1
        return rows_written


def ods_to_utf8_csv(ods_path: str, csv_path: str) -> int:
    """Stream-convert an OpenDocument (.ods) archive into clean RFC-4180 UTF-8 CSV."""
    with (
        zipfile.ZipFile(ods_path, "r") as zf,
        zf.open("content.xml") as cf,
        open(csv_path, "w", encoding="utf-8", newline="") as out_fh,
    ):
        wtr = csv.writer(out_fh, quoting=csv.QUOTE_MINIMAL)
        header: list[str] = []
        rows_written = 0
        for _event, elem in ET.iterparse(cf, events=("end",)):
            if not elem.tag.endswith("}table-row"):
                continue
            row_vals: list[str] = []
            for cell in elem:
                if not cell.tag.endswith("}table-cell"):
                    continue
                rep = 1
                for k, v in cell.attrib.items():
                    if k.endswith("}number-columns-repeated") and v.isdigit():
                        rep = min(int(v), 64)
                        break
                ps = ["".join(p.itertext()) for p in cell if p.tag.endswith("}p")]
                txt = " ".join(ps).replace("\r", " ").replace("\n", " ").strip()
                for _ in range(rep):
                    row_vals.append(txt)
            while row_vals and row_vals[-1] == "":
                row_vals.pop()
            elem.clear()
            if not row_vals:
                continue
            if not header:
                header = [(h if h else f"col_{i}") for i, h in enumerate(row_vals)]
                wtr.writerow(header)
            else:
                if len(row_vals) < len(header):
                    row_vals.extend([""] * (len(header) - len(row_vals)))
                wtr.writerow(row_vals[: len(header)])
                rows_written += 1
        return rows_written


def parse_person_name_py(raw_name: str | None) -> tuple[str | None, str | None, str | None, str | None]:
    """Parse 'LAST, FIRST MIDDLE [JR]' or 'FIRST MIDDLE LAST [JR]' into (first, middle, last, suffix)."""
    if not raw_name:
        return None, None, None, None
    s = re.sub(r"\([^)]*\)", " ", raw_name)
    s = re.sub(r"\s+", " ", s).strip()
    if not s:
        return None, None, None, None

    suf_re = re.compile(r"(?:,|\s)+\b(JR\.?|SR\.?|II|III|IV|V)\b\.?$", flags=re.I)
    suffix: str | None = None
    m_suf = suf_re.search(s)
    if m_suf:
        suffix = m_suf.group(1).upper().rstrip(".")
        s = s[: m_suf.start()].strip(" ,")

    if "," in s:
        left, right = s.split(",", 1)
        m_lsuf = suf_re.search(left.strip())
        if m_lsuf and not suffix:
            suffix = m_lsuf.group(1).upper().rstrip(".")
            left = left.strip()[: m_lsuf.start()].strip()
        last = re.sub(r"[^A-Za-z' -]+", " ", left).strip().upper() or None
        rtoks = [t for t in re.sub(r"[^A-Za-z' -]+", " ", right).upper().split() if t]
        first = rtoks[0] if len(rtoks) >= 1 else None
        middle = " ".join(rtoks[1:]) if len(rtoks) >= 2 else None
        return first, middle, last, suffix

    toks = [t for t in re.sub(r"[^A-Za-z' -]+", " ", s).upper().split() if t]
    if len(toks) < 2:
        return None, None, (toks[0] if toks else None), suffix
    first = toks[0]
    last = toks[-1]
    middle = " ".join(toks[1:-1]) if len(toks) >= 3 else None
    return first, middle, last, suffix


def _write_standardized_re_jsonl_and_register(
    con,
    state_code: str,
    records: list[dict[str, Any]],
    stage: str,
    ingested_at_utc: str,
    register_fn,
) -> None:
    """Load pre-normalized Python dict records into DuckDB matching the 30-column multi_state_real_estate schema."""
    if not records:
        raise RuntimeError(f"0 records fetched for {state_code}")
    p = os.path.join(stage, f"re_api_{state_code.lower()}.jsonl")
    try:
        with open(p, "w", encoding="utf-8") as fh:
            for rec in records:
                fh.write(json.dumps(rec) + "\n")
        safe_p = p.replace("'", "''")
        st_l = state_code.lower()
        register_fn(
            state_code,
            f"""
            WITH raw AS (
                SELECT * FROM read_json(
                    '{safe_p}',
                    format='newline_delimited',
                    columns={{
                        'license_number': 'VARCHAR',
                        'license_type': 'VARCHAR',
                        'license_role': 'VARCHAR',
                        'is_individual_license': 'BOOLEAN',
                        'is_active': 'BOOLEAN',
                        'license_status': 'VARCHAR',
                        'full_name': 'VARCHAR',
                        'first_name': 'VARCHAR',
                        'middle_name': 'VARCHAR',
                        'last_name': 'VARCHAR',
                        'suffix': 'VARCHAR',
                        'brokerage_or_business_name': 'VARCHAR',
                        'email_address': 'VARCHAR',
                        'address': 'VARCHAR',
                        'city': 'VARCHAR',
                        'state': 'VARCHAR',
                        'postal_code': 'VARCHAR',
                        'county': 'VARCHAR',
                        'issue_date': 'VARCHAR',
                        'expiration_date': 'VARCHAR',
                        'source_feed': 'VARCHAR',
                        'phone_number': 'VARCHAR'
                    }}
                )
            )
            SELECT
                '{st_l}_re:' || trim(license_number) AS license_uid,
                '{state_code}' AS licensing_state,
                trim(license_number) AS license_number,
                {_clean_str_sql('license_type')} AS license_type,
                COALESCE(license_role, 'SALESPERSON') AS license_role,
                COALESCE(is_individual_license, true) AS is_individual_license,
                COALESCE(is_active, true) AS is_active,
                COALESCE(upper({_clean_str_sql('license_status')}), 'ACTIVE') AS license_status,
                COALESCE(
                    {_clean_str_sql('full_name')},
                    NULLIF(trim(concat_ws(' ', {_clean_str_sql('first_name')}, {_clean_str_sql('middle_name')}, {_clean_str_sql('last_name')}, {_clean_str_sql('suffix')})), '')
                ) AS full_name,
                upper({_clean_str_sql('first_name')}) AS first_name,
                upper({_clean_str_sql('middle_name')}) AS middle_name,
                CASE
                    WHEN COALESCE(is_individual_license, true) AND middle_name IS NOT NULL
                        THEN NULLIF(substr(COALESCE({_alpha_token_sql('middle_name')}, ''), 1, 1), '')
                    ELSE NULL
                END AS middle_initial,
                upper({_clean_str_sql('last_name')}) AS last_name,
                upper({_clean_str_sql('suffix')}) AS suffix,
                CASE
                    WHEN COALESCE(is_individual_license, true)
                         AND {_alpha_token_sql("split_part(COALESCE(first_name, ''), ' ', 1)")} IS NOT NULL
                         AND {_alpha_token_sql('last_name')} IS NOT NULL
                        THEN {_alpha_token_sql("split_part(COALESCE(first_name, ''), ' ', 1)")} || ' ' || {_alpha_token_sql('last_name')}
                    ELSE NULL
                END AS first_last_norm,
                NULL::VARCHAR AS alt_first_last_norm,
                {_clean_str_sql('brokerage_or_business_name')} AS brokerage_or_business_name,
                {clean_email_sql('email_address')} AS email_address,
                {_clean_str_sql('address')} AS address,
                upper({_clean_str_sql('city')}) AS city,
                COALESCE(upper({_clean_str_sql('state')}), '{state_code}') AS state,
                NULLIF(substr(regexp_replace(COALESCE(postal_code, ''), '[^0-9]', '', 'g'), 1, 5), '') AS postal_code,
                upper({_clean_str_sql('county')}) AS county,
                false AS is_nyc,
                NULL::VARCHAR AS nyc_borough,
                {excel_or_iso_date_sql('issue_date')} AS issue_date,
                {excel_or_iso_date_sql('expiration_date')} AS expiration_date,
                source_feed,
                '{ingested_at_utc}' AS ingested_at_utc,
                {clean_phone_sql('phone_number')} AS phone_number
            FROM raw
            WHERE trim(COALESCE(license_number, '')) <> ''
            QUALIFY row_number() OVER (PARTITION BY trim(license_number) ORDER BY is_active DESC, expiration_date DESC NULLS LAST) = 1
            """,
        )
    finally:
        if os.path.exists(p):
            os.unlink(p)


# ---------------------------------------------------------------------------
# Extended Real Estate Adapters (20 New Jurisdictions -> 29 Total w/ DC)
# ---------------------------------------------------------------------------


def _fetch_re_oh(stage: str) -> list[dict[str, Any]]:
    url = "https://dam.assets.ohio.gov/raw/upload/com.ohio.gov/REPL/LPI/repl_LicenseLookUpwithAffiliations.xlsx"
    xp = os.path.join(stage, "oh_re.xlsx")
    cp = os.path.join(stage, "oh_re.csv")
    try:
        _download_with_fallback(url, xp)
        xlsx_to_utf8_csv(xp, cp)
        out: list[dict[str, Any]] = []
        valid_types = {"SALESPERSON", "BROKER", "BROKERAGE", "BRANCH OFFICE", "SOLE PROPRIETOR"}
        with open(cp, "r", encoding="utf-8", newline="") as fh:
            for row in csv.DictReader(fh):
                auth_t = (row.get("Regulatory Authorization Type: Name") or "").strip()
                tu = auth_t.upper()
                if tu not in valid_types:
                    continue
                lic = (row.get("Name") or "").strip()
                if not lic:
                    continue
                is_ind = tu in ("SALESPERSON", "BROKER", "SOLE PROPRIETOR")
                fn = (row.get("Legacy First Name") or "").strip() or None
                ln = (row.get("Legacy Last Name") or "").strip() or None
                mn: str | None = None
                suf: str | None = None
                pref = (row.get("Preferred Name") or "").strip()
                org = (row.get("Organization: Account Name") or "").strip()
                if is_ind and (not fn or not ln):
                    fn, mn, ln, suf = parse_person_name_py(pref or org)
                elif is_ind and pref:
                    p_fn, p_mn, p_ln, p_suf = parse_person_name_py(pref)
                    mn = p_mn
                    suf = p_suf
                st_raw = (row.get("Status") or "ACTIVE").strip().upper()
                role = (
                    "BROKERAGE_ENTITY"
                    if not is_ind
                    else ("BROKER" if "BROKER" in tu or "SOLE" in tu else "SALESPERSON")
                )
                out.append(
                    {
                        "license_number": lic,
                        "license_type": auth_t,
                        "license_role": role,
                        "is_individual_license": bool(is_ind and fn and ln),
                        "is_active": "ACTIVE" in st_raw,
                        "license_status": st_raw or "ACTIVE",
                        "full_name": (" ".join(x for x in (fn, mn, ln, suf) if x) if is_ind else (org or pref)) or None,
                        "first_name": fn if is_ind else None,
                        "middle_name": mn if is_ind else None,
                        "last_name": ln if is_ind else None,
                        "suffix": suf if is_ind else None,
                        "brokerage_or_business_name": (row.get("Primary Licensee") or org or "").strip() or None,
                        "email_address": None,
                        "address": None,
                        "city": None,
                        "state": "OH",
                        "postal_code": None,
                        "county": None,
                        "issue_date": row.get("Effective Date") or None,
                        "expiration_date": row.get("Expiration Date") or None,
                        "source_feed": "com.ohio.gov:repl_LicenseLookUpwithAffiliations",
                        "phone_number": None,
                    }
                )
        return out
    finally:
        for p in (xp, cp):
            if os.path.exists(p):
                os.unlink(p)


def _fetch_re_mi(stage: str) -> list[dict[str, Any]]:
    import httpx

    roster_x = os.path.join(stage, "mi_re_32411.xlsx")
    roster_c = os.path.join(stage, "mi_re_32411.csv")
    emp_x = os.path.join(stage, "mi_re_32088.xlsx")
    emp_c = os.path.join(stage, "mi_re_32088.csv")
    try:
        with httpx.Client(timeout=180.0, headers={"User-Agent": BROWSER_UA}, follow_redirects=True) as client:
            for rid, out_p in (("32411", roster_x), ("32088", emp_x)):
                p_url = f"https://aca-prod.accela.com/MILARA/Report/ReportParameter.aspx?module=Licenses&reportID={rid}&reportType=LINK_REPORT_LIST"
                s_url = f"https://aca-prod.accela.com/MILARA/Report/ShowReport.aspx?module=Licenses&reportID={rid}&reportType=LINK_REPORT_LIST"
                r0 = client.get(p_url)
                r0.raise_for_status()
                r1 = client.get(s_url, headers={"Referer": str(r0.url)})
                r1.raise_for_status()
                with open(out_p, "wb") as fh:
                    fh.write(r1.content)

        xlsx_to_utf8_csv(roster_x, roster_c)
        emp_by_lic: dict[str, str] = {}
        if os.path.exists(emp_x) and os.path.getsize(emp_x) > 1000:
            try:
                xlsx_to_utf8_csv(emp_x, emp_c)
                with open(emp_c, "r", encoding="utf-8", newline="") as efh:
                    for er in csv.DictReader(efh):
                        k = (er.get("License Number") or "").strip()
                        b = (er.get("Broker") or er.get("Licensee Business Name") or "").strip()
                        if k and b:
                            emp_by_lic[k] = b
            except Exception as exc:  # noqa: BLE001
                print(f"  WARN [multi_state_re:MI] employer report 32088 parse skipped: {exc}", flush=True)

        out: list[dict[str, Any]] = []
        with open(roster_c, "r", encoding="utf-8", newline="") as fh:
            for row in csv.DictReader(fh):
                lic = (row.get("License No") or "").strip()
                if not lic:
                    continue
                ltype = (row.get("Type") or row.get("Profession") or "Real Estate").strip()
                tu = ltype.upper()
                fn = (row.get("First Name") or "").strip() or None
                mn = (row.get("Middle Name") or "").strip() or None
                ln = (row.get("Last Name") or "").strip() or None
                suf = (row.get("Suffix") or "").strip() or None
                fac = (row.get("Facility Name") or "").strip() or None
                is_ind = bool(fn and ln and "COMPANY" not in tu and "BRANCH" not in tu)
                if not is_ind:
                    role = "BROKERAGE_ENTITY"
                elif "ASSOCIATE BROKER" in tu:
                    role = "ASSOCIATE_BROKER"
                elif "BROKER" in tu:
                    role = "BROKER"
                else:
                    role = "SALESPERSON"
                st_u = (row.get("Status") or "ACTIVE").strip().upper()
                addr = " ".join(
                    x for x in ((row.get("Addr 1") or "").strip(), (row.get("Addr 2") or "").strip()) if x
                )
                out.append(
                    {
                        "license_number": lic,
                        "license_type": ltype,
                        "license_role": role,
                        "is_individual_license": is_ind,
                        "is_active": "ACTIVE" in st_u,
                        "license_status": st_u or "ACTIVE",
                        "full_name": (" ".join(x for x in (fn, mn, ln, suf) if x) if is_ind else fac) or None,
                        "first_name": fn if is_ind else None,
                        "middle_name": mn if is_ind else None,
                        "last_name": ln if is_ind else None,
                        "suffix": suf if is_ind else None,
                        "brokerage_or_business_name": emp_by_lic.get(lic) or fac,
                        "email_address": (row.get("Email") or "").strip() or None,
                        "address": addr or None,
                        "city": (row.get("Addr City") or "").strip() or None,
                        "state": (row.get("State") or "MI").strip() or "MI",
                        "postal_code": (row.get("Zip") or "").strip() or None,
                        "county": (row.get("County") or "").strip() or None,
                        "issue_date": row.get("Issue Date") or None,
                        "expiration_date": row.get("Expiration") or None,
                        "source_feed": "accela.milara:32411+32088",
                        "phone_number": None,
                    }
                )
        return out
    finally:
        for p in (roster_x, roster_c, emp_x, emp_c):
            if os.path.exists(p):
                os.unlink(p)


def _fetch_re_ks() -> list[dict[str, Any]]:
    import httpx

    with httpx.Client(timeout=120.0, headers={"User-Agent": BROWSER_UA}, follow_redirects=True) as s:
        s.get("https://aca-prod.accela.com/KANSAS/Cap/CapHome.aspx?module=Licenses&TabName=Licenses")
        r0 = s.get(
            "https://aca-prod.accela.com/KANSAS/Report/ReportParameter.aspx?module=Licenses&reportID=8617&reportType=LINK_REPORT_LIST"
        )
        r1 = s.get(
            "https://aca-prod.accela.com/KANSAS/Report/ShowReport.aspx?module=Licenses&reportID=8617&reportType=LINK_REPORT_LIST",
            headers={"Referer": str(r0.url)},
        )
        r1.raise_for_status()
        text = r1.content.decode("utf-8-sig", errors="replace")

    def _strip_eq(v: str | None) -> str:
        val = (v or "").strip()
        if val.startswith('="') and val.endswith('"'):
            return val[2:-1].strip()
        return val

    out: list[dict[str, Any]] = []
    for row in csv.DictReader(io.StringIO(text)):
        lic = _strip_eq(row.get("license_no"))
        if not lic:
            continue
        fn_raw = _strip_eq(row.get("first_name"))
        ln = _strip_eq(row.get("last_name")) or None
        fn_toks = [t for t in fn_raw.split() if t]
        fn = fn_toks[0] if fn_toks else None
        mn = " ".join(fn_toks[1:]) if len(fn_toks) >= 2 else None
        ltype = _strip_eq(row.get("license_type")) or "Salesperson"
        st_u = (_strip_eq(row.get("license_status")) or "UNKNOWN").upper()
        out.append(
            {
                "license_number": lic,
                "license_type": ltype,
                "license_role": "BROKER" if "BROKER" in ltype.upper() else "SALESPERSON",
                "is_individual_license": bool(fn and ln),
                "is_active": st_u == "ACTIVE",
                "license_status": st_u,
                "full_name": " ".join(x for x in (fn, mn, ln) if x) or None,
                "first_name": fn,
                "middle_name": mn,
                "last_name": ln,
                "suffix": None,
                "brokerage_or_business_name": _strip_eq(row.get("company_name")) or None,
                "email_address": None,
                "address": _strip_eq(row.get("business_address")) or None,
                "city": _strip_eq(row.get("business_city")) or None,
                "state": _strip_eq(row.get("business_state")) or "KS",
                "postal_code": _strip_eq(row.get("business_zip")) or None,
                "county": None,
                "issue_date": _strip_eq(row.get("issue_date2")) or None,
                "expiration_date": _strip_eq(row.get("expiration_date")) or None,
                "source_feed": "accela.kansas:8617",
                "phone_number": _strip_eq(row.get("business_phone")) or None,
            }
        )
    return out


def _fetch_re_nv(stage: str) -> list[dict[str, Any]]:
    files = (
        ("https://www.red.nv.gov/siteassets/administration/public-records/salesperson.xlsx", "Salesperson", "SALESPERSON"),
        ("https://www.red.nv.gov/siteassets/administration/public-records/broker.xlsx", "Broker", "BROKER"),
        ("https://www.red.nv.gov/siteassets/administration/public-records/broker-salesperson.xlsx", "Broker-Salesperson", "ASSOCIATE_BROKER"),
    )
    out: list[dict[str, Any]] = []
    for idx, (url, ltype, role) in enumerate(files):
        xp = os.path.join(stage, f"nv_re_{idx}.xlsx")
        cp = os.path.join(stage, f"nv_re_{idx}.csv")
        try:
            _download_with_fallback(url, xp)
            xlsx_to_utf8_csv(xp, cp)
            with open(cp, "r", encoding="utf-8", newline="") as fh:
                for row in csv.DictReader(fh):
                    lic = (row.get("License No") or "").strip()
                    raw_nm = (row.get("Name") or "").strip()
                    if not lic or not raw_nm:
                        continue
                    fn, mn, ln, suf = parse_person_name_py(raw_nm)
                    out.append(
                        {
                            "license_number": lic,
                            "license_type": ltype,
                            "license_role": role,
                            "is_individual_license": bool(fn and ln),
                            "is_active": True,
                            "license_status": "ACTIVE",
                            "full_name": " ".join(x for x in (fn, mn, ln, suf) if x) or raw_nm,
                            "first_name": fn,
                            "middle_name": mn,
                            "last_name": ln,
                            "suffix": suf,
                            "brokerage_or_business_name": (row.get("Company") or "").strip() or None,
                            "email_address": None,
                            "address": (row.get("Address") or "").strip() or None,
                            "city": (row.get("City") or "").strip() or None,
                            "state": (row.get("State") or "NV").strip() or "NV",
                            "postal_code": (row.get("Zip Code") or "").strip() or None,
                            "county": (row.get("County") or "").strip() or None,
                            "issue_date": row.get("First Issuance Date") or None,
                            "expiration_date": row.get("Expiration Date") or None,
                            "source_feed": "red.nv.gov:active-licensee-lists",
                            "phone_number": None,
                        }
                    )
        finally:
            for p in (xp, cp):
                if os.path.exists(p):
                    os.unlink(p)
    return out


def _fetch_re_or() -> list[dict[str, Any]]:
    import httpx

    out: list[dict[str, Any]] = []
    with httpx.Client(timeout=120.0, headers={"User-Agent": BROWSER_UA}, follow_redirects=True) as client:
        r1 = client.get("https://orea.elicense.micropact.com/Lookup/GenerateRoster.aspx")
        r1.raise_for_status()
        form: dict[str, str] = {}
        for m in re.finditer(r'<input[^>]+type=["\']hidden["\'][^>]*>', r1.text, flags=re.I):
            nm = re.search(r'name=["\']([^"\']+)["\']', m.group(0), flags=re.I)
            vl = re.search(r'value=["\']([^"\']*)["\']', m.group(0), flags=re.I)
            if nm:
                form[nm.group(1)] = vl.group(1) if vl else ""
        form["ctl00$MainContentPlaceHolder$ckbRoster10"] = "on"
        form["ctl00$MainContentPlaceHolder$ckbRoster11"] = "on"
        form["ctl00$MainContentPlaceHolder$btnRosterContinue"] = "Continue"
        r2 = client.post("https://orea.elicense.micropact.com/Lookup/GenerateRoster.aspx", data=form)
        r2.raise_for_status()
        rids = list(dict.fromkeys(re.findall(r"OpenFileDownloadWindow\((\d+)", r2.text)))
        if not rids:
            raise RuntimeError("Oregon GenerateRoster returned 0 file IDs")
        for rid in rids:
            rc = client.get(f"https://orea.elicense.micropact.com/Lookup/FileDownload.aspx?Idnt={rid}&Type=Comma")
            rc.raise_for_status()
            text = rc.content.decode("utf-8-sig", errors="replace")
            for row in csv.DictReader(io.StringIO(text)):
                lic = (row.get("License Number") or "").strip()
                fn = (row.get("First Name") or "").strip() or None
                mn = (row.get("Middle") or "").strip() or None
                ln = (row.get("Last Name") or "").strip() or None
                if not lic or not ln:
                    continue
                ltype = (row.get("License Type") or "Broker").strip()
                tu = ltype.upper()
                role = "BROKER" if ("PRINCIPAL" in tu or tu == "PB") else "ASSOCIATE_BROKER"
                st_u = (row.get("License Status") or "ACTIVE").strip().upper()
                addr = " ".join(
                    x
                    for x in (
                        (row.get("Street") or "").strip(),
                        (row.get("Address Line 1") or "").strip(),
                        (row.get("Street Address") or "").strip(),
                        (row.get("Line 2") or "").strip(),
                    )
                    if x
                )
                out.append(
                    {
                        "license_number": lic,
                        "license_type": ltype,
                        "license_role": role,
                        "is_individual_license": bool(fn and ln),
                        "is_active": st_u == "ACTIVE",
                        "license_status": st_u or "ACTIVE",
                        "full_name": " ".join(x for x in (fn, mn, ln) if x) or None,
                        "first_name": fn,
                        "middle_name": mn,
                        "last_name": ln,
                        "suffix": None,
                        "brokerage_or_business_name": (row.get("Business Name") or "").strip() or None,
                        "email_address": None,
                        "address": addr or None,
                        "city": (row.get("City") or "").strip() or None,
                        "state": (row.get("State") or "OR").strip() or "OR",
                        "postal_code": (row.get("Zip") or "").strip() or None,
                        "county": (row.get("County Name") or "").strip() or None,
                        "issue_date": row.get("Licensee Associated to RBN Date") or None,
                        "expiration_date": row.get("License Expiration") or None,
                        "source_feed": "orea.elicense.micropact.com:GenerateRoster",
                        "phone_number": None,
                    }
                )
    return out


def _fetch_re_id(stage: str) -> list[dict[str, Any]]:
    import httpx

    ods_p = os.path.join(stage, "id_re.ods")
    csv_p = os.path.join(stage, "id_re.csv")
    try:
        with httpx.Client(timeout=90.0, headers={"User-Agent": BROWSER_UA}, follow_redirects=True) as c:
            r0 = c.get("https://edopl.idaho.gov/OnlineServices/?link=PubListSearch")
            r0.raise_for_status()
            m_ver = re.search(r"FWDC\.setVerLast\('([^']+)',\s*'([^']+)'\)", r0.text)
            if not m_ver:
                raise RuntimeError("Could not extract FWDC.setVerLast on Idaho DOPL")
            v1, s1 = m_ver.groups()
            hdrs = {"X-Requested-With": "XMLHttpRequest", "Referer": str(r0.url)}
            r1 = c.get(
                "https://edopl.idaho.gov/OnlineServices/_/",
                headers=hdrs,
                params={
                    "Load": "1",
                    "FAST_SCRIPT_VER__": "",
                    "FAST_VERLAST__": v1,
                    "FAST_VERLAST_SOURCE__": s1,
                    "FAST_CLIENT_WHEN__": str(int(time.time() * 1000)),
                    "FAST_CLIENT_WINDOW__": "FAST_WINDOW_1",
                    "FAST_CLIENT_AJAX_ID__": "1",
                    "FAST_CLIENT_TRIGGER__": "InitPage",
                },
            )
            v2, s2 = r1.headers["fast-ver-last"], r1.headers.get("fast-ver-source", s1)
            fields = {
                "Dd-b": "SingleSearch",
                "Dd-f": "BORECM",
                "Dd-g": "",
                "Dd-v": "LICVLD",
                "Dd-y": "",
                "Dd-z": "",
                "Dd-01": "",
                "Dd-11": "",
                "Dd-21": "",
                "Dd-31": "",
                "Dd-41": "",
                "DOC_MODAL_ID__": "0",
                "FAST_SCRIPT_VER__": "",
                "FAST_CLIENT_WINDOW__": "FAST_WINDOW_1",
            }
            r2 = c.post(
                "https://edopl.idaho.gov/OnlineServices/_/ExecuteAction",
                headers=hdrs,
                data={
                    **fields,
                    "LASTFOCUSFIELD__": "action_1",
                    "ACTION_ID__": "1",
                    "TYPE__": "CTLSTD",
                    "CLOSECONFIRMED__": "false",
                    "EVENT_TYPE__": "click",
                    "FAST_VERLAST__": v2,
                    "FAST_VERLAST_SOURCE__": s2,
                    "FAST_CLIENT_WHEN__": str(int(time.time() * 1000)),
                    "FAST_CLIENT_AJAX_ID__": "2",
                },
            )
            v3, s3 = r2.headers["fast-ver-last"], r2.headers.get("fast-ver-source", s2)
            r3 = c.post(
                "https://edopl.idaho.gov/OnlineServices/_/EventOccurred",
                headers=hdrs,
                data={
                    **fields,
                    "LASTFOCUSFIELD__": "cl_Df-t",
                    "EVENT__": "Df-t",
                    "TYPE__": "0",
                    "CLOSECONFIRMED__": "false",
                    "SCREENWIDTH__": "1440",
                    "SCROLLPOSITIONS__": "",
                    "FAST_CLIENT_TRIGGER__": "DocFieldLinkClick",
                    "FAST_CLIENT_SOURCE_ID__": "Df-t",
                    "FAST_VERLAST__": v3,
                    "FAST_VERLAST_SOURCE__": s3,
                    "FAST_CLIENT_WHEN__": str(int(time.time() * 1000)),
                    "FAST_CLIENT_AJAX_ID__": "3",
                },
            )
            exp_rel = r3.json()["postFunctions"][0]["parameters"][0]
            r_ods = c.get(
                f"https://edopl.idaho.gov/OnlineServices/_/{exp_rel}",
                headers={"Referer": str(r0.url)},
            )
            r_ods.raise_for_status()
            with open(ods_p, "wb") as fh:
                fh.write(r_ods.content)

        ods_to_utf8_csv(ods_p, csv_p)
        out: list[dict[str, Any]] = []
        with open(csv_p, "r", encoding="utf-8", newline="") as fh:
            for row in csv.DictReader(fh):
                lic = (row.get("License Number") or "").strip()
                ltype = (row.get("Type") or "").strip()
                tu = ltype.upper()
                if not lic or any(k in tu for k in ("INSTRUCTOR", "PROVIDER", "TIMESHARE")):
                    continue
                fn = (row.get("First Name") or "").strip() or None
                mn = (row.get("Middle Name") or "").strip() or None
                ln = (row.get("Last Name") or "").strip() or None
                suf = (row.get("Suffix") or "").strip() or None
                biz = (row.get("Business Name") or row.get("DBA") or "").strip() or None
                is_ind = bool(fn and ln and "COMPANY" not in tu and "BRANCH" not in tu)
                role = (
                    "BROKERAGE_ENTITY"
                    if not is_ind
                    else ("BROKER" if "BROKER" in tu else "SALESPERSON")
                )
                st_u = (row.get("Status") or "ACTIVE").strip().upper()
                addr = " ".join(
                    x for x in ((row.get("Street") or "").strip(), (row.get("Street 2") or "").strip()) if x
                )
                out.append(
                    {
                        "license_number": lic,
                        "license_type": ltype,
                        "license_role": role,
                        "is_individual_license": is_ind,
                        "is_active": "ACTIVE" in st_u,
                        "license_status": st_u or "ACTIVE",
                        "full_name": (" ".join(x for x in (fn, mn, ln, suf) if x) if is_ind else biz) or None,
                        "first_name": fn if is_ind else None,
                        "middle_name": mn if is_ind else None,
                        "last_name": ln if is_ind else None,
                        "suffix": suf if is_ind else None,
                        "brokerage_or_business_name": biz,
                        "email_address": (row.get("Email") or "").strip() or None,
                        "address": addr or None,
                        "city": (row.get("City") or "").strip() or None,
                        "state": (row.get("State") or "ID").strip() or "ID",
                        "postal_code": (row.get("ZIP Code") or "").strip() or None,
                        "county": (row.get("County") or "").strip() or None,
                        "issue_date": row.get("Original Issue Date") or None,
                        "expiration_date": row.get("Expiration") or None,
                        "source_feed": "edopl.idaho.gov:BORECM",
                        "phone_number": (row.get("Phone Number") or "").strip() or None,
                    }
                )
        return out
    finally:
        for p in (ods_p, csv_p):
            if os.path.exists(p):
                os.unlink(p)


def _fetch_re_ia() -> list[dict[str, Any]]:
    import httpx

    urls = (
        "https://ia-plb.my.site.com/downloadsearchresults?Query=%2Bfrom%2BMUSW__License2__c%2Bwhere%2BPublic__c%2B%253D%2BTRUE%2B%2Band%2BLicensingBoard__c%2BLike%2B%2527Real%2BEstate%2BCommission%2527%2Band%2BLicenseStatus__c%2BLike%2B%2527Active%2527%2Band%2BContactLastNameGroup__c%2BLike%2B%2527A-K%2527%2Border%2Bby%2BLicensee_PublicSearch__c%2Basc",
        "https://ia-plb.my.site.com/downloadsearchresults?Query=%2Bfrom%2BMUSW__License2__c%2Bwhere%2BPublic__c%2B%253D%2BTRUE%2B%2Band%2BLicensingBoard__c%2BLike%2B%2527Real%2BEstate%2BCommission%2527%2Band%2BLicenseStatus__c%2BLike%2B%2527Active%2527%2Band%2BContactLastNameGroup__c%2BLike%2B%2527L-Z%2527%2Border%2Bby%2BLicensee_PublicSearch__c%2Basc",
    )
    out: list[dict[str, Any]] = []
    with httpx.Client(timeout=90.0, headers={"User-Agent": BROWSER_UA}, follow_redirects=True) as c:
        for u in urls:
            r = c.get(u)
            r.raise_for_status()
            for row in csv.DictReader(io.StringIO(r.content.decode("utf-8-sig", errors="replace"))):
                lic = (row.get("Number") or "").strip()
                disp = (row.get("Display Name") or "").strip()
                if not lic or not disp:
                    continue
                ent = (row.get("Entity Type") or "").strip().upper()
                ltype = (row.get("License Type") or "Real Estate").strip()
                tu = ltype.upper()
                is_ind = ent == "INDIVIDUAL" or ("FIRM" not in tu and "COMPANY" not in tu and "BRANCH" not in tu and ent != "FIRM")
                fn, mn, ln, suf = parse_person_name_py(disp) if is_ind else (None, None, None, None)
                if not is_ind:
                    role = "BROKERAGE_ENTITY"
                elif "BROKER ASSOCIATE" in tu:
                    role = "ASSOCIATE_BROKER"
                elif "BROKER" in tu:
                    role = "BROKER"
                else:
                    role = "SALESPERSON"
                out.append(
                    {
                        "license_number": lic,
                        "license_type": ltype,
                        "license_role": role,
                        "is_individual_license": bool(is_ind and fn and ln),
                        "is_active": True,
                        "license_status": (row.get("License Status") or "ACTIVE").strip().upper(),
                        "full_name": (" ".join(x for x in (fn, mn, ln, suf) if x) if (is_ind and fn and ln) else disp),
                        "first_name": fn,
                        "middle_name": mn,
                        "last_name": ln,
                        "suffix": suf,
                        "brokerage_or_business_name": (row.get("Firm Name") or "").strip() or None,
                        "email_address": None,
                        "address": None,
                        "city": None,
                        "state": "IA",
                        "postal_code": None,
                        "county": None,
                        "issue_date": row.get("Issue Date") or None,
                        "expiration_date": row.get("Expiration Date") or None,
                        "source_feed": "ia-plb.my.site.com:RealEstateCommission",
                        "phone_number": (row.get("Primary Phone") or "").strip() or None,
                    }
                )
    return out


def _fetch_re_ri() -> list[dict[str, Any]]:
    import httpx

    url = "https://ridbrprod.state-reg-eastern.tylerapp.com/licensing/page.request.do?page=page.realEstateRoster"
    with httpx.Client(timeout=90.0, headers={"User-Agent": BROWSER_UA}, follow_redirects=True) as c:
        r = c.get(url)
        r.raise_for_status()
        text = r.content.decode("utf-8-sig", errors="replace")

    out: list[dict[str, Any]] = []
    for row in csv.DictReader(io.StringIO(text)):
        clean_r = {(k or "").strip(): (v or "").strip() for k, v in row.items()}
        lic = clean_r.get("License No.") or ""
        nm = clean_r.get("Name") or ""
        if not lic or not nm:
            continue
        ltype = clean_r.get("License Type") or "Real Estate"
        tu = ltype.upper()
        is_ind = "CORPORATION" not in tu and "COMPANY" not in tu and "LLC" not in tu
        fn, mn, ln, suf = parse_person_name_py(nm) if is_ind else (None, None, None, None)
        role = "BROKERAGE_ENTITY" if not is_ind else ("BROKER" if "BROKER" in tu else "SALESPERSON")
        st_u = (clean_r.get("License Status") or "ACTIVE").upper()
        addr = " ".join(x for x in (clean_r.get("Address 1", ""), clean_r.get("Address 2", "")) if x)
        out.append(
            {
                "license_number": lic,
                "license_type": ltype,
                "license_role": role,
                "is_individual_license": bool(is_ind and fn and ln),
                "is_active": "ACTIVE" in st_u,
                "license_status": st_u or "ACTIVE",
                "full_name": (" ".join(x for x in (fn, mn, ln, suf) if x) if (is_ind and fn and ln) else nm),
                "first_name": fn,
                "middle_name": mn,
                "last_name": ln,
                "suffix": suf,
                "brokerage_or_business_name": clean_r.get("Principal Broker") or None,
                "email_address": None,
                "address": addr or None,
                "city": clean_r.get("City") or None,
                "state": clean_r.get("State") or "RI",
                "postal_code": clean_r.get("Zip Code") or None,
                "county": None,
                "issue_date": clean_r.get("Effective Date") or None,
                "expiration_date": clean_r.get("Expiration Date") or None,
                "source_feed": "elicensing.ri.gov:realEstateRoster",
                "phone_number": None,
            }
        )
    return out


def _fetch_maine_alms_csv(regulator_code: str, state_filter: str = "") -> str:
    import httpx

    with httpx.Client(timeout=180.0, headers={"User-Agent": BROWSER_UA}, follow_redirects=True, verify=False) as c:
        c.get("https://www.pfr.maine.gov/ALMSOnline/ALMSQuery/Welcome.aspx")
        r1 = c.get("https://www.pfr.maine.gov/ALMSOnline/ALMSQuery/SearchIndividual.aspx")
        r1.raise_for_status()
        form: dict[str, str] = {}
        for tag in re.findall(r'<input[^>]+type=["\']hidden["\'][^>]*>', r1.text, flags=re.I):
            nm = re.search(r'name=["\']([^"\']+)["\']', tag, flags=re.I)
            vl = re.search(r'value=["\']([^"\']*)["\']', tag, flags=re.I)
            if nm:
                form[nm.group(1)] = vl.group(1) if vl else ""
        form.update(
            {
                "ctl00$ctl00$mainContent$mainContent$scRegulator": regulator_code,
                "ctl00$ctl00$mainContent$mainContent$scCountry": "US" if state_filter else "",
                "ctl00$ctl00$mainContent$mainContent$scState": state_filter,
                "ctl00$ctl00$mainContent$mainContent$scActiveOnly": "on",
                "ctl00$ctl00$mainContent$mainContent$btnSearch": "Search",
            }
        )
        c.post("https://www.pfr.maine.gov/ALMSOnline/ALMSQuery/SearchIndividual.aspx", data=form)
        r_csv = c.get("https://www.pfr.maine.gov/ALMSOnline/ALMSQuery/ExportToCSV.aspx")
        r_csv.raise_for_status()
        return r_csv.content.decode("utf-8-sig", errors="replace")


def _fetch_re_me() -> list[dict[str, Any]]:
    text = _fetch_maine_alms_csv("4060", "")
    out: list[dict[str, Any]] = []
    for row in csv.DictReader(io.StringIO(text)):
        lic = (row.get("License Number") or "").strip()
        sort_nm = (row.get("Sort Name") or row.get("Mailing Name") or "").strip()
        if not lic or not sort_nm:
            continue
        fn, mn, ln, suf = parse_person_name_py(sort_nm)
        prof = (row.get("Profession") or "Real Estate").strip()
        pu = prof.upper()
        role = (
            "ASSOCIATE_BROKER"
            if "ASSOCIATE" in pu
            else ("BROKER" if "BROKER" in pu else "SALESPERSON")
        )
        st_u = (row.get("Status") or "ACTIVE").strip().upper()
        addr = " ".join(
            x
            for x in (
                (row.get("Address Line 1") or row.get("Mailing Address Line 1") or "").strip(),
                (row.get("Address Line 2") or row.get("Mailing Address Line 2") or "").strip(),
            )
            if x
        )
        out.append(
            {
                "license_number": lic,
                "license_type": prof,
                "license_role": role,
                "is_individual_license": bool(fn and ln),
                "is_active": "ACTIVE" in st_u,
                "license_status": st_u or "ACTIVE",
                "full_name": " ".join(x for x in (fn, mn, ln, suf) if x) or sort_nm,
                "first_name": fn,
                "middle_name": mn,
                "last_name": ln,
                "suffix": suf,
                "brokerage_or_business_name": (row.get("Mailing Care Of") or row.get("Responsible Individual") or "").strip() or None,
                "email_address": (row.get("EmailAddress") or "").strip() or None,
                "address": addr or None,
                "city": (row.get("City") or row.get("Mailing City") or "").strip() or None,
                "state": (row.get("State") or row.get("Mailing State") or "ME").strip() or "ME",
                "postal_code": (row.get("Zip") or row.get("Mailing Zip") or "").strip() or None,
                "county": (row.get("County") or row.get("Mailing County") or "").strip() or None,
                "issue_date": None,
                "expiration_date": row.get("Expiration Date") or None,
                "source_feed": "pfr.maine.gov:ALMS_4060",
                "phone_number": (row.get("Phone") or "").strip() or None,
            }
        )
    return out


def _fetch_re_wv(stage: str) -> list[dict[str, Any]]:
    files = (
        ("https://rec.wv.gov/media/305/download?inline", "SALESPERSON"),
        ("https://rec.wv.gov/media/306/download?inline", "ASSOCIATE_BROKER"),
        ("https://rec.wv.gov/media/307/download?inline", "BROKER"),
    )
    out: list[dict[str, Any]] = []
    for idx, (url, default_role) in enumerate(files):
        xp = os.path.join(stage, f"wv_re_{idx}.xlsx")
        cp = os.path.join(stage, f"wv_re_{idx}.csv")
        try:
            _download_with_fallback(url, xp)
            xlsx_to_utf8_csv(xp, cp)
            with open(cp, "r", encoding="utf-8", newline="") as fh:
                for row in csv.DictReader(fh):
                    lic = (row.get("LicenseNumber") or "").strip()
                    raw_nm = (row.get("Name") or "").strip()
                    if not lic or not raw_nm:
                        continue
                    fn, mn, ln, suf = parse_person_name_py(raw_nm)
                    ltype = (row.get("LicenseType") or default_role).strip()
                    st_u = (row.get("Status") or "ACTIVE").strip().upper()
                    out.append(
                        {
                            "license_number": lic,
                            "license_type": ltype,
                            "license_role": default_role,
                            "is_individual_license": bool(fn and ln),
                            "is_active": "ACTIVE" in st_u,
                            "license_status": st_u or "ACTIVE",
                            "full_name": " ".join(x for x in (fn, mn, ln, suf) if x) or raw_nm,
                            "first_name": fn,
                            "middle_name": mn,
                            "last_name": ln,
                            "suffix": suf,
                            "brokerage_or_business_name": (row.get("CompanyName") or "").strip() or None,
                            "email_address": (row.get("Email") or "").strip() or None,
                            "address": (row.get("CompanyStreet") or "").strip() or None,
                            "city": (row.get("CompanyCity") or "").strip() or None,
                            "state": (row.get("CompanyState") or "WV").strip() or "WV",
                            "postal_code": (row.get("CompanyZip") or "").strip() or None,
                            "county": None,
                            "issue_date": None,
                            "expiration_date": None,
                            "source_feed": "rec.wv.gov:active-licensee-rosters",
                            "phone_number": None,
                        }
                    )
        finally:
            for p in (xp, cp):
                if os.path.exists(p):
                    os.unlink(p)
    return out


def _fetch_re_nc() -> list[dict[str, Any]]:
    import httpx

    row_re = re.compile(
        r'<tr[^>]*>\s*<td([^>]*)>\s*<a[^>]*LIC_NO=([A-Za-z0-9-]+)[^>]*>[^<]*</a>\s*</td>\s*<td[^>]*>(.*?)</td>\s*</tr>',
        flags=re.S | re.I,
    )
    # 26 letter+comma chunks ("A,".."Z,") partition NC's "LAST, FIRST" roster into fast ~3k-8k slices
    letter_chunks = [
        ("A,", "B,", "C,", "D,", "E,"),
        ("F,", "G,", "H,", "I,"),
        ("J,", "K,", "L,", "M,"),
        ("N,", "O,", "P,", "Q,", "R,"),
        ("S,", "T,", "U,", "V,"),
        ("W,", "X,", "Y,", "Z,", "LLC"),
    ]

    def _run_chunk(qs: tuple[str, ...]) -> list[tuple[str, dict[str, Any]]]:
        chunk_out: list[tuple[str, dict[str, Any]]] = []
        with httpx.Client(timeout=120.0, headers={"User-Agent": BROWSER_UA}, follow_redirects=True, verify=False) as client:
            r0 = client.get("https://license.ncrec.gov/ncrec/oecgi3.exe/O4W_LIC_SEARCH_NEW")
            r0.raise_for_status()
            m_uid = re.search(r'o4wuniqueID\s*=\s*"([^"]+)"', r0.text)
            uid = m_uid.group(1) if m_uid else ""
            for q in qs:
                q_enc = urllib.parse.quote_plus(q)
                body = (
                    f"O4WDispatch=O4W_LIC_SEARCH_NEW&O4WControl=SUBMITBTN&O4WEvent=CLICK"
                    f"&O4WControlBackup=SUBMITBTN&LIC_NO=&Name={q_enc}&CITY=&County=&NO=999999"
                    f"&O4WUniqueID={uid}&O4WSubCount=1&O4WMobile=0&O4WThisDispatch=O4W_LIC_SEARCH_NEW"
                )
                r1 = client.post(
                    "https://license.ncrec.gov/ncrec/oecgi3.exe/O4W_LIC_SEARCH_NEW",
                    content=body,
                    headers={
                        "Content-Type": "application/x-www-form-urlencoded; charset=UTF-8",
                        "X-Requested-With": "XMLHttpRequest",
                    },
                )
                txt = r1.text.replace(r"\/", "/")
                for td_attr, lic_no, raw_nm_html in row_re.findall(txt):
                    is_act = 'class="LG"' in td_attr or "lightgreen" in td_attr.lower()
                    clean_nm = html.unescape(re.sub(r"<[^>]+>", " ", raw_nm_html)).strip()
                    if lic_no.upper().startswith("C") and "," not in clean_nm:
                        is_ind = False
                        fn, mn, ln, suf = None, None, None, None
                    else:
                        fn, mn, ln, suf = parse_person_name_py(clean_nm)
                        is_ind = bool(fn and ln)
                    chunk_out.append(
                        (
                            lic_no,
                            {
                                "license_number": lic_no,
                                "license_type": "Real Estate Broker" if is_ind else "Real Estate Firm",
                                "license_role": "BROKER" if is_ind else "BROKERAGE_ENTITY",
                                "is_individual_license": is_ind,
                                "is_active": is_act,
                                "license_status": "ACTIVE" if is_act else "INACTIVE",
                                "full_name": (" ".join(x for x in (fn, mn, ln, suf) if x) if is_ind else clean_nm) or None,
                                "first_name": fn,
                                "middle_name": mn,
                                "last_name": ln,
                                "suffix": suf,
                                "brokerage_or_business_name": clean_nm if not is_ind else None,
                                "email_address": None,
                                "address": None,
                                "city": None,
                                "state": "NC",
                                "postal_code": None,
                                "county": None,
                                "issue_date": None,
                                "expiration_date": None,
                                "source_feed": "license.ncrec.gov:O4W_LIC_SEARCH_NEW",
                                "phone_number": None,
                            },
                        )
                    )
        return chunk_out

    seen: dict[str, dict[str, Any]] = {}
    with concurrent.futures.ThreadPoolExecutor(max_workers=6) as pool:
        for batch in pool.map(_run_chunk, letter_chunks):
            for k, v in batch:
                if k not in seen:
                    seen[k] = v
    return list(seen.values())


async def _fetch_re_tn_async() -> list[dict[str, Any]]:
    import httpx

    url = "https://search.cloud.commerce.tn.gov/api/rs/api/endpoints/v1/portal/search"
    base_payload = {
        "appliedFilters": "entityType:Individual,board:Real Estate,licenseStatus:Active",
        "highlight": "true",
        "formRequest": None,
        "lookupString": "*",
        "rows": 50,
        "type": "credential",
    }
    sem = asyncio.Semaphore(14)
    limits = httpx.Limits(max_connections=20, max_keepalive_connections=16)
    async with httpx.AsyncClient(timeout=35.0, headers={"User-Agent": BROWSER_UA}, limits=limits) as client:
        r0 = await client.post(url, json={**base_payload, "start": 0})
        r0.raise_for_status()
        d0 = r0.json()
        total = int(d0.get("resultCount") or 0)
        all_items: list[dict[str, Any]] = list(d0.get("results") or [])

        async def _page(st: int) -> list[dict[str, Any]]:
            for attempt in range(3):
                try:
                    async with sem:
                        resp = await client.post(url, json={**base_payload, "start": st})
                    resp.raise_for_status()
                    return list(resp.json().get("results") or [])
                except Exception:  # noqa: BLE001
                    await asyncio.sleep(0.8 * (attempt + 1))
            return []

        offsets = list(range(50, total, 50))
        for b_start in range(0, len(offsets), 200):
            chunk = offsets[b_start : b_start + 200]
            pages = await asyncio.gather(*(_page(s) for s in chunk))
            for p_items in pages:
                all_items.extend(p_items)

    out: list[dict[str, Any]] = []
    for item in all_items:
        det = item.get("details") or []
        lic_vals = (det[0].get("values") if len(det) > 0 and isinstance(det[0], dict) else None) or []
        loc_vals = (det[1].get("values") if len(det) > 1 and isinstance(det[1], dict) else None) or []
        ltype = str(lic_vals[1] if len(lic_vals) > 1 and lic_vals[1] else "Affiliate Broker").strip()
        lic_no = str(lic_vals[2] if len(lic_vals) > 2 and lic_vals[2] else (item.get("id") or "")).strip()
        exp_dt = str(lic_vals[4] if len(lic_vals) > 4 and lic_vals[4] else "").strip() or None
        if not lic_no:
            continue
        csz = str(loc_vals[3] if len(loc_vals) > 3 and loc_vals[3] else "").strip()
        county_raw = str(loc_vals[4] if len(loc_vals) > 4 and loc_vals[4] else "").split(",")[0].strip() or None
        city: str | None = None
        zip5: str | None = None
        if "," in csz:
            city = csz.split(",", 1)[0].strip() or None
            m_z = re.search(r"(\d{5})", csz)
            if m_z:
                zip5 = m_z.group(1)
        raw_nm = str(item.get("title") or "").strip()
        fn, mn, ln, suf = parse_person_name_py(raw_nm)
        tu = ltype.upper()
        role = "SALESPERSON" if ("AFFILIATE" in tu or "TIMESHARE" in tu) else "BROKER"
        out.append(
            {
                "license_number": lic_no,
                "license_type": ltype,
                "license_role": role,
                "is_individual_license": bool(fn and ln),
                "is_active": True,
                "license_status": "ACTIVE",
                "full_name": " ".join(x for x in (fn, mn, ln, suf) if x) or raw_nm,
                "first_name": fn,
                "middle_name": mn,
                "last_name": ln,
                "suffix": suf,
                "brokerage_or_business_name": None,
                "email_address": None,
                "address": None,
                "city": city,
                "state": "TN",
                "postal_code": zip5,
                "county": county_raw,
                "issue_date": None,
                "expiration_date": exp_dt,
                "source_feed": "search.cloud.commerce.tn.gov:RealEstate",
                "phone_number": None,
            }
        )
    return out


def _fetch_re_ok() -> list[dict[str, Any]]:
    import httpx

    out: list[dict[str, Any]] = []
    with httpx.Client(timeout=45.0, headers={"User-Agent": BROWSER_UA}, follow_redirects=True) as c:
        skip = 0
        take = 2000
        while True:
            r = c.get(
                "https://orec.us.thentiacloud.net/rest/public/registrant/search/",
                params={"keyword": "*", "skip": skip, "take": take, "statusQuery": '("Active")'},
            )
            r.raise_for_status()
            data = r.json()
            rows = data.get("result") or []
            if not rows:
                break
            for item in rows:
                lic = str(item.get("licenseNumber") or "").strip()
                if not lic:
                    continue
                fn = (str(item.get("firstName") or "").strip()) or None
                mn = (str(item.get("middleName") or "").strip()) or None
                ln = (str(item.get("lastName") or "").strip()) or None
                nm = str(item.get("name") or "").strip()
                cat = str(item.get("licenseCategory") or "Sales Associate").strip()
                cu = cat.upper()
                is_ind = bool(fn and ln and "CORPORATION" not in cu and "PARTNERSHIP" not in cu and "ASSOCIATION" not in cu and "LLC" not in cu and "BRANCH" not in cu)
                role = (
                    "BROKERAGE_ENTITY"
                    if not is_ind
                    else ("ASSOCIATE_BROKER" if "BROKER ASSOCIATE" in cu else ("BROKER" if "BROKER" in cu else "SALESPERSON"))
                )
                out.append(
                    {
                        "license_number": lic,
                        "license_type": cat,
                        "license_role": role,
                        "is_individual_license": is_ind,
                        "is_active": True,
                        "license_status": str(item.get("licenseStatus") or "ACTIVE").upper(),
                        "full_name": (" ".join(x for x in (fn, mn, ln) if x) if is_ind else nm) or None,
                        "first_name": fn if is_ind else None,
                        "middle_name": mn if is_ind else None,
                        "last_name": ln if is_ind else None,
                        "suffix": None,
                        "brokerage_or_business_name": (str(item.get("placeOfPracticeName") or "").strip()) or None,
                        "email_address": None,
                        "address": (str(item.get("placeOfPracticeStreet") or "").strip()) or None,
                        "city": (str(item.get("placeOfPracticeCity") or "").strip()) or None,
                        "state": "OK",
                        "postal_code": None,
                        "county": None,
                        "issue_date": str(item.get("initialLicenseDate") or "")[:10] or None,
                        "expiration_date": str(item.get("licenseExpirationDate") or "")[:10] or None,
                        "source_feed": "orec.us.thentiacloud.net:registrant",
                        "phone_number": None,
                    }
                )
            skip += len(rows)
            if skip >= int(data.get("resultCount") or 0) or len(rows) < take:
                break
    return out


async def _fetch_re_la_async() -> list[dict[str, Any]]:
    import httpx

    seen: dict[str, dict[str, Any]] = {}
    lock = asyncio.Lock()
    sem = asyncio.Semaphore(8)
    defs = (("3", "Salesperson", "SALESPERSON"), ("2", "Individual Broker", "BROKER"), ("54", "Associate Broker", "ASSOCIATE_BROKER"))
    letters = "ABCDEFGHIJKLMNOPQRSTUVWXYZ"
    tr_re = re.compile(
        r"<tr[^>]*>\s*<td[^>]*>.*?<a[^>]*>([^<]+)</a>\s*</td>\s*<td[^>]*>([^<]*)</td>\s*<td[^>]*>(.*?)</td>\s*</tr>",
        flags=re.S | re.I,
    )
    async with httpx.AsyncClient(timeout=45.0, headers={"User-Agent": BROWSER_UA}, follow_redirects=True, verify=False) as c:

        async def _one(def_id: str, ltype_default: str, role: str, ch: str) -> None:
            try:
                async with sem:
                    r = await c.post(
                        "https://portal.lrec.gov/Public/_Search/",
                        data={"AccountTypeID": "20", "AccountDefinitionIdnt": def_id, "LastName": ch},
                        headers={"X-Requested-With": "XMLHttpRequest", "Referer": "https://portal.lrec.gov/Public/Search"},
                    )
                if r.status_code != 200:
                    return
                recs: list[tuple[str, dict[str, Any]]] = []
                for acct_raw, type_col, owner_html in tr_re.findall(r.text):
                    lic = acct_raw.strip()
                    if not lic:
                        continue
                    is_act = lic.upper().endswith("-ACT")
                    owner = html.unescape(re.sub(r"<[^>]+>", " ", owner_html)).strip()
                    owner_primary = re.split(r"\bAKA\b", owner, maxsplit=1, flags=re.I)[0].strip()
                    fn, mn, ln, suf = parse_person_name_py(owner_primary)
                    recs.append(
                        (
                            lic,
                            {
                                "license_number": lic,
                                "license_type": type_col.strip() or ltype_default,
                                "license_role": role,
                                "is_individual_license": bool(fn and ln),
                                "is_active": is_act,
                                "license_status": "ACTIVE" if is_act else "INACTIVE",
                                "full_name": " ".join(x for x in (fn, mn, ln, suf) if x) or owner_primary,
                                "first_name": fn,
                                "middle_name": mn,
                                "last_name": ln,
                                "suffix": suf,
                                "brokerage_or_business_name": None,
                                "email_address": None,
                                "address": None,
                                "city": None,
                                "state": "LA",
                                "postal_code": None,
                                "county": None,
                                "issue_date": None,
                                "expiration_date": None,
                                "source_feed": "portal.lrec.gov:Public_Search",
                                "phone_number": None,
                            },
                        )
                    )
                async with lock:
                    for k, v in recs:
                        if k not in seen:
                            seen[k] = v
            except Exception:  # noqa: BLE001
                return

        await asyncio.gather(*(_one(d, lt, rl, ch) for d, lt, rl in defs for ch in letters))
    return list(seen.values())


def _fetch_re_la() -> list[dict[str, Any]]:
    return asyncio.run(_fetch_re_la_async())


async def _fetch_re_dc_async() -> list[dict[str, Any]]:
    import httpx

    url = "https://govservices.dcra.dc.gov/oplaportal/Home/GetLicenseSearchDetailsByFilter"

    def _form_for_page(p: int) -> dict[str, Any]:
        return {
            "discipline": "Real Estate Commission",
            "licenseType": "",
            "licenseStatus": "Active",
            "licenseNumber": "",
            "licenseeName": "",
            "searchBeginDate": "",
            "searchEndDate": "",
            "sortName": "",
            "sortDirection": "asc",
            "pageIndex": p,
            "pageSize": 1000,
        }

    sem = asyncio.Semaphore(6)
    async with httpx.AsyncClient(timeout=60.0, headers={"User-Agent": BROWSER_UA}, follow_redirects=True) as c:
        r1 = await c.post(url, data=_form_for_page(1))
        r1.raise_for_status()
        p1 = r1.json()
        all_rows: list[dict[str, Any]] = list(p1.get("licenseSearchDetailsList") or [])
        total = int(p1.get("recordCount") or len(all_rows))
        total_pages = (total + 999) // 1000

        async def _get_page(p: int) -> list[dict[str, Any]]:
            for attempt in range(3):
                try:
                    async with sem:
                        rp = await c.post(url, data=_form_for_page(p))
                    rp.raise_for_status()
                    return list(rp.json().get("licenseSearchDetailsList") or [])
                except Exception:  # noqa: BLE001
                    await asyncio.sleep(1.0 * (attempt + 1))
            return []

        if total_pages >= 2:
            pages = await asyncio.gather(*(_get_page(p) for p in range(2, total_pages + 1)))
            for pr in pages:
                all_rows.extend(pr)

    out: list[dict[str, Any]] = []
    for item in all_rows:
        lic = str(item.get("licenseNumber") or "").strip()
        nm = str(item.get("licenseeName") or "").strip()
        if not lic or not nm:
            continue
        ltype = str(item.get("licenseType") or "Real Estate Salesperson").strip()
        tu = ltype.upper()
        is_ind = "ORGANIZATION" not in tu and "COMPANY" not in tu and "CORP" not in tu
        fn, mn, ln, suf = parse_person_name_py(nm) if is_ind else (None, None, None, None)
        role = (
            "BROKERAGE_ENTITY"
            if not is_ind
            else ("BROKER" if "BROKER" in tu else "SALESPERSON")
        )
        out.append(
            {
                "license_number": lic,
                "license_type": ltype,
                "license_role": role,
                "is_individual_license": bool(is_ind and fn and ln),
                "is_active": True,
                "license_status": "ACTIVE",
                "full_name": (" ".join(x for x in (fn, mn, ln, suf) if x) if (is_ind and fn and ln) else nm),
                "first_name": fn,
                "middle_name": mn,
                "last_name": ln,
                "suffix": suf,
                "brokerage_or_business_name": (str(item.get("affiliatedAgencyName") or "").strip()) or None,
                "email_address": None,
                "address": (str(item.get("stAddress") or "").strip()) or None,
                "city": "WASHINGTON",
                "state": "DC",
                "postal_code": None,
                "county": None,
                "issue_date": str(item.get("initialIssueDate") or "").strip() or None,
                "expiration_date": str(item.get("licenseExpirationDate") or "").strip() or None,
                "source_feed": "govservices.dcra.dc.gov:oplaportal",
                "phone_number": None,
            }
        )
    return out


def _fetch_re_dc() -> list[dict[str, Any]]:
    return asyncio.run(_fetch_re_dc_async())


def _fetch_re_ky() -> list[dict[str, Any]]:
    import httpx

    def _hidden(html_txt: str) -> dict[str, str]:
        d: dict[str, str] = {}
        for tag in re.findall(r"<input\b[^>]*>", html_txt, flags=re.I):
            nm = re.search(r'name=["\']([^"\']+)["\']', tag, flags=re.I)
            vl = re.search(r'value=["\']([^"\']*)["\']', tag, flags=re.I)
            tp = re.search(r'type=["\']([^"\']+)["\']', tag, flags=re.I)
            t = (tp.group(1) if tp else "text").lower()
            if nm and (t in ("hidden", "text") or (t == "radio" and 'checked="checked"' in tag.lower())):
                d[nm.group(1)] = vl.group(1) if vl else ""
        return d

    row_re = re.compile(
        r"<tr>\s*<td><a\s+href=Lics_Details\.aspx\?id=\d+>\s*<u>([^<]+)</u>\s*</a></td>\s*"
        r"<td>([^<]*)</td>\s*<td>([^<]*)</td>\s*<td>([^<]*)</td>\s*<td>([^<]+)</td>\s*"
        r"<td>[^<]*</td>\s*<td>([^<]*)</td>\s*<td>([^<]*)</td>\s*<td>([^<]*)</td>",
        flags=re.S | re.I,
    )

    seen: dict[str, dict[str, Any]] = {}
    with httpx.Client(timeout=45.0, headers={"User-Agent": BROWSER_UA}, follow_redirects=True) as c:
        r0 = c.get("https://oop.ky.gov/lic_search.aspx")
        r0.raise_for_status()
        f1 = _hidden(r0.text)
        f1.update(
            {
                "__EVENTTARGET": "ctl00$ContentPlaceHolder2$chkBoards$26",
                "ctl00$ContentPlaceHolder2$chkBoards$26": "on",
                "ctl00$ContentPlaceHolder2$DStatus": "Active",
                "ctl00$ContentPlaceHolder2$DBstatus": "",
                "ctl00$ContentPlaceHolder2$dlState": "",
            }
        )
        r1 = c.post("https://oop.ky.gov/lic_search.aspx", data=f1)
        base_f = _hidden(r1.text)
        for ch in "ABCDEFGHIJKLMNOPQRSTUVWXYZ":
            f2 = dict(base_f)
            f2.update(
                {
                    "ctl00$ContentPlaceHolder2$chkBoards$26": "on",
                    "ctl00$ContentPlaceHolder2$DStatus": "Active",
                    "ctl00$ContentPlaceHolder2$DBstatus": "",
                    "ctl00$ContentPlaceHolder2$dlState": "",
                    "ctl00$ContentPlaceHolder2$TLname": ch,
                    "ctl00$ContentPlaceHolder2$BSrch": "Search",
                }
            )
            r2 = c.post("https://oop.ky.gov/lic_search.aspx", data=f2)
            base_f = _hidden(r2.text)
            for nm_raw, _board, ltype, _leg, lic_no, st_raw, iss_dt, exp_dt in row_re.findall(r2.text):
                lic = lic_no.strip()
                if not lic or lic in seen:
                    continue
                clean_nm = html.unescape(nm_raw).strip()
                fn, mn, ln, suf = parse_person_name_py(clean_nm)
                tu = ltype.upper()
                role = (
                    "BROKER"
                    if "PRINCIPAL BROKER" in tu
                    else ("ASSOCIATE_BROKER" if "BROKER" in tu else "SALESPERSON")
                )
                seen[lic] = {
                    "license_number": lic,
                    "license_type": ltype.strip() or "Sales Associate",
                    "license_role": role,
                    "is_individual_license": bool(fn and ln),
                    "is_active": True,
                    "license_status": st_raw.strip().upper() or "ACTIVE",
                    "full_name": " ".join(x for x in (fn, mn, ln, suf) if x) or clean_nm,
                    "first_name": fn,
                    "middle_name": mn,
                    "last_name": ln,
                    "suffix": suf,
                    "brokerage_or_business_name": None,
                    "email_address": None,
                    "address": None,
                    "city": None,
                    "state": "KY",
                    "postal_code": None,
                    "county": None,
                    "issue_date": iss_dt.strip() or None,
                    "expiration_date": exp_dt.strip() or None,
                    "source_feed": "oop.ky.gov:KREC",
                    "phone_number": None,
                }
    return list(seen.values())


def _fetch_re_nm() -> list[dict[str, Any]]:
    import httpx

    out: list[dict[str, Any]] = []
    with httpx.Client(timeout=60.0, headers={"User-Agent": BROWSER_UA}, follow_redirects=True) as c:
        html_txt = c.get("https://nmrldlpi.my.site.com/bcd/s/rld-public-search").text
        fwuid = re.search(r'"fwuid":"([^"]+)"', html_txt).group(1)
        app_ver = re.search(r'"APPLICATION@markup://siteforce:communityApp":"([^"]+)"', html_txt).group(1)
        aura_ctx = {
            "mode": "PROD",
            "fwuid": fwuid,
            "app": "siteforce:communityApp",
            "loaded": {"APPLICATION@markup://siteforce:communityApp": app_ver},
            "dn": [],
            "globals": {},
            "uad": True,
        }
        for lic_type, role, is_ind in (
            ("Associate Broker", "ASSOCIATE_BROKER", True),
            ("Qualifying Broker", "BROKER", True),
            ("Trade Name", "BROKERAGE_ENTITY", False),
        ):
            msg = {
                "actions": [
                    {
                        "id": "1;a",
                        "descriptor": "aura://ApexActionController/ACTION$execute",
                        "callingDescriptor": "UNKNOWN",
                        "params": {
                            "namespace": "",
                            "classname": "RLDLicenseSearchController",
                            "method": "onSearch",
                            "params": {
                                "professionValue": "New Mexico Real Estate Commission",
                                "licenseTypeValue": lic_type,
                                "licenseHolderNameValue": "",
                                "licenseNumberValue": "",
                                "licenseStatusValue": "Active",
                                "cityValue": "",
                                "countyValue": "",
                                "stateValue": "",
                                "zipCodeValue": "",
                            },
                            "cacheable": False,
                            "isContinuation": False,
                        },
                    }
                ]
            }
            r = c.post(
                "https://nmrldlpi.my.site.com/bcd/s/sfsites/aura?r=1&aura.ApexAction.execute=1",
                data={
                    "message": json.dumps(msg),
                    "aura.context": json.dumps(aura_ctx),
                    "aura.pageURI": "/bcd/s/rld-public-search",
                    "aura.token": "null",
                },
            )
            r.raise_for_status()
            rows = ((r.json().get("actions") or [{}])[0].get("returnValue") or {}).get("returnValue") or []
            for item in rows:
                lic = str(item.get("Name") or "").strip()
                nm = str(item.get("License_Holder_Name__c") or "").strip()
                if not lic or not nm:
                    continue
                fn, mn, ln, suf = parse_person_name_py(nm) if is_ind else (None, None, None, None)
                qb_rel = item.get("Qualifying_Broker_License__r") or {}
                pb_rel = (qb_rel.get("Parent_Business_License__r") or item.get("Parent_Business_License__r") or {})
                brokerage = ((pb_rel.get("Account") or {}).get("Name") or (qb_rel.get("Account") or {}).get("Name") or "").strip() or None
                out.append(
                    {
                        "license_number": lic,
                        "license_type": lic_type,
                        "license_role": role,
                        "is_individual_license": bool(is_ind and fn and ln),
                        "is_active": True,
                        "license_status": "ACTIVE",
                        "full_name": (" ".join(x for x in (fn, mn, ln, suf) if x) if (is_ind and fn and ln) else nm),
                        "first_name": fn,
                        "middle_name": mn,
                        "last_name": ln,
                        "suffix": suf,
                        "brokerage_or_business_name": brokerage,
                        "email_address": None,
                        "address": (str(item.get("License_Holder_Street__c") or "").strip()) or None,
                        "city": (str(item.get("License_Holder_City__c") or "").strip()) or None,
                        "state": (str(item.get("License_Holder_State__c") or "NM").strip()) or "NM",
                        "postal_code": (str(item.get("License_Holder_Postal_Code__c") or "").strip()) or None,
                        "county": (str(item.get("Licensee_County__c") or "").strip()) or None,
                        "issue_date": str(item.get("periodStartDate__c") or item.get("PeriodStart") or "")[:10] or None,
                        "expiration_date": str(item.get("periodEnd__c") or item.get("PeriodEnd") or "")[:10] or None,
                        "source_feed": "nmrldlpi.my.site.com:NMREC",
                        "phone_number": None,
                    }
                )
    return out


async def _fetch_re_wy_async() -> list[dict[str, Any]]:
    import httpx

    url = "https://ws.wyrec.org/api/Provider/IndividualProviderVerifySearchWithPage"
    types = (
        (1, "Real Estate Salesperson", "SALESPERSON"),
        (2, "Associate Broker", "ASSOCIATE_BROKER"),
        (3, "Responsible Broker", "BROKER"),
    )
    page_sz = 200
    sem = asyncio.Semaphore(8)
    hdrs = {
        "User-Agent": BROWSER_UA,
        "Origin": "https://online.wyrec.org",
        "Referer": "https://online.wyrec.org/",
    }

    def _body(ltid: int) -> dict[str, Any]:
        return {
            "LastName": "",
            "FirstName": "",
            "LicenseNumber": "",
            "IsIndividualSearch": True,
            "IsFirmSearch": False,
            "State": "",
            "Zip": "",
            "LicenseTypeId": ltid,
            "CorporationName": "",
            "City": "",
            "StreetAddress": "",
            "ProviderTypeId": "",
            "SortOrder": "asc",
            "SortType": "LicenseNumber",
        }

    out: list[dict[str, Any]] = []
    async with httpx.AsyncClient(timeout=45.0, headers=hdrs, follow_redirects=True, verify=False) as c:

        async def _fetch_page(ltid: int, page: int) -> dict[str, Any]:
            for attempt in range(3):
                try:
                    async with sem:
                        r = await c.post(
                            url,
                            params={
                                "PageNumber": page,
                                "NoOfRecords": page_sz,
                                "ShowAllRecords": "false",
                                "Source": "WYREALESTATE",
                            },
                            json=_body(ltid),
                        )
                    r.raise_for_status()
                    return r.json() or {}
                except Exception:  # noqa: BLE001
                    await asyncio.sleep(1.0 * (attempt + 1))
            return {}

        for ltid, ltype_default, role in types:
            p1 = await _fetch_page(ltid, 1)
            type_rows: list[dict[str, Any]] = list(p1.get("IndividualProviderVerifySearchList") or [])
            total = int(p1.get("TotalRecord") or len(type_rows))
            total_pages = (total + page_sz - 1) // page_sz
            if total_pages >= 2:
                more = await asyncio.gather(*(_fetch_page(ltid, p) for p in range(2, total_pages + 1)))
                for mp in more:
                    type_rows.extend(mp.get("IndividualProviderVerifySearchList") or [])
            for item in type_rows:
                lic = str(item.get("LicenseNumber") or "").strip()
                fn = str(item.get("FirstName") or "").strip() or None
                mn = str(item.get("MiddleName") or "").strip() or None
                ln = str(item.get("LastName") or "").strip() or None
                suf = str(item.get("SuffixTypeCode") or "").strip() or None
                if not lic or not ln:
                    continue
                st_u = str(item.get("LicenseStatusTypeName") or "ACTIVE").strip().upper()
                rels = item.get("EntityRelationList") or []
                rel0 = rels[0] if rels and isinstance(rels[0], dict) else {}
                em = (str(item.get("ContactEmail") or rel0.get("EmailAddress") or "").strip()) or None
                ph = (str(item.get("Contact") or rel0.get("CellPhone") or rel0.get("CompanyPhone") or "").strip()) or None
                addr = " ".join(x for x in (str(item.get("Address1") or "").strip(), str(item.get("Address2") or "").strip()) if x)
                out.append(
                    {
                        "license_number": lic,
                        "license_type": str(item.get("LicenseTypeName") or ltype_default).strip(),
                        "license_role": role,
                        "is_individual_license": bool(fn and ln),
                        "is_active": "ACTIVE" in st_u,
                        "license_status": st_u or "ACTIVE",
                        "full_name": " ".join(x for x in (fn, mn, ln, suf) if x) or None,
                        "first_name": fn,
                        "middle_name": mn,
                        "last_name": ln,
                        "suffix": suf,
                        "brokerage_or_business_name": (str(rel0.get("EmployerName") or "").strip()) or None,
                        "email_address": em,
                        "address": addr or None,
                        "city": str(item.get("City") or rel0.get("City") or "").strip() or None,
                        "state": str(item.get("State") or rel0.get("StateCode") or "WY").strip() or "WY",
                        "postal_code": str(item.get("Zip") or rel0.get("Zip") or "").strip() or None,
                        "county": str(item.get("CountyName") or "").strip() or None,
                        "issue_date": str(item.get("OriginalLicenseDate") or "")[:10] or None,
                        "expiration_date": str(item.get("LicenseExpirationDate") or "")[:10] or None,
                        "source_feed": "ws.wyrec.org:WYREALESTATE",
                        "phone_number": ph,
                    }
                )
    return out


def _fetch_re_wy() -> list[dict[str, Any]]:
    return asyncio.run(_fetch_re_wy_async())


async def _fetch_re_al_async() -> list[dict[str, Any]]:
    import httpx

    sem = asyncio.Semaphore(14)
    seen: dict[str, dict[str, Any]] = {}
    lock = asyncio.Lock()

    card_re = re.compile(
        r'<div[^>]*class="card-body"[^>]*>\s*<h5>(.*?)</h5>.*?<tbody>(.*?)</tbody>',
        flags=re.S | re.I,
    )
    row_re = re.compile(
        r"<tr>\s*<td><a[^>]*>([^<]+)</a></td>\s*<td>([^<]*)</td>\s*<td>([^<]*)</td>\s*<td>([^<]*)</td>\s*</tr>",
        flags=re.S | re.I,
    )

    async def _one_county(county_id: int) -> None:
        async with sem:
            async with httpx.AsyncClient(timeout=30.0, headers={"User-Agent": BROWSER_UA}, follow_redirects=True) as c:
                try:
                    r0 = await c.get("https://arec.alabama.gov/apps/LicenseSearch")
                    m_tok = re.search(r'name="__RequestVerificationToken"[^>]*value="([^"]+)"', r0.text)
                    if not m_tok:
                        return
                    r1 = await c.post(
                        "https://arec.alabama.gov/apps/LicenseSearch/Home/Advanced",
                        data={
                            "FirstName": "",
                            "LastName": "",
                            "LicenseNumber": "",
                            "CompanyName": "",
                            "County": str(county_id),
                            "Types[0]": "11",
                            "Types[1]": "8",
                            "Types[2]": "2",
                            "Statuses[0]": "803",
                            "__RequestVerificationToken": m_tok.group(1),
                        },
                        headers={"Referer": "https://arec.alabama.gov/apps/LicenseSearch"},
                    )
                    pages_found = [int(x) for x in re.findall(r'data-page="(\d+)"', r1.text)]
                    max_p = max(pages_found) if pages_found else 1

                    def _extract(html_body: str) -> list[tuple[str, dict[str, Any]]]:
                        recs: list[tuple[str, dict[str, Any]]] = []
                        for raw_h5, tbody in card_re.findall(html_body):
                            clean_nm = html.unescape(re.sub(r"<[^>]+>", " ", raw_h5)).strip()
                            fn, mn, ln, suf = parse_person_name_py(clean_nm)
                            for lic_raw, ltype, st_raw, city_raw in row_re.findall(tbody):
                                lic = lic_raw.strip()
                                if not lic:
                                    continue
                                tu = ltype.upper()
                                role = (
                                    "BROKER"
                                    if "QUALIFYING" in tu
                                    else ("ASSOCIATE_BROKER" if "BROKER" in tu else "SALESPERSON")
                                )
                                recs.append(
                                    (
                                        lic,
                                        {
                                            "license_number": lic,
                                            "license_type": ltype.strip() or "Salesperson",
                                            "license_role": role,
                                            "is_individual_license": bool(fn and ln),
                                            "is_active": "ACTIVE" in st_raw.upper(),
                                            "license_status": st_raw.strip().upper() or "ACTIVE",
                                            "full_name": " ".join(x for x in (fn, mn, ln, suf) if x) or clean_nm,
                                            "first_name": fn,
                                            "middle_name": mn,
                                            "last_name": ln,
                                            "suffix": suf,
                                            "brokerage_or_business_name": None,
                                            "email_address": None,
                                            "address": None,
                                            "city": html.unescape(city_raw).strip() or None,
                                            "state": "AL" if county_id not in (36, 54) else "AL",
                                            "postal_code": None,
                                            "county": None,
                                            "issue_date": None,
                                            "expiration_date": None,
                                            "source_feed": "arec.alabama.gov:LicenseSearch",
                                            "phone_number": None,
                                        },
                                    )
                                )
                        return recs

                    batch = _extract(r1.text)
                    for p in range(2, min(max_p + 1, 800)):
                        rp = await c.post(f"https://arec.alabama.gov/apps/LicenseSearch/Home/Paging/{p}")
                        if rp.status_code != 200:
                            break
                        batch.extend(_extract(rp.text))

                    async with lock:
                        for k, v in batch:
                            if k not in seen:
                                seen[k] = v
                except Exception:  # noqa: BLE001
                    return

    await asyncio.gather(*(_one_county(cid) for cid in range(1, 70)))
    return list(seen.values())


def _fetch_re_ms() -> list[dict[str, Any]]:
    import httpx

    def _hidden(html_txt: str) -> dict[str, str]:
        d: dict[str, str] = {}
        for tag in re.findall(r"<input\b[^>]*>", html_txt, flags=re.I):
            nm = re.search(r'name=["\']([^"\']+)["\']', tag, flags=re.I)
            vl = re.search(r'value=["\']([^"\']*)["\']', tag, flags=re.I)
            tp = re.search(r'type=["\']([^"\']+)["\']', tag, flags=re.I)
            if nm and (tp.group(1) if tp else "text").lower() in ("hidden", "text"):
                d[nm.group(1)] = vl.group(1) if vl else ""
        return d

    def _one_type(ddl_type: str, role: str) -> list[dict[str, Any]]:
        rows_out: list[dict[str, Any]] = []
        seen_lics: set[str] = set()
        with httpx.Client(timeout=60.0, headers={"User-Agent": BROWSER_UA}, follow_redirects=True, verify=False) as c:
            u_sel = "https://www.mrec2.webapps.ms.gov/publicview/mrecPublicSelectLicenseType.aspx"
            u_srch = "https://www.mrec2.webapps.ms.gov/publicview/mrecPublicBrokerSearch.aspx"
            r0 = c.get(u_sel)
            f0 = _hidden(r0.text)
            f0["__EVENTTARGET"] = "ctl00$Main$btnSearchIndividual"
            r1 = c.post(u_sel, data=f0)
            f1 = _hidden(r1.text)
            f1.update(
                {
                    "ctl00$Main$ddlLicenseType": ddl_type,
                    "ctl00$Main$ddlLicenseStatus": "ACTIVE",
                    "ctl00$Main$btnSearch": "Search",
                }
            )
            rp = c.post(u_srch, data=f1)

            def _parse_grid(h_txt: str) -> int:
                added = 0
                m_g = re.search(r'<table[^>]*id="[^"]*gvLicensees"[^>]*>(.*?)</table>', h_txt, flags=re.S | re.I)
                if not m_g:
                    return 0
                for tr in re.findall(r"<tr[^>]*>(.*?)</tr>", m_g.group(1), flags=re.S | re.I):
                    tds = [
                        html.unescape(re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", td))).strip()
                        for td in re.findall(r"<td[^>]*>(.*?)</td>", tr, flags=re.S | re.I)
                    ]
                    if len(tds) < 7:
                        continue
                    offset = 1 if (tds[0].lower().startswith("view") or tds[0].lower() in ("details", "select", "")) and len(tds) >= 8 else 0
                    nm = tds[offset]
                    lic = tds[offset + 1]
                    ltype = tds[offset + 2]
                    city = tds[offset + 5] if len(tds) > offset + 5 else ""
                    cnty = tds[offset + 7] if len(tds) > offset + 7 else ""
                    if not lic or lic.lower().startswith("license") or lic in seen_lics:
                        continue
                    seen_lics.add(lic)
                    added += 1
                    fn, mn, ln, suf = parse_person_name_py(nm)
                    rows_out.append(
                        {
                            "license_number": lic,
                            "license_type": ltype or ("Broker" if role == "BROKER" else "Salesperson"),
                            "license_role": role,
                            "is_individual_license": bool(fn and ln),
                            "is_active": True,
                            "license_status": "ACTIVE",
                            "full_name": " ".join(x for x in (fn, mn, ln, suf) if x) or nm,
                            "first_name": fn,
                            "middle_name": mn,
                            "last_name": ln,
                            "suffix": suf,
                            "brokerage_or_business_name": None,
                            "email_address": None,
                            "address": None,
                            "city": city or None,
                            "state": "MS",
                            "postal_code": None,
                            "county": cnty if cnty.upper() != "OUT OF STATE" else None,
                            "issue_date": None,
                            "expiration_date": None,
                            "source_feed": "mrec2.webapps.ms.gov:BrokerSearch",
                            "phone_number": None,
                        }
                    )
                return added

            _parse_grid(rp.text)
            cur_html = rp.text
            for _page_no in range(2, 350):
                if "ctl00$Main$lnkNextPage" not in cur_html:
                    break
                fp = _hidden(cur_html)
                fp.update(
                    {
                        "ctl00$Main$ddlLicenseType": ddl_type,
                        "ctl00$Main$ddlLicenseStatus": "ACTIVE",
                        "__EVENTTARGET": "ctl00$Main$lnkNextPage",
                        "__EVENTARGUMENT": "",
                    }
                )
                fp.pop("ctl00$Main$btnSearch", None)
                r_next = c.post(u_srch, data=fp)
                cur_html = r_next.text
                if _parse_grid(cur_html) == 0:
                    break
        return rows_out

    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
        f_s = pool.submit(_one_type, "S", "SALESPERSON")
        f_b = pool.submit(_one_type, "B", "BROKER")
        return f_s.result() + f_b.result()


def ingest_extended_real_estate_states(
    con,
    stage: str,
    ingested_at_utc: str,
    register_fn,
    *,
    skip_states: set[str] | None = None,
) -> dict[str, str]:
    """Fetch extended Real Estate jurisdictions in parallel threads and register into DuckDB.
    Returns dict of any per-state error strings (empty on 100% success)."""
    skip = skip_states or set()
    all_fetchers: list[tuple[str, Any]] = [
        ("OH", lambda: _fetch_re_oh(stage)),
        ("MI", lambda: _fetch_re_mi(stage)),
        ("KS", _fetch_re_ks),
        ("NV", lambda: _fetch_re_nv(stage)),
        ("OR", _fetch_re_or),
        ("ID", lambda: _fetch_re_id(stage)),
        ("IA", _fetch_re_ia),
        ("RI", _fetch_re_ri),
        ("ME", _fetch_re_me),
        ("WV", lambda: _fetch_re_wv(stage)),
        ("NC", _fetch_re_nc),
        ("TN", lambda: asyncio.run(_fetch_re_tn_async())),
        ("OK", _fetch_re_ok),
        ("LA", _fetch_re_la),
        ("DC", _fetch_re_dc),
        ("KY", _fetch_re_ky),
        ("NM", _fetch_re_nm),
        ("WY", _fetch_re_wy),
        ("AL", lambda: asyncio.run(_fetch_re_al_async())),
        ("MS", _fetch_re_ms),
    ]
    fetchers = [(st, fn) for st, fn in all_fetchers if st not in skip]

    fetched_records: dict[str, list[dict[str, Any]]] = {}
    state_errors: dict[str, str] = {}

    def _run_one(item: tuple[str, Any]) -> tuple[str, list[dict[str, Any]] | None, str | None, float]:
        st, fn = item
        t0 = time.monotonic()
        try:
            recs = fn()
            return st, recs, None, time.monotonic() - t0
        except Exception as exc:  # noqa: BLE001
            return st, None, f"{type(exc).__name__}: {exc}", time.monotonic() - t0

    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
        for st, recs, err, elapsed in pool.map(_run_one, fetchers):
            if err or not recs:
                msg = err or "0 records returned"
                state_errors[st] = msg
                print(f"WARN [multi_state_re:{st}] failed ({elapsed:.1f}s): {msg}", flush=True)
            else:
                fetched_records[st] = recs
                print(f"[multi_state_re:{st}] fetched {len(recs):,} raw records in {elapsed:.1f}s", flush=True)

    for st, recs in fetched_records.items():
        try:
            _write_standardized_re_jsonl_and_register(con, st, recs, stage, ingested_at_utc, register_fn)
        except Exception as exc:  # noqa: BLE001
            state_errors[st] = f"{type(exc).__name__}: {exc}"
            print(f"WARN [multi_state_re:{st}] DuckDB registration failed: {exc}", flush=True)

    return state_errors


# ---------------------------------------------------------------------------
# Extended Full-State Bulk Insurance DOI Adapters (IA, NV, ME, VT, OH, MS)
# ---------------------------------------------------------------------------


def ingest_extended_bulk_insurance_states(
    con,
    stage: str,
    counts: dict[str, int],
    branch_selects: list[str],
    *,
    skip_states: set[str] | None = None,
) -> dict[str, str]:
    """Download and normalize 6 additional full-state bulk DOI producer rosters into DuckDB."""
    import httpx

    skip = skip_states or set()
    ins_errors: dict[str, str] = {}

    class _SkipState(Exception):
        pass

    # 3D. Iowa Insurance Division via Iowa Data Hub (dataset 669 ZIP -> CSV, 237k rows, 99.96% emails + 100% NPN)
    ia_zip = os.path.join(stage, "ia_doi_669.zip")
    ia_csv = os.path.join(stage, "ia_doi_669.csv")
    try:
        if "IA" in skip:
            raise _SkipState()
        url_ia = "https://data.iowa.gov/api/dataset-download?path=datasets%2F669%2Frows.csv"
        nb_ia = _download_with_fallback(url_ia, ia_zip, timeout=(25, 300))
        with zipfile.ZipFile(ia_zip, "r") as zf:
            csv_m = [m for m in zf.namelist() if m.lower().endswith(".csv")][0]
            with zf.open(csv_m) as sf, open(ia_csv, "wb") as df:
                while True:
                    chunk = sf.read(4 * 1024 * 1024)
                    if not chunk:
                        break
                    df.write(chunk)
        os.unlink(ia_zip)
        safe_ia = ia_csv.replace("'", "''")
        con.execute(
            f"""
            CREATE OR REPLACE TEMP TABLE _ins_ia_norm AS
            WITH raw AS (
                SELECT * FROM read_csv(
                    '{safe_ia}',
                    all_varchar=true,
                    header=true,
                    quote='\"',
                    escape='\"',
                    strict_mode=false,
                    null_padding=true,
                    ignore_errors=true
                )
            )
            SELECT
                'IA' AS licensing_state,
                NULLIF(regexp_replace(trim(COALESCE(npn, '')), '[^0-9]', '', 'g'), '') AS npn,
                'IA-' || COALESCE(NULLIF(regexp_replace(trim(COALESCE(npn, '')), '[^0-9]', '', 'g'), ''), trim(last_name)) AS license_number,
                list_extract(string_split(trim(COALESCE(first_name, '')), ' '), 1) AS first_name,
                CASE
                    WHEN len(string_split(trim(COALESCE(first_name, '')), ' ')) >= 2
                        THEN array_to_string(list_slice(string_split(trim(COALESCE(first_name, '')), ' '), 2, 10), ' ')
                    ELSE NULL
                END AS middle_name,
                {_clean_str_sql('last_name')} AS last_name,
                NULL::VARCHAR AS suffix,
                NULLIF(concat_ws(', ',
                    CASE WHEN upper(COALESCE(loa_has_property, '')) = 'YES' THEN 'PROPERTY' END,
                    CASE WHEN upper(COALESCE(loa_has_casualty, '')) = 'YES' THEN 'CASUALTY' END,
                    CASE WHEN upper(COALESCE(loa_has_personal_lines, '')) = 'YES' THEN 'PERSONAL LINES' END,
                    CASE WHEN upper(COALESCE(loa_has_excess, '')) = 'YES' THEN 'SURPLUS LINES' END,
                    CASE WHEN upper(COALESCE(loa_has_surety, '')) = 'YES' THEN 'SURETY' END,
                    CASE WHEN upper(COALESCE(loa_has_life, '')) = 'YES' THEN 'LIFE' END,
                    CASE WHEN upper(COALESCE(loa_has_ah, '')) = 'YES' THEN 'ACCIDENT & HEALTH' END,
                    CASE WHEN upper(COALESCE(loa_has_variable, '')) = 'YES' THEN 'VARIABLE' END
                ), '') AS qualification_desc,
                (
                    upper(COALESCE(loa_has_property, '')) = 'YES'
                    OR upper(COALESCE(loa_has_casualty, '')) = 'YES'
                    OR upper(COALESCE(loa_has_personal_lines, '')) = 'YES'
                    OR upper(COALESCE(loa_has_excess, '')) = 'YES'
                ) AS is_pc_producer,
                false AS is_pc_adjuster,
                (upper(COALESCE(loa_has_life, '')) = 'YES' OR upper(COALESCE(loa_has_ah, '')) = 'YES' OR upper(COALESCE(loa_has_variable, '')) = 'YES') AS is_life_health,
                (upper(COALESCE(loa_has_variable, '')) = 'YES') AS is_variable,
                (upper(COALESCE(loa_has_excess, '')) = 'YES') AS is_surplus_lines,
                {clean_email_sql('email')} AS email_address,
                {clean_phone_sql('business_phone')} AS business_phone,
                NULLIF(trim(concat_ws(' ', {_clean_str_sql('address_line_1')}, {_clean_str_sql('address_line_2')})), '') AS address,
                upper({_clean_str_sql('city')}) AS city,
                upper({_clean_str_sql('state')}) AS state,
                NULLIF(substr(regexp_replace(COALESCE(zip_code, ''), '[^0-9]', '', 'g'), 1, 5), '') AS zip5,
                {excel_or_iso_date_sql('first_active_date')} AS issue_date,
                {excel_or_iso_date_sql('expiry_date')} AS expiration_date
            FROM raw
            WHERE trim(COALESCE(first_name, '')) <> '' AND trim(COALESCE(last_name, '')) <> ''
            """
        )
        n_ia = con.execute("SELECT count(*) FROM _ins_ia_norm").fetchone()[0]
        counts["ia_doi_rows"] = n_ia
        branch_selects.append("SELECT * FROM _ins_ia_norm")
        print(f"[insurance:ia_doi] normalized {n_ia:,} rows ({nb_ia / 1e6:.2f} MB)", flush=True)
    except _SkipState:
        pass
    except Exception as exc:  # noqa: BLE001
        ins_errors["IA"] = f"{type(exc).__name__}: {exc}"
        print(f"WARN [insurance:ia_doi] failed: {exc}", flush=True)
    finally:
        for p in (ia_zip, ia_csv):
            if os.path.exists(p):
                os.unlink(p)

    # 3E. Nevada Division of Insurance (Resident + Non-Resident Producer XLSX, ~243k rows w/ NPN, Email & Phone)
    nv_csvs: list[str] = []
    try:
        if "NV" in skip:
            raise _SkipState()
        with httpx.Client(timeout=180.0, headers={"User-Agent": BROWSER_UA}, follow_redirects=True) as nv_c:
            r_home = nv_c.get("https://di.nv.gov/nv/r/doi/reports-and-lookups/home")
            r_home.raise_for_status()
            dl_urls: list[str] = []
            for m in re.finditer(r'<a[^>]+href=["\']([^"\']+)["\'][^>]*>(.*?)</a>', r_home.text, flags=re.S | re.I):
                lbl = re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", m.group(2))).strip()
                if "Producer" in lbl and "Download" in lbl:
                    u = str(httpx.URL("https://di.nv.gov").join(html.unescape(m.group(1))))
                    if u not in dl_urls:
                        dl_urls.append(u)
            if not dl_urls:
                raise RuntimeError("No NV DOI Producer XLSX links found on di.nv.gov")
            for idx, u_nv in enumerate(dl_urls):
                xp = os.path.join(stage, f"nv_ins_{idx}.xlsx")
                cp = os.path.join(stage, f"nv_ins_{idx}.csv")
                rx = nv_c.get(u_nv)
                rx.raise_for_status()
                with open(xp, "wb") as fh:
                    fh.write(rx.content)
                xlsx_to_utf8_csv(xp, cp)
                os.unlink(xp)
                nv_csvs.append(cp)

        nv_paths_sql = "[" + ", ".join("'" + p.replace("'", "''") + "'" for p in nv_csvs) + "]"
        con.execute(
            f"""
            CREATE OR REPLACE TEMP TABLE _ins_nv_norm AS
            WITH raw AS (
                SELECT * FROM read_csv(
                    {nv_paths_sql},
                    all_varchar=true,
                    header=true,
                    quote='\"',
                    escape='\"',
                    strict_mode=false,
                    null_padding=true,
                    ignore_errors=true
                )
            ),
            tok_prep AS (
                SELECT
                    NULLIF(regexp_replace(trim(COALESCE("NPN", '')), '[^0-9]', '', 'g'), '') AS npn,
                    NULLIF(trim(COALESCE("License Num", '')), '') AS license_number,
                    upper({_clean_str_sql('"License Type"')}) AS ltype_u,
                    list_filter(
                        string_split(
                            trim(regexp_replace(
                                regexp_replace(upper(COALESCE("Name", '')), '[^A-Z ]+', ' ', 'g'),
                                '\\s+(JR|SR|II|III|IV)$',
                                ''
                            )),
                            ' '
                        ),
                        x -> length(trim(x)) > 0
                    ) AS toks,
                    regexp_extract(upper(COALESCE("Name", '')), '\\s+(JR|SR|II|III|IV)$', 1) AS ext_suf,
                    {clean_email_sql('"Email Address"')} AS email_address,
                    {clean_phone_sql('"Bus Phone"')} AS business_phone,
                    {_clean_str_sql('"Address"')} AS address,
                    upper({_clean_str_sql('"City"')}) AS city,
                    upper({_clean_str_sql('"State"')}) AS state,
                    NULLIF(substr(regexp_replace(COALESCE("Zip", ''), '[^0-9]', '', 'g'), 1, 5), '') AS zip5,
                    {excel_or_iso_date_sql('"Issue Date"')} AS issue_date,
                    {excel_or_iso_date_sql('"Expiration Date"')} AS expiration_date
                FROM raw
                WHERE trim(COALESCE("License Num", '')) <> '' AND trim(COALESCE("Name", '')) <> ''
            )
            SELECT
                'NV' AS licensing_state,
                npn,
                license_number,
                toks[1] AS first_name,
                CASE WHEN len(toks) >= 3 THEN array_to_string(list_slice(toks, 2, len(toks) - 1), ' ') ELSE NULL END AS middle_name,
                toks[len(toks)] AS last_name,
                NULLIF(ext_suf, '') AS suffix,
                COALESCE(ltype_u, 'INSURANCE PRODUCER') AS qualification_desc,
                regexp_matches(COALESCE(ltype_u, ''), '(PROPERTY|CASUALTY|PERSONAL LINES|SURPLUS)') AS is_pc_producer,
                regexp_matches(COALESCE(ltype_u, ''), 'ADJUSTER') AS is_pc_adjuster,
                regexp_matches(COALESCE(ltype_u, ''), '(LIFE|HEALTH|VARIABLE)') AS is_life_health,
                regexp_matches(COALESCE(ltype_u, ''), 'VARIABLE') AS is_variable,
                regexp_matches(COALESCE(ltype_u, ''), 'SURPLUS') AS is_surplus_lines,
                email_address,
                business_phone,
                address,
                city,
                state,
                zip5,
                issue_date,
                expiration_date
            FROM tok_prep
            WHERE len(toks) >= 2
            """
        )
        n_nv = con.execute("SELECT count(*) FROM _ins_nv_norm").fetchone()[0]
        counts["nv_doi_rows"] = n_nv
        branch_selects.append("SELECT * FROM _ins_nv_norm")
        print(f"[insurance:nv_doi] normalized {n_nv:,} rows", flush=True)
    except _SkipState:
        pass
    except Exception as exc:  # noqa: BLE001
        ins_errors["NV"] = f"{type(exc).__name__}: {exc}"
        print(f"WARN [insurance:nv_doi] failed: {exc}", flush=True)
    finally:
        for p in nv_csvs:
            if os.path.exists(p):
                os.unlink(p)

    # 3F. Maine Bureau of Insurance (239k Non-Resident XLSX + 8.2k Resident ALMS CSV w/ NPN, Email, Phone & LOAs)
    me_nr_x = os.path.join(stage, "me_nonres_ins.xlsx")
    me_nr_c = os.path.join(stage, "me_nonres_ins.csv")
    me_res_c = os.path.join(stage, "me_res_ins.csv")
    try:
        if "ME" in skip:
            raise _SkipState()
        nr_url = "https://www.maine.gov/pfr/insurance/sites/insurance/files/inline-files/active-nonres-producers.xlsx"
        try:
            with httpx.Client(timeout=30.0, headers={"User-Agent": BROWSER_UA}, follow_redirects=True, verify=False) as mc:
                r_mp = mc.get("https://www.maine.gov/pfr/insurance/licensee-search")
                m_href = re.search(r'href=["\']([^"\']*active-nonres-producers[^"\']*\.xlsx)["\']', r_mp.text, flags=re.I)
                if m_href:
                    nr_url = str(httpx.URL("https://www.maine.gov/pfr/insurance/licensee-search").join(m_href.group(1)))
        except Exception:  # noqa: BLE001
            pass
        _download_with_fallback(nr_url, me_nr_x, timeout=(25, 300))
        xlsx_to_utf8_csv(me_nr_x, me_nr_c)
        os.unlink(me_nr_x)

        res_text = _fetch_maine_alms_csv("1040", "ME")
        with open(me_res_c, "w", encoding="utf-8", newline="") as rfh:
            rfh.write(res_text)

        safe_me_nr = me_nr_c.replace("'", "''")
        safe_me_r = me_res_c.replace("'", "''")
        con.execute(
            f"""
            CREATE OR REPLACE TEMP TABLE _ins_me_norm AS
            WITH nonres AS (
                SELECT
                    'ME' AS licensing_state,
                    NULLIF(regexp_replace(trim(COALESCE("NPN", '')), '[^0-9]', '', 'g'), '') AS npn,
                    NULLIF(trim(COALESCE("LICENSE", '')), '') AS license_number,
                    {_clean_str_sql('"FIRSTNAME"')} AS first_name,
                    {_clean_str_sql('"MIDDLENAME"')} AS middle_name,
                    {_clean_str_sql('"LASTNAME"')} AS last_name,
                    {_clean_str_sql('"NAMESUFF"')} AS suffix,
                    upper({_clean_str_sql('"LINES_OF_AUTHORITY"')}) AS loa_u,
                    {clean_email_sql('"EMAIL_ADDRESS"')} AS email_address,
                    {clean_phone_sql('"PHONE_NUMBER"')} AS business_phone,
                    NULL::VARCHAR AS address,
                    upper({_clean_str_sql('"CITY"')}) AS city,
                    upper({_clean_str_sql('"STATE"')}) AS state,
                    NULLIF(substr(regexp_replace(COALESCE("ZIPCODE", ''), '[^0-9]', '', 'g'), 1, 5), '') AS zip5,
                    {excel_or_iso_date_sql('"FIRST_ISSUE_DATE"')} AS issue_date,
                    NULL::VARCHAR AS expiration_date
                FROM read_csv('{safe_me_nr}', all_varchar=true, header=true, quote='\"', escape='\"', strict_mode=false, null_padding=true, ignore_errors=true)
                WHERE trim(COALESCE("LICENSE", '')) <> '' AND trim(COALESCE("LASTNAME", '')) <> ''
            ),
            res_raw AS (
                SELECT
                    NULLIF(regexp_replace(trim(COALESCE("National Producer Number", '')), '[^0-9]', '', 'g'), '') AS npn,
                    NULLIF(trim(COALESCE("License Number", '')), '') AS license_number,
                    {_clean_str_sql("split_part(COALESCE(\"Sort Name\", ''), ',', 1)")} AS last_name,
                    list_filter(
                        string_split(trim(regexp_replace(upper(split_part(COALESCE("Sort Name", ''), ',', 2)), '[^A-Z ]+', ' ', 'g')), ' '),
                        x -> length(trim(x)) > 0
                    ) AS fn_toks,
                    upper(COALESCE({_clean_str_sql('"Authorities"')}, {_clean_str_sql('"Profession"')})) AS loa_u,
                    {clean_email_sql('"EmailAddress"')} AS email_address,
                    {clean_phone_sql('"Phone"')} AS business_phone,
                    NULLIF(trim(concat_ws(' ', {_clean_str_sql('"Address Line 1"')}, {_clean_str_sql('"Address Line 2"')})), '') AS address,
                    upper(COALESCE({_clean_str_sql('"City"')}, {_clean_str_sql('"Mailing City"')})) AS city,
                    upper(COALESCE({_clean_str_sql('"State"')}, {_clean_str_sql('"Mailing State"')}, 'ME')) AS state,
                    NULLIF(substr(regexp_replace(COALESCE("Zip", "Mailing Zip", ''), '[^0-9]', '', 'g'), 1, 5), '') AS zip5,
                    {excel_or_iso_date_sql('"Expiration Date"')} AS expiration_date
                FROM read_csv('{safe_me_r}', all_varchar=true, header=true, quote='\"', escape='\"', strict_mode=false, null_padding=true, ignore_errors=true)
                WHERE trim(COALESCE("License Number", '')) <> '' AND strpos(COALESCE("Sort Name", ''), ',') > 0
            ),
            unioned_me AS (
                SELECT * FROM nonres
                UNION ALL
                SELECT
                    'ME' AS licensing_state,
                    npn,
                    license_number,
                    CASE WHEN len(fn_toks) >= 1 THEN fn_toks[1] ELSE NULL END AS first_name,
                    CASE WHEN len(fn_toks) >= 2 THEN array_to_string(list_slice(fn_toks, 2, len(fn_toks)), ' ') ELSE NULL END AS middle_name,
                    last_name,
                    NULL::VARCHAR AS suffix,
                    loa_u,
                    email_address,
                    business_phone,
                    address,
                    city,
                    state,
                    zip5,
                    NULL::VARCHAR AS issue_date,
                    expiration_date
                FROM res_raw
                WHERE len(fn_toks) >= 1
            )
            SELECT
                licensing_state,
                npn,
                license_number,
                first_name,
                middle_name,
                last_name,
                suffix,
                loa_u AS qualification_desc,
                (
                    regexp_matches(COALESCE(loa_u, ''), '(PROPERTY|CASUALTY|PROP & CAS|PERSONAL LINES|SURPLUS)')
                    AND NOT regexp_matches(COALESCE(loa_u, ''), 'ADJUSTER')
                ) AS is_pc_producer,
                regexp_matches(COALESCE(loa_u, ''), 'ADJUSTER') AS is_pc_adjuster,
                regexp_matches(COALESCE(loa_u, ''), '(\\bLIFE\\b|\\bHEALTH\\b|VARIABLE|ACCIDENT)') AS is_life_health,
                regexp_matches(COALESCE(loa_u, ''), 'VARIABLE') AS is_variable,
                regexp_matches(COALESCE(loa_u, ''), 'SURPLUS') AS is_surplus_lines,
                email_address,
                business_phone,
                address,
                city,
                state,
                zip5,
                issue_date,
                expiration_date
            FROM unioned_me
            """
        )
        n_me = con.execute("SELECT count(*) FROM _ins_me_norm").fetchone()[0]
        counts["me_boi_rows"] = n_me
        branch_selects.append("SELECT * FROM _ins_me_norm")
        print(f"[insurance:me_boi] normalized {n_me:,} rows", flush=True)
    except _SkipState:
        pass
    except Exception as exc:  # noqa: BLE001
        ins_errors["ME"] = f"{type(exc).__name__}: {exc}"
        print(f"WARN [insurance:me_boi] failed: {exc}", flush=True)
    finally:
        for p in (me_nr_x, me_nr_c, me_res_c):
            if os.path.exists(p):
                os.unlink(p)

    # 3G. Vermont DFR Bulk Active Individuals XLSX (432k producer-LOA rows w/ NPN & LOA_NAME)
    vt_x = os.path.join(stage, "vt_dfr_ind.xlsx")
    vt_c = os.path.join(stage, "vt_dfr_ind.csv")
    try:
        if "VT" in skip:
            raise _SkipState()
        vt_url = "https://dfr.vermont.gov/sites/finreg/files/documents/August%202026%20Website%20Listing%20Individuals.xlsx"
        try:
            with httpx.Client(timeout=30.0, headers={"User-Agent": BROWSER_UA}, follow_redirects=True) as vc:
                rp = vc.get("https://dfr.vermont.gov/insurance/producer-and-individual-licensing")
                m_doc = re.search(r'href=["\']([^"\']*website-listing-individuals[^"\']*)["\']', rp.text, flags=re.I)
                if m_doc:
                    doc_u = str(httpx.URL("https://dfr.vermont.gov").join(m_doc.group(1)))
                    if doc_u.lower().endswith(".xlsx"):
                        vt_url = doc_u
                    else:
                        rd = vc.get(doc_u)
                        m_xl = re.search(r'href=["\']([^"\']*\.xlsx)["\']', rd.text, flags=re.I)
                        if m_xl:
                            vt_url = str(httpx.URL(doc_u).join(m_xl.group(1)))
        except Exception:  # noqa: BLE001
            pass
        _download_with_fallback(vt_url, vt_x, timeout=(25, 300))
        xlsx_to_utf8_csv(vt_x, vt_c)
        os.unlink(vt_x)
        safe_vt = vt_c.replace("'", "''")
        con.execute(
            f"""
            CREATE OR REPLACE TEMP TABLE _ins_vt_norm AS
            WITH raw AS (
                SELECT * FROM read_csv('{safe_vt}', all_varchar=true, header=true, quote='\"', escape='\"', strict_mode=false, null_padding=true, ignore_errors=true)
            ),
            cleaned AS (
                SELECT
                    NULLIF(regexp_replace(trim(COALESCE("NPN", '')), '[^0-9]', '', 'g'), '') AS npn,
                    NULLIF(trim(COALESCE("LICENSE_NO", '')), '') AS license_number,
                    list_filter(
                        string_split(trim(regexp_replace(upper(COALESCE("FIRST_NAME", '')), '[^A-Z ]+', ' ', 'g')), ' '),
                        x -> length(trim(x)) > 0
                    ) AS fn_toks,
                    {_clean_str_sql('"LAST_NAME_OR_BUSINESS_NAME"')} AS last_name,
                    upper(concat_ws(' - ', {_clean_str_sql('"LICENSE_CLASS"')}, {_clean_str_sql('"LOA_NAME"')})) AS loa_u,
                    NULLIF(trim(concat_ws(' ', {_clean_str_sql('"BUS_ADDRESS1"')}, {_clean_str_sql('"BUS_ADDRESS2"')})), '') AS address,
                    upper({_clean_str_sql('"BUSINESS_CITY"')}) AS city,
                    upper(COALESCE({_clean_str_sql('"BUSINESS_STATE_ABBR"')}, {_clean_str_sql('"RES_STATE"')})) AS state,
                    NULLIF(substr(regexp_replace(COALESCE("BUSINESS_ZIP", ''), '[^0-9]', '', 'g'), 1, 5), '') AS zip5,
                    {excel_or_iso_date_sql('"LICENSE_FIRST_ACTIVE_DATE"')} AS issue_date,
                    {excel_or_iso_date_sql('"LICENSE_EXPIRATION_DATE"')} AS expiration_date
                FROM raw
                WHERE trim(COALESCE("FIRST_NAME", '')) <> '' AND trim(COALESCE("LAST_NAME_OR_BUSINESS_NAME", '')) <> ''
            )
            SELECT
                'VT' AS licensing_state,
                npn,
                license_number,
                fn_toks[1] AS first_name,
                CASE WHEN len(fn_toks) >= 2 THEN array_to_string(list_slice(fn_toks, 2, len(fn_toks)), ' ') ELSE NULL END AS middle_name,
                upper(last_name) AS last_name,
                NULL::VARCHAR AS suffix,
                loa_u AS qualification_desc,
                (
                    regexp_matches(COALESCE(loa_u, ''), '(PROPERTY|CASUALTY|PERSONAL LINES|SURPLUS)')
                    AND NOT regexp_matches(COALESCE(loa_u, ''), 'ADJUSTER')
                ) AS is_pc_producer,
                regexp_matches(COALESCE(loa_u, ''), 'ADJUSTER') AS is_pc_adjuster,
                regexp_matches(COALESCE(loa_u, ''), '(\\bLIFE\\b|\\bHEALTH\\b|ACCIDENT|VARIABLE)') AS is_life_health,
                regexp_matches(COALESCE(loa_u, ''), 'VARIABLE') AS is_variable,
                regexp_matches(COALESCE(loa_u, ''), 'SURPLUS') AS is_surplus_lines,
                NULL::VARCHAR AS email_address,
                NULL::VARCHAR AS business_phone,
                address,
                city,
                state,
                zip5,
                issue_date,
                expiration_date
            FROM cleaned
            WHERE len(fn_toks) >= 1
            """
        )
        n_vt = con.execute("SELECT count(*) FROM _ins_vt_norm").fetchone()[0]
        counts["vt_dfr_rows"] = n_vt
        branch_selects.append("SELECT * FROM _ins_vt_norm")
        print(f"[insurance:vt_dfr] normalized {n_vt:,} rows", flush=True)
    except _SkipState:
        pass
    except Exception as exc:  # noqa: BLE001
        ins_errors["VT"] = f"{type(exc).__name__}: {exc}"
        print(f"WARN [insurance:vt_dfr] failed: {exc}", flush=True)
    finally:
        for p in (vt_x, vt_c):
            if os.path.exists(p):
                os.unlink(p)

    # 3H. Ohio Dept of Insurance Bulk CSV Slices (Resident + Non-Resident P&C, Surplus Lines, Life/Health/Variable w/ NPN)
    oh_files: list[tuple[str, str, bool, bool, bool, bool]] = []
    try:
        if "OH" in skip:
            raise _SkipState()
        today_mdy = time.strftime("%m/%d/%Y")
        oh_slices = (
            ("pc_res", "2", "16,27,28", "1", "PROPERTY & CASUALTY (RESIDENT)", True, False, False, False),
            ("pc_nonres", "2", "16,27,28", "2", "PROPERTY & CASUALTY (NON-RESIDENT)", True, False, False, False),
            ("sl_res", "8", "23", "1", "SURPLUS LINES (RESIDENT)", True, False, False, True),
            ("sl_nonres", "8", "23", "2", "SURPLUS LINES (NON-RESIDENT)", True, False, False, True),
            ("lh_res", "2", "1,7,14", "1", "LIFE, ACCIDENT & HEALTH / VARIABLE (RESIDENT)", False, True, False, False),
            ("lh_nonres", "2", "1,7,14", "2", "LIFE, ACCIDENT & HEALTH / VARIABLE (NON-RESIDENT)", False, True, False, False),
        )

        def _dl_oh_slice(spec: tuple[str, str, str, str, str, bool, bool, bool, bool]) -> tuple[str, str, bool, bool, bool, bool]:
            tag, ltype_id, loa_ids, res_id, desc, is_pc, is_lh, is_var, is_sl = spec
            qs = urllib.parse.urlencode(
                {
                    "reportName": "IndividualMailingList",
                    "issueStartDate": "1/1/0001",
                    "issueEndDate": today_mdy,
                    "licenseTypeIds": ltype_id,
                    "lineOfAuthTypeIds": loa_ids,
                    "residenceTypeId": res_id,
                }
            )
            u_oh = f"https://gateway.insurance.ohio.gov/UI/ODI.Agent.Public.UI/Reports.aspx?{qs}"
            dest = os.path.join(stage, f"oh_odi_{tag}.csv")
            _download_with_fallback(u_oh, dest, timeout=(25, 240))
            return dest, desc, is_pc, is_lh, is_var, is_sl

        with concurrent.futures.ThreadPoolExecutor(max_workers=6) as pool:
            oh_files = list(pool.map(_dl_oh_slice, oh_slices))

        oh_subqueries: list[str] = []
        for dest, desc, is_pc, is_lh, is_var, is_sl in oh_files:
            if not os.path.exists(dest) or os.path.getsize(dest) < 80:
                continue
            sp = dest.replace("'", "''")
            oh_subqueries.append(
                f"""
                SELECT
                    'OH' AS licensing_state,
                    NULLIF(regexp_replace(trim(COALESCE("NATIONALPROVIDERNUMBER", '')), '[^0-9]', '', 'g'), '') AS npn,
                    'OH-' || COALESCE(NULLIF(regexp_replace(trim(COALESCE("NATIONALPROVIDERNUMBER", '')), '[^0-9]', '', 'g'), ''), trim("person_lname")) AS license_number,
                    {_clean_str_sql('"person_fname"')} AS first_name,
                    {_clean_str_sql('"PERSON_MNAME"')} AS middle_name,
                    {_clean_str_sql('"person_lname"')} AS last_name,
                    {_clean_str_sql('"person_suffix_type_name"')} AS suffix,
                    '{desc}' AS qualification_desc,
                    {'true' if is_pc else 'false'} AS is_pc_producer,
                    false AS is_pc_adjuster,
                    {'true' if is_lh else 'false'} AS is_life_health,
                    {'true' if is_var else 'false'} AS is_variable,
                    {'true' if is_sl else 'false'} AS is_surplus_lines,
                    NULL::VARCHAR AS email_address,
                    NULL::VARCHAR AS business_phone,
                    NULLIF(trim(concat_ws(' ', {_clean_str_sql('"address_line1"')}, {_clean_str_sql('"address_line2"')})), '') AS address,
                    upper({_clean_str_sql('"city"')}) AS city,
                    upper({_clean_str_sql('"state_province_name"')}) AS state,
                    NULLIF(substr(regexp_replace(COALESCE("postal_code", ''), '[^0-9]', '', 'g'), 1, 5), '') AS zip5,
                    {excel_or_iso_date_sql('"originalIssueDate"')} AS issue_date,
                    {excel_or_iso_date_sql('"EXPIRATIONDATE"')} AS expiration_date
                FROM read_csv('{sp}', all_varchar=true, header=true, quote='\"', escape='\"', strict_mode=false, null_padding=true, ignore_errors=true)
                WHERE trim(COALESCE("person_fname", '')) <> '' AND trim(COALESCE("person_lname", '')) <> ''
                """
            )
        if not oh_subqueries:
            raise RuntimeError("No Ohio ODI CSV slices downloaded")
        con.execute(f"CREATE OR REPLACE TEMP TABLE _ins_oh_norm AS {' UNION ALL '.join(oh_subqueries)}")
        n_oh = con.execute("SELECT count(*) FROM _ins_oh_norm").fetchone()[0]
        counts["oh_odi_rows"] = n_oh
        branch_selects.append("SELECT * FROM _ins_oh_norm")
        print(f"[insurance:oh_odi] normalized {n_oh:,} rows across {len(oh_subqueries)} LOA slices", flush=True)
    except _SkipState:
        pass
    except Exception as exc:  # noqa: BLE001
        ins_errors["OH"] = f"{type(exc).__name__}: {exc}"
        print(f"WARN [insurance:oh_odi] failed: {exc}", flush=True)
    finally:
        for tup in oh_files:
            if os.path.exists(tup[0]):
                os.unlink(tup[0])

    # 3I. Mississippi Insurance Dept Bulk CSV Exports (PROP, CAS, PERS, LI, AH, VLA w/ NPN & Phone)
    ms_files: list[tuple[str, str, bool, bool, bool]] = []
    try:
        if "MS" in skip:
            raise _SkipState()
        ms_loas = (
            ("PROP", "PROPERTY", True, False, False),
            ("CAS", "CASUALTY", True, False, False),
            ("PERS", "PERSONAL LINES", True, False, False),
            ("LI", "LIFE", False, True, False),
            ("AH", "ACCIDENT & HEALTH", False, True, False),
            ("VLA", "VARIABLE LIFE & ANNUITY", False, True, True),
        )

        def _dl_ms_loa(spec: tuple[str, str, bool, bool, bool]) -> tuple[str, str, bool, bool, bool]:
            code, desc, is_pc, is_lh, is_var = spec
            u_ms = "https://apps.mid.ms.gov/licensing-search/individual-entity-search.aspx"
            dest = os.path.join(stage, f"ms_mid_{code}.csv")

            def _hid(h_txt: str, nm: str) -> str:
                m = re.search(rf'name=["\']{re.escape(nm)}["\'][^>]*value=["\']([^"\']*)["\']', h_txt)
                return m.group(1) if m else ""

            base_d = {
                "__EVENTARGUMENT": "",
                "__LASTFOCUS": "",
                "ctl00$ctl00$maincontent$pagecontent$ies_iechoice_dl": "Agent",
                "ctl00$ctl00$maincontent$pagecontent$ies_license_tb": "",
                "ctl00$ctl00$maincontent$pagecontent$advs_iechoice_dl": "Agent",
                "ctl00$ctl00$maincontent$pagecontent$advs_first_name_tb": "",
                "ctl00$ctl00$maincontent$pagecontent$advs_last_name_tb": "",
                "ctl00$ctl00$maincontent$pagecontent$advs_city_tb": "",
                "ctl00$ctl00$maincontent$pagecontent$advs_state_dl": "",
                "ctl00$ctl00$maincontent$pagecontent$businessMail": "1",
                "ctl00$ctl00$maincontent$pagecontent$DDL1": "2",
                "ctl00$ctl00$maincontent$pagecontent$tbGridFocus": "",
            }
            with httpx.Client(timeout=150.0, headers={"User-Agent": BROWSER_UA}, follow_redirects=True) as mc:
                r0 = mc.get(u_ms)

                def _step(prev_h: str, target: str, extra: dict[str, str]):
                    payload = {
                        **base_d,
                        **extra,
                        "__EVENTTARGET": target,
                        "__VIEWSTATE": _hid(prev_h, "__VIEWSTATE"),
                        "__VIEWSTATEGENERATOR": _hid(prev_h, "__VIEWSTATEGENERATOR"),
                        "__EVENTVALIDATION": _hid(prev_h, "__EVENTVALIDATION"),
                    }
                    return mc.post(u_ms, data=payload)

                r1 = _step(r0.text, "ctl00$ctl00$maincontent$pagecontent$DDL1", {})
                r2 = _step(r1.text, "ctl00$ctl00$maincontent$pagecontent$DDL2", {"ctl00$ctl00$maincontent$pagecontent$DDL2": "PRDCR"})
                r3 = _step(
                    r2.text,
                    "ctl00$ctl00$maincontent$pagecontent$DDL4",
                    {
                        "ctl00$ctl00$maincontent$pagecontent$DDL2": "PRDCR",
                        "ctl00$ctl00$maincontent$pagecontent$DDL4": code,
                    },
                )
                r_csv = _step(
                    r3.text,
                    "",
                    {
                        "ctl00$ctl00$maincontent$pagecontent$DDL2": "PRDCR",
                        "ctl00$ctl00$maincontent$pagecontent$DDL4": code,
                        "ctl00$ctl00$maincontent$pagecontent$CSVB": "Download",
                    },
                )
                r_csv.raise_for_status()
                with open(dest, "wb") as fh:
                    fh.write(r_csv.content)
            return dest, desc, is_pc, is_lh, is_var

        with concurrent.futures.ThreadPoolExecutor(max_workers=3) as pool:
            ms_files = list(pool.map(_dl_ms_loa, ms_loas))

        ms_subqueries: list[str] = []
        for dest, desc, is_pc, is_lh, is_var in ms_files:
            if not os.path.exists(dest) or os.path.getsize(dest) < 80:
                continue
            sp = dest.replace("'", "''")
            ms_subqueries.append(
                f"""
                SELECT
                    'MS' AS licensing_state,
                    NULLIF(regexp_replace(trim(COALESCE("Nat. Prod. ID", '')), '[^0-9]', '', 'g'), '') AS npn,
                    NULLIF(trim(COALESCE("Agent ID", '')), '') AS license_number,
                    {_clean_str_sql('"First Name"')} AS first_name,
                    {_clean_str_sql('"Middle Name"')} AS middle_name,
                    {_clean_str_sql('"Last Name"')} AS last_name,
                    {_clean_str_sql('"Suffix"')} AS suffix,
                    '{desc}' AS qualification_desc,
                    {'true' if is_pc else 'false'} AS is_pc_producer,
                    false AS is_pc_adjuster,
                    {'true' if is_lh else 'false'} AS is_life_health,
                    {'true' if is_var else 'false'} AS is_variable,
                    false AS is_surplus_lines,
                    NULL::VARCHAR AS email_address,
                    {clean_phone_sql('"Phone"')} AS business_phone,
                    NULLIF(trim(concat_ws(' ', {_clean_str_sql('"Address 1"')}, {_clean_str_sql('"Address 2"')})), '') AS address,
                    upper({_clean_str_sql('"City"')}) AS city,
                    upper({_clean_str_sql('"State"')}) AS state,
                    NULLIF(substr(regexp_replace(COALESCE("Zip", ''), '[^0-9]', '', 'g'), 1, 5), '') AS zip5,
                    NULL::VARCHAR AS issue_date,
                    {excel_or_iso_date_sql('"Exp. Date"')} AS expiration_date
                FROM read_csv('{sp}', all_varchar=true, header=true, quote='\"', escape='\"', strict_mode=false, null_padding=true, ignore_errors=true)
                WHERE trim(COALESCE("First Name", '')) <> '' AND trim(COALESCE("Last Name", '')) <> ''
                """
            )
        if not ms_subqueries:
            raise RuntimeError("No Mississippi MID CSV slices downloaded")
        con.execute(f"CREATE OR REPLACE TEMP TABLE _ins_ms_norm AS {' UNION ALL '.join(ms_subqueries)}")
        n_ms = con.execute("SELECT count(*) FROM _ins_ms_norm").fetchone()[0]
        counts["ms_mid_rows"] = n_ms
        branch_selects.append("SELECT * FROM _ins_ms_norm")
        print(f"[insurance:ms_mid] normalized {n_ms:,} rows across {len(ms_subqueries)} LOA slices", flush=True)
    except _SkipState:
        pass
    except Exception as exc:  # noqa: BLE001
        ins_errors["MS"] = f"{type(exc).__name__}: {exc}"
        print(f"WARN [insurance:ms_mid] failed: {exc}", flush=True)
    finally:
        for tup in ms_files:
            if os.path.exists(tup[0]):
                os.unlink(tup[0])

    return ins_errors


# ---------------------------------------------------------------------------
# Sharded 29-State + DC NAIC SBS REST Producer Lookup + Email Enrichment
# ---------------------------------------------------------------------------


async def lookup_naic_sbs_candidates_shard_async(queries: list[dict[str, str]]) -> list[str]:
    """Query NAIC SBS un-gated REST API across 29 states + DC for (jurisdiction, first_name, last_name)
    candidates, enriching matched producers with /lookupPhoneEmailWebsite/{licenseId} email addresses."""
    import httpx

    if not queries:
        return []

    sem = asyncio.Semaphore(5)
    headers = {
        "User-Agent": BROWSER_UA,
        "Accept": "application/json",
        "Origin": "https://sbs.naic.org",
        "Referer": "https://sbs.naic.org/solar-external-lookup/",
    }
    limits = httpx.Limits(max_connections=10, max_keepalive_connections=8)
    out_lines: list[str] = []

    async with httpx.AsyncClient(timeout=20.0, headers=headers, limits=limits, follow_redirects=True) as client:

        async def _one(q: dict[str, str]) -> list[str]:
            jur = q["jurisdiction"]
            fn_want = q["first_name"]
            ln_want = q["last_name"]
            params: dict[str, str] = {
                "jurisdiction": jur,
                "searchType": "Licensee",
                "entityType": "IND",
                "licenseStatus": "A",
                "lastName": ln_want,
                "firstName": fn_want,
            }
            rows: list[dict[str, Any]] | None = None
            for attempt in range(3):
                try:
                    async with sem:
                        await asyncio.sleep(0.03)
                        resp = await client.get(f"{NAIC_SBS_BASE_URL}/licenseLookup/search", params=params)
                    if resp.status_code == 404:
                        return []
                    if resp.status_code == 429 or resp.status_code >= 500:
                        await asyncio.sleep(1.2 * (attempt + 1))
                        continue
                    resp.raise_for_status()
                    data = resp.json()
                    rows = data if isinstance(data, list) else []
                    break
                except Exception:  # noqa: BLE001
                    await asyncio.sleep(1.0 * (attempt + 1))
            if not rows:
                return []

            matched_json: list[str] = []
            for r in rows[:6]:
                lic_no = str(r.get("licenseNumber") or "").strip()
                raw_nm = str(r.get("name") or "").strip()
                if not lic_no or not raw_nm:
                    continue
                p_fn, p_mn, p_ln, p_suf = parse_person_name_py(raw_nm)
                if not p_fn or not p_ln:
                    continue
                loas_raw = re.sub(r"<br\s*/?>", "; ", str(r.get("loas") or ""), flags=re.I)
                loas_clean = re.sub(r"\s+", " ", html.unescape(loas_raw)).strip()
                ltype_str = str(r.get("licenseType") or "Insurance Producer").strip()
                qual_full = f"{ltype_str} - {loas_clean}".upper() if loas_clean else ltype_str.upper()

                email_addr: str | None = None
                phone_num = re.sub(r"[^0-9]", "", str(r.get("businessPhone") or "")) or None
                try:
                    async with sem:
                        r_lt = await client.get(
                            f"{NAIC_SBS_BASE_URL}/licenseeLookup/summary/licenseTypes/{jur}/{lic_no}",
                            params={"entityType": "IND"},
                        )
                    if r_lt.status_code == 200:
                        lt_arr = r_lt.json()
                        if isinstance(lt_arr, list) and lt_arr and lt_arr[0].get("licenseId"):
                            lid = lt_arr[0]["licenseId"]
                            async with sem:
                                r_pe = await client.get(
                                    f"{NAIC_SBS_BASE_URL}/licenseeLookup/summary/lookupPhoneEmailWebsite/{lid}"
                                )
                            if r_pe.status_code == 200:
                                pe = r_pe.json() or {}
                                emails = pe.get("emails") or []
                                for e_obj in emails:
                                    em = str((e_obj or {}).get("emailAddress") or "").strip().lower()
                                    if "@" in em and "." in em.split("@", 1)[-1]:
                                        email_addr = em
                                        break
                                if not phone_num:
                                    phones = pe.get("phones") or []
                                    for p_obj in phones:
                                        ph = re.sub(r"[^0-9]", "", str((p_obj or {}).get("phoneNumber") or ""))
                                        if len(ph) >= 7:
                                            phone_num = ph
                                            break
                except Exception:  # noqa: BLE001
                    pass

                baddr = str(r.get("businessAddress") or "").strip()
                city: str | None = None
                st_addr: str = jur
                zip5: str | None = None
                if "," in baddr:
                    city = baddr.split(",", 1)[0].strip().upper() or None
                    rest = baddr.split(",", 1)[1].strip()
                    m_sz = re.search(r"\b([A-Z]{2})\s+(\d{5})", rest.upper())
                    if m_sz:
                        st_addr = m_sz.group(1)
                        zip5 = m_sz.group(2)

                is_adj = "ADJUSTER" in qual_full
                is_pc = bool(
                    re.search(r"(PROPERTY|CASUALTY|PERSONAL LINES|SURPLUS|PROP & CAS|INTERMEDIARY)", qual_full)
                    and not is_adj
                )
                is_lh = bool(re.search(r"(\bLIFE\b|\bHEALTH\b|ACCIDENT|DISABILITY|VARIABLE)", qual_full))
                is_var = "VARIABLE" in qual_full
                is_sl = "SURPLUS" in qual_full
                npn_digits = re.sub(r"[^0-9]", "", str(r.get("npn") or "")) or None

                rec = {
                    "licensing_state": jur,
                    "npn": npn_digits,
                    "license_number": lic_no,
                    "first_name": p_fn,
                    "middle_name": p_mn,
                    "last_name": p_ln,
                    "suffix": p_suf,
                    "qualification_desc": qual_full[:450],
                    "is_pc_producer": is_pc,
                    "is_pc_adjuster": is_adj,
                    "is_life_health": is_lh,
                    "is_variable": is_var,
                    "is_surplus_lines": is_sl,
                    "email_address": email_addr,
                    "business_phone": phone_num,
                    "address": None,
                    "city": city,
                    "state": st_addr,
                    "zip5": zip5,
                    "issue_date": str(r.get("licenseEffectiveDate") or "").strip() or None,
                    "expiration_date": str(r.get("licenseExpirationDate") or "").strip() or None,
                }
                matched_json.append(json.dumps(rec))
            return matched_json

        for b_start in range(0, len(queries), 150):
            batch = queries[b_start : b_start + 150]
            res_lists = await asyncio.gather(*(_one(item) for item in batch))
            for rl in res_lists:
                out_lines.extend(rl)

    return out_lines


# ---------------------------------------------------------------------------
# 50-State + DC Coverage Audit Matrix (102 Jurisdiction x Domain Rows)
# ---------------------------------------------------------------------------

# Static verified dispositions for the jurisdictions blocked by CAPTCHA / WAF / Paid orders
BLOCKED_REAL_ESTATE_AUDIT: dict[str, tuple[str, str, str, str]] = {
    "AK": ("BLOCKED_CAPTCHA_OR_WAF", "Alaska CBPL", "https://www.commerce.alaska.gov/cbp/DBDownloads/ProfessionalLicenseDownload.CSV", "HTTP 403 DataDome anti-bot CAPTCHA gate on commerce.alaska.gov; statutes AS 40.25.120 redact email/phone"),
    "AR": ("BLOCKED_PAID_OR_FOIA", "Arkansas Real Estate Commission", "https://labor.arkansas.gov/licensing/real-estate-commission/arec-roster/agent-search/", "Bulk export disabled (FOIA required); public metl/v1/all DataTables upstream returns HTTP 502"),
    "AZ": ("BLOCKED_CAPTCHA_OR_WAF", "Arizona Dept of Real Estate", "https://services.azre.gov/PdbWeb/Home/DownloadLists", "HTTP 403 Cloudflare Managed Challenge / Turnstile gate on services.azre.gov"),
    "GA": ("BLOCKED_PAID_OR_FOIA", "Georgia Real Estate Commission", "https://grec.state.ga.us/database-orders/", "Paid credit-card CSV purchase required; ata.grec.state.ga.us/Account/Search returns HTTP 503"),
    "HI": ("BLOCKED_CAPTCHA_OR_WAF", "Hawaii DCCA PVL", "https://mypvl.dcca.hawaii.gov/public-license-search/", "Google reCAPTCHA on public search and paid List Builder portal"),
    "IN": ("BLOCKED_PAID_OR_FOIA", "Indiana Professional Licensing Agency", "https://www.in.gov/pla/license/download-license-files/", "Paid bulk download ($150 + $10/1k); mylicense.in.gov lookup gated by Google reCAPTCHA"),
    "KS": ("BLOCKED_CAPTCHA_OR_WAF", "Kansas Real Estate Commission", "https://aca-prod.accela.com/KANSAS/Report/ShowReport.aspx?module=Licenses&reportID=8617&reportType=LINK_REPORT_LIST", "Accela WAF blocks cloud datacenter IPs (HTTP 403 Forbidden)"),
    "MA": ("BLOCKED_CAPTCHA_OR_WAF", "Massachusetts Div of Occupational Licensure", "https://occupationallicensingandpermitting.mass.gov/madol/s/", "Salesforce eLIPSE portal gated by Google reCAPTCHA; bulk list requires PRR"),
    "MD": ("BLOCKED_CAPTCHA_OR_WAF", "Maryland Real Estate Commission", "https://www.dllr.state.md.us/cgi-bin/ElectronicLicensing/OP_Search/OP_search.cgi", "Google reCAPTCHA on DLLR CGI lookup; MPIA public records request required for bulk"),
    "MI": ("BLOCKED_CAPTCHA_OR_WAF", "Michigan LARA", "https://aca-prod.accela.com/MILARA/Report/ShowReport.aspx?module=Licenses&reportID=32411&reportType=LINK_REPORT_LIST", "Accela WAF blocks cloud datacenter IPs (HTTP 403 Forbidden)"),
    "MN": ("BLOCKED_CAPTCHA_OR_WAF", "Minnesota Dept of Commerce", "https://mn.gov/commerce/business/licensing/", "Radware ShieldSquare CAPTCHA + Sircon anti-bot honeypot; bulk sold via MN Bookstore"),
    "MO": ("BLOCKED_CAPTCHA_OR_WAF", "Missouri Div of Professional Registration", "https://mopro.mo.gov/license/s/license-downloads", "Legacy pr.mo.gov retired; new MOPRO Salesforce portal gated by Google reCAPTCHA v3"),
    "MS": ("BLOCKED_CAPTCHA_OR_WAF", "Mississippi Real Estate Commission", "https://www.mrec2.webapps.ms.gov/publicview/mrecPublicBrokerSearch.aspx", "MREC ASP.NET portal blocks cloud datacenter IPs (0 rows returned to cloud ASNs)"),
    "MT": ("BLOCKED_CAPTCHA_OR_WAF", "Montana Board of Realty Regulation", "https://ebizws.mt.gov/PUBLICPORTAL/searchform?mylist=licenses", "F5 BIG-IP TSPD bot challenge on ebizws.mt.gov and Cloudflare Turnstile on Accela CSV export"),
    "ND": ("BLOCKED_CAPTCHA_OR_WAF", "North Dakota Real Estate Commission", "https://services.realestatend.org/directory/", "Google reCAPTCHA v2 on directory; no bulk download published"),
    "NE": ("BLOCKED_PAID_OR_FOIA", "Nebraska Real Estate Commission", "https://nrec.igovsolution.net/online/Labels/Requestor", "Paid roster order workflow + Google reCAPTCHA on verification portal"),
    "NH": ("BLOCKED_CAPTCHA_OR_WAF", "New Hampshire OPLC", "https://www.oplc.nh.gov/list-oplc-licensees-and-their-license-types", "HTTP 403 Akamai Bot Manager block on oplc.nh.gov"),
    "NJ": ("BLOCKED_CAPTCHA_OR_WAF", "New Jersey DOBI Real Estate Commission", "https://www-dobi.nj.gov/DOBI_LicSearch/recSearch.jsp", "Imperva Reese84 anti-bot interstitial after 2 requests; OPRA request required for bulk"),
    "OK": ("BLOCKED_CAPTCHA_OR_WAF", "Oklahoma Real Estate Commission", "https://orec.us.thentiacloud.net/rest/public/registrant/search/", "Thentia Cloud WAF blocks cloud datacenter IPs (HTTP 405 Not Allowed)"),
    "OR": ("BLOCKED_CAPTCHA_OR_WAF", "Oregon Real Estate Agency", "https://orea.elicense.micropact.com/Lookup/GenerateRoster.aspx", "Micropact WAF blocks cloud datacenter IPs (HTTP 405 Not Allowed)"),
    "PA": ("BLOCKED_PAID_OR_FOIA", "Pennsylvania State Real Estate Commission", "https://www.pals.pa.gov/", "Paid PALS list sale ($71 + $0.005/row); public verification gated by Google reCAPTCHA"),
    "SC": ("BLOCKED_CAPTCHA_OR_WAF", "South Carolina Real Estate Commission", "https://verify.llronline.com/LicLookup/Rec/Rec.aspx?div=19", "Google reCAPTCHA on SC LLR LicLookup; FOIA/order required for bulk"),
    "SD": ("BLOCKED_PAID_OR_FOIA", "South Dakota Real Estate Commission", "https://sdrec.sd.gov/registration/licenseelist.aspx", "Paid $250 Excel directory fee + Google reCAPTCHA v2 on online roster"),
    "UT": ("BLOCKED_PAID_OR_FOIA", "Utah Division of Real Estate", "https://secure.utah.gov/datarequest/index.html", "Paid Utah List Service ($5 min + $0.03/rec) + Google reCAPTCHA on relv lookup"),
    "VT": ("BLOCKED_CAPTCHA_OR_WAF", "Vermont Office of Professional Regulation", "https://secure.professionals.vermont.gov/", "Stateful Pega guest harness without bulk download export"),
    "WA": ("BLOCKED_CAPTCHA_OR_WAF", "Washington Dept of Licensing", "https://professions.dol.wa.gov/s/license-lookup", "Google reCAPTCHA + RCW 42.56.070(8) prohibition on commercial lists of individuals (data.wa.gov has 155-row Asotin Co pilot only)"),
    "WI": ("BLOCKED_PAID_OR_FOIA", "Wisconsin DSPS", "https://dsps.wi.gov/credentialing/order-list-of-credentials/", "Paid list ($15 + $4/1k) + HTTP 403 Cloudflare Turnstile on license.wi.gov lookup"),
}

BLOCKED_INSURANCE_AUDIT: dict[str, tuple[str, str, str, str]] = {
    "CA": ("BLOCKED_PAID_OR_FOIA", "California Dept of Insurance", "https://www.insurance.ca.gov/0200-industry/0130-mailing-lists/fees.cfm", "Paid paper check order ($916-$4,417) + Cloudflare Turnstile on cdicloud.insurance.ca.gov; non-residents partially covered via NV/FL/TX/IA/ME NPN reciprocity"),
    "CO": ("BLOCKED_CAPTCHA_OR_WAF", "Colorado Division of Insurance", "https://www.sircon.com/ComplianceExpress/Inquiry/consumerInquiry.do", "No bulk feed on data.colorado.gov; Sircon lookup uses anti-bot honeypot inputs"),
    "GA": ("BLOCKED_CAPTCHA_OR_WAF", "Georgia Office of Commissioner of Insurance", "https://www.sircon.com/ComplianceExpress/Inquiry/consumerInquiry.do", "No free bulk file; Sircon lookup uses anti-bot honeypot inputs"),
    "IN": ("BLOCKED_CAPTCHA_OR_WAF", "Indiana Dept of Insurance", "https://www.sircon.com/ComplianceExpress/Inquiry/consumerInquiry.do", "No bulk producer file (APRA request required); Sircon lookup uses anti-bot honeypot inputs"),
    "KY": ("BLOCKED_CAPTCHA_OR_WAF", "Kentucky Dept of Insurance", "https://insurance.ky.gov/ppc/Agent/Default.aspx", "No bulk producer download; stateful per-agent HTML lookup without bulk export"),
    "LA": ("BLOCKED_CAPTCHA_OR_WAF", "Louisiana Dept of Insurance", "https://www.ldi.la.gov/onlineservices/ProducerSearch/", "HTTP 403 Cloudflare challenge on LDI ProducerSearch; not enrolled in NAIC SBS"),
    "MI": ("BLOCKED_CAPTCHA_OR_WAF", "Michigan DIFS", "https://difs.state.mi.us/locators?searchtype=InsAgent", "HTTP 403 Cloudflare WAF block on difs.state.mi.us; FOIA fee required for bulk"),
    "MN": ("BLOCKED_CAPTCHA_OR_WAF", "Minnesota Dept of Commerce", "https://mn.gov/commerce/business/licensing/", "Radware ShieldSquare CAPTCHA + Sircon anti-bot honeypot; paid MN Bookstore list"),
    "NY": ("BLOCKED_CAPTCHA_OR_WAF", "New York Dept of Financial Services", "https://myportal.dfs.ny.gov/nylinxext/elsearch.alice", "CAPTCHA-gated lookup and 0 bulk producer files on data.ny.gov; ~65k+ NY-addressed producers captured via FL/TX/IL/IA/ME/NV/VT/OH NPN reciprocity + Form U4 OBAs"),
    "PA": ("BLOCKED_CAPTCHA_OR_WAF", "Pennsylvania Insurance Dept", "https://www.sircon.com/ComplianceExpress/Inquiry/consumerInquiry.do", "No bulk file on insurance.pa.gov or data.pa.gov; Sircon lookup uses anti-bot honeypot inputs"),
    "UT": ("BLOCKED_CAPTCHA_OR_WAF", "Utah Insurance Dept", "https://insurance.utah.gov/", "Cloudflare 403 on insurance.utah.gov + Sircon anti-bot honeypot; UID policy prohibits bulk personal agent list release"),
    "VA": ("BLOCKED_CAPTCHA_OR_WAF", "Virginia SCC Bureau of Insurance", "https://www.scc.virginia.gov/boi/consumerinquiry/", "Google reCAPTCHA v3 on Virginia BOI consumer inquiry; 0 bulk files on scc.virginia.gov or data.virginia.gov"),
    "WA": ("BLOCKED_CAPTCHA_OR_WAF", "Washington Office of the Insurance Commissioner", "https://fortress.wa.gov/oic/consumertoolkit/Search.aspx", "Google reCAPTCHA + RCW 42.56.070(8) commercial list prohibition"),
    "WY": ("BLOCKED_CAPTCHA_OR_WAF", "Wyoming Dept of Insurance", "https://www.sircon.com/ComplianceExpress/Inquiry/consumerInquiry.do", "No bulk download; Sircon lookup uses anti-bot honeypot inputs"),
}

ALL_51_JURISDICTIONS: tuple[str, ...] = (
    "AL", "AK", "AZ", "AR", "CA", "CO", "CT", "DE", "DC", "FL",
    "GA", "HI", "ID", "IL", "IN", "IA", "KS", "KY", "LA", "ME",
    "MD", "MA", "MI", "MN", "MS", "MO", "MT", "NE", "NV", "NH",
    "NJ", "NM", "NY", "NC", "ND", "OH", "OK", "OR", "PA", "RI",
    "SC", "SD", "TN", "TX", "UT", "VT", "VA", "WA", "WV", "WI", "WY",
)


def build_state_licensing_coverage_audit_table(con, audited_at_utc: str) -> dict[str, Any]:
    """Materialize tmp_state_licensing_coverage_audit (102 rows = 51 jurisdictions x 2 domains)
    combining live ingested counts/contact rates from tmp_multi_state_real_estate and
    tmp_insurance_producers with verified fail-closed audit metadata."""
    re_stats: dict[str, tuple[int, int, int, str]] = {}
    for st, cnt, em, ph, src in con.execute(
        """
        SELECT
            licensing_state,
            count(*) AS rows,
            count(email_address) AS emails,
            count(phone_number) AS phones,
            max(source_feed) AS src
        FROM tmp_multi_state_real_estate
        GROUP BY 1
        """
    ).fetchall():
        if st:
            re_stats[str(st)] = (int(cnt), int(em), int(ph), str(src or ""))

    ins_lic_stats: dict[str, int] = {}
    for st, cnt in con.execute(
        """
        SELECT trim(st_tok) AS st, count(*) AS c
        FROM (
            SELECT unnest(string_split(COALESCE(licensed_states_csv, ''), ',')) AS st_tok
            FROM tmp_insurance_producers
        )
        WHERE trim(st_tok) <> ''
        GROUP BY 1
        """
    ).fetchall():
        ins_lic_stats[str(st)] = int(cnt)

    ins_addr_stats: dict[str, tuple[int, int, int]] = {}
    for st, cnt, em, ph in con.execute(
        """
        SELECT
            state,
            count(*) AS addr_rows,
            count(email_address) AS addr_emails,
            count(business_phone) AS addr_phones
        FROM tmp_insurance_producers
        WHERE state IS NOT NULL
        GROUP BY 1
        """
    ).fetchall():
        ins_addr_stats[str(st)] = (int(cnt), int(em), int(ph))

    bulk_ins_states = {
        "FL": ("Florida Dept of Financial Services", "https://licenseesearch.fldfs.com/BulkDownload", "CSV"),
        "TX": ("Texas Dept of Insurance", "https://data.texas.gov/resource/kxv3-diwf.csv", "Socrata CSV"),
        "IL": ("Illinois Dept of Insurance", "https://illinois-edp.data.socrata.com/resource/serf-cewv.csv", "Socrata CSV"),
        "IA": ("Iowa Insurance Division", "https://data.iowa.gov/api/dataset-download?path=datasets%2F669%2Frows.csv", "ZIP CSV"),
        "NV": ("Nevada Division of Insurance", "https://di.nv.gov/nv/r/doi/reports-and-lookups/home", "XLSX"),
        "ME": ("Maine Bureau of Insurance", "https://www.maine.gov/pfr/insurance/licensee-search", "XLSX + CSV"),
        "VT": ("Vermont Dept of Financial Regulation", "https://dfr.vermont.gov/insurance/producer-and-individual-licensing", "XLSX"),
        "OH": ("Ohio Dept of Insurance", "https://gateway.insurance.ohio.gov/UI/ODI.Agent.Public.UI/Reports.aspx", "CSV"),
        "MS": ("Mississippi Insurance Dept", "https://apps.mid.ms.gov/licensing-search/individual-entity-search.aspx", "CSV"),
    }
    api_re_states = {"NC", "TN", "OK", "LA", "DC", "KY", "NM", "WY", "AL", "MS"}

    audit_rows: list[dict[str, Any]] = []
    for jur in ALL_51_JURISDICTIONS:
        # 1. Real Estate row
        if jur in re_stats and re_stats[jur][0] > 0:
            rc, em_c, ph_c, src_f = re_stats[jur]
            st_kind = "INGESTED_API" if jur in api_re_states else "INGESTED_BULK"
            audit_rows.append(
                {
                    "audit_uid": f"real_estate:{jur}",
                    "jurisdiction": jur,
                    "domain": "real_estate",
                    "coverage_status": st_kind,
                    "is_ingested": True,
                    "regulator_or_portal": src_f.split(":")[0] if ":" in src_f else src_f,
                    "source_url": src_f,
                    "source_format": "JSON/HTML API" if jur in api_re_states else "Bulk CSV/XLSX/ODS/Socrata",
                    "direct_licensed_rows": rc,
                    "reciprocal_addressed_rows": rc,
                    "rows_with_email": em_c,
                    "rows_with_phone": ph_c,
                    "has_direct_email": em_c > 0,
                    "has_direct_phone": ph_c > 0,
                    "notes": f"Ingested {rc:,} active/registered real estate records ({em_c:,} emails, {ph_c:,} phones).",
                    "audited_at_utc": audited_at_utc,
                }
            )
        else:
            b_stat, reg_nm, b_url, b_note = BLOCKED_REAL_ESTATE_AUDIT.get(
                jur,
                ("BLOCKED_CAPTCHA_OR_WAF", f"{jur} Real Estate Commission", "", "No un-gated public feed"),
            )
            audit_rows.append(
                {
                    "audit_uid": f"real_estate:{jur}",
                    "jurisdiction": jur,
                    "domain": "real_estate",
                    "coverage_status": b_stat,
                    "is_ingested": False,
                    "regulator_or_portal": reg_nm,
                    "source_url": b_url,
                    "source_format": "Gated",
                    "direct_licensed_rows": 0,
                    "reciprocal_addressed_rows": 0,
                    "rows_with_email": 0,
                    "rows_with_phone": 0,
                    "has_direct_email": False,
                    "has_direct_phone": False,
                    "notes": b_note,
                    "audited_at_utc": audited_at_utc,
                }
            )

        # 2. Insurance Producers row
        lic_c = ins_lic_stats.get(jur, 0)
        addr_c, addr_em, addr_ph = ins_addr_stats.get(jur, (0, 0, 0))
        if jur in bulk_ins_states and lic_c > 0:
            reg_nm, s_url, s_fmt = bulk_ins_states[jur]
            audit_rows.append(
                {
                    "audit_uid": f"insurance_producers:{jur}",
                    "jurisdiction": jur,
                    "domain": "insurance_producers",
                    "coverage_status": "INGESTED_BULK",
                    "is_ingested": True,
                    "regulator_or_portal": reg_nm,
                    "source_url": s_url,
                    "source_format": s_fmt,
                    "direct_licensed_rows": lic_c,
                    "reciprocal_addressed_rows": addr_c,
                    "rows_with_email": addr_em,
                    "rows_with_phone": addr_ph,
                    "has_direct_email": addr_em > 0,
                    "has_direct_phone": addr_ph > 0,
                    "notes": f"Full-state bulk DOI roster ingested ({lic_c:,} {jur}-licensed producers; {addr_c:,} {jur}-addressed w/ {addr_em:,} emails).",
                    "audited_at_utc": audited_at_utc,
                }
            )
        elif jur in NAIC_SBS_API_JURISDICTIONS:
            audit_rows.append(
                {
                    "audit_uid": f"insurance_producers:{jur}",
                    "jurisdiction": jur,
                    "domain": "insurance_producers",
                    "coverage_status": "INGESTED_API",
                    "is_ingested": True,
                    "regulator_or_portal": f"NAIC SBS ({jur} DOI)",
                    "source_url": f"{NAIC_SBS_BASE_URL}/licenseLookup/search?jurisdiction={jur}",
                    "source_format": "NAIC SBS REST JSON",
                    "direct_licensed_rows": lic_c,
                    "reciprocal_addressed_rows": addr_c,
                    "rows_with_email": addr_em,
                    "rows_with_phone": addr_ph,
                    "has_direct_email": addr_em > 0,
                    "has_direct_phone": addr_ph > 0,
                    "notes": f"NAIC SBS un-gated REST verification active ({lic_c:,} direct {jur} licenses + {addr_c:,} reciprocal {jur}-addressed NPNs w/ {addr_em:,} emails).",
                    "audited_at_utc": audited_at_utc,
                }
            )
        else:
            b_stat, reg_nm, b_url, b_note = BLOCKED_INSURANCE_AUDIT.get(
                jur,
                ("BLOCKED_CAPTCHA_OR_WAF", f"{jur} Dept of Insurance", "", "No un-gated public feed"),
            )
            audit_rows.append(
                {
                    "audit_uid": f"insurance_producers:{jur}",
                    "jurisdiction": jur,
                    "domain": "insurance_producers",
                    "coverage_status": b_stat,
                    "is_ingested": False,
                    "regulator_or_portal": reg_nm,
                    "source_url": b_url,
                    "source_format": "Reciprocal NPN Only (Direct Portal Gated)",
                    "direct_licensed_rows": lic_c,
                    "reciprocal_addressed_rows": addr_c,
                    "rows_with_email": addr_em,
                    "rows_with_phone": addr_ph,
                    "has_direct_email": addr_em > 0,
                    "has_direct_phone": addr_ph > 0,
                    "notes": f"{b_note} ({addr_c:,} {jur}-addressed producers & {addr_em:,} emails captured via 9-state bulk NPN reciprocity).",
                    "audited_at_utc": audited_at_utc,
                }
            )

    tmp_j = os.path.join("/tmp", f"state_cov_audit_{os.getpid()}.jsonl")
    try:
        with open(tmp_j, "w", encoding="utf-8") as fh:
            for r in audit_rows:
                fh.write(json.dumps(r) + "\n")
        safe_j = tmp_j.replace("'", "''")
        con.execute(
            f"""
            CREATE OR REPLACE TEMP TABLE tmp_state_licensing_coverage_audit AS
            SELECT * FROM read_json(
                '{safe_j}',
                format='newline_delimited',
                columns={{
                    'audit_uid': 'VARCHAR',
                    'jurisdiction': 'VARCHAR',
                    'domain': 'VARCHAR',
                    'coverage_status': 'VARCHAR',
                    'is_ingested': 'BOOLEAN',
                    'regulator_or_portal': 'VARCHAR',
                    'source_url': 'VARCHAR',
                    'source_format': 'VARCHAR',
                    'direct_licensed_rows': 'BIGINT',
                    'reciprocal_addressed_rows': 'BIGINT',
                    'rows_with_email': 'BIGINT',
                    'rows_with_phone': 'BIGINT',
                    'has_direct_email': 'BOOLEAN',
                    'has_direct_phone': 'BOOLEAN',
                    'notes': 'VARCHAR',
                    'audited_at_utc': 'VARCHAR'
                }}
            )
            ORDER BY domain ASC, jurisdiction ASC
            """
        )
    finally:
        if os.path.exists(tmp_j):
            os.unlink(tmp_j)

    re_ing = sum(1 for r in audit_rows if r["domain"] == "real_estate" and r["is_ingested"])
    ins_ing = sum(1 for r in audit_rows if r["domain"] == "insurance_producers" and r["is_ingested"])
    return {
        "rows": len(audit_rows),
        "real_estate_ingested_jurisdictions": re_ing,
        "insurance_ingested_jurisdictions": ins_ing,
    }
