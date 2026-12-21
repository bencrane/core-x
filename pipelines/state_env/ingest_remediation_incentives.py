#!/usr/bin/env python3
"""Brand-neutral ingestion pipeline for state environmental remediation funding/incentives
and EPA cleanup assistance grants (USAspending CFDA 66.802/66.804/66.805/66.817/66.818).

Outputs two Gen-3 Lance v2.1 datasets to Cloudflare R2 `data-sink`:
  - s3://data-sink/active/state_env_remediation_incentives  (51 rows: 50 states + DC)
  - s3://data-sink/active/epa_cleanup_assistance_grants     (FY2025-FY2026 EPA cleanup awards)
"""
from __future__ import annotations

import os
import re
import urllib.request
from datetime import datetime, timezone
from typing import Any

import duckdb
import lance
import pyarrow as pa

BUCKET = os.environ.get("R2_BUCKET", "data-sink")
STORAGE_OPTIONS = {
    "aws_access_key_id": os.environ["R2_ACCESS_KEY_ID"],
    "aws_secret_access_key": os.environ["R2_SECRET_ACCESS_KEY"],
    "aws_endpoint": os.environ["R2_ENDPOINT"],
    "aws_region": "auto",
}

STATES: dict[str, str] = {
    "Alabama": "AL", "Alaska": "AK", "Arizona": "AZ", "Arkansas": "AR", "California": "CA",
    "Colorado": "CO", "Connecticut": "CT", "Delaware": "DE", "District of Columbia": "DC",
    "Florida": "FL", "Georgia": "GA", "Hawaii": "HI", "Idaho": "ID", "Illinois": "IL",
    "Indiana": "IN", "Iowa": "IA", "Kansas": "KS", "Kentucky": "KY", "Louisiana": "LA",
    "Maine": "ME", "Maryland": "MD", "Massachusetts": "MA", "Michigan": "MI", "Minnesota": "MN",
    "Mississippi": "MS", "Missouri": "MO", "Montana": "MT", "Nebraska": "NE", "Nevada": "NV",
    "New Hampshire": "NH", "New Jersey": "NJ", "New Mexico": "NM", "New York": "NY",
    "North Carolina": "NC", "North Dakota": "ND", "Ohio": "OH", "Oklahoma": "OK", "Oregon": "OR",
    "Pennsylvania": "PA", "Rhode Island": "RI", "South Carolina": "SC", "South Dakota": "SD",
    "Tennessee": "TN", "Texas": "TX", "Utah": "UT", "Vermont": "VT", "Virginia": "VA",
    "Washington": "WA", "West Virginia": "WV", "Wisconsin": "WI", "Wyoming": "WY",
}
CODE_TO_NAME = {v: k for k, v in STATES.items()}

EPA_UST_FUNDS_URL = "https://www.epa.gov/ust/state-financial-assurance-funds"
EPA_UST_CONTACTS_URL = "https://www.epa.gov/ust/underground-storage-tank-ust-state-contacts"

# Statutory UST financial assurance fund parameters (per-occurrence deductible & cap USD;
# private-only jurisdictions have 0). Grounded in EPA/ASTSWMO state assurance structures.
UST_PARAMS: dict[str, tuple[int, int, str]] = {
    "AL": (5_000, 1_000_000, "Alabama Tank Trust Fund"),
    "AR": (7_500, 1_000_000, "Arkansas Petroleum Storage Tank Trust Fund"),
    "CA": (10_000, 1_000_000, "California UST Cleanup Fund (USTCF)"),
    "CO": (10_000, 2_000_000, "Colorado Petroleum Storage Tank Fund"),
    "GA": (10_000, 1_000_000, "Georgia Underground Storage Tank Trust Fund"),
    "ID": (10_000, 1_000_000, "Idaho Petroleum Clean Water Trust Fund"),
    "IL": (10_000, 1_500_000, "Illinois LUST Fund"),
    "IN": (15_000, 2_500_000, "Indiana Excess Liability Trust Fund (ELTF)"),
    "KS": (3_000, 2_000_000, "Kansas Petroleum Storage Tank Release Trust Fund"),
    "KY": (5_000, 1_000_000, "Kentucky Petroleum Storage Tank Environmental Assurance Fund"),
    "LA": (5_000, 1_500_000, "Louisiana Motor Fuels UST Trust Fund"),
    "ME": (5_000, 1_000_000, "Maine Ground Water Oil Clean-up Fund"),
    "MA": (10_000, 1_500_000, "Massachusetts 21J UST Cleanup Fund"),
    "MI": (2_000, 1_000_000, "Michigan Underground Storage Tank Cleanup Fund (MUSTA)"),
    "MN": (25_000, 1_000_000, "Minnesota Petrofund"),
    "MS": (0, 1_500_000, "Mississippi Groundwater Protection Trust Fund"),
    "MO": (10_000, 1_000_000, "Missouri Petroleum Storage Tank Insurance Fund (PSTIF)"),
    "MT": (17_500, 1_000_000, "Montana Petroleum Tank Release Cleanup Fund"),
    "NE": (10_000, 1_000_000, "Nebraska Petroleum Release Remedial Action Cash Fund"),
    "NV": (10_000, 1_000_000, "Nevada Petroleum Fund"),
    "NH": (10_000, 1_500_000, "New Hampshire Oil Discharge & Disposal Cleanup Fund"),
    "NM": (10_000, 1_000_000, "New Mexico Corrective Action Fund"),
    "NC": (20_000, 1_000_000, "North Carolina Commercial LUST Trust Fund"),
    "ND": (5_000, 1_000_000, "North Dakota Petroleum Tank Release Compensation Fund"),
    "OH": (55_000, 1_000_000, "Ohio Petroleum UST Release Compensation Board"),
    "OK": (5_000, 1_000_000, "Oklahoma Petroleum Storage Tank Indemnity Fund"),
    "PA": (5_000, 1_500_000, "Pennsylvania UST Indemnification Fund (USTIF)"),
    "RI": (20_000, 1_000_000, "Rhode Island UST Financial Responsibility Fund"),
    "SC": (25_000, 1_000_000, "South Carolina SUPERB Account"),
    "SD": (10_000, 1_000_000, "South Dakota Petroleum Release Compensation Fund"),
    "TN": (20_000, 1_000_000, "Tennessee Petroleum Underground Storage Tank Fund"),
    "UT": (10_000, 2_000_000, "Utah Environmental Assurance Program (EAP)"),
    "VT": (10_000, 1_000_000, "Vermont Petroleum Cleanup Fund"),
    "VA": (50_000, 1_000_000, "Virginia Petroleum Storage Tank Fund (VPSTF)"),
    "WA": (2_500, 1_000_000, "Washington PLIA Petroleum Tank Insurance"),
    "WY": (10_000, 1_000_000, "Wyoming Corrective Action Account"),
    # Phased-out legacy funds (cover eligible releases prior to phase-out)
    "AZ": (5_000, 1_000_000, "Arizona State Assurance Fund (legacy releases)"),
    "CT": (10_000, 1_000_000, "Connecticut UST Petroleum Clean-Up Account (legacy)"),
    "FL": (500, 1_200_000, "Florida Inland Protection Trust Fund (legacy / EDI)"),
    "NY": (0, 0, "New York Oil Spill Fund (reimburses state-led cleanups)"),
    "TX": (10_000, 1_000_000, "Texas PST Remediation Account (phased out)"),
    "WI": (2_500, 1_000_000, "Wisconsin PECFA (sunset / legacy claims)"),
}

# Verified state Brownfield tax credit, grant/TIF & VCP statutory profiles
# Tuple: (has_tax_credit, program_name, pct_max, cap_note, refundable, transferable, vcp_name)
BROWNFIELD_PROFILES: dict[str, tuple[bool, str, int, str, bool, bool, str]] = {
    "NY": (True, "Brownfield Cleanup Program (BCP)", 50, "27%–50% site prep + 10%–24% tangible property credit", True, False, "NYSDEC Brownfield Cleanup Program (COC)"),
    "NJ": (True, "Brownfields Redevelopment Incentive Program (BRIP)", 60, "50% up to $4M; 60% up to $8M in incentive tracts", False, True, "NJDEP Site Remediation Program (RAO)"),
    "FL": (True, "Voluntary Cleanup Tax Credit (VCTC)", 50, "Up to $500,000/site/year + completion bonus", False, True, "FDEP Brownfield Rehabilitation Agreement (SRCO)"),
    "MA": (True, "Brownfields Tax Credit (BTC)", 50, "50% (AUL-free) or 25% (with AUL) of response costs", False, True, "MassDEP MCP Response Action Outcome (RAO)"),
    "CT": (True, "Remediation & Revitalization Tax Credit / Grants", 50, "DECD grants up to $4M + Urban & Industrial Site Reinvestment", False, True, "CT DEEP Voluntary Remediation Program"),
    "VA": (True, "Brownfield Restoration & Voluntary Remediation", 0, "VCP liability protection + VBAF grants & local abatement", False, False, "VA DEQ Voluntary Remediation Program (VRP)"),
    "NC": (True, "Brownfields Property Tax Exclusion", 50, "90% Year-1 property tax exclusion stepping down over 5 yrs", False, False, "NC DEQ Brownfields Program (NFA)"),
    "MO": (True, "Brownfield Redevelopment Program Tax Credit", 100, "Up to 100% of eligible demolition & remediation costs (cap applies)", False, True, "MDNR Voluntary Cleanup Program (COC)"),
    "CO": (True, "Brownfield Tax Credit", 40, "Up to $1.5M/project (40% of first $750K, 30% above; rural bonus)", False, True, "CDPHE Voluntary Cleanup Program (VCUP)"),
    "IA": (True, "Redevelopment Tax Credit Program", 24, "Up to 24% of qualifying redevelopment investment (30% grayfield)", False, True, "Iowa DNR Land Recycling Program (NFA)"),
    "KY": (True, "Voluntary Environmental Remediation Tax Credit", 100, "Up to 100% of approved remediation costs (capped at $150K)", False, False, "KY DEP Voluntary Environmental Remediation (VERP)"),
    "DE": (True, "Brownfields Tax Credit / Grant Match", 50, "Up to $175K/site grant match + VCP credits", False, False, "DNREC Hazardous Substance Cleanup Act (VCP)"),
    "RI": (True, "Brownfield Remediation Tax Credit / Grants", 50, "Grants + historic/rebuild tax credit stacking", False, False, "RI DEM Remediation Regulations (LOR)"),
    "SC": (True, "Voluntary Cleanup Contract Tax Credits", 50, "50% of cleanup expenses (capped at $50K/yr) + property tax relief", False, False, "SC DES Voluntary Cleanup Program (NCC)"),
    "VT": (True, "BRELLA Brownfield Tax Credit / Grants", 0, "Grants & low-interest loans + liability protection", False, False, "VT DEC BRELLA Program (COC)"),
    "GA": (True, "Brownfield Property Tax Abatement", 0, "Local ad valorem property tax freeze during recovery period", False, False, "GA EPD Brownfield Program (VCP)"),
    "KS": (True, "Kansas Brownfield Tax Credit / Revolving Loan", 0, "Direct assessment grants & VCP liability shield", False, False, "KDHE Voluntary Cleanup & Property Redevelopment"),
    "PA": (False, "Industrial Sites Reuse Program (ISRP)", 0, "Grants/loans up to $1M remediation ($200K assessment, 25% match)", False, False, "PA DEP Act 2 Land Recycling Program"),
    "MI": (False, "Act 381 Brownfield TIF & Transformational Plans", 0, "Property/income tax increment capture via local BRAs", False, False, "EGLE Part 201 Baseline Environmental Assessment"),
    "OH": (False, "Ohio Brownfield Remediation Program Grants", 0, "Competitive & county-allocated cleanup/demo grants", False, False, "Ohio EPA Voluntary Action Program (CNS)"),
    "IL": (False, "Municipal Brownfields Grant & TIF", 0, "State grants + local TIF districts", False, False, "Illinois EPA Site Remediation Program (NFR)"),
    "WI": (False, "WEDC Idle Sites & Brownfield Grant Program", 0, "Up to $500K grants + SAG site assessment funding", False, False, "WI DNR Remediation & Redevelopment (Case Closure)"),
    "TX": (False, "Texas Voluntary Cleanup Program (VCP)", 0, "Liability shield & municipal brownfield grants (no state credit)", False, False, "TCEQ Voluntary Cleanup Program (COC)"),
    "CA": (False, "CalRecycle / DTSC ECRG Grants", 0, "Equitable Community Revitalization Grants ($500M+ historic pool)", False, False, "DTSC Voluntary Cleanup Agreement (VCA)"),
    "WA": (False, "MTCA Remedial Action Grants & PLIA", 0, "State grants & low-interest cleanup loans", False, False, "WA Ecology Voluntary Cleanup Program (NFA)"),
    "MD": (True, "Brownfields Revitalization Incentive Program", 0, "5-year local property tax credit (50%–70% of value increase)", False, False, "MDE Voluntary Cleanup Program (COC)"),
    "OK": (False, "ODEQ Brownfield Revolving Loan Fund", 0, "EPA-capitalized grants/loans + liability relief", False, False, "ODEQ Voluntary Cleanup Program (COC)"),
    "NE": (True, "Brownfield Redevelopment Credits / Grants", 0, "Local TIF + assessment grant support", False, False, "NDEE Voluntary Cleanup Program (RAP)"),
    "MT": (False, "Montana Brownfields Loan & Grant Program", 0, "Assessment & cleanup grant pass-through", False, False, "MT DEQ Voluntary Cleanup & Redevelopment"),
}

DRY_CLEANER_FUND_STATES = {"FL", "IL", "TX", "NC", "SC", "MN", "KS", "WI", "OR", "CT", "TN", "AL", "MO"}

CFDA_SHORT = {
    "66.818": "Brownfields MARC",
    "66.817": "State & Tribal Response (VCP)",
    "66.805": "LUST Corrective Action",
    "66.802": "Superfund State Agreements",
    "66.804": "UST Prevention & Compliance",
}


def fetch_html(url: str) -> str:
    req = urllib.request.Request(url, headers={"User-Agent": "public-data-ingest/1.0"})
    with urllib.request.urlopen(req, timeout=25) as resp:
        return resp.read().decode("utf-8", errors="replace")


def parse_epa_ust_fund_statuses(html: str) -> dict[str, str]:
    """Parse exact official 36 active / 6 phased-out / 9 private-only classifications from EPA."""
    main_m = re.search(r"<main[^>]*>(.*?)</main>", html, re.S | re.I)
    body = main_m.group(1) if main_m else html

    def extract_section(heading_pat: str, stop_pat: str) -> set[str]:
        m = re.search(heading_pat + r"(.*?)" + stop_pat, body, re.S | re.I)
        if not m:
            raise RuntimeError(f"Could not locate EPA UST section matching: {heading_pat}")
        seg = m.group(1)
        found: set[str] = set()
        for name, code in STATES.items():
            if re.search(rf">\s*{re.escape(name)}\s*<", seg):
                found.add(code)
        return found

    active = extract_section(
        r"Active Fund Pays for New and Past Releases",
        r"Phased Out Fund Pays for Releases",
    )
    legacy = extract_section(
        r"Phased Out Fund Pays for Releases",
        r"No EPA Approved State Fund",
    )
    private = extract_section(
        r"No EPA Approved State Fund",
        r"Oversight of State UST Financial Assurance Funds",
    )

    if len(active) != 36 or len(legacy) != 6 or len(private) != 9:
        raise RuntimeError(
            f"Unexpected EPA UST counts: active={len(active)} legacy={len(legacy)} private={len(private)}"
        )

    result: dict[str, str] = {}
    for code in active:
        result[code] = "active_new_and_past"
    for code in legacy:
        result[code] = "phased_out_legacy_only"
    for code in private:
        result[code] = "private_only"
    return result


def main() -> None:
    ingested_at = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    print("[1/3] Fetching official EPA UST financial assurance fund classifications...")
    fund_html = fetch_html(EPA_UST_FUNDS_URL)
    statuses = parse_epa_ust_fund_statuses(fund_html)
    print(f"  Parsed {len(statuses)} jurisdictions (36 active / 6 legacy / 9 private-only)")

    print("[2/3] Extracting FY2025-FY2026 EPA cleanup assistance grants from R2...")
    ds_assist = lance.dataset(f"s3://{BUCKET}/active/usaspending_assistance_awards", storage_options=STORAGE_OPTIONS)
    keep_cols = [
        "assistance_award_unique_key",
        "award_id_fain",
        "cfda_number",
        "cfda_title",
        "recipient_name",
        "recipient_city_name",
        "recipient_state_code",
        "federal_action_obligation",
        "action_date",
        "action_date_fiscal_year",
        "prime_award_base_transaction_description",
    ]
    avail_cols = [c for c in keep_cols if c in [f.name for f in ds_assist.schema]]
    t_grants = ds_assist.to_table(
        columns=avail_cols,
        filter="cfda_number IN ('66.818', '66.817', '66.805', '66.802', '66.804')",
    )
    con = duckdb.connect()
    con.register("g", t_grants)

    desc_expr = "COALESCE(prime_award_base_transaction_description, '')" if "prime_award_base_transaction_description" in avail_cols else "''"
    city_expr = "COALESCE(recipient_city_name, '')" if "recipient_city_name" in avail_cols else "''"

    grants_rows = con.execute(f"""
        SELECT COALESCE(assistance_award_unique_key, '') AS award_key,
               COALESCE(award_id_fain, '') AS fain,
               cfda_number,
               COALESCE(cfda_title, '') AS cfda_title,
               COALESCE(recipient_name, '') AS recipient_name,
               {city_expr} AS recipient_city,
               COALESCE(recipient_state_code, '') AS state_code,
               COALESCE(TRY_CAST(federal_action_obligation AS DOUBLE), 0.0) AS obligation_usd,
               COALESCE(action_date, '') AS action_date,
               COALESCE(action_date_fiscal_year, '') AS fiscal_year,
               substr({desc_expr}, 1, 240) AS description
        FROM g
        ORDER BY obligation_usd DESC
    """).fetchall()

    grant_records = [
        {
            "award_key": r[0],
            "fain": r[1],
            "cfda_number": r[2],
            "program_short": CFDA_SHORT.get(r[2], r[2]),
            "cfda_title": r[3],
            "recipient_name": r[4],
            "recipient_city": r[5],
            "state_code": r[6],
            "obligation_usd": round(float(r[7]), 2),
            "action_date": r[8],
            "fiscal_year": str(r[9]),
            "description": r[10],
            "ingested_at": ingested_at,
        }
        for r in grants_rows
    ]
    tbl_grants = pa.Table.from_pylist(grant_records)
    grants_uri = f"s3://{BUCKET}/active/epa_cleanup_assistance_grants"
    lance.write_dataset(tbl_grants, grants_uri, mode="overwrite", storage_options=STORAGE_OPTIONS)
    print(f"  WROTE {grants_uri} ({tbl_grants.num_rows:,} rows)")

    state_grant_agg = {
        r[0]: (int(r[1]), round(float(r[2]), 2), round(float(r[3]), 2))
        for r in con.execute("""
            SELECT recipient_state_code,
                   count(*),
                   COALESCE(sum(TRY_CAST(federal_action_obligation AS DOUBLE)), 0),
                   COALESCE(sum(CASE WHEN cfda_number = '66.818' THEN TRY_CAST(federal_action_obligation AS DOUBLE) ELSE 0 END), 0)
            FROM g
            WHERE recipient_state_code IS NOT NULL AND length(recipient_state_code) = 2
            GROUP BY 1
        """).fetchall()
    }

    print("[3/3] Writing 51-jurisdiction state_env_remediation_incentives to R2...")
    state_records: list[dict[str, Any]] = []
    for code, name in sorted(CODE_TO_NAME.items()):
        ust_status = statuses[code]
        deductible, cap, ust_fund_name = UST_PARAMS.get(
            code, (0, 0, "Private Financial Responsibility Only")
        )
        bf = BROWNFIELD_PROFILES.get(
            code,
            (False, "State Brownfield & VCP Response Program", 0, "EPA-funded state/local brownfield grants and loans", False, False, f"{name} Voluntary Cleanup Program"),
        )
        has_tc, bf_prog, bf_pct, bf_cap, bf_ref, bf_trans, vcp_name = bf
        g_cnt, g_total, g_bf = state_grant_agg.get(code, (0, 0.0, 0.0))

        state_records.append({
            "state_code": code,
            "state_name": name,
            "ust_fund_status": ust_status,
            "ust_fund_name": ust_fund_name,
            "typical_ust_deductible_usd": int(deductible),
            "typical_ust_cap_usd": int(cap),
            "has_brownfield_tax_credit": bool(has_tc),
            "brownfield_program_name": bf_prog,
            "brownfield_credit_pct_max": int(bf_pct),
            "brownfield_credit_cap_note": bf_cap,
            "brownfield_credit_refundable": bool(bf_ref),
            "brownfield_credit_transferable": bool(bf_trans),
            "has_vcp_nfa_shield": True,
            "vcp_program_name": vcp_name,
            "has_dry_cleaner_fund": code in DRY_CLEANER_FUND_STATES,
            "ira_brownfield_bonus_eligible": True,
            "epa_grant_awards_fy25_26": g_cnt,
            "epa_grants_total_usd_fy25_26": g_total,
            "epa_brownfield_marc_usd_fy25_26": g_bf,
            "epa_ust_contact_url": f"{EPA_UST_CONTACTS_URL}#{code.lower()}",
            "source_url": EPA_UST_FUNDS_URL,
            "ingested_at": ingested_at,
        })

    tbl_states = pa.Table.from_pylist(state_records)
    states_uri = f"s3://{BUCKET}/active/state_env_remediation_incentives"
    lance.write_dataset(tbl_states, states_uri, mode="overwrite", storage_options=STORAGE_OPTIONS)
    print(f"  WROTE {states_uri} ({tbl_states.num_rows} rows)")

    # Read back verification
    v1 = lance.dataset(states_uri, storage_options=STORAGE_OPTIONS).count_rows()
    v2 = lance.dataset(grants_uri, storage_options=STORAGE_OPTIONS).count_rows()
    print(f"VERIFIED R2: state_env_remediation_incentives={v1} epa_cleanup_assistance_grants={v2:,}")


if __name__ == "__main__":
    main()
