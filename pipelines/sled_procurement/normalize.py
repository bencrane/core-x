"""Brand-neutral text cleaning, date/currency parsing, cross-portal deduplication keys,
and all-industry broad-sector classification for SLED & State DOT solicitations.
"""

from __future__ import annotations

import datetime as dt
import hashlib
import html
import json
import re
from typing import Any

_TAG_RE = re.compile(r"<[^>]+>")
_WS_RE = re.compile(r"\s+")
_NON_ALNUM_NAME_RE = re.compile(r"[^A-Z0-9 ]+")
_DASH_RE = re.compile(r"[-\u2013\u2014]+")
_SOL_ALNUM_RE = re.compile(r"[^A-Z0-9]+")
_MONEY_RE = re.compile(r"\$?\s*([0-9]{1,3}(?:,[0-9]{3})+|[0-9]+)(?:\.([0-9]{1,2}))?\s*([KMB]|MILLION|BILLION|THOUSAND)?", re.I)
_DBE_RE = re.compile(r"(?:DBE|MBE|WBE|SBE|HUB)\s*(?:GOAL)?[:\s-]*([0-9]{1,2}(?:\.[0-9]{1,2})?)\s*%", re.I)

US_STATE_CODES = {
    "AL", "AK", "AZ", "AR", "CA", "CO", "CT", "DE", "FL", "GA", "HI", "ID", "IL", "IN", "IA",
    "KS", "KY", "LA", "ME", "MD", "MA", "MI", "MN", "MS", "MO", "MT", "NE", "NV", "NH", "NJ",
    "NM", "NY", "NC", "ND", "OH", "OK", "OR", "PA", "RI", "SC", "SD", "TN", "TX", "UT", "VT",
    "VA", "WA", "WV", "WI", "WY", "DC", "PR", "GU", "VI",
}

STATE_NAME_TO_CODE = {
    "ALABAMA": "AL", "ALASKA": "AK", "ARIZONA": "AZ", "ARKANSAS": "AR", "CALIFORNIA": "CA",
    "COLORADO": "CO", "CONNECTICUT": "CT", "DELAWARE": "DE", "FLORIDA": "FL", "GEORGIA": "GA",
    "HAWAII": "HI", "IDAHO": "ID", "ILLINOIS": "IL", "INDIANA": "IN", "IOWA": "IA",
    "KANSAS": "KS", "KENTUCKY": "KY", "LOUISIANA": "LA", "MAINE": "ME", "MARYLAND": "MD",
    "MASSACHUSETTS": "MA", "MICHIGAN": "MI", "MINNESOTA": "MN", "MISSISSIPPI": "MS",
    "MISSOURI": "MO", "MONTANA": "MT", "NEBRASKA": "NE", "NEVADA": "NV", "NEW HAMPSHIRE": "NH",
    "NEW JERSEY": "NJ", "NEW MEXICO": "NM", "NEW YORK": "NY", "NORTH CAROLINA": "NC",
    "NORTH DAKOTA": "ND", "OHIO": "OH", "OKLAHOMA": "OK", "OREGON": "OR", "PENNSYLVANIA": "PA",
    "RHODE ISLAND": "RI", "SOUTH CAROLINA": "SC", "SOUTH DAKOTA": "SD", "TENNESSEE": "TN",
    "TEXAS": "TX", "UTAH": "UT", "VERMONT": "VT", "VIRGINIA": "VA", "WASHINGTON": "WA",
    "WEST VIRGINIA": "WV", "WISCONSIN": "WI", "WYOMING": "WY", "DISTRICT OF COLUMBIA": "DC",
}

# Brand-neutral multi-vertical sector rules (ordered from most domain-specific to general)
_SECTOR_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    (
        "construction_civil",
        re.compile(
            r"\b(highway|roadway|bridge|culvert|paving|asphalt|resurfacing|earthwork|excavat|"
            r"grading|trench|stormwater|water main|waterline|force main|sanitary sewer|sewer line|wastewater|"
            r"interceptor|lift station|pump station|dredg|levee|dam |runway|taxiway|apron|"
            r"wharf|pier|pile driving|retaining wall|concrete|sidewalk|curb|gutter|intersection|"
            r"roundabout|streetscape|street improvement|road improvement|drainage improvement|"
            r"sitework|demolition|tunnel|railroad|trackwork|heavy civil|"
            r"general construction|public works construction)\b",
            re.I,
        ),
    ),
    (
        "environmental_waste",
        re.compile(
            r"\b(asbestos|abatement|lead paint|mold remediation|hazmat|hazardous waste|"
            r"brownfield|superfund|ust |underground storage tank|landfill|solid waste|"
            r"recycling|refuse|sludge|environmental remediation|spill)\b",
            re.I,
        ),
    ),
    (
        "facilities_trades",
        re.compile(
            r"\b(hvac|roofing|plumbing|electrical|elevator|janitorial|custodial|landscap|"
            r"grounds maintenance|mowing|pest control|painting|carpentry|fire alarm|sprinkler|"
            r"security guard|facility maintenance|building renovation|window|flooring|fencing)\b",
            re.I,
        ),
    ),
    (
        "fleet_equipment",
        re.compile(
            r"\b(tractor|excavator|loader|backhoe|dump truck|jet/vac|vacuum truck|sweeper|"
            r"forklift|crane|generator|compressor|trailer|mower|fleet vehicle|ambulance|"
            r"fire apparatus|bus |transit vehicle|equipment rental|heavy equipment)\b",
            re.I,
        ),
    ),
    (
        "it_telecom",
        re.compile(
            r"\b(software|saas|cloud|cybersecurity|network|telecom|fiber optic|server|"
            r"laptop|computer|erp |gis |database|it services|help desk|audiovisual)\b",
            re.I,
        ),
    ),
    (
        "healthcare_medical",
        re.compile(
            r"\b(medical|pharmaceutical|clinical|hospital|nursing|dental|behavioral health|"
            r"laboratory|ambulance service|surgical|vaccine|ppe )\b",
            re.I,
        ),
    ),
    (
        "professional_services",
        re.compile(
            r"\b(architectural|engineering services|a&e |ce&i|inspection services|surveying|"
            r"geotechnical|legal services|auditing|actuarial|consulting|staffing|insurance|"
            r"financial advisory|appraisal|marketing)\b",
            re.I,
        ),
    ),
    (
        "general_supplies",
        re.compile(
            r"\b(office supplies|uniforms|apparel|food service|catering|fuel|chemicals|"
            r"ammunition|furniture|textbooks|printing|paper)\b",
            re.I,
        ),
    ),
)


def py_name_norm(raw: Any) -> str | None:
    """Python-side exact mirror of core.name_norm.name_norm."""
    if raw is None:
        return None
    s = str(raw).upper()
    s = s.replace("&", " AND ")
    s = _DASH_RE.sub(" ", s)
    s = _NON_ALNUM_NAME_RE.sub("", s)
    s = _WS_RE.sub(" ", s).strip()
    return s or None


def strip_html(raw: Any, max_len: int = 4000) -> str | None:
    if raw is None:
        return None
    s = html.unescape(str(raw))
    s = _TAG_RE.sub(" ", s)
    s = _WS_RE.sub(" ", s).strip()
    if not s:
        return None
    return s[:max_len]


def normalize_state(raw: Any) -> str | None:
    if raw is None:
        return None
    s = str(raw).strip().upper()
    if s in US_STATE_CODES:
        return s
    return STATE_NAME_TO_CODE.get(s)


def parse_iso_date(raw: Any) -> str | None:
    """Best-effort parse of heterogeneous government dates to YYYY-MM-DD."""
    if raw is None:
        return None
    if isinstance(raw, (int, float)):
        # Epoch milliseconds (common in ArcGIS FeatureServers) or epoch seconds
        val = float(raw)
        if val > 1e11:
            val = val / 1000.0
        if 0 < val < 4e9:
            return dt.datetime.fromtimestamp(val, tz=dt.timezone.utc).strftime("%Y-%m-%d")
        return None
    s = str(raw).strip()
    if not s or s.lower() in ("null", "none", "n/a", "tbd"):
        return None
    if s.isdigit() and len(s) >= 12:
        val = float(s) / 1000.0
        if 0 < val < 4e9:
            return dt.datetime.fromtimestamp(val, tz=dt.timezone.utc).strftime("%Y-%m-%d")
    # Fast path ISO YYYY-MM-DD...
    m_iso = re.match(r"^(\d{4})-(\d{2})-(\d{2})", s)
    if m_iso:
        return f"{m_iso.group(1)}-{m_iso.group(2)}-{m_iso.group(3)}"
    # YYYYMMDD
    m_compact = re.match(r"^((?:19|20)\d{2})(0[1-9]|1[0-2])(0[1-9]|[12]\d|3[01])$", s)
    if m_compact:
        return f"{m_compact.group(1)}-{m_compact.group(2)}-{m_compact.group(3)}"
    for fmt in (
        "%m/%d/%Y",
        "%m-%d-%Y",
        "%m/%d/%y",
        "%b %d, %Y",
        "%B %d, %Y",
        "%d-%b-%Y",
        "%Y/%m/%d",
    ):
        try:
            # Strip trailing time component if present
            cand = s.split("T")[0]
            if fmt in ("%m/%d/%Y", "%m-%d-%Y", "%m/%d/%y", "%Y/%m/%d"):
                cand = cand.split(" ")[0]
            return dt.datetime.strptime(cand.strip(), fmt).strftime("%Y-%m-%d")
        except ValueError:
            continue
    return None


def parse_iso_timestamptz(raw: Any) -> str | None:
    """Best-effort parse of deadline timestamps to ISO-8601 UTC / offset string."""
    if raw is None:
        return None
    if isinstance(raw, (int, float)):
        val = float(raw)
        if val > 1e11:
            val = val / 1000.0
        if 0 < val < 4e9:
            return dt.datetime.fromtimestamp(val, tz=dt.timezone.utc).isoformat()
        return None
    s = str(raw).strip()
    if not s or s.lower() in ("null", "none", "n/a", "tbd"):
        return None
    if s.isdigit() and len(s) >= 12:
        val = float(s) / 1000.0
        if 0 < val < 4e9:
            return dt.datetime.fromtimestamp(val, tz=dt.timezone.utc).isoformat()
    if re.match(r"^\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}", s):
        norm = s.replace(" ", "T", 1)
        if not re.search(r"(Z|[+-]\d{2}:?\d{2})$", norm):
            norm += "Z"
        return norm
    d = parse_iso_date(s)
    return f"{d}T23:59:59Z" if d else None


def parse_money_range(raw: Any) -> tuple[float | None, float | None, str | None]:
    """Extract (min_usd, max_usd, display_str) from numeric values or prose ranges like '$1.5M - $3.0M'."""
    if raw is None:
        return None, None, None
    if isinstance(raw, (int, float)):
        v = float(raw)
        if v <= 0:
            return None, None, None
        return v, v, f"${v:,.0f}"
    s = str(raw).strip()
    if not s:
        return None, None, None
    # Pure number string
    cleaned = s.replace("$", "").replace(",", "").strip()
    try:
        v = float(cleaned)
        if v > 0:
            return v, v, f"${v:,.0f}"
    except ValueError:
        pass

    vals: list[float] = []
    for m in _MONEY_RE.finditer(s):
        whole = m.group(1).replace(",", "")
        frac = m.group(2) or "0"
        mult_tok = (m.group(3) or "").upper()
        num = float(f"{whole}.{frac}")
        if mult_tok in ("K", "THOUSAND"):
            num *= 1_000.0
        elif mult_tok in ("M", "MILLION"):
            num *= 1_000_000.0
        elif mult_tok in ("B", "BILLION"):
            num *= 1_000_000_000.0
        if num >= 100.0:
            vals.append(num)
    if not vals:
        return None, None, s[:120]
    lo, hi = min(vals), max(vals)
    return lo, hi, s[:120]


def extract_dbe_pct(raw: Any) -> float | None:
    if raw is None:
        return None
    if isinstance(raw, (int, float)):
        v = float(raw)
        return v if 0.0 <= v <= 100.0 else None
    s = str(raw).strip()
    try:
        v = float(s.replace("%", "").strip())
        if 0.0 <= v <= 100.0:
            return v
    except ValueError:
        pass
    m = _DBE_RE.search(s)
    if m:
        return float(m.group(1))
    return None


def classify_broad_sector(
    *,
    title: str | None = None,
    description: str | None = None,
    native_category: str | None = None,
    nigp_codes: str | None = None,
    unspsc_codes: str | None = None,
    naics_code: str | None = None,
    authority_type: str | None = None,
) -> str:
    """Deterministic multi-brand broad-sector classification."""
    if naics_code:
        nc = str(naics_code).strip()
        if nc.startswith(("236", "237")) or nc in ("238910",):
            return "construction_civil"
        if nc.startswith("238"):
            return "facilities_trades"
        if nc.startswith("562"):
            return "environmental_waste"
        if nc.startswith(("511", "518", "5415")):
            return "it_telecom"
        if nc.startswith("62"):
            return "healthcare_medical"

    if unspsc_codes:
        u = str(unspsc_codes).strip()
        if u.startswith(("7214", "7215", "7210", "7211", "7212")):
            return "construction_civil"
        if u.startswith(("432", "8111")):
            return "it_telecom"
        if u.startswith("761"):
            return "environmental_waste"

    if nigp_codes:
        ng = str(nigp_codes).strip()
        if re.search(r"\b(912|913|909|914|968)\b", ng):
            return "construction_civil"
        if re.search(r"\b(910|988|934)\b", ng):
            return "facilities_trades"
        if re.search(r"\b(204|206|208|920)\b", ng):
            return "it_telecom"
        if re.search(r"\b(926|958)\b", ng):
            return "environmental_waste"

    blob = " ".join(filter(None, [native_category, title, (description or "")[:1000]]))
    for sector, rx in _SECTOR_PATTERNS:
        if rx.search(blob):
            return sector

    if authority_type == "highway_dot":
        return "construction_civil"
    return "other"


def compute_dedup_cluster_key(
    *,
    state: str | None,
    buyer_name: str | None,
    solicitation_number: str | None,
    title: str | None,
    due_or_letting_date: str | None,
) -> str:
    """Cross-portal syndication cluster hash linking identical bids across state roll-ups and local portals."""
    st = (normalize_state(state) or "US").upper()
    norm_buyer = py_name_norm(buyer_name) or "UNKNOWN_BUYER"
    sol_clean = _SOL_ALNUM_RE.sub("", (solicitation_number or "").upper())

    if len(sol_clean) >= 5:
        basis = f"sol|{st}|{norm_buyer}|{sol_clean}"
    else:
        title_norm = (py_name_norm(title) or "UNTITLED")[:80]
        dt_part = (parse_iso_date(due_or_letting_date) or "NODATE")[:10]
        basis = f"ttl|{st}|{norm_buyer}|{dt_part}|{title_norm}"

    digest = hashlib.sha1(basis.encode("utf-8")).hexdigest()[:20]
    return f"dck_{st.lower()}_{digest}"


def safe_json_dumps(obj: Any, max_len: int = 16000) -> str:
    try:
        s = json.dumps(obj, ensure_ascii=False, separators=(",", ":"), default=str)
    except Exception:  # noqa: BLE001
        s = json.dumps({"raw": str(obj)}, ensure_ascii=False)
    return s[:max_len]
