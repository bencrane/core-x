"""Pure-Python caption splitting and commercial claim classification for civil dockets."""

from __future__ import annotations

import html
import re

CORP_TOKEN_RE = re.compile(
    r"\b(?:INC\.?|LLC|L\.L\.C\.?|CORP\.?|CORPORATION|COMPANY|CO\.?|LTD\.?|L\.P\.?|LP|LLP|"
    r"HOLDINGS?|PARTNERS?|GROUP|TECHNOLOGIES|THERAPEUTICS|BIOSCIENCES|PHARMACEUTICALS|"
    r"SYSTEMS|SOLUTIONS|ENTERPRISES|INDUSTRIES|CAPITAL|VENTURES|MANAGEMENT|FINANCIAL|"
    r"BANK|TRUST|ENERGY|HEALTH|MEDICAL|GLOBAL|INTERNATIONAL|PLC|N\.A\.|S\.A\.)\b",
    re.IGNORECASE,
)

NON_COMMERCIAL_EXCLUDE_RE = re.compile(
    r"\b(?:"
    r"Social\s+Security|Commissioner\s+of\s+Social\s+Security|Bisignano|Kijakazi|O'Malley|Colvin|"
    r"Habeas\s+Corpus|2255|2254|Prisoner|Warden|Correctional|Department\s+of\s+Corrections|"
    r"Immigration|Garland|Mayorkas|Noem|USCIS|Deportation|"
    r"Pro\s+Se|In\s+Forma\s+Pauperis|Unlawful\s+Detainer|Foreclosure"
    r")\b",
    re.IGNORECASE,
)

GOV_PLAINTIFF_EXCLUDE_RE = re.compile(
    r"^(?:UNITED\s+STATES(?:\s+OF\s+AMERICA)?|USA|STATE\s+OF\s+[A-Z]+|PEOPLE\s+OF\s+THE\s+STATE)\b",
    re.IGNORECASE,
)

CLAIM_RULES: tuple[tuple[str, re.Pattern[str]], ...] = (
    (
        "ma_earnout_escrow",
        re.compile(
            r"\b(?:earn[\s-]?out|escrow|indemnif(?:ication|y)|working\s+capital|merger\s+agreement|stock\s+purchase\s+agreement|asset\s+purchase\s+agreement|purchase\s+price\s+adjustment)\b",
            re.I,
        ),
    ),
    (
        "fiduciary_duty",
        re.compile(
            r"\b(?:fiduciary\s+dut(?:y|ies)|breach\s+of\s+duty|stockholder(?:s)?\s+(?:suit|action|derivative)|derivative\s+(?:action|complaint)|section\s+220|8\s+del\.\s*c\.\s*§?\s*220|entire\s+fairness|controlling\s+stockholder|minority\s+member)\b",
            re.I,
        ),
    ),
    (
        "trade_secrets",
        re.compile(
            r"\b(?:trade\s+secret(?:s)?|defend\s+trade\s+secrets\s+act|\bDTSA\b|misappropriation\s+of\s+(?:trade\s+secrets|confidential)|restrictive\s+covenant|non[\s-]?compete|non[\s-]?solicitation|confidential\s+information)\b",
            re.I,
        ),
    ),
    (
        "breach_of_contract",
        re.compile(
            r"\b(?:breach\s+of\s+(?:contract|agreement|warranty|covenant|lease|note|guaranty)|specific\s+performance|declaratory\s+judgment|promissory\s+note|unjust\s+enrichment|tortious\s+interference|commercial\s+contract)\b",
            re.I,
        ),
    ),
)

INITIATING_OR_SUBSTANTIVE_ENTRY_RE = re.compile(
    r"\b(?:"
    r"Complaint|Amended\s+Complaint|Verified\s+Complaint|Counterclaim|Third[\s-]?Party\s+Complaint|"
    r"Notice\s+of\s+Removal|Petition|"
    r"Temporary\s+Restraining\s+Order|Preliminary\s+Injunction|"
    r"Motion\s+to\s+Dismiss|Motion\s+for\s+Summary\s+Judgment|Motion\s+for\s+Judgment\s+on\s+the\s+Pleadings|"
    r"Memorandum\s+Opinion|Opinion|Post[\s-]?Trial|Final\s+Report|Letter\s+Opinion|Letter\s+Report|Order"
    r")\b",
    re.IGNORECASE,
)


def clean_party_raw(party: str) -> str:
    s = html.unescape(party)
    s = re.sub(r"\s+", " ", s).strip(" ,;:-")
    s = re.sub(r",?\s*\bet\s+al\.?$", "", s, flags=re.I).strip(" ,;:-")
    return s


def split_case_caption(caption: str) -> tuple[str | None, str | None]:
    """Split 'Plaintiff v. Defendant' / 'Plaintiff vs. Defendant' cleanly."""
    s = re.sub(r"\s+", " ", html.unescape(caption or "")).strip()
    s = re.sub(r"^(?:\d+:)?\d{2}-(?:cv|mc|md|misc)-\d{3,6}(?:-[A-Za-z0-9]+)*\s+", "", s, flags=re.I).strip()
    m = re.split(r"\s+(?:v\.|vs\.|versus)\s+", s, maxsplit=1, flags=re.I)
    if len(m) == 2:
        p = clean_party_raw(m[0])
        d = clean_party_raw(m[1])
        return (p or None), (d or None)
    return None, None


def classify_commercial_claims(text: str, *, default_commercial: bool = False) -> list[str]:
    claims = [cname for cname, rx in CLAIM_RULES if rx.search(text)]
    if not claims and default_commercial:
        claims.append("commercial_civil_dispute")
    return claims
