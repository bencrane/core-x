"""Deterministic HTML/iXBRL section parsers, boilerplate filters, and longitudinal footnote differs.

Brand-neutral extraction primitives for SEC Forms 8-K, 8-K/A, 10-Q, 10-Q/A, 10-K, and 10-K/A:
  1. Clean HTML / Inline XBRL text and tagged contingency text-block extraction
     (strips hidden <ix:header>, <script>, <style>, and display:none blocks).
  2. Post-M&A earnout, escrow, working-capital, indemnification, contested purchase agreement,
     and acquisition goodwill impairment event detection (excluding template contract clauses
     and generic fair-value/impairment accounting-policy boilerplate).
  3. Form 8-K governance red-flag extraction across Items 4.01, 4.02, and 5.02
     (targeting CEO, CFO, General Counsel/CLO, and CAO exits, and stripping negated
     "no disagreement" boilerplate before evaluating affirmative disagreement language).
  4. Periodic Legal Proceedings (10-K Item 3 / 10-Q Part II Item 1) + Commitments &
     Contingencies footnote extraction and period-over-period diffing to isolate first-time
     SEC, DOJ, FTC, and CFTC subpoenas, CIDs, Wells notices, and formal inquiries.
"""

from __future__ import annotations

import hashlib
import html
import re
from typing import Any

# Strip hidden iXBRL headers, scripts, styles, and hidden divs before tag stripping
_HIDDEN_BLOCKS_RE = re.compile(
    r"<(?:script|style|ix:header|ix:hidden|head)\b[^>]*>.*?</(?:script|style|ix:header|ix:hidden|head)>",
    re.IGNORECASE | re.DOTALL,
)
_DISPLAY_NONE_DIV_RE = re.compile(
    r"<(?:div|span)\b[^>]*style=[\"'][^\"']*display\s*:\s*none[^\"']*[\"'][^>]*>.*?</(?:div|span)>",
    re.IGNORECASE | re.DOTALL,
)
_BLOCK_TAG_RE = re.compile(
    r"</?(?:p|div|tr|li|br|h[1-6]|table|section|article|blockquote|hr)\b[^>]*>",
    re.IGNORECASE,
)
_ANY_TAG_RE = re.compile(r"<[^>]+>")
_SPACE_RUN_RE = re.compile(r"[ \t\xa0\u200b\r]+")
_MULTI_NL_RE = re.compile(r"\n{2,}")

# Inline XBRL contingency / legal-matters text blocks
_IXBRL_LEGAL_BLOCK_RE = re.compile(
    r"<ix:nonNumeric\b[^>]*name=[\"'][^\"']*:(?:"
    r"CommitmentsAndContingenciesDisclosureTextBlock|"
    r"LegalMattersAndContingenciesTextBlock|"
    r"LossContingencyDisclosureTextBlock|"
    r"LossContingencyTextBlock"
    r")[\"'][^>]*>(.*?)</ix:nonNumeric>",
    re.IGNORECASE | re.DOTALL,
)

# ── Negated disagreement boilerplate (must be stripped BEFORE checking disagreement) ──
_NEGATED_DISAGREEMENT_RE = re.compile(
    r"\b(?:"
    r"not\s+(?:the\s+)?result\s+of\s+any\s+disagreement|"
    r"not\s+due\s+to\s+any\s+disagreement|"
    r"did\s+not\s+result\s+from\s+any\s+disagreement|"
    r"not\s+related\s+to\s+any\s+disagreement|"
    r"not\s+attributable\s+to\s+any\s+disagreement|"
    r"not\s+in\s+connection\s+with\s+any\s+disagreement|"
    r"without\s+any\s+disagreement|"
    r"were\s+no\s+disagreements?|"
    r"was\s+no\s+disagreement|"
    r"have\s+been\s+no\s+disagreements?|"
    r"had\s+no\s+disagreements?|"
    r"no\s+disagreements?\s+(?:with|between|on\s+any\s+matter)"
    r")\b",
    re.IGNORECASE,
)

_AFFIRMATIVE_DISAGREEMENT_RE = re.compile(
    r"\b(?:"
    r"disagreement(?:s)?\s+(?:with\s+(?:the\s+company|management|the\s+board|our\s+board)|between|regarding\s+(?:accounting|financial|operations|policies)|concerning|over)|"
    r"unresolved\s+disagreement|"
    r"disputed\s+the\s+termination|"
    r"terminated\s+for\s+cause|"
    r"audit\s+committee\s+(?:investigation|internal\s+review)|"
    r"internal\s+investigation\s+(?:into|regarding|concerning)|"
    r"special\s+committee\s+investigation"
    r")\b",
    re.IGNORECASE,
)

# ── Executive roles & departure verbs for 8-K Item 5.02 ──
_EXEC_ROLE_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("CEO", re.compile(r"\b(?:chief\s+executive\s+officer|principal\s+executive\s+officer|\bCEO\b)", re.I)),
    ("CFO", re.compile(r"\b(?:chief\s+financial\s+officer|principal\s+financial\s+officer|\bCFO\b)", re.I)),
    ("GENERAL_COUNSEL", re.compile(r"\b(?:general\s+counsel|chief\s+legal\s+officer|\bCLO\b)", re.I)),
    ("CAO", re.compile(r"\b(?:chief\s+accounting\s+officer|principal\s+accounting\s+officer|\bCAO\b)", re.I)),
)

_DEPARTURE_VERB_RE = re.compile(
    r"\b(?:"
    r"resign(?:ed|s|ation|ing)|"
    r"terminat(?:ed|ion|ing)|"
    r"step(?:ped|ping)\s+down|"
    r"ceas(?:ed|ing)\s+to\s+serve|"
    r"depart(?:ed|ure|ing)|"
    r"separat(?:ed|ion|ing)\s+from|"
    r"remov(?:ed|al)\s+(?:as|from)|"
    r"no\s+longer\s+serv(?:e|es|ing)\s+as|"
    r"reliev(?:ed|ing)\s+of|"
    r"placed\s+on\s+administrative\s+leave"
    r")\b",
    re.IGNORECASE,
)

_ABRUPT_CUE_RE = re.compile(
    r"\b(?:"
    r"effective\s+immediately|"
    r"terminated|"
    r"for\s+cause|"
    r"without\s+cause|"
    r"immediate\s+effect|"
    r"administrative\s+leave|"
    r"removed\s+as|"
    r"ceased\s+to\s+serve"
    r")\b",
    re.IGNORECASE,
)

# ── Post-M&A friction patterns ──
_ACCOUNTING_BOILERPLATE_EXCLUDE_RE = re.compile(
    r"(?:"
    r"private\s+securities\s+litigation\s+reform\s+act|"
    r"forward[\s-]?looking\s+statements?\b.{0,160}\bsafe\s+harbor|"
    r"contains?\s+certain\s+forward[\s-]?looking\s+statements|"
    r"are\s+[“\"']?forward[\s-]?looking\s+statements[”\"']?\s+within\s+the\s+meaning|"
    r"adjusted\s+ebitda\s+is\s+a\s+non[\s-]?gaap|"
    r"non[\s-]?gaap\s+financial\s+measures?\b|"
    r"we\s+test\s+goodwill\s+for\s+impairment\s+annually|"
    r"goodwill\s+is\s+tested\s+for\s+impairment\s+(?:at\s+least\s+)?annually|"
    r"no\s+goodwill\s+impairment\s+(?:was|charges?\s+were)\s+(?:recorded|recognized)|"
    r"did\s+not\s+(?:record|recognize)\s+any\s+goodwill\s+impairment|"
    r"goodwill\s+impairment\s+was\s+\$?0|"
    r"summary\s+of\s+significant\s+accounting\s+policies|"
    r"contingent\s+consideration\s+is\s+measured\s+at\s+fair\s+value\s+at\s+each\s+reporting"
    r")",
    re.IGNORECASE,
)

_CONTRACT_TEMPLATE_EXCLUDE_RE = re.compile(
    r"(?:"
    r"\bshall\s+indemnify\s+and\s+hold\s+harmless\b|"
    r"\bprocedures\s+for\s+indemnification\s+claims\b|"
    r"\bin\s+the\s+event\s+any\s+indemnified\s+party\b|"
    r"\bsection\s+\d+\.\d+\s+indemnification\b|"
    r"\bhereby\s+agrees\s+to\s+indemnify\b"
    r")",
    re.IGNORECASE,
)

_ACTIVE_DISPUTE_PREDICATE_RE = re.compile(
    r"\b(?:"
    r"disput(?:e|ed|es|ing)|"
    r"disagreement(?:s)?|"
    r"arbitration|"
    r"litigation|"
    r"lawsuit|complaint|counterclaim|sued|action\s+against|"
    r"objection\s+notice|notice\s+of\s+(?:claim|disagreement|dispute|breach)|"
    r"independent\s+accountant|neutral\s+(?:accountant|auditor)|"
    r"assert(?:ed|ing)\s+(?:a\s+|an\s+)?(?:claim|claims|breach)|"
    r"contested|contesting|"
    r"withheld|holdback\s+claim|escrow\s+claim|clawback|"
    r"alleg(?:ed|es|ing)\s+(?:breach|fraud|misrepresentation)|"
    r"demand\s+letter|settlement\s+of\s+(?:the\s+)?(?:earnout|escrow|working\s+capital|indemnification)"
    r")\b",
    re.IGNORECASE,
)

_MA_SUBTYPE_RULES: tuple[tuple[str, re.Pattern[str], bool], ...] = (
    (
        "earnout_dispute",
        re.compile(r"\b(?:earn[\s-]?out|contingent\s+consideration|milestone\s+payment(?:s)?)\b", re.I),
        True,
    ),
    (
        "working_capital_dispute",
        re.compile(
            r"\b(?:net\s+working\s+capital|working\s+capital\s+adjustment|post[\s-]?closing\s+(?:working\s+capital|purchase\s+price\s+adjustment)|closing\s+working\s+capital)\b",
            re.I,
        ),
        True,
    ),
    (
        "indemnification_or_escrow_claim",
        re.compile(
            r"\b(?:indemnification\s+claim(?:s)?|escrow\s+(?:claim|dispute|holdback|release\s+dispute)|indemnity\s+(?:claim|escrow)|breach\s+of\s+representations\s+and\s+warranties)\b",
            re.I,
        ),
        True,
    ),
    (
        "contested_purchase_agreement",
        re.compile(
            r"\b(?:asset\s+purchase\s+agreement|stock\s+purchase\s+agreement|membership\s+interest\s+purchase\s+agreement|merger\s+agreement|equity\s+purchase\s+agreement)\b",
            re.I,
        ),
        True,
    ),
    (
        "acquisition_goodwill_impairment",
        re.compile(
            r"\b(?:goodwill\s+impairment\s+(?:charge|loss)|impairment\s+of\s+goodwill|goodwill\s+write[\s-]?down|write[\s-]?down\s+of\s+goodwill)\b",
            re.I,
        ),
        False,
    ),
)

_IMPAIRMENT_EVENT_PREDICATE_RE = re.compile(
    r"(?:"
    r"(?:recorded|recognized|incurred|resulted\s+in)\s+(?:a|an)?\s*[^.]{0,80}?(?:goodwill\s+impairment|impairment\s+charge|write[\s-]?down)|"
    r"(?:goodwill\s+impairment\s+(?:charge|loss)|write[\s-]?down\s+of\s+goodwill)\s+of\s+\$\s*\d|"
    r"\$\s*\d[\d,.]*\s*(?:million|billion|thousand)\s+(?:non[\s-]?cash\s+)?goodwill\s+impairment"
    r")",
    re.IGNORECASE,
)

_ACQUISITION_CONTEXT_RE = re.compile(
    r"\b(?:acqui(?:red|sition|sitions)|reporting\s+unit|purchase\s+price|business\s+combination|merger|recent\s+acquisition)\b",
    re.IGNORECASE,
)

# ── Regulatory agencies & compulsory enforcement instruments (Category 3) ──
_REGULATORY_AGENCIES: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("SEC", re.compile(r"(?:\bSecurities\s+and\s+Exchange\s+Commission\b|\bSEC\b(?:\s+staff|\s+Division\s+of\s+Enforcement)?)", re.I)),
    ("DOJ", re.compile(r"(?:\bDepartment\s+of\s+Justice\b|\bDOJ\b|\bU\.?S\.?\s+Attorney(?:'s|\u2019s)?\s+Office\b)", re.I)),
    ("FTC", re.compile(r"(?:\bFederal\s+Trade\s+Commission\b|\bFTC\b)", re.I)),
    ("CFTC", re.compile(r"(?:\bCommodity\s+Futures\s+Trading\s+Commission\b|\bCFTC\b)", re.I)),
)

_REGULATORY_INSTRUMENTS: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("subpoena", re.compile(r"\b(?:grand\s+jury\s+)?subpoenas?\b", re.I)),
    ("civil_investigative_demand", re.compile(r"(?:\bcivil\s+investigative\s+demands?\b|\bCIDs?\b)", re.I)),
    ("wells_notice", re.compile(r"\bWells\s+notices?\b", re.I)),
    ("formal_investigation_or_inquiry", re.compile(r"\b(?:formal\s+order\s+of\s+investigation|enforcement\s+inquiry|investigative\s+demand|formal\s+investigation|informal\s+inquiry|information\s+request)\b", re.I)),
)

_REGULATORY_FACTUAL_RECEIPT_RE = re.compile(
    r"\b(?:"
    r"received\s+(?:a|an|subpoenas?|civil\s+investigative|requests?|inquir|notice)|"
    r"served\s+with|"
    r"issued\s+(?:a|an)?\s*(?:subpoena|civil\s+investigative\s+demand|Wells\s+notice)|"
    r"notified\s+by|"
    r"informed\s+by|"
    r"responding\s+to|"
    r"cooperating\s+with|"
    r"in\s+response\s+to\s+(?:a\s+)?subpoena|"
    r"has\s+subpoenaed|"
    r"requested\s+documents\s+and\s+information"
    r")\b",
    re.IGNORECASE,
)

_RISK_FACTOR_HYPOTHETICAL_RE = re.compile(
    r"\b(?:"
    r"we\s+(?:may|could|might)\s+(?:in\s+the\s+future\s+)?(?:receive|be\s+subject\s+to|face)\s+(?:subpoenas|regulatory\s+inquiries|investigations)|"
    r"if\s+we\s+(?:were\s+to\s+)?receive\s+a\s+subpoena|"
    r"there\s+can\s+be\s+no\s+assurance"
    r")\b",
    re.IGNORECASE,
)


def html_to_paragraphs(raw_html: str) -> list[str]:
    """Convert SEC EDGAR HTML / Inline XBRL document into clean, ordered prose paragraphs."""
    if not raw_html:
        return []
    cleaned = _HIDDEN_BLOCKS_RE.sub(" ", raw_html)
    cleaned = _DISPLAY_NONE_DIV_RE.sub(" ", cleaned)
    cleaned = _BLOCK_TAG_RE.sub("\n", cleaned)
    cleaned = _ANY_TAG_RE.sub(" ", cleaned)
    cleaned = html.unescape(cleaned)
    cleaned = _SPACE_RUN_RE.sub(" ", cleaned)
    cleaned = re.sub(r" *\n *", "\n", cleaned)
    cleaned = _MULTI_NL_RE.sub("\n", cleaned)

    paragraphs: list[str] = []
    for line in cleaned.split("\n"):
        s = line.strip()
        if len(s) < 25:
            continue
        # Skip pure numeric table rows
        alpha_chars = sum(1 for ch in s if ch.isalpha())
        if alpha_chars < 15:
            continue
        paragraphs.append(s)
    return paragraphs


def extract_legal_proceedings_paragraphs(raw_html: str, form_type: str) -> list[str]:
    """Extract Legal Proceedings (10-K Item 3 / 10-Q Part II Item 1) AND Commitments &
    Contingencies footnote paragraphs from a 10-Q or 10-K HTML/iXBRL filing."""
    if not raw_html:
        return []

    collected: list[str] = []

    # 1. Extract explicit Inline XBRL contingency/legal text blocks first (highest structural fidelity)
    for m in _IXBRL_LEGAL_BLOCK_RE.finditer(raw_html):
        collected.extend(html_to_paragraphs(m.group(1)))

    # 2. Extract Item 3 (10-K) / Part II Item 1 (10-Q) + Legal Proceedings / Contingencies sections
    all_paras = html_to_paragraphs(raw_html)
    is_10k = "10-K" in form_type.upper()

    start_re = (
        re.compile(r"^(?:ITEM\s+3\.?\s*[\-–—:]?\s*LEGAL\s+PROCEEDINGS|LEGAL\s+PROCEEDINGS\b)", re.I)
        if is_10k
        else re.compile(r"^(?:ITEM\s+1\.?\s*[\-–—:]?\s*LEGAL\s+PROCEEDINGS|LEGAL\s+PROCEEDINGS\b)", re.I)
    )
    end_re = (
        re.compile(r"^ITEM\s+(?:3A|4)\.?\b", re.I)
        if is_10k
        else re.compile(r"^ITEM\s+(?:1A|2)\.?\s*[\-–—:]?\s*(?:RISK\s+FACTORS|UNREGISTERED\s+SALES)", re.I)
    )
    note_start_re = re.compile(
        r"^(?:NOTE\s+\d+\s*[\-–—.:]\s*)?(?:COMMITMENTS\s+AND\s+CONTINGENCIES|CONTINGENCIES\s+AND\s+LEGAL\s+MATTERS|LEGAL\s+PROCEEDINGS\s+AND\s+CONTINGENCIES|LITIGATION\s+AND\s+CONTINGENCIES)\b",
        re.I,
    )
    note_end_re = re.compile(r"^NOTE\s+\d+\s*[\-–—.:]\s*[A-Z]", re.I)

    in_item = False
    item_budget = 0
    in_note = False
    note_budget = 0

    for p in all_paras:
        # Skip TOC lines with dot leaders
        if "...." in p or ". . . ." in p:
            continue
        if not in_item and start_re.search(p[:120]):
            in_item = True
            item_budget = 45
            collected.append(p)
            continue
        if in_item:
            if end_re.search(p[:120]) or item_budget <= 0:
                in_item = False
            else:
                collected.append(p)
                item_budget -= 1

        if not in_note and note_start_re.search(p[:140]):
            in_note = True
            note_budget = 60
            collected.append(p)
            continue
        if in_note:
            if note_budget < 58 and note_end_re.search(p[:120]):
                in_note = False
            elif note_budget <= 0:
                in_note = False
            else:
                collected.append(p)
                note_budget -= 1

    # 3. Also capture any paragraph in the filing that explicitly states receipt of a subpoena/CID/Wells notice
    #    (guards against non-standard footnote titles like "Note 14. Other Matters")
    for p in all_paras:
        if _RISK_FACTOR_HYPOTHETICAL_RE.search(p):
            continue
        if _REGULATORY_FACTUAL_RECEIPT_RE.search(p) and any(rx.search(p) for _, rx in _REGULATORY_AGENCIES):
            collected.append(p)

    # Deduplicate while preserving order
    seen: set[str] = set()
    out: list[str] = []
    for p in collected:
        fp = _norm_fingerprint(p)
        if fp not in seen:
            seen.add(fp)
            out.append(p)
    return out


def _norm_fingerprint(text: str) -> str:
    """Normalized text fingerprint ignoring dates/numbers drift for paragraph-level deduplication."""
    low = re.sub(r"[^a-z0-9 ]+", " ", text.lower())
    low = re.sub(r"\s+", " ", low).strip()
    return hashlib.sha1(low[:320].encode("utf-8")).hexdigest()[:16]


def _truncate_excerpt(text: str, max_chars: int = 580) -> str:
    s = re.sub(r"\s+", " ", text).strip()
    if len(s) <= max_chars:
        return s
    return s[: max_chars - 3].rstrip() + "..."


def has_affirmative_disagreement(text: str) -> bool:
    """Return True ONLY when affirmative disagreement/investigation language remains after
    removing negated SEC boilerplate ('not the result of any disagreement')."""
    scrubbed = _NEGATED_DISAGREEMENT_RE.sub(" ", text)
    return bool(_AFFIRMATIVE_DISAGREEMENT_RE.search(scrubbed))


def extract_ma_friction_signals(raw_html: str, form_type: str, items_reported: list[str] | None = None) -> list[dict[str, Any]]:
    """Extract Post-M&A Earnout, Escrow, Working Capital, Indemnification & Acquisition
    Goodwill Write-Down disclosures from 8-K, 10-Q, and 10-K prose."""
    paragraphs = html_to_paragraphs(raw_html)
    items_set = set(items_reported or [])
    matches_by_subtype: dict[str, dict[str, Any]] = {}

    for idx, para in enumerate(paragraphs):
        if len(para) > 3500:
            continue
        if _ACCOUNTING_BOILERPLATE_EXCLUDE_RE.search(para):
            continue
        if _CONTRACT_TEMPLATE_EXCLUDE_RE.search(para):
            continue

        # Build a 2-paragraph local window for context while keeping exact trigger paragraph
        window = para
        if idx + 1 < len(paragraphs) and len(para) < 280 and not _ACCOUNTING_BOILERPLATE_EXCLUDE_RE.search(paragraphs[idx + 1]):
            window = para + " " + paragraphs[idx + 1]
        window_clean = re.sub(r"Private\s+Securities\s+Litigation\s+Reform\s+Act", "PSLRA", window, flags=re.I)

        matched_specific_on_para = False
        for subtype, topic_re, needs_dispute_pred in _MA_SUBTYPE_RULES:
            if subtype in matches_by_subtype:
                continue
            if subtype == "contested_purchase_agreement" and matched_specific_on_para:
                continue
            if not topic_re.search(para):
                continue

            if needs_dispute_pred:
                if not _ACTIVE_DISPUTE_PREDICATE_RE.search(window_clean):
                    continue
            else:
                # Acquisition goodwill impairment: require actual recognized charge/loss OR 8-K Item 2.06
                has_charge = bool(_IMPAIRMENT_EVENT_PREDICATE_RE.search(window_clean)) or ("2.06" in items_set)
                has_acq_ctx = bool(_ACQUISITION_CONTEXT_RE.search(window_clean))
                if not (has_charge and has_acq_ctx):
                    continue
                if _ACCOUNTING_BOILERPLATE_EXCLUDE_RE.search(window_clean):
                    continue

            matches_by_subtype[subtype] = {
                "friction_subtype": subtype,
                "exact_trigger_excerpt": _truncate_excerpt(para, 600),
                "has_active_litigation_or_arbitration": bool(
                    re.search(r"\b(?:arbitration|litigation|lawsuit|complaint|court|counterclaim|sued)\b", window_clean, re.I)
                ),
                "dollar_amount_mentioned": _extract_first_dollar(window_clean),
            }
            if subtype in ("earnout_dispute", "working_capital_dispute", "indemnification_or_escrow_claim"):
                matched_specific_on_para = True

    return list(matches_by_subtype.values())


def extract_8k_governance_event(
    raw_html: str,
    items_reported: list[str],
) -> dict[str, Any] | None:
    """Parse an 8-K / 8-K/A filing covering Items 4.01, 4.02, or 5.02 into structured
    executive-departure & governance red-flag attributes."""
    paragraphs = html_to_paragraphs(raw_html)
    if not paragraphs:
        return None
    full_text = "\n".join(paragraphs)

    items_set = {it.strip() for it in items_reported if it and it.strip()}
    # Supplement item codes from explicit body headings if EFTS/submissions omitted an item
    for code in ("4.01", "4.02", "5.02", "2.06"):
        if re.search(rf"\bItem\s+{re.escape(code)}\b", full_text, re.I):
            items_set.add(code)

    has_401 = "4.01" in items_set
    has_402 = "4.02" in items_set
    has_502 = "5.02" in items_set
    if not (has_401 or has_402 or has_502):
        return None

    # Identify departing C-suite / GC roles in paragraphs containing a departure verb
    departed_roles: list[str] = []
    trigger_para: str | None = None
    is_abrupt = False

    for para in paragraphs:
        if _DEPARTURE_VERB_RE.search(para):
            matched_here = [role for role, rx in _EXEC_ROLE_PATTERNS if rx.search(para)]
            if matched_here:
                for r in matched_here:
                    if r not in departed_roles:
                        departed_roles.append(r)
                if trigger_para is None:
                    trigger_para = para
                if _ABRUPT_CUE_RE.search(para):
                    is_abrupt = True

    # If this is ONLY an Item 5.02 filing with zero target executive departure (e.g. director appointment
    # or incentive plan amendment) and no 4.01/4.02/disagreement, skip it to keep signal precision high.
    affirmative_disagreement = has_affirmative_disagreement(full_text)
    has_non_reliance = has_402 or bool(
        re.search(r"\b(?:should\s+no\s+longer\s+be\s+relied\s+upon|non[\s-]?reliance\s+on\s+previously\s+issued)\b", full_text, re.I)
    )
    has_material_weakness = bool(re.search(r"\bmaterial\s+weakness(?:es)?\b", full_text, re.I))

    if not departed_roles and not has_401 and not has_402 and not affirmative_disagreement:
        return None

    # Choose best trigger excerpt
    if trigger_para is None:
        for para in paragraphs:
            if has_402 and re.search(r"\b(?:relied\s+upon|restat(?:e|ement)|Item\s+4\.02)\b", para, re.I):
                trigger_para = para
                break
            if has_401 and re.search(r"\b(?:independent\s+registered\s+public\s+accounting|dismissed|resigned|auditor|Item\s+4\.01)\b", para, re.I):
                trigger_para = para
                break
            if affirmative_disagreement and has_affirmative_disagreement(para):
                trigger_para = para
                break
    if trigger_para is None:
        trigger_para = paragraphs[0]

    return {
        "items_reported": ",".join(sorted(items_set)),
        "has_item_4_01": has_401,
        "has_item_4_02": has_402,
        "has_item_5_02": has_502,
        "departed_roles": ",".join(departed_roles) if departed_roles else None,
        "has_target_exec_exit": bool(departed_roles),
        "is_abrupt_departure": is_abrupt,
        "has_affirmative_disagreement": affirmative_disagreement,
        "has_non_reliance": has_non_reliance,
        "has_material_weakness": has_material_weakness,
        "exact_trigger_excerpt": _truncate_excerpt(trigger_para, 600),
    }


def scan_regulatory_mentions(legal_paragraphs: list[str]) -> list[dict[str, Any]]:
    """Scan extracted Legal Proceedings & Contingencies paragraphs for factual SEC, DOJ,
    FTC, or CFTC subpoenas, CIDs, Wells notices, or formal inquiries."""
    mentions: list[dict[str, Any]] = []
    for para in legal_paragraphs:
        if _RISK_FACTOR_HYPOTHETICAL_RE.search(para):
            continue
        # Exclude ETF/trust disclosures describing third-party prime broker or custodian enforcement
        if re.search(r"\b(?:Prime\s+Broker|Custodian)\s+(?:and\s+[A-Z][A-Za-z0-9 .,()]+\s+)?received\s+a\b", para, re.I):
            continue
        if not re.search(r"\b(?:Company|Registrant|we|us|our|subsidiar(?:y|ies)|division)\b", para, re.I):
            continue
        agencies = [code for code, rx in _REGULATORY_AGENCIES if rx.search(para)]
        if not agencies:
            continue
        instruments = [iname for iname, rx in _REGULATORY_INSTRUMENTS if rx.search(para)]
        if not instruments:
            continue
        # Require factual receipt/pendency language unless it's an unambiguous Wells notice or CID
        has_receipt = bool(_REGULATORY_FACTUAL_RECEIPT_RE.search(para))
        if not has_receipt and "wells_notice" not in instruments and "civil_investigative_demand" not in instruments:
            continue
        mentions.append(
            {
                "agencies": sorted(set(agencies)),
                "instruments": sorted(set(instruments)),
                "paragraph": para,
                "fingerprint": _norm_fingerprint(para),
            }
        )
    return mentions


def diff_regulatory_disclosures(
    current_paragraphs: list[str],
    prior_paragraphs_list: list[list[str]],
) -> dict[str, Any] | None:
    """Compare period t's Legal Proceedings / Contingencies regulatory mentions against
    prior periodic report(s) (t-1, t-2) for the same CIK to isolate true first-time disclosures."""
    curr_mentions = scan_regulatory_mentions(current_paragraphs)
    if not curr_mentions:
        return None

    prior_pairs: set[tuple[str, str]] = set()
    prior_fps: set[str] = set()
    prior_agencies: set[str] = set()

    for p_paras in prior_paragraphs_list:
        for pm in scan_regulatory_mentions(p_paras):
            prior_fps.add(pm["fingerprint"])
            for ag in pm["agencies"]:
                prior_agencies.add(ag)
                for inst in pm["instruments"]:
                    prior_pairs.add((ag, inst))
        # Also check raw agency + subpoena/CID tokens in all prior legal paragraphs so subtle rewordings
        # of an already-disclosed SEC subpoena do NOT falsely trigger as "first-time"!
        joined_prior = " ".join(p_paras)
        for ag, ag_rx in _REGULATORY_AGENCIES:
            if ag_rx.search(joined_prior):
                prior_agencies.add(ag)
                for inst, inst_rx in _REGULATORY_INSTRUMENTS:
                    if inst_rx.search(joined_prior):
                        prior_pairs.add((ag, inst))

    all_curr_agencies = sorted({ag for m in curr_mentions for ag in m["agencies"]})
    all_curr_instruments = sorted({inst for m in curr_mentions for inst in m["instruments"]})

    new_mentions: list[dict[str, Any]] = []
    new_pairs: set[tuple[str, str]] = set()
    for m in curr_mentions:
        m_pairs = {(ag, inst) for ag in m["agencies"] for inst in m["instruments"]}
        unseen_pairs = m_pairs - prior_pairs
        if unseen_pairs and m["fingerprint"] not in prior_fps:
            new_mentions.append(m)
            new_pairs.update(unseen_pairs)

    has_prior_baseline = len(prior_paragraphs_list) > 0
    is_first_time = bool(new_mentions) and has_prior_baseline

    best = new_mentions[0] if new_mentions else curr_mentions[0]
    new_agencies = sorted({ag for ag, _ in new_pairs})
    new_instruments = sorted({inst for _, inst in new_pairs})

    return {
        "agencies_mentioned": ",".join(all_curr_agencies),
        "instruments_mentioned": ",".join(all_curr_instruments),
        "newly_disclosed_agencies": ",".join(new_agencies) if new_agencies else None,
        "newly_disclosed_instruments": ",".join(new_instruments) if new_instruments else None,
        "prior_agencies_mentioned": ",".join(sorted(prior_agencies)) if prior_agencies else None,
        "has_prior_period_baseline": has_prior_baseline,
        "is_first_time_regulatory_disclosure": is_first_time,
        "exact_trigger_excerpt": _truncate_excerpt(best["paragraph"], 600),
    }


def _extract_first_dollar(text: str) -> str | None:
    m = re.search(r"\$\s*\d[\d,.]*(?:\s*(?:million|billion|thousand))?", text, re.I)
    return m.group(0).strip() if m else None
