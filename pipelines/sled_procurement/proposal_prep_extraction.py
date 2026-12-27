"""RFP PDF, DOCX, ZIP & Pricing-Sheet Structured Extraction (Bid-Desk Proposal Prep).

Harvests and parses downloadable open-solicitation RFP/IFB PDFs, Word (`.docx`) solicitation
packets, multi-document `.zip` bid bundles (e.g., Indiana IDOA), Excel/CSV pricing worksheets
(`.xlsx`/`.csv`), Periscope BuySpeed `_csrf` attachments (`bidDetail.sda`), and high-priority
portal detail packets across all 9 commodity verticals.

Publishes two brand-neutral R2 Lance v2.1 datasets under `s3://data-sink/active/`:
  9.  `sled_bid_packet_extractions` (1 row per extracted `doc_uid`: bonding, insurance limits,
      prevailing wage, clearances, mandatory certifications, Q&A deadlines, submission rules,
      evaluation rubric weights, contract term, pricing structure & scope excerpt)
  10. `sled_bid_pricing_lines`      (1 row per priceable worksheet / bid-schedule line item across
      Excel cost proposals, DOCX rate cards, CSV schedules, and tabular PDF bid forms)
"""

from __future__ import annotations

import concurrent.futures
import csv
import io
import json
import os
import re
import shutil
import tempfile
import threading
import xml.etree.ElementTree as ET
import zipfile
from collections import defaultdict
from typing import Any
from urllib.parse import urljoin, urlparse

import requests

from pipelines._lib.rate_governor import BROWSER_UA, RateGovernor
from pipelines._shared.public_ingest_common import (
    publish_duckdb_query_to_lance,
    r2_storage_options,
    utc_watermark,
)
from pipelines.sled_procurement.dot_takeoffs_and_bidders import extract_pdf_layout_lines
from pipelines.sled_procurement.http_client import governed_call
from pipelines.sled_procurement.normalize import strip_html
from pipelines.sled_procurement.schemas import (
    DOCS_URI,
    OPPORTUNITY_INTEL_URI,
    PACKET_EXTRACTIONS_BITMAP_COLS,
    PACKET_EXTRACTIONS_BTREE_COLS,
    PACKET_EXTRACTIONS_URI,
    PRICING_LINES_BITMAP_COLS,
    PRICING_LINES_BTREE_COLS,
    PRICING_LINES_URI,
    SOLICITATIONS_URI,
    typed_bid_packet_extractions_sql,
    typed_bid_pricing_lines_sql,
)

MAX_DOWNLOAD_BYTES = 24 * 1024 * 1024  # 24 MiB hard cap per attachment stream
MAX_PRICING_LINES_PER_DOC = 450

_SKIP_HOST_SUBSTRINGS = (
    "docusign.net",
    "govdeals.com",
    "youtube.com",
    "youtu.be",
    "vimeo.com",
    "facebook.com",
    "linkedin.com",
    "maps.google.com",
)

_BOT_CHALLENGE_MARKERS = (
    "cf-turnstile",
    "challenge-platform",
    "just a moment...",
    "verify you are human",
    "g-recaptcha",
    "hcaptcha.com",
    "validate.perfdrive.com",
    "anubis",
)

PACKET_EXTRACTION_COLS: tuple[str, ...] = (
    "extraction_uid",
    "doc_uid",
    "solicitation_uid",
    "source_uid",
    "adapter_family",
    "state",
    "broad_sector",
    "capture_priority_tier",
    "doc_role",
    "detected_format",
    "doc_title",
    "doc_url",
    "inner_files_csv",
    "byte_size",
    "page_or_sheet_count",
    "extracted_char_count",
    "bid_bond_required",
    "bid_bond_pct_or_amount",
    "performance_bond_required",
    "payment_bond_required",
    "insurance_required",
    "general_liability_min_usd",
    "auto_liability_min_usd",
    "professional_eo_or_cyber_min_usd",
    "workers_comp_required",
    "prevailing_wage_or_davis_bacon",
    "background_check_or_security_clearance",
    "mandatory_certifications_csv",
    "dbe_mwbe_goal_pct",
    "qa_deadline_text",
    "submission_method",
    "submission_portal_or_email",
    "evaluation_type",
    "evaluation_criteria_summary",
    "contract_term_text",
    "pricing_structure_type",
    "extracted_pricing_lines_count",
    "scope_of_work_excerpt",
    "compliance_summary_excerpt",
    "ingested_at",
)

PRICING_LINE_COLS: tuple[str, ...] = (
    "line_uid",
    "doc_uid",
    "solicitation_uid",
    "source_uid",
    "state",
    "broad_sector",
    "capture_priority_tier",
    "source_file_name",
    "sheet_or_section_name",
    "line_number",
    "item_or_clin_code",
    "line_description",
    "quantity",
    "unit_of_measure",
    "benchmark_or_ceiling_unit_price",
    "extended_or_budget_amount",
    "option_or_period_label",
    "is_bidder_fill_blank",
    "ingested_at",
)

# ---------------------------------------------------------------------------
# Compiled Compliance, Bonding, Insurance, Submission & Rubric Patterns
# ---------------------------------------------------------------------------
_EMAIL_RE = re.compile(r"\b([A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,10})\b")
_NEG_BID_BOND_RE = re.compile(
    r"\b(?:no\s+bid\s+(?:bond|security|deposit)|bid\s+(?:bond|security)\s+(?:is\s+)?not\s+required|"
    r"bid\s+bond\s*:\s*(?:none|n/?a|no|waived)|waive[sd]?\s+the\s+bid\s+bond)\b",
    re.I,
)
_BID_BOND_RE = re.compile(
    r"\b(bid\s+bond|bid\s+security|bid\s+guarant(?:ee|y)|proposal\s+guarant(?:ee|y)|bid\s+deposit)\b",
    re.I,
)
_BID_BOND_AMT_RE = re.compile(
    r"(?:bid\s+(?:bond|security|guarant(?:ee|y)|deposit)|proposal\s+guarant(?:ee|y))"
    r"[^.;\n]{0,110}?(\d{1,2}(?:\.\d+)?\s*%|\$\s*[\d,]+(?:\.\d{2})?)",
    re.I,
)
_NEG_PERF_BOND_RE = re.compile(
    r"\b(?:no\s+performance\s+bond|performance\s+bond\s+(?:is\s+)?not\s+required|"
    r"performance\s+bond\s*:\s*(?:none|n/?a|no|waived))\b",
    re.I,
)
_PERF_BOND_RE = re.compile(r"\bperformance\s+bond\b", re.I)
_NEG_PAY_BOND_RE = re.compile(
    r"\b(?:no\s+payment\s+bond|payment\s+bond\s+(?:is\s+)?not\s+required|"
    r"payment\s+bond\s*:\s*(?:none|n/?a|no|waived))\b",
    re.I,
)
_PAY_BOND_RE = re.compile(r"\b(?:payment\s+bond|labor\s+and\s+material(?:s)?\s+bond)\b", re.I)

_DOLLAR_LIMIT_RE = re.compile(
    r"\$\s*([\d,]+(?:\.\d+)?)\s*(million|\bM\b)?",
    re.I,
)
_CGL_LABEL_RE = re.compile(
    r"(?:commercial\s+general\s+liability|comprehensive\s+general\s+liability|\bCGL\b|general\s+liability\s+insurance)",
    re.I,
)
_AUTO_LABEL_RE = re.compile(
    r"(?:automobile\s+liability|auto\s+liability|business\s+auto|commercial\s+auto)",
    re.I,
)
_PROF_CYBER_LABEL_RE = re.compile(
    r"(?:professional\s+liability|errors\s*(?:&|and)\s*omissions|\bE\s*&\s*O\b|cyber\s+liability|"
    r"network\s+security|technology\s+errors|medical\s+malpractice)",
    re.I,
)
_WORKERS_COMP_RE = re.compile(
    r"\b(?:workers'?\s*compensation|worker's\s*compensation|workmen's\s*compensation)\b",
    re.I,
)
_INSURANCE_ANY_RE = re.compile(
    r"\b(?:certificate\s+of\s+insurance|additional\s+insured|commercial\s+general\s+liability|"
    r"professional\s+liability|insurance\s+requirements)\b",
    re.I,
)

_PREVAILING_WAGE_RE = re.compile(
    r"\b(?:prevailing\s+wage|davis[-\s]bacon|service\s+contract\s+act|certified\s+payroll|"
    r"public\s+works\s+contractor\s+registration)\b",
    re.I,
)
_CLEARANCE_RE = re.compile(
    r"\b(?:background\s+check|criminal\s+history|fingerprint(?:ing)?|live\s+scan|\bcjis\b|"
    r"security\s+clearance|drug[-\s]free\s+workplace)\b",
    re.I,
)

_CERT_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("SOC2", re.compile(r"\bsoc\s*(?:2|ii)\b", re.I)),
    ("HIPAA_BAA", re.compile(r"\b(?:hipaa|business\s+associate\s+agreement)\b", re.I)),
    ("ISO_27001", re.compile(r"\biso\s*(?:/iec\s*)?27001\b", re.I)),
    ("ISO_9001", re.compile(r"\biso\s*9001\b", re.I)),
    ("FEDRAMP_OR_STATERAMP", re.compile(r"\b(?:fedramp|stateramp|tx-ramp|govramp)\b", re.I)),
    ("CJIS", re.compile(r"\bcjis\b", re.I)),
    ("PCI_DSS", re.compile(r"\bpci[-\s]*dss\b", re.I)),
    ("WCAG_SECTION_508", re.compile(r"\b(?:wcag|section\s+508|\bvpat\b)\b", re.I)),
    (
        "PE_OR_ARCHITECT_LICENSE",
        re.compile(r"\b(?:professional\s+engineer|licensed\s+engineer|registered\s+architect|P\.E\.\s+licens)\b", re.I),
    ),
    (
        "STATE_CONTRACTOR_LICENSE",
        re.compile(r"\b(?:contractor'?s?\s+state\s+license|contractor'?s?\s+license|licensed\s+contractor)\b", re.I),
    ),
    ("OSHA_10_30", re.compile(r"\bosha\s*(?:10|30)[-\s]*hour\b", re.I)),
    ("E_VERIFY", re.compile(r"\be-verify\b", re.I)),
    (
        "DBE_MBE_WBE",
        re.compile(
            r"\b(?:dbe|mbe|wbe|mwbe|hub\s+subcontracting|disadvantaged\s+business\s+enterprise|"
            r"minority\s+business\s+enterprise|women['s]?\s+business\s+enterprise)\b",
            re.I,
        ),
    ),
    (
        "SDVOSB_VOSB",
        re.compile(r"\b(?:sdvosb|vosb|ivosb|dvbe|service[-\s]disabled\s+veteran)\b", re.I),
    ),
    ("SAM_NON_DEBARMENT", re.compile(r"\b(?:sam\.gov|debarment\s+and\s+suspension|unique\s+entity\s+id)\b", re.I)),
)

_DBE_GOAL_RE = re.compile(
    r"\b(?:DBE|MBE|WBE|MWBE|IVOSB|DVBE|SDVOSB|HUB)\b[^.\n]{0,70}?"
    r"(?:goal|target|participation|commitment)[^.\n]{0,40}?(\d{1,2}(?:\.\d+)?)\s*%",
    re.I,
)
_DBE_GOAL_ALT_RE = re.compile(
    r"(\d{1,2}(?:\.\d+)?)\s*%\s*(?:DBE|MBE|WBE|MWBE|IVOSB|DVBE|SDVOSB|HUB)\s*(?:goal|participation|target)?",
    re.I,
)

_QA_DEADLINE_RE = re.compile(
    r"((?:written\s+)?(?:questions?|inquiries|clarifications?)\s+"
    r"(?:due|deadline|must\s+be\s+(?:submitted|received)|cutoff|submittal)[^.\n]{3,160})",
    re.I,
)
_PORTAL_NAMES_RE = re.compile(
    r"\b(Bonfire|BidNet(?:\s+Direct)?|PlanetBids|OpenGov|ProcureNow|JAGGAER|SciQuest|IonWave|"
    r"Public\s+Purchase|BidBuy|NJSTART|COMMBUYS|NevadaEPro|OregonBuys|eVA|Cal\s*eProcure|"
    r"Bid\s+Express|BidX|Periscope\s+S2G|DemandStar)\b",
    re.I,
)
_EMAIL_SUBMIT_RE = re.compile(
    r"(?:submit(?:ted)?\s+(?:electronically\s+)?(?:via|by)\s+e-?mail|e-?mail\s+(?:your\s+)?(?:proposals?|bids?|quotes?|responses?)\s+to)",
    re.I,
)
_SEALED_PHYSICAL_RE = re.compile(
    r"\b(?:sealed\s+bid|sealed\s+proposal|sealed\s+envelope|hand[-\s]deliver(?:ed)?|hard\s+cop(?:y|ies)\s+must\s+be\s+delivered)\b",
    re.I,
)
_PORTAL_SUBMIT_RE = re.compile(
    r"\b(?:submit(?:ted)?\s+electronically|electronic\s+submission\s+only|upload(?:ed)?\s+(?:via|through)\s+(?:the\s+)?portal)\b",
    re.I,
)

_EVAL_WEIGHT_LINE_RE = re.compile(
    r"(?:^\s*(?:\d+(?:\.\d+)*[.)]?\s+|[A-Z][.)]\s+)?)?"
    r"([A-Z][A-Za-z0-9/&,\-() ]{3,68}?)"
    r"(?:\s*[:\-–]+\s*|\s{2,}|\s+\()"
    r"(\d{1,3}(?:\.\d+)?)\s*(?:available\s+|max(?:imum)?\s+)?(%|points?|pts)\b"
)
_TERM_EXTRACT_RE = re.compile(
    r"\b((?:initial\s+)?(?:one|two|three|four|five|\d+)\s*(?:\(\d+\))?\s*[-\s]?"
    r"(?:year|month|calendar\s+day|working\s+day)s?\s+"
    r"(?:contract\s+)?(?:term|period|agreement|duration|completion)(?:\s+with\s+[^.;\n]{4,80}?(?:renewal|option|extension)s?)?)",
    re.I,
)
_SCOPE_ANCHOR_RE = re.compile(
    r"\b(scope\s+of\s+work|scope\s+of\s+services|statement\s+of\s+work|project\s+description|"
    r"summary\s+of\s+work|technical\s+specifications|purpose\s+and\s+background|overview\s+of\s+services)\b",
    re.I,
)

# PDF tabular bid-schedule pattern: `<line_no>  <code?>  <description>  <qty>  <uom>  <$unit_price?>`
_PDF_SCHEDULE_LINE_RE = re.compile(
    r"^(?:item\s*)?([0-9]{1,4}(?:\.[0-9A-Za-z]{1,3})?|[A-Z]\.[0-9]{1,3})\s{2,}"
    r"(?:([A-Z0-9][A-Z0-9.\-/]{2,16})\s{2,})?"
    r"([A-Za-z][A-Za-z0-9 ,./&()'\-]{4,140}?)\s{2,}"
    r"([\d,]+(?:\.\d+)?)\s+"
    r"(EA|EACH|LS|LUMP\s*SUM|HR|HRS|HOUR|HOURS|DAY|DAYS|MO|MON|MONTH|MONTHS|YR|YEAR|LF|SF|SY|CY|TON|TONS|GAL|LB|LBS|FT|LOT|UNIT|UNITS)"
    r"(?:\s+\$?\s*([\d,]+(?:\.\d{2,4})?))?"
    r"(?:\s+\$?\s*([\d,]+(?:\.\d{2})?))?$",
    re.I,
)

_SUBTOTAL_SKIP_RE = re.compile(
    r"^(?:sub\s*-?\s*total|total\b|grand\s+total|base\s+bid\s+total|component\s+\d+\s+total|"
    r"year\s+\d+\s+total|instructions?\b|respondent\s+name\b|vendor\s+name\b|company\s+name\b|"
    r"signature\b|authorized\s+signature|page\s+\d+\s+of\s+\d+|example\b|note\s*:)",
    re.I,
)


def _clean_ws(s: str | None, max_len: int | None = None) -> str:
    if not s:
        return ""
    out = re.sub(r"\s+", " ", s.replace("\x00", " ")).strip()
    if max_len is not None:
        return out[:max_len]
    return out


def _parse_float(val: Any) -> float | None:
    if val is None:
        return None
    if isinstance(val, (int, float)):
        f = float(val)
        return f if f == f else None
    s = str(val).strip()
    if not s:
        return None
    s = s.replace("$", "").replace(",", "").strip()
    if s.startswith("(") and s.endswith(")"):
        s = "-" + s[1:-1]
    try:
        return float(s)
    except ValueError:
        return None


def _is_bot_challenge_html(html_text: str) -> bool:
    sample = html_text[:12000].lower()
    return any(m in sample for m in _BOT_CHALLENGE_MARKERS)


# ---------------------------------------------------------------------------
# Multi-Format Binary Readers (XLSX, CSV, DOCX, PDF, HTML, ZIP)
# ---------------------------------------------------------------------------
def _excel_col_index(cell_ref: str) -> int:
    """Convert an OpenXML cell reference like `B16` or `AA4` to 0-based column index."""
    col = 0
    for ch in cell_ref:
        if "A" <= ch <= "Z":
            col = col * 26 + (ord(ch) - ord("A") + 1)
        elif "a" <= ch <= "z":
            col = col * 26 + (ord(ch) - ord("a") + 1)
        else:
            break
    return max(0, col - 1)


def read_xlsx_sheets(xlsx_bytes: bytes) -> list[tuple[str, list[list[str]]]]:
    """Read `(sheet_name, rows_of_strings)` from an `.xlsx` byte buffer.

    Prefers `openpyxl` (installed in Modal) and falls back cleanly to cell-coordinate-aware
    OpenXML (`zipfile` + `xml.etree.ElementTree`) so local `.venv` verification runs identically.
    """
    try:
        import openpyxl

        wb = openpyxl.load_workbook(io.BytesIO(xlsx_bytes), read_only=True, data_only=True)
        sheets_out: list[tuple[str, list[list[str]]]] = []
        for sname in wb.sheetnames[:12]:
            ws = wb[sname]
            rows: list[list[str]] = []
            for r_idx, row in enumerate(ws.iter_rows(values_only=True)):
                if r_idx >= 1200:
                    break
                vals = ["" if c is None else _clean_ws(str(c), 400) for c in row[:24]]
                if any(vals):
                    rows.append(vals)
            if rows:
                sheets_out.append((sname, rows))
        wb.close()
        return sheets_out
    except ImportError:
        pass
    except Exception:  # noqa: BLE001
        return []

    # Stdlib OpenXML fallback with exact cell-column positioning (`r="B16"`)
    try:
        ns = {"m": "http://schemas.openxmlformats.org/spreadsheetml/2006/main"}
        with zipfile.ZipFile(io.BytesIO(xlsx_bytes)) as zf:
            names = set(zf.namelist())
            if "xl/workbook.xml" not in names:
                return []
            shared: list[str] = []
            if "xl/sharedStrings.xml" in names:
                sroot = ET.fromstring(zf.read("xl/sharedStrings.xml"))
                for si in sroot.findall("m:si", ns):
                    shared.append("".join(t.text or "" for t in si.findall(".//m:t", ns)))

            rels: dict[str, str] = {}
            if "xl/_rels/workbook.xml.rels" in names:
                rroot = ET.fromstring(zf.read("xl/_rels/workbook.xml.rels"))
                for rel in rroot:
                    rels[rel.attrib.get("Id", "")] = rel.attrib.get("Target", "")

            wb_root = ET.fromstring(zf.read("xl/workbook.xml"))
            out: list[tuple[str, list[list[str]]]] = []
            rel_attr = "{http://schemas.openxmlformats.org/officeDocument/2006/relationships}id"
            for idx, sh in enumerate(wb_root.findall(".//m:sheet", ns)[:12], 1):
                sname = sh.attrib.get("name", f"Sheet{idx}")
                rid = sh.attrib.get(rel_attr, "")
                tgt = rels.get(rid, f"worksheets/sheet{idx}.xml").lstrip("/")
                if not tgt.startswith("xl/"):
                    tgt = f"xl/{tgt}"
                if tgt not in names:
                    continue
                sh_root = ET.fromstring(zf.read(tgt))
                rows: list[list[str]] = []
                for r_idx, row_el in enumerate(sh_root.findall(".//m:sheetData/m:row", ns)):
                    if r_idx >= 1200:
                        break
                    row_cells: dict[int, str] = {}
                    max_c = -1
                    for seq_c, c_el in enumerate(row_el.findall("m:c", ns)):
                        cref = c_el.attrib.get("r", "")
                        c_idx = _excel_col_index(cref) if cref else seq_c
                        if c_idx >= 24:
                            continue
                        ctype = c_el.attrib.get("t", "")
                        v_el = c_el.find("m:v", ns)
                        is_el = c_el.find("m:is", ns)
                        val = ""
                        if ctype == "s" and v_el is not None and v_el.text is not None:
                            try:
                                si_i = int(v_el.text)
                                val = shared[si_i] if 0 <= si_i < len(shared) else ""
                            except ValueError:
                                val = ""
                        elif ctype == "inlineStr" and is_el is not None:
                            val = "".join(t.text or "" for t in is_el.findall(".//m:t", ns))
                        elif v_el is not None and v_el.text is not None:
                            val = v_el.text
                        val = _clean_ws(val, 400)
                        if val:
                            row_cells[c_idx] = val
                            max_c = max(max_c, c_idx)
                    if max_c >= 0:
                        rows.append([row_cells.get(ci, "") for ci in range(max_c + 1)])
                if rows:
                    out.append((sname, rows))
            return out
    except Exception:  # noqa: BLE001
        return []


def read_docx_text_and_tables(docx_bytes: bytes) -> tuple[str, int, list[tuple[str, list[list[str]]]]]:
    """Extract paragraph text and `<w:tbl>` tables from a `.docx` OpenXML archive using stdlib."""
    try:
        ns = {"w": "http://schemas.openxmlformats.org/wordprocessingml/2006/main"}
        with zipfile.ZipFile(io.BytesIO(docx_bytes)) as zf:
            if "word/document.xml" not in zf.namelist():
                return "", 0, []
            xml_bytes = zf.read("word/document.xml")
        root = ET.fromstring(xml_bytes)
        paragraphs: list[str] = []
        for p in root.findall(".//w:p", ns):
            ptxt = _clean_ws("".join(t.text or "" for t in p.findall(".//w:t", ns)))
            if ptxt:
                paragraphs.append(ptxt)

        tables_out: list[tuple[str, list[list[str]]]] = []
        for t_idx, tbl in enumerate(root.findall(".//w:tbl", ns)[:25], 1):
            t_rows: list[list[str]] = []
            for tr in tbl.findall("./w:tr", ns)[:600]:
                cells: list[str] = []
                for tc in tr.findall("./w:tc", ns)[:20]:
                    ctxt = _clean_ws(" ".join("".join(t.text or "" for t in p.findall(".//w:t", ns)) for p in tc.findall(".//w:p", ns)), 400)
                    cells.append(ctxt)
                if any(cells):
                    t_rows.append(cells)
            if len(t_rows) >= 2:
                tables_out.append((f"DOCX Table {t_idx}", t_rows))

        full_text = "\n".join(paragraphs)
        est_pages = max(1, len(full_text) // 2800) if full_text else 0
        return full_text, est_pages, tables_out
    except Exception:  # noqa: BLE001
        return "", 0, []


def read_csv_grid(csv_bytes: bytes, title: str) -> list[tuple[str, list[list[str]]]]:
    try:
        txt = csv_bytes.decode("utf-8-sig", errors="replace")
        if "<html" in txt[:500].lower() or "<!doctype" in txt[:500].lower():
            return []
        rdr = csv.reader(io.StringIO(txt))
        rows: list[list[str]] = []
        for idx, r in enumerate(rdr):
            if idx >= 1200:
                break
            vals = [_clean_ws(c, 400) for c in r[:24]]
            if any(vals):
                rows.append(vals)
        return [(title[:80] or "CSV Schedule", rows)] if len(rows) >= 2 else []
    except Exception:  # noqa: BLE001
        return []


def read_html_text_and_tables(html_text: str) -> tuple[str, list[tuple[str, list[list[str]]]]]:
    plain = strip_html(html_text, max_len=90_000) or ""
    tables: list[tuple[str, list[list[str]]]] = []
    for t_idx, raw_tbl in enumerate(re.findall(r"<table[^>]*>(.*?)</table>", html_text[:250_000], re.S | re.I)[:20], 1):
        rows: list[list[str]] = []
        for raw_tr in re.findall(r"<tr[^>]*>(.*?)</tr>", raw_tbl, re.S | re.I)[:300]:
            cells = [
                _clean_ws(strip_html(c, max_len=400) or "", 400)
                for c in re.findall(r"<t[hd][^>]*>(.*?)</t[hd]>", raw_tr, re.S | re.I)[:18]
            ]
            if any(cells):
                rows.append(cells)
        if len(rows) >= 2:
            tables.append((f"Portal Table {t_idx}", rows))
    return plain, tables


# ---------------------------------------------------------------------------
# Tabular Pricing Worksheet & Bid-Schedule Line Extractor
# ---------------------------------------------------------------------------
def _classify_header_cell(h: str) -> str | None:
    hl = h.lower().strip()
    if not hl or len(hl) > 65:
        return None
    # Reject lookahead/award-history columns so forecast lists do not masquerade as bid forms
    if any(k in hl for k in ("advertise date", "award date", "vendor name", "contractor name", "district")):
        return "disqualify_lookahead"
    if any(
        hl == k or hl.startswith(k)
        for k in ("item #", "item no", "line #", "line no", "line item", "no.", "item number", "seq")
    ):
        return "line_no"
    if any(
        k in hl
        for k in ("clin", "item code", "pay item", "part #", "part no", "sku", "catalog #", "commodity code", "nigp", "unspsc", "spec #")
    ):
        return "code"
    if any(
        k in hl
        for k in ("unit price", "unit cost", "hourly rate", "bill rate", "monthly rate", "daily rate", "bid price", "rate ($", "cost per", "price per")
    ) or hl in ("rate", "price", "cost"):
        return "unit_price"
    if any(
        k in hl
        for k in ("extended", "year 1", "total cost", "total price", "total bid", "annual cost", "total amount", "line total")
    ) or hl in ("amount", "total"):
        return "ext_price"
    if any(
        k in hl
        for k in ("est. qty", "estimated qty", "estimated quantity", "quantity", "est. hours", "annual hours", "hours")
    ) or hl in ("qty", "qty."):
        return "qty"
    if any(k in hl for k in ("unit of measure", "u/m", "uom", "measure")) or hl in ("unit", "units", "basis"):
        return "uom"
    if any(
        k in hl
        for k in ("deliverable description", "item description", "service description", "work description", "description", "specification", "scope of")
    ):
        return "desc"
    if any(
        k in hl
        for k in ("deliverable", "labor category", "job title", "position title", "role", "classification", "component", "service item")
    ):
        return "short_label"
    if any(k in hl for k in ("option year", "contract period", "period", "phase")):
        return "period"
    return None


def extract_pricing_lines_from_grids(
    grids: list[tuple[str, list[list[str]]]],
    *,
    doc_meta: dict[str, Any],
    source_file_name: str,
    now_iso: str,
    seq_start: int = 1,
) -> list[dict[str, Any]]:
    """Extract normalized `sled_bid_pricing_lines` rows from XLSX/CSV/DOCX/HTML tabular grids."""
    lines_out: list[dict[str, Any]] = []
    seq = seq_start

    for sheet_name, rows in grids:
        if len(lines_out) >= MAX_PRICING_LINES_PER_DOC:
            break
        sl = sheet_name.lower().strip()
        if any(k in sl for k in ("instruction", "cover", "definition", "glossary", "q&a", "question", "checklist")):
            continue

        header_idx: int | None = None
        col_map: dict[str, int] = {}
        period_hint: str | None = None
        for m_yr in re.findall(r"\b(base\s+year|option\s+year\s*\d+|year\s*\d+(?:\s*-\s*\d+)?)\b", sheet_name, re.I):
            period_hint = m_yr.title()
            break

        for r_idx, row in enumerate(rows[:40]):
            roles: dict[str, int] = {}
            disqualified = False
            year_cols = 0
            for c_idx, cell in enumerate(row):
                if re.search(r"\byear\s*[1-5]\b", cell, re.I):
                    year_cols += 1
                role = _classify_header_cell(cell)
                if role == "disqualify_lookahead":
                    disqualified = True
                    break
                if role and role not in roles:
                    roles[role] = c_idx
            if disqualified:
                continue
            has_desc = "desc" in roles or "short_label" in roles
            has_pricing_signal = "unit_price" in roles or ("qty" in roles and ("uom" in roles or "ext_price" in roles)) or (
                "ext_price" in roles and ("qty" in roles or "short_label" in roles)
            )
            if has_desc and has_pricing_signal:
                header_idx = r_idx
                col_map = roles
                if year_cols >= 2 and not period_hint:
                    period_hint = f"Multi-Year ({year_cols} Years)"
                break

        if header_idx is None:
            continue

        for data_row in rows[header_idx + 1 :]:
            if len(lines_out) >= MAX_PRICING_LINES_PER_DOC:
                break

            def _cell(role_key: str, _r: list[str] = data_row, _cm: dict[str, int] = col_map) -> str:
                ci = _cm.get(role_key)
                if ci is None or ci >= len(_r):
                    return ""
                return _r[ci].strip()

            short_lbl = _cell("short_label")
            desc_val = _cell("desc")
            if short_lbl and desc_val and short_lbl.lower() != desc_val.lower():
                combined_desc = f"{short_lbl} - {desc_val}"
            else:
                combined_desc = desc_val or short_lbl

            combined_desc = _clean_ws(combined_desc, 950)
            if not combined_desc or len(combined_desc) < 3:
                continue
            if _SUBTOTAL_SKIP_RE.search(combined_desc):
                continue
            # Skip repeated header rows inside multi-section sheets
            if combined_desc.lower() in ("description", "item description", "deliverable", "deliverable description"):
                continue

            lno = _cell("line_no") or None
            code = _cell("code") or (short_lbl[:100] if short_lbl and desc_val else None)
            qty = _parse_float(_cell("qty"))
            uom = _cell("uom")[:40].upper() or None
            raw_up = _cell("unit_price")
            raw_ext = _cell("ext_price")
            up_val = _parse_float(raw_up)
            ext_val = _parse_float(raw_ext)
            row_period = _cell("period") or period_hint

            # Treat $0 placeholder formulas or blank price cells as bidder-fill slots
            if up_val == 0.0 and (not raw_up or raw_up in ("0", "0.0", "0.00", "$0.00")):
                up_val = None
            if ext_val == 0.0 and (not raw_ext or raw_ext in ("0", "0.0", "0.00", "$0.00")):
                ext_val = None

            is_blank_slot = up_val is None and ("unit_price" in col_map or "ext_price" in col_map)

            lines_out.append(
                {
                    "line_uid": f"{doc_meta['doc_uid']}:line:{seq:04d}",
                    "doc_uid": doc_meta["doc_uid"],
                    "solicitation_uid": doc_meta["solicitation_uid"],
                    "source_uid": doc_meta["source_uid"],
                    "state": doc_meta.get("state"),
                    "broad_sector": doc_meta.get("broad_sector") or "other",
                    "capture_priority_tier": doc_meta.get("capture_priority_tier") or "unclassified",
                    "source_file_name": source_file_name[:300],
                    "sheet_or_section_name": sheet_name[:200],
                    "line_number": lno,
                    "item_or_clin_code": code,
                    "line_description": combined_desc,
                    "quantity": qty,
                    "unit_of_measure": uom,
                    "benchmark_or_ceiling_unit_price": up_val,
                    "extended_or_budget_amount": ext_val,
                    "option_or_period_label": row_period,
                    "is_bidder_fill_blank": is_blank_slot,
                    "ingested_at": now_iso,
                }
            )
            seq += 1

    return lines_out


def extract_pricing_lines_from_pdf_lines(
    pdf_lines: list[str],
    *,
    doc_meta: dict[str, Any],
    source_file_name: str,
    now_iso: str,
    seq_start: int = 1,
) -> list[dict[str, Any]]:
    """Extract itemized unit-price / bid-schedule rows from layout-preserved PDF lines."""
    out: list[dict[str, Any]] = []
    seq = seq_start
    for ln in pdf_lines:
        if len(out) >= MAX_PRICING_LINES_PER_DOC:
            break
        if len(ln) < 12 or len(ln) > 260 or ln == "---PAGE_BREAK---":
            continue
        m = _PDF_SCHEDULE_LINE_RE.match(ln)
        if not m:
            continue
        lno, code, desc, qty_s, uom, up_s, ext_s = m.groups()
        desc_clean = _clean_ws(desc, 900)
        if not desc_clean or _SUBTOTAL_SKIP_RE.search(desc_clean):
            continue
        qty = _parse_float(qty_s)
        up_val = _parse_float(up_s)
        ext_val = _parse_float(ext_s)
        out.append(
            {
                "line_uid": f"{doc_meta['doc_uid']}:line:{seq:04d}",
                "doc_uid": doc_meta["doc_uid"],
                "solicitation_uid": doc_meta["solicitation_uid"],
                "source_uid": doc_meta["source_uid"],
                "state": doc_meta.get("state"),
                "broad_sector": doc_meta.get("broad_sector") or "other",
                "capture_priority_tier": doc_meta.get("capture_priority_tier") or "unclassified",
                "source_file_name": source_file_name[:300],
                "sheet_or_section_name": "PDF Bid Schedule",
                "line_number": lno,
                "item_or_clin_code": code,
                "line_description": desc_clean,
                "quantity": qty,
                "unit_of_measure": re.sub(r"\s+", "_", uom.upper()),
                "benchmark_or_ceiling_unit_price": up_val,
                "extended_or_budget_amount": ext_val,
                "option_or_period_label": None,
                "is_bidder_fill_blank": up_val is None,
                "ingested_at": now_iso,
            }
        )
        seq += 1
    return out


# ---------------------------------------------------------------------------
# Structured Compliance, Bonding, Insurance & Rubric Analyzer
# ---------------------------------------------------------------------------
def _extract_insurance_limit_near(text: str, label_re: re.Pattern[str]) -> float | None:
    best: float | None = None
    for m in label_re.finditer(text):
        window = text[m.end() : m.end() + 200]
        for dm in _DOLLAR_LIMIT_RE.finditer(window):
            raw_num = dm.group(1).replace(",", "")
            mult_tok = (dm.group(2) or "").lower()
            try:
                val = float(raw_num)
            except ValueError:
                continue
            if mult_tok in ("million", "m"):
                val *= 1_000_000.0
            if 50_000.0 <= val <= 100_000_000.0:
                best = val if best is None else max(best, val)
                break
    return best


def analyze_packet_compliance_text(
    text: str,
    *,
    doc_meta: dict[str, Any],
    detected_format: str,
    inner_files: list[str],
    byte_size: int,
    page_or_sheet_count: int,
    pricing_lines_count: int,
    now_iso: str,
) -> dict[str, Any]:
    """Deterministically parse bid-desk compliance, bonding, insurance, certifications,
    submission rules, evaluation rubric, and scope excerpts from document text."""
    norm_text = text[:350_000]
    char_count = len(text)

    # 1. Bonding
    has_neg_bid = bool(_NEG_BID_BOND_RE.search(norm_text))
    bid_bond_req = bool(_BID_BOND_RE.search(norm_text)) and not has_neg_bid
    bid_bond_amt: str | None = None
    if bid_bond_req:
        m_bba = _BID_BOND_AMT_RE.search(norm_text)
        if m_bba:
            bid_bond_amt = _clean_ws(m_bba.group(1), 80)

    perf_bond_req = bool(_PERF_BOND_RE.search(norm_text)) and not bool(_NEG_PERF_BOND_RE.search(norm_text))
    pay_bond_req = bool(_PAY_BOND_RE.search(norm_text)) and not bool(_NEG_PAY_BOND_RE.search(norm_text))

    # 2. Insurance Minimums
    cgl_min = _extract_insurance_limit_near(norm_text, _CGL_LABEL_RE)
    auto_min = _extract_insurance_limit_near(norm_text, _AUTO_LABEL_RE)
    prof_min = _extract_insurance_limit_near(norm_text, _PROF_CYBER_LABEL_RE)
    wc_req = bool(_WORKERS_COMP_RE.search(norm_text))
    ins_req = bool(cgl_min or auto_min or prof_min or wc_req or _INSURANCE_ANY_RE.search(norm_text))

    # 3. Labor, Clearances & Certifications
    prev_wage = bool(_PREVAILING_WAGE_RE.search(norm_text))
    clearance_req = bool(_CLEARANCE_RE.search(norm_text))

    certs_found: list[str] = []
    for tag, pat in _CERT_PATTERNS:
        if pat.search(norm_text):
            certs_found.append(tag)
    certs_csv = ",".join(certs_found) if certs_found else None

    dbe_pct: float | None = None
    m_dbe = _DBE_GOAL_RE.search(norm_text) or _DBE_GOAL_ALT_RE.search(norm_text)
    if m_dbe:
        cand = _parse_float(m_dbe.group(1))
        if cand is not None and 0.0 < cand <= 55.0:
            dbe_pct = cand

    # 4. Q&A Deadline & Submission Channel
    qa_text: str | None = None
    m_qa = _QA_DEADLINE_RE.search(norm_text)
    if m_qa:
        qa_text = _clean_ws(m_qa.group(1), 280)

    portal_match = _PORTAL_NAMES_RE.search(norm_text)
    email_sub_match = _EMAIL_SUBMIT_RE.search(norm_text)
    sealed_match = _SEALED_PHYSICAL_RE.search(norm_text)
    portal_sub_match = _PORTAL_SUBMIT_RE.search(norm_text)

    submission_method = "unspecified"
    submission_target: str | None = None
    if portal_match or portal_sub_match:
        submission_method = "electronic_portal"
        if portal_match:
            submission_target = portal_match.group(1).strip()
        else:
            submission_target = urlparse(str(doc_meta.get("doc_url") or "")).netloc
    elif email_sub_match:
        submission_method = "email_submission"
        win = norm_text[email_sub_match.start() : email_sub_match.end() + 180]
        m_em = _EMAIL_RE.search(win)
        if m_em:
            submission_target = m_em.group(1)
    elif sealed_match:
        submission_method = "sealed_physical"

    if not submission_target:
        m_any_em = _EMAIL_RE.search(norm_text[:45_000])
        if m_any_em and not m_any_em.group(1).lower().endswith((".png", ".jpg", ".css", ".js")):
            submission_target = m_any_em.group(1)

    # 5. Evaluation Type & Rubric Weights
    rubric_items: list[str] = []
    seen_factors: set[str] = set()
    for line in norm_text.splitlines():
        ln_c = line.strip()
        if not ln_c or len(ln_c) > 160:
            continue
        m_ev = _EVAL_WEIGHT_LINE_RE.search(ln_c)
        if m_ev:
            factor, wt_s, unit_s = m_ev.groups()
            fl = factor.lower().strip()
            if any(
                k in fl
                for k in (
                    "technical",
                    "experience",
                    "qualification",
                    "cost",
                    "price",
                    "pricing",
                    "approach",
                    "methodology",
                    "past performance",
                    "management",
                    "staffing",
                    "schedule",
                    "dbe",
                    "mbe",
                    "local",
                    "interview",
                )
            ):
                wt_num = _parse_float(wt_s)
                if wt_num is not None and 1.0 <= wt_num <= 100.0 and fl not in seen_factors:
                    seen_factors.add(fl)
                    rubric_items.append(f"{_clean_ws(factor, 55)}: {wt_s} {unit_s}")
                    if len(rubric_items) >= 8:
                        break

    tl_low = (str(doc_meta.get("doc_title") or "") + " " + norm_text[:25_000]).lower()
    if rubric_items or "evaluation criteria" in tl_low or "best value" in tl_low:
        eval_type = "best_value_scored_rfp"
    elif "brooks act" in tl_low or "sf 330" in tl_low or "sf330" in tl_low or "qualifications-based" in tl_low:
        eval_type = "qualifications_based_rfq"
    elif "lowest responsive" in tl_low or "lowest responsible" in tl_low or "invitation for bid" in tl_low:
        eval_type = "lowest_responsive_bid_ifb"
    else:
        eval_type = "unspecified"

    eval_summary = " | ".join(rubric_items)[:800] if rubric_items else None

    # 6. Contract Term & Pricing Structure
    m_term = _TERM_EXTRACT_RE.search(norm_text)
    term_text = _clean_ws(m_term.group(1), 220) if m_term else None

    if re.search(r"\b(?:hourly\s+rate|rate\s+card|time\s+and\s+materials|\bT&M\b|labor\s+categor(?:y|ies))\b", norm_text, re.I):
        pricing_struct = "hourly_rate_card"
    elif pricing_lines_count > 0 or re.search(
        r"\b(?:unit\s+price|schedule\s+of\s+(?:prices|pay\s+items|items)|estimated\s+quantities)\b",
        norm_text,
        re.I,
    ):
        pricing_struct = "unit_price_schedule"
    elif re.search(r"\b(?:monthly\s+(?:fee|retainer|rate)|annual\s+subscription)\b", norm_text, re.I):
        pricing_struct = "retainer_or_monthly"
    elif re.search(r"\b(?:lump\s+sum|firm\s+fixed\s+price|fixed[-\s]price)\b", norm_text, re.I):
        pricing_struct = "fixed_lump_sum"
    elif re.search(r"\b(?:cost\s+reimbursable|cost\s+plus)\b", norm_text, re.I):
        pricing_struct = "cost_reimbursable_or_tm"
    else:
        pricing_struct = "unspecified"

    # 7. Scope of Work & Compliance Excerpts
    m_sc = _SCOPE_ANCHOR_RE.search(norm_text)
    if m_sc:
        scope_excerpt = _clean_ws(norm_text[m_sc.start() : m_sc.start() + 3000], 2450)
    else:
        scope_excerpt = _clean_ws(norm_text[:3000], 2450)

    comp_snippets: list[str] = []
    for pat in (_BID_BOND_RE, _CGL_LABEL_RE, _PROF_CYBER_LABEL_RE, _PREVAILING_WAGE_RE, _DBE_GOAL_RE):
        mp = pat.search(norm_text)
        if mp:
            s_from = max(0, mp.start() - 40)
            s_to = min(len(norm_text), mp.end() + 220)
            snip = _clean_ws(norm_text[s_from:s_to], 280)
            if snip and snip not in comp_snippets:
                comp_snippets.append(snip)
    comp_excerpt = " | ".join(comp_snippets)[:1450] if comp_snippets else None

    refined_role = str(doc_meta.get("doc_role") or "rfp_or_bid_packet")
    if detected_format in ("xlsx", "csv") and refined_role == "rfp_or_bid_packet":
        refined_role = "pricing_or_cost_sheet"

    return {
        "extraction_uid": str(doc_meta["doc_uid"]),
        "doc_uid": str(doc_meta["doc_uid"]),
        "solicitation_uid": str(doc_meta["solicitation_uid"]),
        "source_uid": doc_meta.get("source_uid"),
        "adapter_family": doc_meta.get("adapter_family"),
        "state": doc_meta.get("state"),
        "broad_sector": doc_meta.get("broad_sector") or "other",
        "capture_priority_tier": doc_meta.get("capture_priority_tier") or "unclassified",
        "doc_role": refined_role,
        "detected_format": detected_format,
        "doc_title": doc_meta.get("doc_title"),
        "doc_url": doc_meta.get("doc_url"),
        "inner_files_csv": ", ".join(inner_files)[:1200] if inner_files else None,
        "byte_size": byte_size,
        "page_or_sheet_count": page_or_sheet_count,
        "extracted_char_count": char_count,
        "bid_bond_required": bid_bond_req,
        "bid_bond_pct_or_amount": bid_bond_amt,
        "performance_bond_required": perf_bond_req,
        "payment_bond_required": pay_bond_req,
        "insurance_required": ins_req,
        "general_liability_min_usd": cgl_min,
        "auto_liability_min_usd": auto_min,
        "professional_eo_or_cyber_min_usd": prof_min,
        "workers_comp_required": wc_req,
        "prevailing_wage_or_davis_bacon": prev_wage,
        "background_check_or_security_clearance": clearance_req,
        "mandatory_certifications_csv": certs_csv,
        "dbe_mwbe_goal_pct": dbe_pct,
        "qa_deadline_text": qa_text,
        "submission_method": submission_method,
        "submission_portal_or_email": submission_target,
        "evaluation_type": eval_type,
        "evaluation_criteria_summary": eval_summary,
        "contract_term_text": term_text,
        "pricing_structure_type": pricing_struct,
        "extracted_pricing_lines_count": pricing_lines_count,
        "scope_of_work_excerpt": scope_excerpt or None,
        "compliance_summary_excerpt": comp_excerpt,
        "ingested_at": now_iso,
    }


# ---------------------------------------------------------------------------
# Payload Dispatcher (PDF / XLSX / DOCX / ZIP / CSV / HTML)
# ---------------------------------------------------------------------------
def parse_downloaded_payload(
    buf: bytes,
    *,
    content_type: str,
    file_name_hint: str,
    doc_meta: dict[str, Any],
    now_iso: str,
    extra_context_text: str = "",
) -> tuple[dict[str, Any] | None, list[dict[str, Any]]]:
    """Inspect magic bytes of a downloaded attachment, extract compliance text + pricing lines."""
    if not buf:
        return None, []

    byte_size = len(buf)
    ct_low = (content_type or "").lower()
    fn_low = (file_name_hint or "").lower()
    pricing_lines: list[dict[str, Any]] = []
    inner_files: list[str] = []
    page_or_sheet_count = 0
    detected_format = "unknown"
    body_text = ""

    # 1. PDF (`%PDF`)
    if buf.startswith(b"%PDF"):
        detected_format = "pdf"
        head_lines = extract_pdf_layout_lines(buf, start_page=0, max_pages=55)
        # Also sample tail pages on larger PDFs where bid forms / schedules frequently appear
        try:
            import fitz

            with fitz.open(stream=buf, filetype="pdf") as d:
                page_or_sheet_count = len(d)
        except Exception:  # noqa: BLE001
            page_or_sheet_count = max(1, head_lines.count("---PAGE_BREAK---"))

        if page_or_sheet_count > 65:
            tail_lines = extract_pdf_layout_lines(buf, tail_pages=10)
            all_lines = head_lines + tail_lines
        else:
            all_lines = head_lines

        body_text = "\n".join(ln for ln in all_lines if ln != "---PAGE_BREAK---")
        pricing_lines = extract_pricing_lines_from_pdf_lines(
            all_lines,
            doc_meta=doc_meta,
            source_file_name=file_name_hint,
            now_iso=now_iso,
        )

    # 2. OpenXML / ZIP (`PK\x03\x04`) -> XLSX, DOCX, or Multi-Document Bid Bundle ZIP
    elif buf.startswith(b"PK\x03\x04"):
        try:
            with zipfile.ZipFile(io.BytesIO(buf)) as zf:
                znames = zf.namelist()
                zset = set(znames)
                if "xl/workbook.xml" in zset:
                    detected_format = "xlsx"
                    sheets = read_xlsx_sheets(buf)
                    page_or_sheet_count = len(sheets)
                    pricing_lines = extract_pricing_lines_from_grids(
                        sheets,
                        doc_meta=doc_meta,
                        source_file_name=file_name_hint,
                        now_iso=now_iso,
                    )
                    text_chunks = [f"[{sn}] " + " | ".join(" ".join(c for c in r if c) for r in rows[:60]) for sn, rows in sheets]
                    body_text = "\n".join(text_chunks)
                elif "word/document.xml" in zset:
                    detected_format = "docx"
                    d_txt, d_pages, d_tbls = read_docx_text_and_tables(buf)
                    page_or_sheet_count = d_pages
                    body_text = d_txt
                    pricing_lines = extract_pricing_lines_from_grids(
                        d_tbls,
                        doc_meta=doc_meta,
                        source_file_name=file_name_hint,
                        now_iso=now_iso,
                    )
                else:
                    detected_format = "zip_bundle"
                    bundle_texts: list[str] = []
                    seq_cursor = 1
                    for member in znames[:30]:
                        if member.endswith("/") or "/__MACOSX" in member or os.path.basename(member).startswith("~$"):
                            continue
                        info = zf.getinfo(member)
                        if info.file_size <= 0 or info.file_size > MAX_DOWNLOAD_BYTES:
                            continue
                        base_m = os.path.basename(member)
                        inner_files.append(base_m)
                        ml = base_m.lower()
                        raw_m = zf.read(member)
                        if ml.endswith(".xlsx") or (raw_m.startswith(b"PK\x03\x04") and ml.endswith(".xlsm")):
                            sheets = read_xlsx_sheets(raw_m)
                            page_or_sheet_count += len(sheets)
                            new_pl = extract_pricing_lines_from_grids(
                                sheets,
                                doc_meta=doc_meta,
                                source_file_name=base_m,
                                now_iso=now_iso,
                                seq_start=seq_cursor,
                            )
                            pricing_lines.extend(new_pl)
                            seq_cursor += len(new_pl)
                            for sn, srows in sheets[:4]:
                                bundle_texts.append(
                                    f"[{base_m} :: {sn}] "
                                    + " | ".join(" ".join(c for c in r if c) for r in srows[:35])
                                )
                        elif ml.endswith(".csv"):
                            c_grids = read_csv_grid(raw_m, base_m)
                            page_or_sheet_count += len(c_grids)
                            new_pl = extract_pricing_lines_from_grids(
                                c_grids,
                                doc_meta=doc_meta,
                                source_file_name=base_m,
                                now_iso=now_iso,
                                seq_start=seq_cursor,
                            )
                            pricing_lines.extend(new_pl)
                            seq_cursor += len(new_pl)
                        elif ml.endswith(".docx"):
                            d_txt, d_pg, d_tbls = read_docx_text_and_tables(raw_m)
                            page_or_sheet_count += d_pg
                            if d_txt:
                                bundle_texts.append(f"[{base_m}]\n{d_txt[:45000]}")
                            new_pl = extract_pricing_lines_from_grids(
                                d_tbls,
                                doc_meta=doc_meta,
                                source_file_name=base_m,
                                now_iso=now_iso,
                                seq_start=seq_cursor,
                            )
                            pricing_lines.extend(new_pl)
                            seq_cursor += len(new_pl)
                        elif ml.endswith(".pdf") or raw_m.startswith(b"%PDF"):
                            p_lines = extract_pdf_layout_lines(raw_m, start_page=0, max_pages=35)
                            page_or_sheet_count += max(1, p_lines.count("---PAGE_BREAK---"))
                            p_txt = "\n".join(ln for ln in p_lines if ln != "---PAGE_BREAK---")
                            if p_txt:
                                bundle_texts.append(f"[{base_m}]\n{p_txt[:60000]}")
                            new_pl = extract_pricing_lines_from_pdf_lines(
                                p_lines,
                                doc_meta=doc_meta,
                                source_file_name=base_m,
                                now_iso=now_iso,
                                seq_start=seq_cursor,
                            )
                            pricing_lines.extend(new_pl)
                            seq_cursor += len(new_pl)
                        if len(pricing_lines) > MAX_PRICING_LINES_PER_DOC:
                            pricing_lines = pricing_lines[:MAX_PRICING_LINES_PER_DOC]
                    body_text = "\n\n".join(bundle_texts)
        except Exception:  # noqa: BLE001
            return None, []

    # 3. CSV Schedule
    elif fn_low.endswith(".csv") or "text/csv" in ct_low or "application/csv" in ct_low:
        c_grids = read_csv_grid(buf, file_name_hint)
        if not c_grids:
            return None, []
        detected_format = "csv"
        page_or_sheet_count = 1
        pricing_lines = extract_pricing_lines_from_grids(
            c_grids,
            doc_meta=doc_meta,
            source_file_name=file_name_hint,
            now_iso=now_iso,
        )
        body_text = "\n".join(" ".join(c for c in r if c) for r in c_grids[0][1][:80])

    # 4. HTML Detail Packet
    else:
        txt_guess = buf[:180_000].decode("utf-8", errors="replace")
        if _is_bot_challenge_html(txt_guess):
            return None, []
        if "<html" in txt_guess[:1500].lower() or "<!doctype" in txt_guess[:1500].lower() or "text/html" in ct_low:
            # If the URL claimed to be a binary PDF/XLSX/ZIP but returned an HTML error/login gate, fail closed
            if doc_meta.get("file_format") in ("pdf", "xlsx", "docx", "zip"):
                return None, []
            detected_format = "html"
            page_or_sheet_count = 1
            h_txt, h_tbls = read_html_text_and_tables(txt_guess)
            if len(h_txt) < 120:
                return None, []
            body_text = h_txt
            pricing_lines = extract_pricing_lines_from_grids(
                h_tbls,
                doc_meta=doc_meta,
                source_file_name=file_name_hint,
                now_iso=now_iso,
            )
        else:
            return None, []

    combined_text = (f"{extra_context_text}\n{body_text}").strip() if extra_context_text else body_text
    if not combined_text and not pricing_lines:
        return None, []

    extraction_row = analyze_packet_compliance_text(
        combined_text,
        doc_meta=doc_meta,
        detected_format=detected_format,
        inner_files=inner_files,
        byte_size=byte_size,
        page_or_sheet_count=page_or_sheet_count,
        pricing_lines_count=len(pricing_lines),
        now_iso=now_iso,
    )
    return extraction_row, pricing_lines


# ---------------------------------------------------------------------------
# Polite Streamed HTTP & Periscope BuySpeed `_csrf` Attachment Fetchers
# ---------------------------------------------------------------------------
def _stream_response_bytes(resp: requests.Response) -> tuple[bytes | None, str, str]:
    """Read up to `MAX_DOWNLOAD_BYTES` from an open streamed `Response` and close cleanly."""
    try:
        if resp.status_code < 200 or resp.status_code >= 300:
            return None, "", ""
        cl = resp.headers.get("Content-Length")
        if cl and cl.isdigit() and int(cl) > MAX_DOWNLOAD_BYTES:
            return None, "", ""
        ct = resp.headers.get("Content-Type") or ""
        cd = resp.headers.get("Content-Disposition") or ""
        fn_hint = ""
        m_fn = re.search(r'filename\*?=(?:UTF-8\'\')?["\']?([^"\';\r\n]+)', cd, re.I)
        if m_fn:
            fn_hint = m_fn.group(1).strip()

        chunks: list[bytes] = []
        total = 0
        for chunk in resp.iter_content(chunk_size=65536):
            if not chunk:
                continue
            total += len(chunk)
            if total > MAX_DOWNLOAD_BYTES:
                return None, "", ""
            chunks.append(chunk)
        return b"".join(chunks), ct, fn_hint
    finally:
        resp.close()


def _parse_buyspeed_download_form(html_text: str) -> dict[str, str] | None:
    """Extract hidden/default inputs from Periscope BuySpeed `bidDetail.sdo` form."""
    if _is_bot_challenge_html(html_text):
        return None
    for m_form in re.finditer(r"<form[^>]*>(.*?)</form>", html_text, re.S | re.I):
        fbody = m_form.group(1)
        if "downloadFileNbr" not in fbody:
            continue
        inputs: dict[str, str] = {}
        for tag in re.findall(r"<input[^>]+>", fbody, re.I):
            mn = re.search(r'name=["\']([^"\']+)["\']', tag, re.I)
            if not mn:
                continue
            mt = re.search(r'type=["\']([^"\']+)["\']', tag, re.I)
            if mt and mt.group(1).lower() in ("submit", "button", "checkbox", "radio", "image"):
                continue
            mv = re.search(r'value=["\']([^"\']*)["\']', tag, re.I)
            inputs[mn.group(1)] = mv.group(1) if mv else ""
        if inputs:
            return inputs
    return None


def _process_one_host(
    host: str,
    host_docs: list[dict[str, Any]],
    *,
    now_iso: str,
    url_cache: dict[str, tuple[bytes | None, str, str]],
    cache_lock: threading.Lock,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Process all queued documents for a single `.gov` / portal host under one `RateGovernor`."""
    if not host or any(sk in host for sk in _SKIP_HOST_SUBSTRINGS):
        return [], []

    gov = RateGovernor(host=host, max_rate=1.6, warmup_rate=1.0, warmup_requests=10, breaker_sleep_s=8.0)
    sess = requests.Session()
    sess.headers.update({"User-Agent": BROWSER_UA, "Accept-Encoding": "identity"})

    extractions: list[dict[str, Any]] = []
    pricing_lines: list[dict[str, Any]] = []
    consecutive_failures = 0

    # Partition BuySpeed `#downloadFile=<id>` docs vs standard GET docs
    buyspeed_groups: dict[str, list[tuple[dict[str, Any], str]]] = defaultdict(list)
    direct_docs: list[dict[str, Any]] = []

    for d in host_docs:
        u = str(d.get("doc_url") or "")
        if "#downloadFile=" in u and "/bso/" in u:
            base_u, frag = u.split("#downloadFile=", 1)
            fid = frag.split("&")[0].strip()
            if fid.isdigit():
                buyspeed_groups[base_u].append((d, fid))
                continue
        direct_docs.append(d)

    # 1. Handle Periscope BuySpeed grouped attachments (1 GET on bidDetail.sdo -> N POSTs on bidDetail.sda)
    for base_u, items in buyspeed_groups.items():
        if consecutive_failures >= 6:
            break
        try:
            r_det = governed_call(gov, lambda _u=base_u: sess.get(_u, timeout=(7, 18)))
        except Exception:  # noqa: BLE001
            consecutive_failures += 1
            continue
        if r_det.status_code != 200:
            consecutive_failures += 1
            continue

        form_inputs = _parse_buyspeed_download_form(r_det.text)
        if not form_inputs:
            continue
        consecutive_failures = 0
        detail_context = strip_html(r_det.text, max_len=8000) or ""
        sda_url = urljoin(base_u, "/bso/external/bidDetail.sda")

        # Prioritize pricing sheets, RFPs, addenda, and Q&A; skip repetitive vendor disclosure boilerplate beyond 6 files
        items_sorted = sorted(
            items,
            key=lambda pair: (
                0 if pair[0].get("doc_role") == "pricing_or_cost_sheet" else
                1 if pair[0].get("doc_role") == "rfp_or_bid_packet" else
                2 if pair[0].get("doc_role") in ("addendum_or_amendment", "qa_clarification") else 3,
                1 if "disclosure" in str(pair[0].get("doc_title") or "").lower() else 0,
            ),
        )[:6]

        for doc_meta, fid in items_sorted:
            post_data = dict(form_inputs)
            post_data["downloadFileNbr"] = fid
            post_data["mode"] = "download"
            try:
                r_dl = governed_call(
                    gov,
                    lambda _su=sda_url, _pd=post_data: sess.post(_su, data=_pd, stream=True, timeout=(8, 25)),
                )
                buf, ct, fn_hint = _stream_response_bytes(r_dl)
            except Exception:  # noqa: BLE001
                continue
            if not buf:
                continue
            ext_row, pl_rows = parse_downloaded_payload(
                buf,
                content_type=ct,
                file_name_hint=fn_hint or str(doc_meta.get("doc_title") or f"attachment_{fid}"),
                doc_meta=doc_meta,
                now_iso=now_iso,
                extra_context_text=detail_context[:3500],
            )
            if ext_row:
                extractions.append(ext_row)
            if pl_rows:
                pricing_lines.extend(pl_rows)

    # 2. Handle direct GET attachments & high-priority detail packets
    for doc_meta in direct_docs:
        if consecutive_failures >= 8:
            break
        u = str(doc_meta.get("doc_url") or "")
        if not u.startswith("http"):
            continue

        cached: tuple[bytes | None, str, str] | None = None
        with cache_lock:
            cached = url_cache.get(u)

        if cached is not None:
            buf, ct, fn_hint = cached
        else:
            try:
                resp = governed_call(gov, lambda _u=u: sess.get(_u, stream=True, timeout=(6, 22)))
                buf, ct, fn_hint = _stream_response_bytes(resp)
            except Exception:  # noqa: BLE001
                consecutive_failures += 1
                continue
            if buf is None:
                consecutive_failures += 1
            else:
                consecutive_failures = 0
            # Cache up to 4 MiB buffers so shared attachments across districts download once
            if buf is None or len(buf) <= 4 * 1024 * 1024:
                with cache_lock:
                    if len(url_cache) < 2000:
                        url_cache[u] = (buf, ct, fn_hint)

        if not buf:
            continue

        fallback_name = fn_hint or os.path.basename(urlparse(u).path) or str(doc_meta.get("doc_title") or "packet")
        ext_row, pl_rows = parse_downloaded_payload(
            buf,
            content_type=ct,
            file_name_hint=fallback_name,
            doc_meta=doc_meta,
            now_iso=now_iso,
            extra_context_text=str(doc_meta.get("sol_description_excerpt") or ""),
        )
        if ext_row:
            extractions.append(ext_row)
        if pl_rows:
            pricing_lines.extend(pl_rows)

    return extractions, pricing_lines


def _write_jsonl(rows: list[dict[str, Any]], path: str, cols: tuple[str, ...]) -> int:
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    with open(path, "w", encoding="utf-8") as fh:
        for r in rows:
            fh.write(json.dumps({c: r.get(c) for c in cols}, ensure_ascii=False, default=str) + "\n")
    return len(rows)


# ---------------------------------------------------------------------------
# Top-Level Materializer -> R2 Lance v2.1 (`sled_bid_packet_extractions` & `sled_bid_pricing_lines`)
# ---------------------------------------------------------------------------
def materialize_sled_proposal_extractions(
    *,
    stage_root: str | None = None,
    force_refresh: bool = False,
    max_binary_docs: int = 2500,
    max_html_packets: int = 650,
) -> tuple[int, list[str], int, list[str], dict[str, Any]]:
    """Harvest & extract downloadable open-solicitation RFP PDFs, DOCX packets, ZIP bundles,
    Excel/CSV pricing sheets, and top-tier portal packets into R2 Lance v2.1."""
    import duckdb
    import lance

    own_stage = stage_root is None
    stage = stage_root or tempfile.mkdtemp(prefix="sled_proposal_extract_")
    now_iso = utc_watermark()
    so = r2_storage_options()

    try:
        con = duckdb.connect(":memory:")
        con.execute("PRAGMA threads=4;")
        spill_dir = os.path.join(stage, "proposal_spill")
        os.makedirs(spill_dir, exist_ok=True)
        con.execute(f"PRAGMA temp_directory='{spill_dir}';")

        docs_ds = lance.dataset(DOCS_URI, storage_options=so)
        opps_ds = lance.dataset(OPPORTUNITY_INTEL_URI, storage_options=so)
        sols_ds = lance.dataset(SOLICITATIONS_URI, storage_options=so)

        con.register("docs_src", docs_ds.to_table())
        con.register(
            "opps_src",
            opps_ds.scanner(
                columns=[
                    "solicitation_uid",
                    "capture_priority_tier",
                    "winnability_score",
                    "stated_or_imputed_value_usd",
                ]
            ).to_reader(),
        )
        con.register(
            "sols_src",
            sols_ds.scanner(
                columns=[
                    "solicitation_uid",
                    "description_excerpt",
                ]
            ).to_reader(),
        )
        con.execute("CREATE TEMP TABLE opps_dim AS SELECT * FROM opps_src")
        con.execute("CREATE TEMP TABLE sols_dim AS SELECT * FROM sols_src")
        con.unregister("opps_src")
        con.unregister("sols_src")

        existing_extractions_ds = None
        existing_pricing_ds = None
        already_extracted_uids: set[str] = set()
        try:
            existing_extractions_ds = lance.dataset(PACKET_EXTRACTIONS_URI, storage_options=so)
            if not force_refresh and existing_extractions_ds.count_rows() > 0:
                tbl_prev = existing_extractions_ds.scanner(columns=["doc_uid"]).to_table()
                already_extracted_uids = {str(x) for x in tbl_prev["doc_uid"].to_pylist() if x}
        except Exception:  # noqa: BLE001
            existing_extractions_ds = None
        try:
            existing_pricing_ds = lance.dataset(PRICING_LINES_URI, storage_options=so)
        except Exception:  # noqa: BLE001
            existing_pricing_ds = None

        candidates_raw = con.execute(
            """
            SELECT
                d.doc_uid,
                d.solicitation_uid,
                d.source_uid,
                d.adapter_family,
                d.state,
                d.broad_sector,
                d.doc_role,
                d.file_format,
                d.doc_title,
                d.doc_url,
                o.capture_priority_tier,
                COALESCE(o.winnability_score, 0) AS winnability_score,
                COALESCE(o.stated_or_imputed_value_usd, 0.0) AS val_usd,
                s.description_excerpt AS sol_description_excerpt
            FROM docs_src d
            JOIN opps_dim o ON o.solicitation_uid = d.solicitation_uid
            LEFT JOIN sols_dim s ON s.solicitation_uid = d.solicitation_uid
            WHERE COALESCE(d.doc_role, '') <> 'plans_or_drawings'
            ORDER BY
                CASE WHEN d.file_format IN ('xlsx', 'zip', 'pdf', 'docx') THEN 0 ELSE 1 END,
                CASE o.capture_priority_tier
                    WHEN 'tier_1_immediate_capture' THEN 0
                    WHEN 'tier_2_high_winnability' THEN 1
                    WHEN 'tier_3_strategic_pipeline' THEN 2
                    ELSE 3
                END,
                CASE d.doc_role
                    WHEN 'pricing_or_cost_sheet' THEN 0
                    WHEN 'rfp_or_bid_packet' THEN 1
                    WHEN 'addendum_or_amendment' THEN 2
                    WHEN 'qa_clarification' THEN 3
                    ELSE 4
                END,
                COALESCE(o.winnability_score, 0) DESC,
                d.doc_uid
            """
        ).fetchall()

        col_names = [
            "doc_uid",
            "solicitation_uid",
            "source_uid",
            "adapter_family",
            "state",
            "broad_sector",
            "doc_role",
            "file_format",
            "doc_title",
            "doc_url",
            "capture_priority_tier",
            "winnability_score",
            "val_usd",
            "sol_description_excerpt",
        ]

        binary_queue: list[dict[str, Any]] = []
        html_queue: list[dict[str, Any]] = []
        per_host_html_counts: dict[str, int] = defaultdict(int)

        for tup in candidates_raw:
            row = dict(zip(col_names, tup))
            if row["doc_uid"] in already_extracted_uids:
                continue
            host = urlparse(str(row["doc_url"] or "")).netloc.lower()
            if not host or any(sk in host for sk in _SKIP_HOST_SUBSTRINGS):
                continue
            if row["file_format"] in ("pdf", "xlsx", "docx", "zip"):
                if len(binary_queue) < max_binary_docs:
                    binary_queue.append(row)
            else:
                # Cap HTML packet fetches per host so no single portal slows the run
                if len(html_queue) < max_html_packets and per_host_html_counts[host] < 18:
                    per_host_html_counts[host] += 1
                    html_queue.append(row)

        work_docs = binary_queue + html_queue
        by_host: dict[str, list[dict[str, Any]]] = defaultdict(list)
        for d in work_docs:
            host = urlparse(str(d["doc_url"] or "")).netloc.lower()
            by_host[host].append(d)

        print(
            f"[proposal_prep] queued {len(work_docs):,} new open-solicitation docs "
            f"(binary={len(binary_queue):,}, html_packets={len(html_queue):,}, "
            f"already_cached={len(already_extracted_uids):,}) across {len(by_host):,} hosts",
            flush=True,
        )

        fresh_extractions: list[dict[str, Any]] = []
        fresh_pricing_lines: list[dict[str, Any]] = []
        url_cache: dict[str, tuple[bytes | None, str, str]] = {}
        cache_lock = threading.Lock()

        if by_host:
            with concurrent.futures.ThreadPoolExecutor(max_workers=16) as pool:
                futs = [
                    pool.submit(
                        _process_one_host,
                        host,
                        hdocs,
                        now_iso=now_iso,
                        url_cache=url_cache,
                        cache_lock=cache_lock,
                    )
                    for host, hdocs in by_host.items()
                ]
                for fut in concurrent.futures.as_completed(futs):
                    ext_part, pl_part = fut.result()
                    fresh_extractions.extend(ext_part)
                    fresh_pricing_lines.extend(pl_part)

        print(
            f"[proposal_prep] extracted {len(fresh_extractions):,} fresh packet checklists and "
            f"{len(fresh_pricing_lines):,} fresh pricing worksheet lines",
            flush=True,
        )

        # Publish Dataset #9: `sled_bid_packet_extractions`
        ext_rows_count = 0
        ext_idxs: list[str] = []
        has_prev_ext = existing_extractions_ds is not None and existing_extractions_ds.count_rows() > 0
        if fresh_extractions or has_prev_ext:
            if fresh_extractions:
                ext_jsonl = os.path.join(stage, "packet_extractions.jsonl")
                _write_jsonl(fresh_extractions, ext_jsonl, PACKET_EXTRACTION_COLS)
                con.execute(
                    f"CREATE OR REPLACE TEMP TABLE t_ext_fresh AS "
                    f"SELECT * FROM read_json_auto('{ext_jsonl}', maximum_object_size=33554432)"
                )
                ext_union = "t_ext_fresh"
                if has_prev_ext and existing_extractions_ds is not None:
                    con.register("t_ext_prev", existing_extractions_ds.to_table())
                    con.execute(
                        """
                        CREATE OR REPLACE TEMP TABLE t_ext_combined AS
                        SELECT * FROM t_ext_fresh
                        UNION ALL BY NAME
                        SELECT * FROM t_ext_prev
                        """
                    )
                    ext_union = "t_ext_combined"
            else:
                con.register("t_ext_prev_only", existing_extractions_ds.to_table())
                ext_union = "t_ext_prev_only"

            ext_rows_count, ext_idxs = publish_duckdb_query_to_lance(
                con,
                typed_bid_packet_extractions_sql(ext_union),
                PACKET_EXTRACTIONS_URI,
                btree_cols=list(PACKET_EXTRACTIONS_BTREE_COLS),
                bitmap_cols=list(PACKET_EXTRACTIONS_BITMAP_COLS),
                stage_root=stage,
            )

        # Publish Dataset #10: `sled_bid_pricing_lines`
        pl_rows_count = 0
        pl_idxs: list[str] = []
        has_prev_pl = False
        if existing_pricing_ds is not None:
            try:
                has_prev_pl = existing_pricing_ds.count_rows() > 0
            except Exception:  # noqa: BLE001
                has_prev_pl = False

        if fresh_pricing_lines or has_prev_pl:
            if fresh_pricing_lines:
                pl_jsonl = os.path.join(stage, "pricing_lines.jsonl")
                _write_jsonl(fresh_pricing_lines, pl_jsonl, PRICING_LINE_COLS)
                con.execute(
                    f"CREATE OR REPLACE TEMP TABLE t_pl_fresh AS "
                    f"SELECT * FROM read_json_auto('{pl_jsonl}', maximum_object_size=33554432)"
                )
                pl_union = "t_pl_fresh"
                if has_prev_pl and existing_pricing_ds is not None:
                    con.register("t_pl_prev", existing_pricing_ds.to_table())
                    con.execute(
                        """
                        CREATE OR REPLACE TEMP TABLE t_pl_combined AS
                        SELECT * FROM t_pl_fresh
                        UNION ALL BY NAME
                        SELECT * FROM t_pl_prev
                        """
                    )
                    pl_union = "t_pl_combined"
            else:
                con.register("t_pl_prev_only", existing_pricing_ds.to_table())
                pl_union = "t_pl_prev_only"

            pl_rows_count, pl_idxs = publish_duckdb_query_to_lance(
                con,
                typed_bid_pricing_lines_sql(pl_union),
                PRICING_LINES_URI,
                btree_cols=list(PRICING_LINES_BTREE_COLS),
                bitmap_cols=list(PRICING_LINES_BITMAP_COLS),
                stage_root=stage,
            )

        # Compute summary diagnostics from the committed Lance tables
        metrics: dict[str, Any] = {
            "queued_docs": len(work_docs),
            "fresh_extractions": len(fresh_extractions),
            "fresh_pricing_lines": len(fresh_pricing_lines),
            "total_extractions": ext_rows_count,
            "total_pricing_lines": pl_rows_count,
        }
        if ext_rows_count > 0:
            committed_ext = lance.dataset(PACKET_EXTRACTIONS_URI, storage_options=so)
            con.register("committed_ext", committed_ext.to_table())
            summary_row = con.execute(
                """
                SELECT
                    count(DISTINCT solicitation_uid) AS distinct_sols,
                    count(*) FILTER (WHERE bid_bond_required) AS bid_bond_docs,
                    count(*) FILTER (WHERE performance_bond_required) AS perf_bond_docs,
                    count(*) FILTER (WHERE insurance_required) AS insurance_docs,
                    count(*) FILTER (WHERE general_liability_min_usd IS NOT NULL) AS cgl_priced_docs,
                    count(*) FILTER (WHERE professional_eo_or_cyber_min_usd IS NOT NULL) AS eo_cyber_priced_docs,
                    count(*) FILTER (WHERE prevailing_wage_or_davis_bacon) AS prevailing_wage_docs,
                    count(*) FILTER (WHERE mandatory_certifications_csv IS NOT NULL) AS cert_tagged_docs,
                    count(*) FILTER (WHERE evaluation_criteria_summary IS NOT NULL) AS rubric_scored_docs
                FROM committed_ext
                """
            ).fetchone()
            if summary_row:
                (
                    metrics["distinct_solicitations_extracted"],
                    metrics["bid_bond_required_docs"],
                    metrics["performance_bond_required_docs"],
                    metrics["insurance_required_docs"],
                    metrics["cgl_limit_parsed_docs"],
                    metrics["eo_cyber_limit_parsed_docs"],
                    metrics["prevailing_wage_docs"],
                    metrics["mandatory_certs_docs"],
                    metrics["rubric_weights_parsed_docs"],
                ) = summary_row

        con.close()
        return ext_rows_count, ext_idxs, pl_rows_count, pl_idxs, metrics
    finally:
        if own_stage:
            shutil.rmtree(stage, ignore_errors=True)
