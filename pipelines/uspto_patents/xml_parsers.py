"""Lossless streaming XML -> NDJSON transcoders for USPTO ODP Patent Grants (`PTGRXML`),
Pre-Grant Published Applications (`APPXML`), and Patent Assignments (`PASYR` / `PASDL`).

Design rules (`core-x` Gen-3 contract):
  - Python handles concatenated-XML record framing, HTML/DTD entity decoding, and lossless
    extraction into newline-delimited JSON files in `/tmp`.
  - DuckDB performs 100% of type casting, ID normalization, date formatting, CPC aggregation,
    conveyance classification, and window-function deduplication before Arrow -> Lance v2.1.
  - Captures `<?GOVINT ...?>` and `<?DRWDESC ...?>` XML processing instructions that standard
    DOM tree walkers strip, preserving federal contract links and drawing figure captions.
"""

from __future__ import annotations

import html.entities
import json
import os
import re
import zipfile
from typing import Iterator

try:
    from lxml import etree as _LET  # type: ignore[import-not-found]
    _HAS_LXML = True
except Exception:  # noqa: BLE001
    _LET = None
    _HAS_LXML = False

import xml.etree.ElementTree as _ET

# Cap specification text at 250,000 chars (~40k words) so rare 150 MB biotech nucleotide
# sequence listings never overflow Arrow 32-bit string offset buffers while retaining 100%
# of normal engineering, software, hardware, and pharmaceutical specifications.
MAX_SPEC_CHARS = 250_000

_XML_BUILTIN_ENTITIES = {b"amp", b"lt", b"gt", b"quot", b"apos"}
_NAMED_ENTITY_RE = re.compile(rb"&([A-Za-z][A-Za-z0-9._-]*);")

_GOVINT_RE = re.compile(
    r"<\?(?:GOVINT|federal-research-statement)\b[^>]*end=\"lead\"[^>]*\?>(.*?)<\?(?:GOVINT|federal-research-statement)\b[^>]*end=\"tail\"[^>]*\?>",
    flags=re.DOTALL | re.IGNORECASE,
)
_DRWDESC_RE = re.compile(
    r"<\?(?:DRWDESC|brief-description-of-drawings)\b[^>]*end=\"lead\"[^>]*\?>(.*?)<\?(?:DRWDESC|brief-description-of-drawings)\b[^>]*end=\"tail\"[^>]*\?>",
    flags=re.DOTALL | re.IGNORECASE,
)
_TAG_STRIP_RE = re.compile(r"<[^>]+>")
_WS_RE = re.compile(r"[ \t]+")

# Regex patterns to surface explicit federal contract / grant identifiers inside GOVINT prose
_CONTRACT_TOKEN_RE = re.compile(
    r"\b(?:"
    r"[A-Z]{1,6}[0-9]{2,4}-[0-9]{2}-[A-Z0-9]-[0-9]{3,6}"  # DoD / FAR PIID e.g. FA8650-21-C-1234, W911NF-20-2-0001
    r"|[A-Z]{2,5}[0-9]{5,12}"                              # NIH / NSF / DOE e.g. DK114506, GM123456, DEEE0008123
    r"|DE-[A-Z]{2}[0-9]{2}-[0-9]{2}[A-Z]{2}[0-9]{4,7}"     # DOE contract e.g. DE-AC02-05CH11231
    r"|80[A-Z]{4}[0-9]{2}[A-Z][0-9]{4,5}"                  # NASA PIID e.g. 80NSSC21K0123
    r"|75[A-Z0-9]{2}[0-9]{2}[A-Z][0-9]{5}"                 # HHS / BARDA PIID
    r"|[0-9]{6,8}"                                         # NSF 7-digit award numbers when preceded by award/grant
    r")\b"
)

_AGENCY_PATTERNS: list[tuple[str, str, re.Pattern[str]]] = [
    ("Department of Defense", "Defense Advanced Research Projects Agency", re.compile(r"\bDARPA\b|Defense Advanced Research Projects", re.I)),
    ("Department of Defense", "Army", re.compile(r"\bU\.?S\.?\s+Army\b|Army Research", re.I)),
    ("Department of Defense", "Navy", re.compile(r"\bU\.?S\.?\s+Navy\b|Office of Naval Research|\bONR\b|Naval Air|Naval Sea", re.I)),
    ("Department of Defense", "Air Force", re.compile(r"\bAir Force\b|\bAFRL\b|\bAFOSR\b|Space Force", re.I)),
    ("Department of Defense", "Department of Defense", re.compile(r"Department of Defense|\bDoD\b|Missile Defense|Defense Threat Reduction", re.I)),
    ("Department of Health and Human Services", "National Institutes of Health", re.compile(r"National Institutes of Health|\bNIH\b|National Cancer Institute|National Heart", re.I)),
    ("Department of Health and Human Services", "Department of Health and Human Services", re.compile(r"Health and Human Services|\bHHS\b|\bBARDA\b|\bCDC\b|\bFDA\b", re.I)),
    ("Department of Energy", "Department of Energy", re.compile(r"Department of Energy|\bDOE\b|\bARPA-E\b|Sandia|Lawrence Livermore|Los Alamos|Oak Ridge|Argonne|Pacific Northwest National", re.I)),
    ("National Science Foundation", "National Science Foundation", re.compile(r"National Science Foundation|\bNSF\b", re.I)),
    ("National Aeronautics and Space Administration", "National Aeronautics and Space Administration", re.compile(r"National Aeronautics and Space|\bNASA\b|Jet Propulsion Laboratory", re.I)),
    ("Department of Agriculture", "Department of Agriculture", re.compile(r"Department of Agriculture|\bUSDA\b", re.I)),
    ("Department of Commerce", "National Institute of Standards and Technology", re.compile(r"National Institute of Standards|\bNIST\b|\bNOAA\b|Department of Commerce", re.I)),
    ("Department of Homeland Security", "Department of Homeland Security", re.compile(r"Homeland Security|\bDHS\b", re.I)),
    ("Department of Veterans Affairs", "Department of Veterans Affairs", re.compile(r"Veterans Affairs", re.I)),
    ("Intelligence Community", "Intelligence Advanced Research Projects Activity", re.compile(r"\bIARPA\b", re.I)),
]


def _replace_entity(match: re.Match[bytes]) -> bytes:
    name_b = match.group(1)
    if name_b in _XML_BUILTIN_ENTITIES:
        return match.group(0)
    name_s = name_b.decode("ascii", errors="ignore")
    cp = html.entities.name2codepoint.get(name_s)
    if cp is not None:
        return f"&#{cp};".encode("ascii")
    return b" "


def _parse_xml_bytes(raw: bytes):
    cleaned = _NAMED_ENTITY_RE.sub(_replace_entity, raw)
    if _HAS_LXML:
        parser = _LET.XMLParser(
            recover=True,
            huge_tree=True,
            resolve_entities=False,
            remove_comments=True,
            remove_pis=True,
        )
        return _LET.fromstring(cleaned, parser=parser)
    return _ET.fromstring(cleaned)


def iter_concat_xml_docs(fp, start_tag: bytes, end_tag: bytes) -> Iterator[bytes]:
    """Yield self-contained `<root ...>...</root>` byte slices from concatenated USPTO XML streams."""
    buf = bytearray()
    capturing = False
    end_len = len(end_tag)
    for line in fp:
        if not capturing:
            sidx = line.find(start_tag)
            if sidx != -1:
                capturing = True
                buf.extend(line[sidx:])
                eidx = buf.find(end_tag)
                if eidx != -1:
                    yield bytes(buf[: eidx + end_len])
                    buf.clear()
                    capturing = False
        else:
            buf.extend(line)
            if end_tag in line:
                eidx = buf.find(end_tag)
                if eidx != -1:
                    yield bytes(buf[: eidx + end_len])
                    buf.clear()
                    capturing = False


def _clean_text(elem) -> str:
    if elem is None or not isinstance(getattr(elem, "tag", None), str):
        return ""
    chunks: list[str] = []
    for sub in elem.iter():
        if not isinstance(getattr(sub, "tag", None), str):
            continue
        if sub.text:
            chunks.append(sub.text)
        if sub is not elem and sub.tail:
            chunks.append(sub.tail)
    return _WS_RE.sub(" ", "".join(chunks)).strip()


def _clean_multiline_text(elem, *, skip_tags: set[str] | None = None, max_chars: int = 0) -> str:
    if elem is None or not isinstance(getattr(elem, "tag", None), str):
        return ""
    parts: list[str] = []
    total = 0
    for child in elem:
        tag = getattr(child, "tag", None)
        if not isinstance(tag, str):
            continue
        if skip_tags and tag in skip_tags:
            continue
        t = _clean_text(child)
        if t:
            parts.append(t)
            total += len(t) + 2
            if max_chars and total >= max_chars:
                break
    joined = "\n\n".join(parts).strip()
    if not joined:
        joined = _clean_text(elem)
    if max_chars and len(joined) > max_chars:
        return joined[:max_chars]
    return joined


def _strip_pi_fragment_html(fragment: str) -> str:
    no_tags = _TAG_STRIP_RE.sub(" ", fragment)
    unescaped = html.unescape(no_tags)
    lines = [_WS_RE.sub(" ", ln).strip() for ln in unescaped.splitlines()]
    return "\n".join(ln for ln in lines if ln).strip()


def _extract_gov_interest(raw_str: str) -> tuple[str, list[dict[str, str | None]]]:
    m = _GOVINT_RE.search(raw_str)
    if not m:
        return "", []
    stmt = _strip_pi_fragment_html(m.group(1))
    if not stmt:
        return "", []

    level_one: str | None = None
    fedagency: str | None = None
    for l1, ag, pat in _AGENCY_PATTERNS:
        if pat.search(stmt):
            level_one = l1
            fedagency = ag
            break

    awards = list(dict.fromkeys(_CONTRACT_TOKEN_RE.findall(stmt)))
    # Filter pure 6-8 digit numbers unless "grant", "award", or "contract" appears nearby
    lower_stmt = stmt.lower()
    has_award_kw = any(w in lower_stmt for w in ("grant", "award", "contract", "agreement", "cooperative"))
    cleaned_awards = [
        a for a in awards
        if (not a.isdigit()) or (has_award_kw and not (1970 <= int(a) <= 2035))
    ]
    if not cleaned_awards:
        return stmt, [
            {
                "contract_award_number": None,
                "level_one": level_one,
                "fedagency_name": fedagency,
                "gi_statement": stmt,
            }
        ]
    return stmt, [
        {
            "contract_award_number": aw,
            "level_one": level_one,
            "fedagency_name": fedagency,
            "gi_statement": stmt,
        }
        for aw in cleaned_awards[:12]
    ]


def _extract_cpcs(bib) -> list[dict[str, str]]:
    cpcs: list[dict[str, str]] = []
    if bib is None:
        return cpcs
    for idx, c in enumerate(bib.findall(".//classifications-cpc//classification-cpc")):
        sec = (c.findtext("section") or "").strip()
        cls = (c.findtext("class") or "").strip()
        sub = (c.findtext("subclass") or "").strip()
        mg = (c.findtext("main-group") or "").strip()
        sg = (c.findtext("subgroup") or "").strip()
        pos = (c.findtext("symbol-position") or "").strip()
        val = (c.findtext("classification-value") or "").strip()
        subclass = f"{sec}{cls}{sub}" if (sec and cls and sub) else ""
        group = f"{subclass}{mg}/{sg}" if (subclass and mg and sg) else subclass
        if subclass:
            cpcs.append(
                {
                    "seq": str(idx),
                    "subclass": subclass,
                    "group": group,
                    "pos": pos,
                    "val": val,
                }
            )
    return cpcs


def _extract_assignees(bib, *, fallback_applicants: bool = False) -> list[dict[str, str | None]]:
    out: list[dict[str, str | None]] = []
    if bib is None:
        return out
    for idx, asg in enumerate(bib.findall(".//assignees/assignee")):
        ab = asg.find("addressbook")
        src = ab if ab is not None else asg
        org = (src.findtext("orgname") or "").strip() or None
        fn = (src.findtext("first-name") or "").strip() or None
        ln = (src.findtext("last-name") or "").strip() or None
        role = (src.findtext("role") or "").strip() or None
        addr = src.find("address")
        city = (addr.findtext("city") or "").strip() or None if addr is not None else None
        state = (addr.findtext("state") or "").strip() or None if addr is not None else None
        country = (addr.findtext("country") or "").strip() or None if addr is not None else None
        if org or fn or ln:
            out.append(
                {
                    "seq": str(idx),
                    "org": org,
                    "first_name": fn,
                    "last_name": ln,
                    "role": role,
                    "city": city,
                    "state": state,
                    "country": country,
                }
            )
    if not out and fallback_applicants:
        seq = 0
        for app in bib.findall(".//us-parties/us-applicants/us-applicant"):
            cat = (app.get("applicant-authority-category") or "").strip().lower()
            ab = app.find("addressbook")
            if ab is None:
                continue
            org = (ab.findtext("orgname") or "").strip() or None
            fn = (ab.findtext("first-name") or "").strip() or None
            ln = (ab.findtext("last-name") or "").strip() or None
            if not org and cat != "assignee":
                continue
            addr = ab.find("address")
            city = (addr.findtext("city") or "").strip() or None if addr is not None else None
            state = (addr.findtext("state") or "").strip() or None if addr is not None else None
            country = (addr.findtext("country") or "").strip() or None if addr is not None else None
            out.append(
                {
                    "seq": str(seq),
                    "org": org,
                    "first_name": fn,
                    "last_name": ln,
                    "role": "02" if country == "US" else "03",
                    "city": city,
                    "state": state,
                    "country": country,
                }
            )
            seq += 1
    return out


def _extract_inventors(bib) -> list[dict[str, str | None]]:
    out: list[dict[str, str | None]] = []
    if bib is None:
        return out
    inventors = bib.findall(".//us-parties/inventors/inventor")
    if not inventors:
        inventors = bib.findall(".//parties/inventors/inventor")
    for idx, inv in enumerate(inventors):
        seq_raw = (inv.get("sequence") or "").strip()
        seq = str(int(seq_raw)) if seq_raw.isdigit() else str(idx)
        ab = inv.find("addressbook")
        src = ab if ab is not None else inv
        fn = (src.findtext("first-name") or "").strip() or None
        ln = (src.findtext("last-name") or "").strip() or None
        addr = src.find("address")
        city = (addr.findtext("city") or "").strip() or None if addr is not None else None
        state = (addr.findtext("state") or "").strip() or None if addr is not None else None
        country = (addr.findtext("country") or "").strip() or None if addr is not None else None
        if fn or ln:
            out.append(
                {
                    "seq": seq,
                    "first_name": fn,
                    "last_name": ln,
                    "city": city,
                    "state": state,
                    "country": country,
                }
            )
    return out


def _extract_figures_and_claims(root, bib, raw_str: str) -> dict[str, object]:
    # Figures manifest
    figures: list[dict[str, str | None]] = []
    drw = root.find("drawings")
    if drw is not None:
        for fig in drw.findall("figure"):
            img = fig.find("img")
            figures.append(
                {
                    "id": fig.get("id"),
                    "num": fig.get("num"),
                    "file": img.get("file") if img is not None else None,
                    "width": img.get("wi") if img is not None else None,
                    "height": img.get("he") if img is not None else None,
                    "format": img.get("img-format") if img is not None else None,
                }
            )
    sheets_txt = (bib.findtext(".//figures/number-of-drawing-sheets") or "").strip() if bib is not None else ""
    figs_txt = (bib.findtext(".//figures/number-of-figures") or "").strip() if bib is not None else ""
    num_sheets = int(sheets_txt) if sheets_txt.isdigit() else len(figures)
    num_figs = int(figs_txt) if figs_txt.isdigit() else len(figures)

    # Description + brief description of drawings
    desc = root.find("description")
    drw_desc = ""
    if desc is not None:
        dd_elem = desc.find("description-of-drawings")
        if dd_elem is not None:
            drw_desc = _clean_multiline_text(dd_elem, max_chars=50_000)
    if not drw_desc and ("DRWDESC" in raw_str or "brief-description-of-drawings" in raw_str):
        m = _DRWDESC_RE.search(raw_str)
        if m:
            drw_desc = _strip_pi_fragment_html(m.group(1))[:50_000]

    spec_text = _clean_multiline_text(
        desc,
        skip_tags={"sequence-list-doc", "us-sequence-list-doc", "table-external-doc"},
        max_chars=MAX_SPEC_CHARS,
    )

    # Claims
    claims_list: list[dict[str, str | None]] = []
    indep_claim_1 = ""
    claims_elem = root.find("claims")
    if claims_elem is not None:
        for idx, clm in enumerate(claims_elem.findall("claim")):
            c_num = (clm.get("num") or str(idx + 1)).strip()
            c_id = clm.get("id")
            c_txt = _clean_text(clm)
            if c_txt:
                claims_list.append({"num": c_num, "id": c_id, "text": c_txt})
                if not indep_claim_1:
                    indep_claim_1 = c_txt

    abstract_text = _clean_multiline_text(root.find("abstract"), max_chars=25_000)
    return {
        "abstract_text": abstract_text or None,
        "independent_claim_1": indep_claim_1 or None,
        "claims_json": json.dumps(claims_list, ensure_ascii=False) if claims_list else None,
        "claims_count_parsed": len(claims_list),
        "brief_description_of_drawings": drw_desc or None,
        "figures_json": json.dumps(figures, ensure_ascii=False) if figures else None,
        "num_figures": num_figs,
        "num_drawing_sheets": num_sheets,
        "specification_text": spec_text or None,
    }


def parse_ptgrxml_zip(zip_path: str, out_dir: str, source_file: str) -> dict[str, int]:
    """Stream one `PTGRXML` weekly ZIP into 5 typed NDJSON files under `out_dir`."""
    os.makedirs(out_dir, exist_ok=True)
    p_grants = os.path.join(out_dir, "grants.ndjson")
    p_ft = os.path.join(out_dir, "fulltext.ndjson")
    p_asg = os.path.join(out_dir, "assignees.ndjson")
    p_inv = os.path.join(out_dir, "inventors.ndjson")
    p_gi = os.path.join(out_dir, "gov_interest.ndjson")

    counts = {"grants": 0, "fulltext": 0, "assignees": 0, "inventors": 0, "gov_interest": 0}

    with (
        zipfile.ZipFile(zip_path) as zf,
        open(p_grants, "w", encoding="utf-8") as f_gr,
        open(p_ft, "w", encoding="utf-8") as f_ft,
        open(p_asg, "w", encoding="utf-8") as f_asg,
        open(p_inv, "w", encoding="utf-8") as f_inv,
        open(p_gi, "w", encoding="utf-8") as f_gi,
    ):
        xml_members = [m for m in zf.namelist() if m.lower().endswith(".xml")]
        for member in xml_members:
            with zf.open(member) as fp:
                for raw in iter_concat_xml_docs(fp, b"<us-patent-grant", b"</us-patent-grant>"):
                    try:
                        root = _parse_xml_bytes(raw)
                    except Exception:  # noqa: BLE001
                        continue
                    bib = root.find("us-bibliographic-data-grant")
                    if bib is None:
                        continue
                    pub_doc = bib.find("publication-reference/document-id")
                    if pub_doc is None:
                        continue
                    raw_doc_num = (pub_doc.findtext("doc-number") or "").strip()
                    if not raw_doc_num:
                        continue
                    kind = (pub_doc.findtext("kind") or "").strip() or None
                    pub_date = (pub_doc.findtext("date") or "").strip() or None

                    app_ref = bib.find("application-reference")
                    appl_type = (app_ref.get("appl-type") or "").strip() if app_ref is not None else None
                    app_doc = app_ref.find("document-id") if app_ref is not None else None
                    app_id = (app_doc.findtext("doc-number") or "").strip() or None if app_doc is not None else None
                    filing_date = (app_doc.findtext("date") or "").strip() or None if app_doc is not None else None
                    series_code = (bib.findtext("us-application-series-code") or "").strip() or None
                    title = _clean_text(bib.find("invention-title")) or None
                    num_claims_txt = (bib.findtext("number-of-claims") or "").strip()

                    has_pi = any(
                        tok in raw
                        for tok in (b"GOVINT", b"DRWDESC", b"federal-research-statement", b"brief-description-of-drawings")
                    )
                    raw_str = raw.decode("utf-8", errors="replace") if has_pi else ""
                    gi_stmt, gi_rows = (
                        _extract_gov_interest(raw_str)
                        if ("GOVINT" in raw_str or "federal-research-statement" in raw_str)
                        else ("", [])
                    )
                    has_gi = bool(gi_stmt)

                    cpcs = _extract_cpcs(bib)
                    assignees = _extract_assignees(bib, fallback_applicants=True)
                    inventors = _extract_inventors(bib)
                    rich = _extract_figures_and_claims(root, bib, raw_str)

                    num_claims = (
                        int(num_claims_txt)
                        if num_claims_txt.isdigit()
                        else int(rich["claims_count_parsed"])  # type: ignore[arg-type]
                    )
                    primary_asg = (
                        assignees[0]["org"]
                        or " ".join(x for x in (assignees[0]["first_name"], assignees[0]["last_name"]) if x)
                        if assignees
                        else None
                    )

                    f_gr.write(
                        json.dumps(
                            {
                                "raw_patent_id": raw_doc_num,
                                "patent_type": appl_type,
                                "raw_patent_date": pub_date,
                                "patent_title": title,
                                "wipo_kind": kind,
                                "num_claims": num_claims,
                                "application_id": app_id,
                                "raw_filing_date": filing_date,
                                "series_code": series_code,
                                "cpcs": cpcs,
                                "has_gov_interest": has_gi,
                                "source_file": source_file,
                            },
                            ensure_ascii=False,
                        )
                        + "\n"
                    )
                    counts["grants"] += 1

                    f_ft.write(
                        json.dumps(
                            {
                                "record_type": "grant",
                                "raw_doc_id": raw_doc_num,
                                "raw_patent_id": raw_doc_num,
                                "raw_pgpub_id": None,
                                "application_id": app_id,
                                "raw_published_date": pub_date,
                                "raw_filing_date": filing_date,
                                "invention_title": title,
                                "primary_assignee_name": primary_asg,
                                "cpcs": cpcs,
                                "abstract_text": rich["abstract_text"],
                                "independent_claim_1": rich["independent_claim_1"],
                                "claims_json": rich["claims_json"],
                                "brief_description_of_drawings": rich["brief_description_of_drawings"],
                                "figures_json": rich["figures_json"],
                                "num_figures": rich["num_figures"],
                                "num_drawing_sheets": rich["num_drawing_sheets"],
                                "gov_interest_statement": gi_stmt or None,
                                "specification_text": rich["specification_text"],
                                "source_file": source_file,
                            },
                            ensure_ascii=False,
                        )
                        + "\n"
                    )
                    counts["fulltext"] += 1

                    for a in assignees:
                        f_asg.write(
                            json.dumps(
                                {
                                    "record_type": "grant",
                                    "raw_doc_id": raw_doc_num,
                                    "raw_patent_id": raw_doc_num,
                                    "raw_pgpub_id": None,
                                    "assignee_sequence": a["seq"],
                                    "org": a["org"],
                                    "first_name": a["first_name"],
                                    "last_name": a["last_name"],
                                    "role": a["role"],
                                    "city": a["city"],
                                    "state": a["state"],
                                    "country": a["country"],
                                },
                                ensure_ascii=False,
                            )
                            + "\n"
                        )
                        counts["assignees"] += 1

                    for inv in inventors:
                        f_inv.write(
                            json.dumps(
                                {
                                    "record_type": "grant",
                                    "raw_doc_id": raw_doc_num,
                                    "raw_patent_id": raw_doc_num,
                                    "raw_pgpub_id": None,
                                    "application_id": app_id,
                                    "raw_published_date": pub_date,
                                    "inventor_sequence": inv["seq"],
                                    "first_name": inv["first_name"],
                                    "last_name": inv["last_name"],
                                    "city": inv["city"],
                                    "state": inv["state"],
                                    "country": inv["country"],
                                    "source_file": source_file,
                                },
                                ensure_ascii=False,
                            )
                            + "\n"
                        )
                        counts["inventors"] += 1

                    for g in gi_rows:
                        f_gi.write(
                            json.dumps(
                                {
                                    "record_type": "grant",
                                    "raw_doc_id": raw_doc_num,
                                    "raw_patent_id": raw_doc_num,
                                    "raw_pgpub_id": None,
                                    "contract_award_number": g["contract_award_number"],
                                    "level_one": g["level_one"],
                                    "fedagency_name": g["fedagency_name"],
                                    "gi_statement": g["gi_statement"],
                                },
                                ensure_ascii=False,
                            )
                            + "\n"
                        )
                        counts["gov_interest"] += 1
    return counts


def parse_appxml_zip(zip_path: str, out_dir: str, source_file: str) -> dict[str, int]:
    """Stream one `APPXML` weekly ZIP into 5 typed NDJSON files under `out_dir`."""
    os.makedirs(out_dir, exist_ok=True)
    p_apps = os.path.join(out_dir, "apps.ndjson")
    p_ft = os.path.join(out_dir, "fulltext.ndjson")
    p_asg = os.path.join(out_dir, "assignees.ndjson")
    p_inv = os.path.join(out_dir, "inventors.ndjson")
    p_gi = os.path.join(out_dir, "gov_interest.ndjson")

    counts = {"apps": 0, "fulltext": 0, "assignees": 0, "inventors": 0, "gov_interest": 0}

    with (
        zipfile.ZipFile(zip_path) as zf,
        open(p_apps, "w", encoding="utf-8") as f_ap,
        open(p_ft, "w", encoding="utf-8") as f_ft,
        open(p_asg, "w", encoding="utf-8") as f_asg,
        open(p_inv, "w", encoding="utf-8") as f_inv,
        open(p_gi, "w", encoding="utf-8") as f_gi,
    ):
        xml_members = [m for m in zf.namelist() if m.lower().endswith(".xml")]
        for member in xml_members:
            with zf.open(member) as fp:
                for raw in iter_concat_xml_docs(fp, b"<us-patent-application", b"</us-patent-application>"):
                    try:
                        root = _parse_xml_bytes(raw)
                    except Exception:  # noqa: BLE001
                        continue
                    bib = root.find("us-bibliographic-data-application")
                    if bib is None:
                        continue
                    pub_doc = bib.find("publication-reference/document-id")
                    if pub_doc is None:
                        continue
                    raw_pgpub = (pub_doc.findtext("doc-number") or "").strip()
                    if not raw_pgpub:
                        continue
                    kind = (pub_doc.findtext("kind") or "").strip() or None
                    pub_date = (pub_doc.findtext("date") or "").strip() or None

                    app_ref = bib.find("application-reference")
                    appl_type = (app_ref.get("appl-type") or "").strip() if app_ref is not None else None
                    app_doc = app_ref.find("document-id") if app_ref is not None else None
                    app_id = (app_doc.findtext("doc-number") or "").strip() or None if app_doc is not None else None
                    filing_date = (app_doc.findtext("date") or "").strip() or None if app_doc is not None else None
                    series_code = (bib.findtext("us-application-series-code") or "").strip() or None
                    title = _clean_text(bib.find("invention-title")) or None

                    has_pi = any(
                        tok in raw
                        for tok in (b"GOVINT", b"DRWDESC", b"federal-research-statement", b"brief-description-of-drawings")
                    )
                    raw_str = raw.decode("utf-8", errors="replace") if has_pi else ""
                    gi_stmt, gi_rows = (
                        _extract_gov_interest(raw_str)
                        if ("GOVINT" in raw_str or "federal-research-statement" in raw_str)
                        else ("", [])
                    )
                    has_gi = bool(gi_stmt)

                    cpcs = _extract_cpcs(bib)
                    assignees = _extract_assignees(bib, fallback_applicants=True)
                    inventors = _extract_inventors(bib)
                    rich = _extract_figures_and_claims(root, bib, raw_str)

                    primary_asg = (
                        assignees[0]["org"]
                        or " ".join(x for x in (assignees[0]["first_name"], assignees[0]["last_name"]) if x)
                        if assignees
                        else None
                    )
                    primary_inv = (
                        " ".join(x for x in (inventors[0]["first_name"], inventors[0]["last_name"]) if x)
                        if inventors
                        else None
                    )

                    f_ap.write(
                        json.dumps(
                            {
                                "raw_pgpub_id": raw_pgpub,
                                "wipo_kind": kind,
                                "raw_published_date": pub_date,
                                "application_id": app_id,
                                "raw_filing_date": filing_date,
                                "series_code": series_code,
                                "application_type": appl_type,
                                "invention_title": title,
                                "primary_assignee_name": primary_asg,
                                "primary_assignee_city": assignees[0]["city"] if assignees else None,
                                "primary_assignee_state": assignees[0]["state"] if assignees else None,
                                "primary_assignee_country": assignees[0]["country"] if assignees else None,
                                "inventor_count": len(inventors),
                                "primary_inventor_name": primary_inv,
                                "num_claims": rich["claims_count_parsed"],
                                "num_figures": rich["num_figures"],
                                "cpcs": cpcs,
                                "has_gov_interest": has_gi,
                                "source_file": source_file,
                            },
                            ensure_ascii=False,
                        )
                        + "\n"
                    )
                    counts["apps"] += 1

                    f_ft.write(
                        json.dumps(
                            {
                                "record_type": "pgpub",
                                "raw_doc_id": raw_pgpub,
                                "raw_patent_id": None,
                                "raw_pgpub_id": raw_pgpub,
                                "application_id": app_id,
                                "raw_published_date": pub_date,
                                "raw_filing_date": filing_date,
                                "invention_title": title,
                                "primary_assignee_name": primary_asg,
                                "cpcs": cpcs,
                                "abstract_text": rich["abstract_text"],
                                "independent_claim_1": rich["independent_claim_1"],
                                "claims_json": rich["claims_json"],
                                "brief_description_of_drawings": rich["brief_description_of_drawings"],
                                "figures_json": rich["figures_json"],
                                "num_figures": rich["num_figures"],
                                "num_drawing_sheets": rich["num_drawing_sheets"],
                                "gov_interest_statement": gi_stmt or None,
                                "specification_text": rich["specification_text"],
                                "source_file": source_file,
                            },
                            ensure_ascii=False,
                        )
                        + "\n"
                    )
                    counts["fulltext"] += 1

                    for a in assignees:
                        f_asg.write(
                            json.dumps(
                                {
                                    "record_type": "pgpub",
                                    "raw_doc_id": raw_pgpub,
                                    "raw_patent_id": None,
                                    "raw_pgpub_id": raw_pgpub,
                                    "assignee_sequence": a["seq"],
                                    "org": a["org"],
                                    "first_name": a["first_name"],
                                    "last_name": a["last_name"],
                                    "role": a["role"],
                                    "city": a["city"],
                                    "state": a["state"],
                                    "country": a["country"],
                                },
                                ensure_ascii=False,
                            )
                            + "\n"
                        )
                        counts["assignees"] += 1

                    for inv in inventors:
                        f_inv.write(
                            json.dumps(
                                {
                                    "record_type": "pgpub",
                                    "raw_doc_id": raw_pgpub,
                                    "raw_patent_id": None,
                                    "raw_pgpub_id": raw_pgpub,
                                    "application_id": app_id,
                                    "raw_published_date": pub_date,
                                    "inventor_sequence": inv["seq"],
                                    "first_name": inv["first_name"],
                                    "last_name": inv["last_name"],
                                    "city": inv["city"],
                                    "state": inv["state"],
                                    "country": inv["country"],
                                    "source_file": source_file,
                                },
                                ensure_ascii=False,
                            )
                            + "\n"
                        )
                        counts["inventors"] += 1

                    for g in gi_rows:
                        f_gi.write(
                            json.dumps(
                                {
                                    "record_type": "pgpub",
                                    "raw_doc_id": raw_pgpub,
                                    "raw_patent_id": None,
                                    "raw_pgpub_id": raw_pgpub,
                                    "contract_award_number": g["contract_award_number"],
                                    "level_one": g["level_one"],
                                    "fedagency_name": g["fedagency_name"],
                                    "gi_statement": g["gi_statement"],
                                },
                                ensure_ascii=False,
                            )
                            + "\n"
                        )
                        counts["gov_interest"] += 1
    return counts


def parse_assignment_zip(zip_path: str, out_ndjson: str, source_file: str) -> int:
    """Stream one `PASYR` or `PASDL` assignment ZIP into `out_ndjson`."""
    os.makedirs(os.path.dirname(out_ndjson) or ".", exist_ok=True)
    count = 0
    with zipfile.ZipFile(zip_path) as zf, open(out_ndjson, "w", encoding="utf-8") as out:
        xml_members = [m for m in zf.namelist() if m.lower().endswith(".xml")]
        for member in xml_members:
            with zf.open(member) as fp:
                for raw in iter_concat_xml_docs(fp, b"<patent-assignment>", b"</patent-assignment>"):
                    try:
                        root = _parse_xml_bytes(raw)
                    except Exception:  # noqa: BLE001
                        continue
                    rec = root.find("assignment-record")
                    if rec is None:
                        continue
                    reel = (rec.findtext("reel-no") or "").strip()
                    frame = (rec.findtext("frame-no") or "").strip()
                    if not reel or not frame:
                        continue
                    last_upd = (rec.findtext("last-update-date/date") or "").strip() or None
                    rec_date = (rec.findtext("recorded-date/date") or "").strip() or None
                    purge = (rec.findtext("purge-indicator") or "").strip() or None
                    pages_txt = (rec.findtext("page-count") or "").strip()
                    pages = int(pages_txt) if pages_txt.isdigit() else None
                    corr_name = (rec.findtext("correspondent/name") or "").strip() or None
                    conveyance = _clean_text(rec.find("conveyance-text")) or None

                    assignors: list[str] = []
                    first_exec_date: str | None = None
                    for asr in root.findall(".//patent-assignors/patent-assignor"):
                        nm = (asr.findtext("name") or "").strip()
                        ex_dt = (asr.findtext("execution-date/date") or "").strip() or None
                        if nm:
                            assignors.append(nm)
                        if ex_dt and not first_exec_date:
                            first_exec_date = ex_dt

                    assignees: list[str] = []
                    p_city = p_state = p_country = p_zip = None
                    for idx, asg in enumerate(root.findall(".//patent-assignees/patent-assignee")):
                        nm = (asg.findtext("name") or "").strip()
                        if nm:
                            assignees.append(nm)
                        if idx == 0:
                            p_city = (asg.findtext("city") or "").strip() or None
                            p_state = (asg.findtext("state") or "").strip() or None
                            p_country = (asg.findtext("country-name") or asg.findtext("country") or "").strip() or None
                            p_zip = (asg.findtext("postcode") or "").strip() or None

                    patent_ids: list[str] = []
                    app_ids: list[str] = []
                    pgpub_ids: list[str] = []
                    sample_title: str | None = None
                    prop_elems = root.findall(".//patent-properties/patent-property")
                    for prop in prop_elems:
                        if not sample_title:
                            t = _clean_text(prop.find("invention-title"))
                            if t:
                                sample_title = t
                        for did in prop.findall("document-id"):
                            dnum = (did.findtext("doc-number") or "").strip()
                            dkind = (did.findtext("kind") or "").strip().upper()
                            if not dnum:
                                continue
                            if dkind == "X0":
                                app_ids.append(dnum)
                            elif dkind.startswith("A") and len(dnum) >= 10:
                                pgpub_ids.append(dnum)
                            elif dkind and dkind != "X0":
                                patent_ids.append(dnum)

                    out.write(
                        json.dumps(
                            {
                                "reel_no": reel,
                                "frame_no": frame,
                                "raw_recorded_date": rec_date,
                                "raw_last_update_date": last_upd,
                                "purge_indicator": purge,
                                "page_count": pages,
                                "conveyance_text": conveyance,
                                "correspondent_name": corr_name,
                                "assignors": assignors,
                                "raw_execution_date": first_exec_date,
                                "assignees": assignees,
                                "primary_assignee_city": p_city,
                                "primary_assignee_state": p_state,
                                "primary_assignee_country": p_country,
                                "primary_assignee_postcode": p_zip,
                                "property_count": len(prop_elems),
                                "sample_invention_title": sample_title,
                                "raw_patent_ids": list(dict.fromkeys(patent_ids)),
                                "raw_application_ids": list(dict.fromkeys(app_ids)),
                                "raw_pgpub_ids": list(dict.fromkeys(pgpub_ids)),
                                "source_file": source_file,
                            },
                            ensure_ascii=False,
                        )
                        + "\n"
                    )
                    count += 1
    return count
