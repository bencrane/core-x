#!/usr/bin/env python3
"""Brand-neutral public podcast RSS, transcript, Gemini audio transcription, and
structured staffing / recruiting operator playbook extraction pipeline.

Outputs two Gen-3 Lance v2.1 datasets to Cloudflare R2 `data-sink`:
  - s3://data-sink/active/staffing_recruiting_podcast_episodes
  - s3://data-sink/active/staffing_recruiting_playbooks

Supports incremental execution: if `staffing_recruiting_podcast_episodes` already
exists in R2, previously fetched or transcribed episodes are reused.
"""
from __future__ import annotations

import argparse
import concurrent.futures
import hashlib
import html
import json
import os
import re
import subprocess
import tempfile
import time
import xml.etree.ElementTree as ET
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path
from typing import Any

import httpx
import lance
import pyarrow as pa

BUCKET = os.environ.get("R2_BUCKET", "data-sink")
R2_ENDPOINT = os.environ.get("R2_ENDPOINT") or os.environ.get("R2_ENDPOINT_URL", "")
STORAGE_OPTIONS = {
    "aws_access_key_id": os.environ["R2_ACCESS_KEY_ID"],
    "aws_secret_access_key": os.environ["R2_SECRET_ACCESS_KEY"],
    "aws_endpoint": R2_ENDPOINT,
    "aws_region": "auto",
}
GEMINI_API_KEY = os.environ.get("GEMINI_API_KEY", "")
GEMINI_AUDIO_MODEL = os.environ.get("GEMINI_AUDIO_MODEL", "gemini-3-flash-preview")
GEMINI_EXTRACT_MODEL = os.environ.get("GEMINI_EXTRACT_MODEL", "gemini-3-flash-preview")
FFMPEG_BIN = os.environ.get("FFMPEG_BIN", "/opt/homebrew/bin/ffmpeg")

EPISODES_URI = f"s3://{BUCKET}/active/staffing_recruiting_podcast_episodes"
PLAYBOOKS_URI = f"s3://{BUCKET}/active/staffing_recruiting_playbooks"
USER_AGENT = "PublicPodcastCatalog/1.0 (+https://github.com/bencrane/core-x)"

FEEDS: list[dict[str, str]] = [
    {
        "slug": "staffing_show",
        "name": "The Staffing Show",
        "host": "David Folwell",
        "url": "https://feeds.castos.com/61wwv",
        "homepage": "https://www.staffingshow.com/",
    },
    {
        "slug": "you_own_experience",
        "name": "You Own the Experience",
        "host": "Lauren Jones & Todd Miller",
        "url": "https://anchor.fm/s/4e300c34/podcast/rss",
        "homepage": "https://www.youowntheexperience.com/",
    },
    {
        "slug": "elite_recruiter",
        "name": "The Elite Recruiter Podcast",
        "host": "Benjamin Mena",
        "url": "https://feed.pod.co/the-elite-recruiter-podcast",
        "homepage": "https://www.eliterecruiterpodcast.com/",
    },
    {
        "slug": "secrets_staffing",
        "name": "Secrets of Staffing Success",
        "host": "Haley Marketing",
        "url": "https://anchor.fm/s/1150168d0/podcast/rss",
        "homepage": "https://www.haleymarketing.com/podcast/",
    },
    {
        "slug": "recruiting_evolution",
        "name": "The Full Desk Experience",
        "host": "Kortney Harmon (Crelate)",
        "url": "https://feeds.transistor.fm/the-full-desk-experience",
        "homepage": "https://www.crelate.com/podcast",
    },
    {
        "slug": "resilient_recruiter",
        "name": "The Resilient Recruiter",
        "host": "Mark Whitby",
        "url": "https://feeds.flightcast.com/ei60b9pldwy2h1ex3nfe21er.xml",
        "homepage": "https://www.resilientrecruiter.com/",
    },
    {
        "slug": "rec_tech",
        "name": "Rec Tech",
        "host": "Chris Russell",
        "url": "https://feeds.megaphone.fm/rectech",
        "homepage": "https://www.rectechmedia.com/",
    },
    {
        "slug": "recruiting_future",
        "name": "Recruiting Future",
        "host": "Matt Alder",
        "url": "https://feeds.megaphone.fm/recruitingfuture",
        "homepage": "https://recruitingfuture.com/",
    },
]

TRANSCRIBE_QUOTAS: dict[str, int] = {
    "staffing_show": 4,
    "elite_recruiter": 4,
    "you_own_experience": 2,
    "rec_tech": 2,
    "recruiting_future": 2,
}

PLAYBOOK_DOMAINS = [
    "Business Development & Signal Selling",
    "Bill Rate, Margin & Pricing",
    "Recruiting Tech & AI Automation",
    "Direct-Hire & Full-Desk Execution",
    "Temp / Contract Operations & Compliance",
    "Healthcare & Clinical Staffing",
    "Light Industrial & Skilled Trades",
    "Agency Growth, Cash Flow & M&A",
]

OPERATOR_SEGMENTS = [
    "Agency Founder / CEO",
    "BD / Sales Leader",
    "Full-Desk Recruiter",
    "Staffing Tech / Platform Leader",
    "Operations & Finance Leader",
]

ALLOWED_TAGS = [
    "Gross Margin",
    "Bill Rate",
    "BD Pipeline",
    "AI Sourcing",
    "Temp Staffing",
    "Direct Hire",
    "VMS / MSP",
    "Payroll Float",
    "Client Retention",
    "Recruiting Tech",
    "Redeployment",
    "Compliance",
    "Market Signals",
    "Agency Scaling",
]

EPISODE_SCHEMA = pa.schema([
    ("episode_id", pa.string()),
    ("podcast_slug", pa.string()),
    ("podcast_name", pa.string()),
    ("host_name", pa.string()),
    ("feed_url", pa.string()),
    ("episode_title", pa.string()),
    ("published_date", pa.string()),
    ("duration_seconds", pa.int64()),
    ("episode_url", pa.string()),
    ("audio_enclosure_url", pa.string()),
    ("transcript_url", pa.string()),
    ("transcript_source", pa.string()),
    ("show_notes_text", pa.string()),
    ("transcript_text", pa.string()),
    ("transcript_word_count", pa.int64()),
    ("ingested_at", pa.string()),
])

PLAYBOOK_SCHEMA = pa.schema([
    ("playbook_id", pa.string()),
    ("episode_id", pa.string()),
    ("podcast_slug", pa.string()),
    ("podcast_name", pa.string()),
    ("host_name", pa.string()),
    ("episode_title", pa.string()),
    ("published_date", pa.string()),
    ("episode_url", pa.string()),
    ("transcript_source", pa.string()),
    ("guest_name", pa.string()),
    ("company_name", pa.string()),
    ("playbook_domain", pa.string()),
    ("operator_segment", pa.string()),
    ("core_tactic", pa.string()),
    ("metrics_or_benchmarks", pa.string()),
    ("risk_or_mistake_to_avoid", pa.string()),
    ("theme_tags", pa.string()),
    ("attributed_quote", pa.string()),
    ("source_attribution_line", pa.string()),
    ("ingested_at", pa.string()),
])


def extract_gemini_text(resp_json: dict[str, Any]) -> str:
    cands = resp_json.get("candidates") or []
    if not cands:
        return ""
    parts = (cands[0].get("content") or {}).get("parts") or []
    return "".join(
        str(p.get("text", ""))
        for p in parts
        if isinstance(p, dict) and not p.get("thought") and "text" in p
    ).strip()


def strip_html_and_timestamps(raw: str, max_chars: int | None = None) -> str:
    if not raw:
        return ""
    text = html.unescape(raw)
    text = re.sub(r"<(script|style)[^>]*>.*?</\1>", " ", text, flags=re.S | re.I)
    text = re.sub(r"<br\s*/?>|</p>|</div>|</li>|</h[1-6]>", "\n", text, flags=re.I)
    text = re.sub(r"<[^>]+>", " ", text)
    text = re.sub(r"\bWEBVTT\b", " ", text)
    text = re.sub(r"\d{1,2}:\d{2}:\d{2}[.,]\d{3}\s*-->\s*\d{1,2}:\d{2}:\d{2}[.,]\d{3}", " ", text)
    text = re.sub(r"\d{2}:\d{2}[.,]\d{3}\s*-->\s*\d{2}:\d{2}[.,]\d{3}", " ", text)
    text = re.sub(r"(?m)^\s*\d+\s*$", " ", text)
    text = re.sub(r"\bSPEAKER_\d+\b\s*\d{0,2}:?\d{2}:?\d{2}", " ", text)
    text = re.sub(r"\s+", " ", text).strip()
    if max_chars is not None and len(text) > max_chars:
        return text[:max_chars].rsplit(" ", 1)[0]
    return text


def parse_duration(raw: str) -> int:
    s = (raw or "").strip()
    if not s:
        return 0
    if s.isdigit():
        return int(s)
    parts = [p for p in s.split(":") if p.isdigit()]
    if len(parts) == 3:
        return int(parts[0]) * 3600 + int(parts[1]) * 60 + int(parts[2])
    if len(parts) == 2:
        return int(parts[0]) * 60 + int(parts[1])
    return 0


def parse_pub_date(raw: str) -> str:
    s = (raw or "").strip()
    if not s:
        return ""
    try:
        dt = parsedate_to_datetime(s)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc).strftime("%Y-%m-%d")
    except Exception:
        m = re.search(r"(\d{4}-\d{2}-\d{2})", s)
        return m.group(1) if m else ""


def format_display_date(iso_date: str) -> str:
    if not iso_date:
        return ""
    try:
        dt = datetime.strptime(iso_date[:10], "%Y-%m-%d")
        return dt.strftime("%b %d, %Y").replace(" 0", " ")
    except Exception:
        return iso_date[:10]


def make_episode_id(slug: str, guid: str, audio_url: str, title: str) -> str:
    key = f"{slug}|{(guid or audio_url or title).strip()}"
    return hashlib.sha256(key.encode("utf-8")).hexdigest()[:20]


def fetch_feed(feed: dict[str, str], ingested_at: str) -> list[dict[str, Any]]:
    slug = feed["slug"]
    try:
        with httpx.Client(timeout=25.0, follow_redirects=True, headers={"User-Agent": USER_AGENT}) as client:
            resp = client.get(feed["url"])
            resp.raise_for_status()
            xml_bytes = resp.content
    except Exception as exc:
        print(f"  [WARN] Feed failed for {slug}: {exc}")
        return []

    try:
        root = ET.fromstring(xml_bytes)
    except ET.ParseError as exc:
        print(f"  [WARN] XML parse error for {slug}: {exc}")
        return []

    channel_link = ""
    ch = root.find("channel")
    if ch is not None:
        channel_link = (ch.findtext("link") or "").strip()

    rows: list[dict[str, Any]] = []
    for item in root.findall(".//item"):
        title = (item.findtext("title") or "").strip()
        if not title:
            continue
        guid = (item.findtext("guid") or "").strip()
        link = (item.findtext("link") or "").strip()
        pub_date = parse_pub_date(item.findtext("pubDate") or "")
        desc = item.findtext("description") or ""

        encoded = ""
        dur_raw = ""
        audio_url = ""
        tx_candidates: list[tuple[int, str]] = []
        for child in item:
            tag = child.tag.lower()
            if tag.endswith("encoded") and child.text:
                encoded = child.text
            elif tag.endswith("duration") and child.text:
                dur_raw = child.text
            elif tag.endswith("enclosure"):
                u = (child.attrib.get("url") or "").strip()
                if u:
                    audio_url = u
            elif tag.endswith("transcript"):
                u = (child.attrib.get("url") or "").strip()
                mime = (child.attrib.get("type") or "").lower()
                if u:
                    prio = 1 if "text/plain" in mime else (2 if ("vtt" in mime or "srt" in mime) else (3 if "html" in mime else (9 if "json" in mime else 4)))
                    tx_candidates.append((prio, u))

        tx_url = sorted(tx_candidates, key=lambda x: x[0])[0][1] if tx_candidates else ""
        show_notes = strip_html_and_timestamps(encoded or desc, max_chars=8000)
        ep_url = link if link.startswith("http") else (channel_link if channel_link.startswith("http") else feed["homepage"])
        ep_id = make_episode_id(slug, guid, audio_url, title)

        rows.append({
            "episode_id": ep_id,
            "podcast_slug": slug,
            "podcast_name": feed["name"],
            "host_name": feed["host"],
            "feed_url": feed["url"],
            "episode_title": title,
            "published_date": pub_date,
            "duration_seconds": parse_duration(dur_raw),
            "episode_url": ep_url,
            "audio_enclosure_url": audio_url,
            "transcript_url": tx_url,
            "transcript_source": "show_notes_only",
            "show_notes_text": show_notes,
            "transcript_text": "",
            "transcript_word_count": 0,
            "ingested_at": ingested_at,
        })

    print(f"  [FEED] {slug:22s}: {len(rows):4d} episodes ({sum(1 for r in rows if r['transcript_url']):3d} tx tags)")
    return rows


def load_existing_transcripts() -> dict[str, tuple[str, str, int]]:
    try:
        ds = lance.dataset(EPISODES_URI, storage_options=STORAGE_OPTIONS)
        tbl = ds.to_table(columns=["episode_id", "transcript_source", "transcript_text", "transcript_word_count"])
        cache: dict[str, tuple[str, str, int]] = {}
        for row in tbl.to_pylist():
            src = row.get("transcript_source") or ""
            txt = row.get("transcript_text") or ""
            if src in ("podcast_transcript_tag", "gemini_audio_transcription") and len(txt) > 200:
                cache[row["episode_id"]] = (src, txt, int(row.get("transcript_word_count") or 0))
        print(f"  [CACHE] Loaded {len(cache)} existing transcripts from R2")
        return cache
    except Exception:
        print("  [CACHE] No existing episode table in R2 (fresh build)")
        return {}


def fetch_transcript_tag(ep: dict[str, Any]) -> tuple[str, str]:
    url = ep["transcript_url"]
    if not url:
        return ep["episode_id"], ""
    try:
        with httpx.Client(timeout=20.0, follow_redirects=True, headers={"User-Agent": USER_AGENT}) as client:
            resp = client.get(url)
            resp.raise_for_status()
            ctype = resp.headers.get("content-type", "").lower()
            raw = resp.text
        if "json" in ctype or raw.lstrip().startswith("{"):
            try:
                payload = json.loads(raw)
                segs = payload.get("segments") or []
                cleaned = " ".join(str(s.get("body") or s.get("text") or "").strip() for s in segs if isinstance(s, dict))
                cleaned = re.sub(r"\s+", " ", cleaned).strip()
            except Exception:
                cleaned = strip_html_and_timestamps(raw)
        else:
            cleaned = strip_html_and_timestamps(raw)
        return ep["episode_id"], cleaned[:65000]
    except Exception as exc:
        print(f"  [WARN] Transcript fetch failed ({ep['podcast_slug']} / {ep['episode_id'][:8]}): {exc}")
        return ep["episode_id"], ""


def score_episode(ep: dict[str, Any]) -> tuple[int, str]:
    blob = f"{ep['episode_title']} {ep['show_notes_text'][:700]}".lower()
    score = 0
    for kw, pts in [
        ("margin", 7), ("bill rate", 7), ("markup", 7), ("gross profit", 6), ("payroll", 6),
        ("bd", 5), ("business development", 6), ("sales", 4), ("vms", 6), ("msp", 6),
        ("direct hire", 5), ("temp", 5), ("contract", 4), ("ai", 4), ("automation", 5),
        ("sourcing", 5), ("redeployment", 6), ("founder", 4), ("ceo", 4), ("scaling", 4),
        ("revenue", 4), ("growth", 3), ("client", 3), ("healthcare", 5), ("industrial", 5),
        ("cash flow", 6), ("acquisition", 5), ("pricing", 6), ("commission", 5),
    ]:
        if kw in blob:
            score += pts
    dur = ep["duration_seconds"]
    if 900 <= dur <= 5400:
        score += 4
    elif 0 < dur < 600:
        score -= 5
    return score, ep["published_date"]


def select_audio_candidates(episodes: list[dict[str, Any]], total_limit: int) -> list[dict[str, Any]]:
    if total_limit <= 0:
        return []
    existing_counts: dict[str, int] = {}
    by_slug: dict[str, list[dict[str, Any]]] = {}
    for ep in episodes:
        if ep["transcript_source"] == "gemini_audio_transcription":
            existing_counts[ep["podcast_slug"]] = existing_counts.get(ep["podcast_slug"], 0) + 1
            continue
        if ep["transcript_source"] != "show_notes_only" or not ep["audio_enclosure_url"]:
            continue
        if ep["podcast_slug"] not in TRANSCRIBE_QUOTAS:
            continue
        if ep["published_date"] and ep["published_date"] < "2024-06-01":
            continue
        by_slug.setdefault(ep["podcast_slug"], []).append(ep)

    selected: list[dict[str, Any]] = []
    remaining = total_limit
    for slug, quota in TRANSCRIBE_QUOTAS.items():
        if remaining <= 0:
            break
        need = max(0, quota - existing_counts.get(slug, 0))
        if need == 0:
            continue
        pool = by_slug.get(slug, [])
        pool.sort(key=score_episode, reverse=True)
        take = min(need, remaining, len(pool))
        selected.extend(pool[:take])
        remaining -= take
    return selected


def transcribe_with_gemini(ep: dict[str, Any]) -> tuple[str, str]:
    if not GEMINI_API_KEY:
        raise RuntimeError("GEMINI_API_KEY is required")
    ep_id = ep["episode_id"]
    t0 = time.time()

    with tempfile.TemporaryDirectory() as tmp:
        in_path = Path(tmp) / "in.mp3"
        out_path = Path(tmp) / "out.mp3"

        with httpx.Client(timeout=60.0, follow_redirects=True, headers={"User-Agent": USER_AGENT}) as client:
            with client.stream("GET", ep["audio_enclosure_url"]) as resp:
                resp.raise_for_status()
                downloaded = 0
                with in_path.open("wb") as fh:
                    for chunk in resp.iter_bytes(chunk_size=131072):
                        fh.write(chunk)
                        downloaded += len(chunk)
                        if downloaded > 180 * 1024 * 1024:
                            raise RuntimeError("Audio file exceeded 180MB safety cap")

        subprocess.run(
            [FFMPEG_BIN, "-y", "-hide_banner", "-loglevel", "error", "-i", str(in_path),
             "-ac", "1", "-ar", "16000", "-b:a", "24k", "-t", "4200", str(out_path)],
            check=True, timeout=120,
        )
        size_bytes = out_path.stat().st_size
        audio_bytes = out_path.read_bytes()

        boundary = f"----stf_audio_{ep_id}"
        meta = json.dumps({"file": {"display_name": ep_id}}).encode("utf-8")
        body = (
            f"--{boundary}\r\nContent-Type: application/json; charset=UTF-8\r\n\r\n".encode("utf-8")
            + meta
            + f"\r\n--{boundary}\r\nContent-Type: audio/mpeg\r\n\r\n".encode("utf-8")
            + audio_bytes
            + f"\r\n--{boundary}--\r\n".encode("utf-8")
        )
        file_name = ""
        try:
            with httpx.Client(timeout=180.0) as client:
                up = client.post(
                    f"https://generativelanguage.googleapis.com/upload/v1beta/files?uploadType=multipart&key={GEMINI_API_KEY}",
                    headers={"Content-Type": f"multipart/related; boundary={boundary}"},
                    content=body,
                )
                up.raise_for_status()
                finfo = up.json().get("file") or {}
                file_name = str(finfo.get("name") or "")
                file_uri = str(finfo.get("uri") or "")
                state = str(finfo.get("state") or "")
                if not file_uri:
                    raise RuntimeError(f"Gemini upload returned no uri: {up.text[:200]}")

                for _ in range(12):
                    if state != "PROCESSING":
                        break
                    time.sleep(2.0)
                    st_resp = client.get(f"https://generativelanguage.googleapis.com/v1beta/{file_name}?key={GEMINI_API_KEY}")
                    if st_resp.status_code == 200:
                        state = str(st_resp.json().get("state") or "")

                gen_url = f"https://generativelanguage.googleapis.com/v1beta/models/{GEMINI_AUDIO_MODEL}:generateContent?key={GEMINI_API_KEY}"
                payload = {
                    "contents": [{
                        "parts": [
                            {"file_data": {"mime_type": "audio/mpeg", "file_uri": file_uri}},
                            {"text": "Provide a clean, accurate English transcript of this podcast interview. Output only the spoken transcript text with no timestamps or commentary."},
                        ]
                    }],
                    "generationConfig": {"temperature": 0.1},
                }
                for attempt in range(3):
                    gresp = client.post(gen_url, json=payload, timeout=300.0)
                    if gresp.status_code in (429, 500, 502, 503, 504) and attempt < 2:
                        time.sleep(4 * (attempt + 1))
                        continue
                    gresp.raise_for_status()
                    text = extract_gemini_text(gresp.json())
                    if not text:
                        raise RuntimeError("Empty Gemini transcript")
                    print(f"  [AUDIO OK] {ep['podcast_slug']:18s} | {size_bytes/1e6:4.1f}MB | {len(text.split()):5d}w | {time.time()-t0:5.1f}s | {ep['episode_title'][:54]}")
                    return ep_id, text[:65000]
        finally:
            if file_name:
                try:
                    with httpx.Client(timeout=20.0) as client:
                        client.delete(f"https://generativelanguage.googleapis.com/v1beta/{file_name}?key={GEMINI_API_KEY}")
                except Exception:
                    pass
    raise RuntimeError("Gemini transcription failed after retries")


def select_extraction_candidates(episodes: list[dict[str, Any]], limit: int) -> list[dict[str, Any]]:
    audio_eps = sorted(
        [e for e in episodes if e["transcript_source"] == "gemini_audio_transcription"],
        key=lambda e: e["published_date"],
        reverse=True,
    )
    tx_eps = [e for e in episodes if e["transcript_source"] == "podcast_transcript_tag" and e["transcript_word_count"] >= 400]
    tx_eps.sort(key=score_episode, reverse=True)
    tx_picked: list[dict[str, Any]] = []
    tx_seen: dict[str, int] = {}
    tx_caps = {"secrets_staffing": 10, "recruiting_evolution": 10, "resilient_recruiter": 10}
    for ep in tx_eps:
        s = ep["podcast_slug"]
        if tx_seen.get(s, 0) < tx_caps.get(s, 6):
            tx_picked.append(ep)
            tx_seen[s] = tx_seen.get(s, 0) + 1
        if len(tx_picked) >= 28:
            break

    notes_eps = [e for e in episodes if e["transcript_source"] == "show_notes_only" and len(e["show_notes_text"]) >= 420]
    notes_eps.sort(key=score_episode, reverse=True)
    notes_picked: list[dict[str, Any]] = []
    n_seen: dict[str, int] = {}
    n_caps = {"staffing_show": 4, "elite_recruiter": 4, "you_own_experience": 4, "rec_tech": 4, "recruiting_future": 4}
    for ep in notes_eps:
        s = ep["podcast_slug"]
        if n_seen.get(s, 0) < n_caps.get(s, 2):
            notes_picked.append(ep)
            n_seen[s] = n_seen.get(s, 0) + 1
        if len(notes_picked) >= 20:
            break

    combined: list[dict[str, Any]] = []
    seen_ids: set[str] = set()
    for ep in audio_eps + tx_picked + notes_picked:
        if ep["episode_id"] not in seen_ids:
            combined.append(ep)
            seen_ids.add(ep["episode_id"])
        if len(combined) >= limit:
            break
    return combined


def extract_playbook(ep: dict[str, Any], ingested_at: str) -> dict[str, Any] | None:
    source_text = ep["transcript_text"] or ""
    notes = ep["show_notes_text"] or ""
    if source_text:
        context = f"SHOW NOTES:\n{notes[:2200]}\n\nTRANSCRIPT EXCERPT:\n{source_text[:15000]}"
    else:
        context = f"SHOW NOTES:\n{notes[:8000]}"

    prompt = f"""You are a rigorous staffing & recruiting industry analyst extracting a concrete operator playbook from a public podcast interview.

CRITICAL GROUNDING RULES:
1. Extract ONLY facts explicitly stated in the source text. NEVER invent metrics, dollar values, company names, guest names, or quotes.
2. Set `is_substantive_playbook` to true ONLY if the episode offers actionable operational tactics, pricing/margin lessons, business development strategy, recruiting technology insight, or agency scaling advice for staffing/recruiting leaders.
3. `playbook_domain` MUST be exactly one of: {json.dumps(PLAYBOOK_DOMAINS)}
4. `operator_segment` MUST be exactly one of: {json.dumps(OPERATOR_SEGMENTS)}
5. `theme_tags`: array of 1 to 4 relevant tags strictly from: {json.dumps(ALLOWED_TAGS)}
6. `attributed_quote`: ONE crisp, factual sentence (<= 220 chars) copied faithfully from the source text (or lightly cleaned for filler words). Return "" if no crisp sentence exists.

METADATA:
- Podcast: {ep['podcast_name']} (Host: {ep['host_name']})
- Title: {ep['episode_title']}
- Published: {ep['published_date']}
- Transcript Source: {ep['transcript_source']}

SOURCE TEXT:
{context}

Return a single JSON object (NOT an array) with keys:
is_substantive_playbook (bool),
guest_name (str),
company_name (str),
playbook_domain (str),
operator_segment (str),
core_tactic (str, 1-2 crisp sentences),
metrics_or_benchmarks (str, 1 sentence or "None stated"),
risk_or_mistake_to_avoid (str, 1-2 crisp sentences),
theme_tags (list[str]),
attributed_quote (str).
"""
    gen_url = f"https://generativelanguage.googleapis.com/v1beta/models/{GEMINI_EXTRACT_MODEL}:generateContent?key={GEMINI_API_KEY}"
    payload = {
        "systemInstruction": {"parts": [{"text": "Return a single valid JSON object only. Never fabricate facts."}]},
        "contents": [{"parts": [{"text": prompt}]}],
        "generationConfig": {"temperature": 0.15, "responseMimeType": "application/json"},
    }
    try:
        data: Any = None
        for attempt in range(3):
            with httpx.Client(timeout=75.0) as client:
                resp = client.post(gen_url, json=payload)
            if resp.status_code in (429, 500, 502, 503, 504) and attempt < 2:
                time.sleep(3 * (attempt + 1))
                continue
            resp.raise_for_status()
            data = json.loads(extract_gemini_text(resp.json()))
            break
        if isinstance(data, list):
            data = data[0] if data else None
        if not isinstance(data, dict) or not data.get("is_substantive_playbook"):
            return None
    except Exception as exc:
        print(f"  [WARN] Playbook extraction failed ({ep['episode_id'][:8]}): {exc}")
        return None

    domain = str(data.get("playbook_domain") or "")
    if domain not in PLAYBOOK_DOMAINS:
        domain = "Business Development & Signal Selling"
    seg = str(data.get("operator_segment") or "")
    if seg not in OPERATOR_SEGMENTS:
        seg = "Agency Founder / CEO"
    tags = [str(t) for t in (data.get("theme_tags") or []) if str(t) in ALLOWED_TAGS][:4]
    quote = str(data.get("attributed_quote") or "").strip().strip('"“”\'‘’').strip()
    if len(quote) > 260:
        quote = quote[:257].rsplit(" ", 1)[0] + "…"

    disp_date = format_display_date(ep["published_date"])
    attribution = f"{ep['podcast_name']} ({ep['host_name']})" + (f", {disp_date}" if disp_date else "")

    return {
        "playbook_id": f"pbk-{ep['episode_id']}",
        "episode_id": ep["episode_id"],
        "podcast_slug": ep["podcast_slug"],
        "podcast_name": ep["podcast_name"],
        "host_name": ep["host_name"],
        "episode_title": ep["episode_title"],
        "published_date": ep["published_date"],
        "episode_url": ep["episode_url"],
        "transcript_source": ep["transcript_source"],
        "guest_name": str(data.get("guest_name") or "Not disclosed").strip()[:120],
        "company_name": str(data.get("company_name") or "Not disclosed").strip()[:140],
        "playbook_domain": domain,
        "operator_segment": seg,
        "core_tactic": str(data.get("core_tactic") or "").strip()[:480],
        "metrics_or_benchmarks": str(data.get("metrics_or_benchmarks") or "None stated").strip()[:320],
        "risk_or_mistake_to_avoid": str(data.get("risk_or_mistake_to_avoid") or "").strip()[:480],
        "theme_tags": "|".join(tags),
        "attributed_quote": quote,
        "source_attribution_line": attribution,
        "ingested_at": ingested_at,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Ingest staffing & recruiting podcasts to R2 Lance.")
    parser.add_argument("--transcript-tag-limit", type=int, default=120)
    parser.add_argument("--transcribe-limit", type=int, default=14)
    parser.add_argument("--extract-limit", type=int, default=60)
    args = parser.parse_args()

    ingested_at = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    print(f"[1/5] Fetching {len(FEEDS)} staffing & recruiting podcast RSS feeds in parallel...")
    all_eps: list[dict[str, Any]] = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
        for res in pool.map(lambda f: fetch_feed(f, ingested_at), FEEDS):
            all_eps.extend(res)

    deduped = {e["episode_id"]: e for e in all_eps}
    episodes = sorted(deduped.values(), key=lambda e: e["published_date"], reverse=True)
    print(f"  Total unique episodes parsed: {len(episodes):,}")

    cached = load_existing_transcripts()
    for ep in episodes:
        hit = cached.get(ep["episode_id"])
        if hit:
            ep["transcript_source"], ep["transcript_text"], ep["transcript_word_count"] = hit

    print(f"[2/5] Fetching up to {args.transcript_tag_limit} native <podcast:transcript> files...")
    tag_candidates = [e for e in episodes if e["transcript_url"] and e["transcript_source"] == "show_notes_only"][:args.transcript_tag_limit]
    ep_map = {e["episode_id"]: e for e in episodes}
    fetched_tags = 0
    with concurrent.futures.ThreadPoolExecutor(max_workers=10) as pool:
        for eid, txt in pool.map(fetch_transcript_tag, tag_candidates):
            if len(txt) > 300:
                ep = ep_map[eid]
                ep["transcript_source"] = "podcast_transcript_tag"
                ep["transcript_text"] = txt
                ep["transcript_word_count"] = len(txt.split())
                fetched_tags += 1
    print(f"  Fetched {fetched_tags} native transcripts (total tag transcripts: {sum(1 for e in episodes if e['transcript_source']=='podcast_transcript_tag')})")

    audio_candidates = select_audio_candidates(episodes, args.transcribe_limit)
    print(f"[3/5] Transcribing {len(audio_candidates)} flagship episodes via ffmpeg + Gemini Audio Files API...")
    audio_ok = 0
    audio_fail = 0
    with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
        futs = {pool.submit(transcribe_with_gemini, e): e for e in audio_candidates}
        for fut in concurrent.futures.as_completed(futs):
            ref = futs[fut]
            try:
                eid, txt = fut.result()
                if len(txt) > 200:
                    ep = ep_map[eid]
                    ep["transcript_source"] = "gemini_audio_transcription"
                    ep["transcript_text"] = txt
                    ep["transcript_word_count"] = len(txt.split())
                    audio_ok += 1
            except Exception as exc:
                audio_fail += 1
                print(f"  [AUDIO ERR] {ref['podcast_slug']} / {ref['episode_title'][:48]}: {exc}")
    print(f"  Audio transcription summary: ok={audio_ok}, failed={audio_fail}, total_audio={sum(1 for e in episodes if e['transcript_source']=='gemini_audio_transcription')}")

    print(f"[4/5] Writing {len(episodes):,} episodes to {EPISODES_URI} ...")
    lance.write_dataset(
        pa.Table.from_pylist(episodes, schema=EPISODE_SCHEMA),
        EPISODES_URI,
        mode="overwrite",
        data_storage_version="2.1",
        storage_options=STORAGE_OPTIONS,
    )

    ext_candidates = select_extraction_candidates(episodes, args.extract_limit)
    print(f"[5/5] Extracting structured playbooks from {len(ext_candidates)} episodes ({GEMINI_EXTRACT_MODEL})...")
    playbooks: list[dict[str, Any]] = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=6) as pool:
        for res in pool.map(lambda e: extract_playbook(e, ingested_at), ext_candidates):
            if res is not None:
                playbooks.append(res)

    playbooks.sort(key=lambda p: p["published_date"], reverse=True)
    if not playbooks:
        raise RuntimeError("Zero playbooks extracted!")

    lance.write_dataset(
        pa.Table.from_pylist(playbooks, schema=PLAYBOOK_SCHEMA),
        PLAYBOOKS_URI,
        mode="overwrite",
        data_storage_version="2.1",
        storage_options=STORAGE_OPTIONS,
    )
    print("\n=== SUMMARY ===")
    print(f"  episodes_total: {len(episodes):,}")
    print(f"  episodes[gemini_audio_transcription]: {sum(1 for e in episodes if e['transcript_source']=='gemini_audio_transcription')}")
    print(f"  episodes[podcast_transcript_tag]: {sum(1 for e in episodes if e['transcript_source']=='podcast_transcript_tag')}")
    print(f"  playbooks: {len(playbooks)} across {len({p['podcast_slug'] for p in playbooks})} shows & {len({p['playbook_domain'] for p in playbooks})} domains")
    print(f"  playbooks_with_quote: {sum(1 for p in playbooks if p['attributed_quote'])}")


if __name__ == "__main__":
    main()
