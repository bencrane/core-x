#!/usr/bin/env python3
"""Brand-neutral public podcast RSS, transcript, audio transcription, and structured
business-transition case-study extraction pipeline.

Outputs two Gen-3 Lance v2.1 datasets to Cloudflare R2 `data-sink`:
  - s3://data-sink/active/public_podcast_episodes
  - s3://data-sink/active/business_transition_case_studies

Supports incremental execution: if `public_podcast_episodes` already exists in R2,
previously fetched or audio-transcribed transcripts are reused and never re-transcribed.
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
OPENAI_API_KEY = os.environ.get("OPENAI_API_KEY", "")
GEMINI_API_KEY = os.environ.get("GEMINI_API_KEY", "")
GEMINI_AUDIO_MODEL = os.environ.get("GEMINI_AUDIO_MODEL", "gemini-3-flash-preview")
GEMINI_EXTRACT_MODEL = os.environ.get("GEMINI_EXTRACT_MODEL", "gemini-3-flash-preview")
FFMPEG_BIN = os.environ.get("FFMPEG_BIN", "/opt/homebrew/bin/ffmpeg")

AUDIO_TRANSCRIPT_SOURCES = ("openai_audio_transcription", "gemini_audio_transcription")


def extract_gemini_text(resp_json: dict[str, Any]) -> str:
    cands = resp_json.get("candidates") or []
    if not cands:
        return ""
    parts = (cands[0].get("content") or {}).get("parts") or []
    return "".join(str(p.get("text", "")) for p in parts if isinstance(p, dict) and not p.get("thought") and "text" in p).strip()

EPISODES_URI = f"s3://{BUCKET}/active/public_podcast_episodes"
CASES_URI = f"s3://{BUCKET}/active/business_transition_case_studies"

USER_AGENT = "PublicPodcastCatalog/1.0 (+https://github.com/bencrane/core-x)"

FEEDS: list[dict[str, str]] = [
    {
        "slug": "built_to_sell",
        "name": "Built to Sell Radio",
        "host": "John Warrillow",
        "url": "https://rss.libsyn.com/shows/66633/destinations/269159.xml",
        "homepage": "https://builttosell.com/radio/",
    },
    {
        "slug": "acquiring_minds",
        "name": "Acquiring Minds",
        "host": "Will Smith",
        "url": "https://feeds.transistor.fm/acquiring-minds",
        "homepage": "https://acquiringminds.co/",
    },
    {
        "slug": "the_exit",
        "name": "The Exit",
        "host": "The Exit Editorial",
        "url": "https://rss.buzzsprout.com/2632955.rss",
        "homepage": "https://flippa.com/podcast",
    },
    {
        "slug": "think_like_an_owner",
        "name": "Think Like an Owner",
        "host": "Alex Bridgeman",
        "url": "https://rss.libsyn.com/shows/585035/destinations/5075260.xml",
        "homepage": "https://tlaopodcast.com/",
    },
    {
        "slug": "how2exit",
        "name": "How2Exit",
        "host": "Ronald P. Skelton",
        "url": "https://www.spreaker.com/show/4859429/episodes/feed",
        "homepage": "https://www.how2exit.com/",
    },
    {
        "slug": "the_deal_board",
        "name": "The Deal Board",
        "host": "Andy Cagnetta & JT Tatem",
        "url": "https://rss.libsyn.com/shows/518538/destinations/4450253.xml",
        "homepage": "https://thedealboardpodcast.com/",
    },
    {
        "slug": "exit_insights",
        "name": "Exit Insights",
        "host": "Darryl Bates-Brownsword",
        "url": "https://rss.buzzsprout.com/2508033.rss",
        "homepage": "https://successionplus.co.uk/exit-insights-podcast/",
    },
    {
        "slug": "jackquisitions",
        "name": "JackQuisitions",
        "host": "Jack Carr",
        "url": "https://rss.buzzsprout.com/2518396.rss",
        "homepage": "https://www.buzzsprout.com/2518396",
    },
]

TRANSCRIBE_QUOTAS: dict[str, int] = {
    "built_to_sell": 8,
    "acquiring_minds": 5,
    "think_like_an_owner": 4,
    "the_deal_board": 3,
}

VERTICAL_SECTORS = [
    "Trades & Mechanical",
    "Manufacturing & Industrial",
    "Healthcare & Dental",
    "Logistics & Distribution",
    "Facility & Environmental Services",
    "B2B & Professional Services",
    "Software & Digital Commerce",
    "Consumer, Auto & Multi-Site",
]

BUYER_ARCHETYPES = [
    "Private Equity Platform",
    "Strategic Acquirer",
    "Search Fund / Independent Sponsor",
    "SBA Individual Buyer",
    "ESOP / Management Buyout",
    "Advisory / Multi-Deal",
]

ALLOWED_TAGS = [
    "Cash at Close",
    "Seller Note",
    "Earnout",
    "Rollover Equity",
    "PropCo Real Estate",
    "SBA 7(a)",
    "Unsolicited Inbound LOI",
    "Asset Sale",
    "Stock Sale",
    "Working Capital Peg",
    "QoE / Diligence",
    "Customer Concentration",
    "Management Transition",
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

CASE_SCHEMA = pa.schema([
    ("case_id", pa.string()),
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
    ("vertical_sector", pa.string()),
    ("naics_4digit", pa.string()),
    ("buyer_archetype", pa.string()),
    ("deal_size_note", pa.string()),
    ("multiple_note", pa.string()),
    ("deal_structure_tags", pa.string()),
    ("trigger_event", pa.string()),
    ("diligence_lesson", pa.string()),
    ("owner_takeaway", pa.string()),
    ("attributed_quote", pa.string()),
    ("source_attribution_line", pa.string()),
    ("ingested_at", pa.string()),
])


def strip_html_and_timestamps(raw: str, max_chars: int | None = None) -> str:
    if not raw:
        return ""
    text = html.unescape(raw)
    text = re.sub(r"<(script|style)[^>]*>.*?</\1>", " ", text, flags=re.S | re.I)
    text = re.sub(r"<br\s*/?>|</p>|</div>|</li>|</h[1-6]>", "\n", text, flags=re.I)
    text = re.sub(r"<[^>]+>", " ", text)
    # Strip WebVTT / SRT headers, cue indices, and timestamps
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
                    # Prefer plain text/vtt/srt/html over json
                    if "text/plain" in mime:
                        prio = 1
                    elif "vtt" in mime or "srt" in mime:
                        prio = 2
                    elif "html" in mime:
                        prio = 3
                    elif "json" in mime:
                        prio = 9
                    else:
                        prio = 4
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

    print(f"  [FEED] {slug:22s}: {len(rows):4d} episodes ({sum(1 for r in rows if r['transcript_url']):3d} with transcript tag)")
    return rows


def load_existing_transcripts() -> dict[str, tuple[str, str, int]]:
    try:
        ds = lance.dataset(EPISODES_URI, storage_options=STORAGE_OPTIONS)
        tbl = ds.to_table(columns=["episode_id", "transcript_source", "transcript_text", "transcript_word_count"])
        cache: dict[str, tuple[str, str, int]] = {}
        for row in tbl.to_pylist():
            src = row.get("transcript_source") or ""
            txt = row.get("transcript_text") or ""
            if src in ("podcast_transcript_tag", *AUDIO_TRANSCRIPT_SOURCES) and len(txt) > 200:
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


def score_flagship_episode(ep: dict[str, Any]) -> tuple[int, str]:
    title = ep["episode_title"].lower()
    notes = ep["show_notes_text"].lower()
    blob = f"{title} {notes[:600]}"
    score = 0
    for kw, pts in [
        ("sold", 5), ("sell", 4), ("exit", 5), ("acquisition", 4), ("acquiring", 3),
        ("ebitda", 6), ("earnout", 6), ("seller note", 6), ("loi", 5), ("valuation", 4),
        ("roll-up", 4), ("rollup", 4), ("private equity", 4), ("sba", 3), ("clause", 4),
        ("multiple", 4), ("m&a", 3), ("deal", 2), ("buyer", 3), ("$", 3), ("million", 4),
        ("hvac", 3), ("manufacturing", 3), ("plumbing", 3), ("dental", 3), ("roofing", 3),
        ("trucking", 3), ("logistics", 3), ("clinic", 3), ("agency", 2),
    ]:
        if kw in blob:
            score += pts
    dur = ep["duration_seconds"]
    if 900 <= dur <= 5400:
        score += 4
    elif dur > 0 and dur < 600:
        score -= 5
    return score, ep["published_date"]


def select_audio_candidates(episodes: list[dict[str, Any]], total_limit: int) -> list[dict[str, Any]]:
    selected: list[dict[str, Any]] = []
    if total_limit <= 0:
        return selected

    # Subtract already-transcribed audio counts per show so incremental reruns fill gaps
    existing_counts: dict[str, int] = {}
    by_slug: dict[str, list[dict[str, Any]]] = {}
    for ep in episodes:
        if ep["transcript_source"] in AUDIO_TRANSCRIPT_SOURCES:
            existing_counts[ep["podcast_slug"]] = existing_counts.get(ep["podcast_slug"], 0) + 1
            continue
        if ep["transcript_source"] != "show_notes_only":
            continue
        if not ep["audio_enclosure_url"]:
            continue
        if ep["podcast_slug"] not in TRANSCRIBE_QUOTAS:
            continue
        # Only consider reasonably recent episodes (since 2024) for relevance
        if ep["published_date"] and ep["published_date"] < "2024-01-01":
            continue
        by_slug.setdefault(ep["podcast_slug"], []).append(ep)

    remaining = total_limit
    for slug, quota in TRANSCRIBE_QUOTAS.items():
        if remaining <= 0:
            break
        need = max(0, quota - existing_counts.get(slug, 0))
        if need == 0:
            continue
        pool = by_slug.get(slug, [])
        pool.sort(key=score_flagship_episode, reverse=True)
        take = min(need, remaining, len(pool))
        selected.extend(pool[:take])
        remaining -= take

    return selected


def _transcribe_with_gemini(audio_bytes: bytes, ep_id: str) -> str:
    boundary = f"----oe_audio_{ep_id}"
    meta = json.dumps({"file": {"display_name": ep_id}}).encode("utf-8")
    body = (
        f"--{boundary}\r\n"
        "Content-Type: application/json; charset=UTF-8\r\n\r\n"
    ).encode("utf-8") + meta + (
        f"\r\n--{boundary}\r\n"
        "Content-Type: audio/mpeg\r\n\r\n"
    ).encode("utf-8") + audio_bytes + f"\r\n--{boundary}--\r\n".encode("utf-8")

    upload_url = f"https://generativelanguage.googleapis.com/upload/v1beta/files?uploadType=multipart&key={GEMINI_API_KEY}"
    file_name = ""
    file_uri = ""
    try:
        with httpx.Client(timeout=180.0) as client:
            up = client.post(
                upload_url,
                headers={"Content-Type": f"multipart/related; boundary={boundary}"},
                content=body,
            )
            up.raise_for_status()
            finfo = up.json().get("file") or {}
            file_name = str(finfo.get("name") or "")
            file_uri = str(finfo.get("uri") or "")
            state = str(finfo.get("state") or "")
            if not file_uri:
                raise RuntimeError(f"Gemini upload returned no file uri: {up.text[:240]}")

            # Poll briefly if file is still processing
            for _ in range(12):
                if state != "PROCESSING":
                    break
                time.sleep(2.0)
                st_resp = client.get(f"https://generativelanguage.googleapis.com/v1beta/{file_name}?key={GEMINI_API_KEY}")
                if st_resp.status_code == 200:
                    state = str(st_resp.json().get("state") or "")

            gen_url = f"https://generativelanguage.googleapis.com/v1beta/models/{GEMINI_AUDIO_MODEL}:generateContent?key={GEMINI_API_KEY}"
            gen_payload = {
                "contents": [{
                    "parts": [
                        {"file_data": {"mime_type": "audio/mpeg", "file_uri": file_uri}},
                        {"text": "Provide a clean, accurate, verbatim English transcript of this podcast interview. Output only the spoken transcript text with no commentary or timestamps."},
                    ]
                }],
                "generationConfig": {"temperature": 0.1},
            }
            for attempt in range(3):
                gresp = client.post(gen_url, json=gen_payload, timeout=300.0)
                if gresp.status_code in (429, 500, 502, 503, 504) and attempt < 2:
                    time.sleep(4 * (attempt + 1))
                    continue
                gresp.raise_for_status()
                text = extract_gemini_text(gresp.json())
                if not text:
                    raise RuntimeError("Empty Gemini transcript response")
                return text
    finally:
        if file_name:
            try:
                with httpx.Client(timeout=20.0) as client:
                    client.delete(f"https://generativelanguage.googleapis.com/v1beta/{file_name}?key={GEMINI_API_KEY}")
            except Exception:
                pass
    raise RuntimeError("Gemini transcription exhausted retries")


def transcribe_episode_audio(ep: dict[str, Any]) -> tuple[str, str, str]:
    audio_url = ep["audio_enclosure_url"]
    ep_id = ep["episode_id"]
    if not GEMINI_API_KEY and not OPENAI_API_KEY:
        raise RuntimeError("GEMINI_API_KEY or OPENAI_API_KEY is required for audio transcription")

    t0 = time.time()
    with tempfile.TemporaryDirectory() as tmp:
        in_path = Path(tmp) / "in.mp3"
        out_path = Path(tmp) / "out.mp3"

        with httpx.Client(timeout=60.0, follow_redirects=True, headers={"User-Agent": USER_AGENT}) as client:
            with client.stream("GET", audio_url) as resp:
                resp.raise_for_status()
                downloaded = 0
                with in_path.open("wb") as fh:
                    for chunk in resp.iter_bytes(chunk_size=131072):
                        fh.write(chunk)
                        downloaded += len(chunk)
                        if downloaded > 180 * 1024 * 1024:
                            raise RuntimeError("Audio file exceeded 180MB safety cap")

        # Downsample to mono 16kHz 24kbps (cap at 70 minutes = ~12.6MB)
        cmd = [
            FFMPEG_BIN, "-y", "-hide_banner", "-loglevel", "error",
            "-i", str(in_path), "-ac", "1", "-ar", "16000", "-b:a", "24k",
            "-t", "4200", str(out_path),
        ]
        subprocess.run(cmd, check=True, timeout=120)

        size_bytes = out_path.stat().st_size
        if size_bytes > 24 * 1024 * 1024:
            out_small = Path(tmp) / "out_small.mp3"
            subprocess.run(
                [FFMPEG_BIN, "-y", "-hide_banner", "-loglevel", "error", "-i", str(in_path),
                 "-ac", "1", "-ar", "16000", "-b:a", "16k", "-t", "3600", str(out_small)],
                check=True, timeout=120,
            )
            out_path = out_small
            size_bytes = out_path.stat().st_size

        audio_bytes = out_path.read_bytes()
        text = ""
        src_label = "gemini_audio_transcription"
        if GEMINI_API_KEY:
            text = _transcribe_with_gemini(audio_bytes, ep_id)
        else:
            src_label = "openai_audio_transcription"
            headers = {"Authorization": f"Bearer {OPENAI_API_KEY}"}
            last_err = ""
            for model in ("gpt-4o-mini-transcribe", "whisper-1"):
                try:
                    with httpx.Client(timeout=240.0) as client:
                        resp = client.post(
                            "https://api.openai.com/v1/audio/transcriptions",
                            headers=headers,
                            data={"model": model, "response_format": "text", "language": "en"},
                            files={"file": ("episode.mp3", audio_bytes, "audio/mpeg")},
                        )
                    if resp.status_code in (400, 404) and model == "gpt-4o-mini-transcribe":
                        last_err = f"{model} HTTP {resp.status_code}: {resp.text[:160]}"
                        continue
                    resp.raise_for_status()
                    text = resp.text.strip()
                    break
                except Exception as exc:
                    last_err = f"{model}: {exc}"
                    if model == "whisper-1":
                        raise RuntimeError(last_err) from exc
            if not text:
                raise RuntimeError(last_err or "Empty transcription response")

        dt = time.time() - t0
        wc = len(text.split())
        print(f"  [AUDIO OK] {src_label[:6]} | {ep['podcast_slug']:20s} | {size_bytes/1e6:4.1f}MB | {wc:5d}w | {dt:5.1f}s | {ep['episode_title'][:54]}")
        return ep_id, text[:65000], src_label


def select_extraction_candidates(episodes: list[dict[str, Any]], limit: int) -> list[dict[str, Any]]:
    audio_eps = sorted(
        [e for e in episodes if e["transcript_source"] in AUDIO_TRANSCRIPT_SOURCES],
        key=lambda e: e["published_date"],
        reverse=True,
    )
    tx_tag_eps = [e for e in episodes if e["transcript_source"] == "podcast_transcript_tag" and e["transcript_word_count"] >= 400]
    tx_tag_eps.sort(key=score_flagship_episode, reverse=True)

    # Diversify transcript-tag selection across the_exit, how2exit, jackquisitions
    tx_picked: list[dict[str, Any]] = []
    seen_tx_slugs: dict[str, int] = {}
    caps = {"the_exit": 12, "how2exit": 8, "jackquisitions": 5}
    for ep in tx_tag_eps:
        s = ep["podcast_slug"]
        cap = caps.get(s, 5)
        if seen_tx_slugs.get(s, 0) < cap:
            tx_picked.append(ep)
            seen_tx_slugs[s] = seen_tx_slugs.get(s, 0) + 1
        if len(tx_picked) >= 25:
            break

    notes_eps = [
        e for e in episodes
        if e["transcript_source"] == "show_notes_only" and len(e["show_notes_text"]) >= 450
    ]
    notes_eps.sort(key=score_flagship_episode, reverse=True)
    notes_picked: list[dict[str, Any]] = []
    seen_note_slugs: dict[str, int] = {}
    note_caps = {"built_to_sell": 4, "acquiring_minds": 3, "think_like_an_owner": 3, "the_deal_board": 3, "exit_insights": 4}
    for ep in notes_eps:
        s = ep["podcast_slug"]
        cap = note_caps.get(s, 2)
        if seen_note_slugs.get(s, 0) < cap:
            notes_picked.append(ep)
            seen_note_slugs[s] = seen_note_slugs.get(s, 0) + 1
        if len(notes_picked) >= 17:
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


def extract_case_study(ep: dict[str, Any], ingested_at: str) -> dict[str, Any] | None:
    if not GEMINI_API_KEY and not OPENAI_API_KEY:
        raise RuntimeError("GEMINI_API_KEY or OPENAI_API_KEY required for structured extraction")

    source_text = ep["transcript_text"] or ""
    notes = ep["show_notes_text"] or ""
    if source_text:
        context_body = f"SHOW NOTES:\n{notes[:2200]}\n\nTRANSCRIPT EXCERPT:\n{source_text[:15000]}"
    else:
        context_body = f"SHOW NOTES:\n{notes[:8000]}"

    prompt = f"""You are a rigorous business-transaction archivist extracting structured facts from a public podcast episode.

CRITICAL GROUNDING RULES:
1. Extract ONLY facts explicitly stated in the provided text. NEVER invent revenue, EBITDA, multiples, valuations, deal terms, guest names, company names, or quotes.
2. If a financial figure or multiple is NOT explicitly stated in the text, set it to "Not disclosed".
3. Set `is_substantive_case` to true ONLY if the episode discusses a real business exit, sale, acquisition, ownership transition, valuation, or substantive deal-structure lesson. Set false for pure promos, short trailers, or generic news roundups.
4. `attributed_quote`: Provide ONE short, clear sentence (<= 220 chars) copied faithfully (or lightly trimmed for filler words like 'um'/'uh') from the provided text. If no crisp, factual sentence exists, return "".
5. `vertical_sector` MUST be exactly one of: {json.dumps(VERTICAL_SECTORS)}
6. `buyer_archetype` MUST be exactly one of: {json.dumps(BUYER_ARCHETYPES)}
7. `deal_structure_tags`: array of 1 to 4 relevant tags strictly chosen from: {json.dumps(ALLOWED_TAGS)} (empty array if none clearly apply).
8. `naics_4digit`: best-fit 4-digit NAICS code string (e.g. "2382", "3327", "6212", "5415", "4841") or "" if ambiguous.

EPISODE METADATA:
- Podcast: {ep['podcast_name']} (Host: {ep['host_name']})
- Title: {ep['episode_title']}
- Published: {ep['published_date']}
- Transcript Source: {ep['transcript_source']}

SOURCE TEXT:
{context_body}

Return a single JSON object with keys:
is_substantive_case (bool),
guest_name (str),
company_name (str),
vertical_sector (str),
naics_4digit (str),
buyer_archetype (str),
deal_size_note (str),
multiple_note (str),
deal_structure_tags (list[str]),
trigger_event (str, 1 concise sentence),
diligence_lesson (str, 1-2 concise sentences),
owner_takeaway (str, 1-2 crisp sentences written for a controlling business owner),
attributed_quote (str).
"""
    try:
        if GEMINI_API_KEY:
            gen_url = f"https://generativelanguage.googleapis.com/v1beta/models/{GEMINI_EXTRACT_MODEL}:generateContent?key={GEMINI_API_KEY}"
            g_payload = {
                "systemInstruction": {"parts": [{"text": "Return valid JSON only. Never fabricate facts or figures."}]},
                "contents": [{"parts": [{"text": prompt}]}],
                "generationConfig": {"temperature": 0.15, "responseMimeType": "application/json"},
            }
            data = None
            for attempt in range(3):
                with httpx.Client(timeout=60.0) as client:
                    resp = client.post(gen_url, json=g_payload)
                if resp.status_code in (429, 500, 502, 503, 504) and attempt < 2:
                    time.sleep(3 * (attempt + 1))
                    continue
                resp.raise_for_status()
                raw_txt = extract_gemini_text(resp.json())
                data = json.loads(raw_txt)
                break
            if data is None:
                raise RuntimeError("Gemini extraction exhausted retries")
        else:
            payload = {
                "model": "gpt-4.1-mini",
                "temperature": 0.15,
                "response_format": {"type": "json_object"},
                "messages": [
                    {"role": "system", "content": "Return valid JSON only. Never fabricate facts or figures."},
                    {"role": "user", "content": prompt},
                ],
            }
            with httpx.Client(timeout=45.0) as client:
                resp = client.post(
                    "https://api.openai.com/v1/chat/completions",
                    headers={
                        "Authorization": f"Bearer {OPENAI_API_KEY}",
                        "Content-Type": "application/json",
                    },
                    json=payload,
                )
                resp.raise_for_status()
                data = json.loads(resp.json()["choices"][0]["message"]["content"])
    except Exception as exc:
        print(f"  [WARN] Extraction failed for {ep['episode_id'][:8]}: {exc}")
        return None

    if not data.get("is_substantive_case"):
        return None

    sector = str(data.get("vertical_sector") or "")
    if sector not in VERTICAL_SECTORS:
        sector = "B2B & Professional Services"

    buyer = str(data.get("buyer_archetype") or "")
    if buyer not in BUYER_ARCHETYPES:
        buyer = "Advisory / Multi-Deal"

    raw_tags = data.get("deal_structure_tags") or []
    tags = [str(t) for t in raw_tags if str(t) in ALLOWED_TAGS][:4]

    quote = str(data.get("attributed_quote") or "").strip().strip('"“”\'‘’').strip()
    if len(quote) > 260:
        quote = quote[:257].rsplit(" ", 1)[0] + "…"

    naics = re.sub(r"\D", "", str(data.get("naics_4digit") or ""))[:4]
    if len(naics) != 4:
        naics = ""

    disp_date = format_display_date(ep["published_date"])
    attribution = f"{ep['podcast_name']} ({ep['host_name']})"
    if disp_date:
        attribution += f", {disp_date}"

    return {
        "case_id": f"case-{ep['episode_id']}",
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
        "vertical_sector": sector,
        "naics_4digit": naics,
        "buyer_archetype": buyer,
        "deal_size_note": str(data.get("deal_size_note") or "Not disclosed").strip()[:140],
        "multiple_note": str(data.get("multiple_note") or "Not disclosed").strip()[:120],
        "deal_structure_tags": "|".join(tags),
        "trigger_event": str(data.get("trigger_event") or "").strip()[:360],
        "diligence_lesson": str(data.get("diligence_lesson") or "").strip()[:520],
        "owner_takeaway": str(data.get("owner_takeaway") or "").strip()[:520],
        "attributed_quote": quote,
        "source_attribution_line": attribution,
        "ingested_at": ingested_at,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Ingest public business-exit podcasts to R2 Lance.")
    parser.add_argument("--transcript-tag-limit", type=int, default=120)
    parser.add_argument("--transcribe-limit", type=int, default=20)
    parser.add_argument("--extract-limit", type=int, default=60)
    args = parser.parse_args()

    ingested_at = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    print(f"[1/5] Fetching {len(FEEDS)} public podcast RSS feeds in parallel...")
    all_episodes: list[dict[str, Any]] = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
        futs = [pool.submit(fetch_feed, f, ingested_at) for f in FEEDS]
        for fut in concurrent.futures.as_completed(futs):
            all_episodes.extend(fut.result())

    # Deduplicate by episode_id
    deduped: dict[str, dict[str, Any]] = {}
    for ep in all_episodes:
        deduped[ep["episode_id"]] = ep
    episodes = sorted(deduped.values(), key=lambda e: e["published_date"], reverse=True)
    print(f"  Total unique episodes parsed: {len(episodes):,}")

    # Load incremental transcript cache
    cached = load_existing_transcripts()
    for ep in episodes:
        hit = cached.get(ep["episode_id"])
        if hit:
            ep["transcript_source"], ep["transcript_text"], ep["transcript_word_count"] = hit

    # Stage 2: Native <podcast:transcript> fetch
    print(f"[2/5] Fetching up to {args.transcript_tag_limit} native <podcast:transcript> feeds...")
    tag_candidates = [
        e for e in episodes
        if e["transcript_url"] and e["transcript_source"] == "show_notes_only"
    ][:args.transcript_tag_limit]
    fetched_tags = 0
    ep_map = {e["episode_id"]: e for e in episodes}
    with concurrent.futures.ThreadPoolExecutor(max_workers=10) as pool:
        futs = [pool.submit(fetch_transcript_tag, e) for e in tag_candidates]
        for fut in concurrent.futures.as_completed(futs):
            eid, txt = fut.result()
            if len(txt) > 300:
                ep = ep_map[eid]
                ep["transcript_source"] = "podcast_transcript_tag"
                ep["transcript_text"] = txt
                ep["transcript_word_count"] = len(txt.split())
                fetched_tags += 1
    print(f"  Fetched {fetched_tags} native transcripts (total cached+new with tags: {sum(1 for e in episodes if e['transcript_source']=='podcast_transcript_tag')})")

    # Stage 3: Audio download + ffmpeg downsample + OpenAI audio transcription
    audio_candidates = select_audio_candidates(episodes, args.transcribe_limit)
    print(f"[3/5] Transcribing {len(audio_candidates)} flagship episodes via ffmpeg + {'Gemini' if GEMINI_API_KEY else 'OpenAI'} Audio API...")
    audio_ok = 0
    audio_fail = 0
    with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
        futs = {pool.submit(transcribe_episode_audio, e): e for e in audio_candidates}
        for fut in concurrent.futures.as_completed(futs):
            ep_ref = futs[fut]
            try:
                eid, txt, src_label = fut.result()
                if len(txt) > 200:
                    ep = ep_map[eid]
                    ep["transcript_source"] = src_label
                    ep["transcript_text"] = txt
                    ep["transcript_word_count"] = len(txt.split())
                    audio_ok += 1
            except Exception as exc:
                audio_fail += 1
                print(f"  [AUDIO ERR] {ep_ref['podcast_slug']} / {ep_ref['episode_title'][:48]}: {exc}")
    print(f"  Audio transcription summary: ok={audio_ok}, failed={audio_fail}, total_audio_tx={sum(1 for e in episodes if e['transcript_source'] in AUDIO_TRANSCRIPT_SOURCES)}")

    # Stage 4: Write public_podcast_episodes to R2 Lance v2.1
    print(f"[4/5] Writing {len(episodes):,} episodes to {EPISODES_URI} ...")
    ep_table = pa.Table.from_pylist(episodes, schema=EPISODE_SCHEMA)
    lance.write_dataset(
        ep_table,
        EPISODES_URI,
        mode="overwrite",
        data_storage_version="2.1",
        storage_options=STORAGE_OPTIONS,
    )
    print("  public_podcast_episodes write complete.")

    # Stage 5: Structured case extraction with gpt-4.1-mini
    ext_candidates = select_extraction_candidates(episodes, args.extract_limit)
    print(f"[5/5] Extracting structured attributed case studies from {len(ext_candidates)} episodes ({GEMINI_EXTRACT_MODEL if GEMINI_API_KEY else 'gpt-4.1-mini'})...")
    cases: list[dict[str, Any]] = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=6) as pool:
        futs = [pool.submit(extract_case_study, e, ingested_at) for e in ext_candidates]
        for fut in concurrent.futures.as_completed(futs):
            res = fut.result()
            if res is not None:
                cases.append(res)

    cases.sort(key=lambda c: c["published_date"], reverse=True)
    print(f"  Extracted {len(cases)} substantive attributed case studies across {len({c['podcast_slug'] for c in cases})} podcasts & {len({c['vertical_sector'] for c in cases})} verticals.")

    if cases:
        case_table = pa.Table.from_pylist(cases, schema=CASE_SCHEMA)
        lance.write_dataset(
            case_table,
            CASES_URI,
            mode="overwrite",
            data_storage_version="2.1",
            storage_options=STORAGE_OPTIONS,
        )
        print(f"  Wrote {len(cases)} rows to {CASES_URI}")
    else:
        raise RuntimeError("Zero substantive case studies extracted!")

    # Final compact summary
    print("\n=== SUMMARY ===")
    for src in ("gemini_audio_transcription", "openai_audio_transcription", "podcast_transcript_tag", "show_notes_only"):
        print(f"  episodes[{src}]: {sum(1 for e in episodes if e['transcript_source'] == src):,}")
    print(f"  cases_total: {len(cases)}")
    print(f"  cases_with_quote: {sum(1 for c in cases if c['attributed_quote'])}")


if __name__ == "__main__":
    main()
