#!/usr/bin/env python3
"""Brand-neutral public podcast RSS, transcript, Gemini audio transcription, and
structured industrial / frontier-tech builder profile extraction pipeline.

Outputs two Gen-3 Lance v2.1 datasets to Cloudflare R2 `data-sink`:
  - s3://data-sink/active/industrial_tech_podcast_episodes
  - s3://data-sink/active/industrial_tech_builder_profiles

Supports incremental execution: if `industrial_tech_podcast_episodes` already exists
in R2, previously fetched or transcribed episodes are reused and never re-transcribed.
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

EPISODES_URI = f"s3://{BUCKET}/active/industrial_tech_podcast_episodes"
PROFILES_URI = f"s3://{BUCKET}/active/industrial_tech_builder_profiles"
USER_AGENT = "PublicPodcastCatalog/1.0 (+https://github.com/bencrane/core-x)"

FEEDS: list[dict[str, str]] = [
    {
        "slug": "valley_of_depth",
        "name": "Valley of Depth",
        "host": "Payload / Ignition",
        "url": "https://feeds.simplecast.com/1Z_sgbtH",
        "homepage": "https://payloadspace.com/",
    },
    {
        "slug": "tool_or_die",
        "name": "TOOL or DIE — Reindustrialize",
        "host": "Joel Johnson & Alex Roy",
        "url": "https://api.substack.com/feed/podcast/3732762.rss",
        "homepage": "https://toolordie.substack.com/",
    },
    {
        "slug": "defense_mavericks",
        "name": "Defense Mavericks",
        "host": "Ryan Connell",
        "url": "https://anchor.fm/s/cd5f5398/podcast/rss",
        "homepage": "https://www.tradewindai.com/",
    },
    {
        "slug": "robot_report",
        "name": "The Robot Report Podcast",
        "host": "The Robot Report Editorial",
        "url": "https://feeds.soundcloud.com/users/soundcloud:users:830627836/sounds.rss",
        "homepage": "https://www.therobotreport.com/",
    },
    {
        "slug": "catalyst_energy",
        "name": "Catalyst with Shayle Kann",
        "host": "Shayle Kann",
        "url": "https://feeds.megaphone.fm/catalyst",
        "homepage": "https://www.latitudemedia.com/podcasts/catalyst",
    },
    {
        "slug": "mfg_happy_hour",
        "name": "Manufacturing Happy Hour",
        "host": "Chris Luecke",
        "url": "https://feeds.captivate.fm/manufacturing-happy-hour/",
        "homepage": "https://manufacturinghappyhour.com/",
    },
    {
        "slug": "making_chips",
        "name": "Making Chips",
        "host": "MakingChips",
        "url": "https://rss.libsyn.com/shows/61271/destinations/237805.xml",
        "homepage": "https://makingchips.com/",
    },
    {
        "slug": "industrial_talk",
        "name": "The Industrial Talk Podcast",
        "host": "Scott MacKenzie",
        "url": "https://feeds.captivate.fm/theindustrialtalkpodcastwithscottmackenzie/",
        "homepage": "https://industrialtalk.com/",
    },
    {
        "slug": "climate_cowboys",
        "name": "Climate Cowboys",
        "host": "Climate Cowboys",
        "url": "https://api.substack.com/feed/podcast/1541903.rss",
        "homepage": "https://climatecowboys.substack.com/",
    },
    {
        "slug": "a16z_show",
        "name": "The a16z Show",
        "host": "Andreessen Horowitz",
        "url": "https://feeds.simplecast.com/JGE3yC0V",
        "homepage": "https://a16z.com/podcasts/",
    },
]

TRANSCRIBE_QUOTAS: dict[str, int] = {
    "valley_of_depth": 4,
    "defense_mavericks": 3,
    "robot_report": 3,
    "catalyst_energy": 2,
    "mfg_happy_hour": 2,
    "a16z_show": 2,
}

DOMAIN_SECTORS = [
    "Defense & Autonomy",
    "Robotics & Automation",
    "Aerospace & Space",
    "Energy, Nuclear & Grid",
    "Advanced Manufacturing",
    "Industrial AI & Factory Software",
    "Critical Minerals & Materials",
    "Infrastructure & Construction Tech",
]

COMPANY_STAGES = [
    "Venture-Backed Startup",
    "Growth / Scale-Up",
    "Established Industrial",
    "Investor / Ecosystem",
]

ALLOWED_TAGS = [
    "Robotics",
    "Domestic Factory",
    "Defense Tech",
    "Autonomy",
    "Grid & Power",
    "Nuclear",
    "Space Hardware",
    "Industrial AI",
    "Precision Machining",
    "Supply Chain",
    "Rapid Prototyping",
    "Critical Minerals",
    "Aerospace",
    "Reindustrialization",
]

HARD_TECH_KEYWORDS = [
    "dynamism", "defense", "defence", "factory", "factories", "manufactur", "robot",
    "humanoid", "drone", "autonomous", "autonomy", "aerospace", "space", "rocket",
    "satellite", "nuclear", "reactor", "grid", "power", "energy", "battery", "mineral",
    "semiconductor", "chip", "machining", "cnc", "hardware", "industrial", "reindustrial",
    "pentagon", "dod", "munition", "shipbuilding", "construction", "fusion", "turbine",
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

PROFILE_SCHEMA = pa.schema([
    ("profile_id", pa.string()),
    ("episode_id", pa.string()),
    ("podcast_slug", pa.string()),
    ("podcast_name", pa.string()),
    ("host_name", pa.string()),
    ("episode_title", pa.string()),
    ("published_date", pa.string()),
    ("episode_url", pa.string()),
    ("transcript_source", pa.string()),
    ("founder_or_guest", pa.string()),
    ("company_name", pa.string()),
    ("domain_sector", pa.string()),
    ("company_stage", pa.string()),
    ("what_they_build", pa.string()),
    ("technical_or_manufacturing_edge", pa.string()),
    ("bottleneck_or_insight", pa.string()),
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


def is_hard_tech_match(ep: dict[str, Any]) -> bool:
    blob = f"{ep['episode_title']} {ep['show_notes_text'][:700]}".lower()
    return any(kw in blob for kw in HARD_TECH_KEYWORDS)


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

    print(f"  [FEED] {slug:20s}: {len(rows):4d} episodes ({sum(1 for r in rows if r['transcript_url']):3d} tx tags)")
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


def score_flagship_episode(ep: dict[str, Any]) -> tuple[int, str]:
    blob = f"{ep['episode_title']} {ep['show_notes_text'][:700]}".lower()
    score = 0
    for kw, pts in [
        ("dynamism", 8), ("factory", 6), ("manufacturing", 5), ("humanoid", 7), ("robot", 6),
        ("defense", 5), ("drone", 6), ("autonomous", 6), ("nuclear", 7), ("reactor", 6),
        ("grid", 5), ("space", 4), ("rocket", 6), ("satellite", 5), ("machining", 5),
        ("mineral", 6), ("semiconductor", 6), ("founder", 4), ("ceo", 4), ("building", 3),
        ("industrial", 4), ("hardware", 5), ("prototype", 4), ("dod", 5), ("pentagon", 5),
        ("shipbuilding", 6), ("supply chain", 4), ("ai", 2), ("battery", 5), ("fusion", 6),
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
        if ep["podcast_slug"] == "a16z_show" and not is_hard_tech_match(ep):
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
        pool.sort(key=score_flagship_episode, reverse=True)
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

        boundary = f"----ind_audio_{ep_id}"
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
    tx_eps.sort(key=score_flagship_episode, reverse=True)
    tx_picked: list[dict[str, Any]] = []
    tx_seen: dict[str, int] = {}
    tx_caps = {"tool_or_die": 10, "industrial_talk": 9, "climate_cowboys": 9}
    for ep in tx_eps:
        s = ep["podcast_slug"]
        if tx_seen.get(s, 0) < tx_caps.get(s, 5):
            tx_picked.append(ep)
            tx_seen[s] = tx_seen.get(s, 0) + 1
        if len(tx_picked) >= 28:
            break

    notes_eps = [
        e for e in episodes
        if e["transcript_source"] == "show_notes_only" and len(e["show_notes_text"]) >= 420
        and (e["podcast_slug"] != "a16z_show" or is_hard_tech_match(e))
    ]
    notes_eps.sort(key=score_flagship_episode, reverse=True)
    notes_picked: list[dict[str, Any]] = []
    n_seen: dict[str, int] = {}
    n_caps = {"valley_of_depth": 4, "defense_mavericks": 4, "robot_report": 4, "catalyst_energy": 3, "mfg_happy_hour": 3, "making_chips": 4, "a16z_show": 3}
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


def extract_builder_profile(ep: dict[str, Any], ingested_at: str) -> dict[str, Any] | None:
    source_text = ep["transcript_text"] or ""
    notes = ep["show_notes_text"] or ""
    if source_text:
        context = f"SHOW NOTES:\n{notes[:2200]}\n\nTRANSCRIPT EXCERPT:\n{source_text[:15000]}"
    else:
        context = f"SHOW NOTES:\n{notes[:8000]}"

    prompt = f"""You are a rigorous industrial-technology archivist extracting a structured profile of a real builder, founder, company, or engineering leader featured in a public podcast interview.

CRITICAL GROUNDING RULES:
1. Extract ONLY facts explicitly stated in the source text. NEVER invent funding amounts, contracts, revenue, company names, guest names, or quotes.
2. Set `is_substantive_profile` to true ONLY if the episode features a substantive startup, industrial company, engineering team, or ecosystem leader building physical-world technology, defense, robotics, manufacturing, aerospace, energy, grid, minerals, or industrial software. Set false for consumer software, crypto, generic promos, or year-end recap chatter with no concrete builder insight.
3. `domain_sector` MUST be exactly one of: {json.dumps(DOMAIN_SECTORS)}
4. `company_stage` MUST be exactly one of: {json.dumps(COMPANY_STAGES)}
5. `theme_tags`: array of 1 to 4 relevant tags strictly from: {json.dumps(ALLOWED_TAGS)}
6. `attributed_quote`: ONE crisp, factual sentence (<= 220 chars) copied faithfully from the source text (or lightly cleaned for filler words). Return "" if no crisp sentence exists.

METADATA:
- Podcast: {ep['podcast_name']} (Host: {ep['host_name']})
- Title: {ep['episode_title']}
- Published: {ep['published_date']}
- Transcript Source: {ep['transcript_source']}

SOURCE TEXT:
{context}

Return JSON with keys:
is_substantive_profile (bool),
founder_or_guest (str),
company_name (str),
domain_sector (str),
company_stage (str),
what_they_build (str, 1-2 crisp sentences),
technical_or_manufacturing_edge (str, 1-2 crisp sentences),
bottleneck_or_insight (str, 1-2 crisp sentences),
theme_tags (list[str]),
attributed_quote (str).
"""
    gen_url = f"https://generativelanguage.googleapis.com/v1beta/models/{GEMINI_EXTRACT_MODEL}:generateContent?key={GEMINI_API_KEY}"
    payload = {
        "systemInstruction": {"parts": [{"text": "Return valid JSON only. Never fabricate facts."}]},
        "contents": [{"parts": [{"text": prompt}]}],
        "generationConfig": {"temperature": 0.15, "responseMimeType": "application/json"},
    }
    try:
        data = None
        for attempt in range(3):
            with httpx.Client(timeout=75.0) as client:
                resp = client.post(gen_url, json=payload)
            if resp.status_code in (429, 500, 502, 503, 504) and attempt < 2:
                time.sleep(3 * (attempt + 1))
                continue
            resp.raise_for_status()
            data = json.loads(extract_gemini_text(resp.json()))
            break
        if not data or not data.get("is_substantive_profile"):
            return None
    except Exception as exc:
        print(f"  [WARN] Profile extraction failed ({ep['episode_id'][:8]}): {exc}")
        return None

    sector = str(data.get("domain_sector") or "")
    if sector not in DOMAIN_SECTORS:
        sector = "Advanced Manufacturing"
    stage = str(data.get("company_stage") or "")
    if stage not in COMPANY_STAGES:
        stage = "Venture-Backed Startup"
    tags = [str(t) for t in (data.get("theme_tags") or []) if str(t) in ALLOWED_TAGS][:4]
    quote = str(data.get("attributed_quote") or "").strip().strip('"“”\'‘’').strip()
    if len(quote) > 260:
        quote = quote[:257].rsplit(" ", 1)[0] + "…"

    disp_date = format_display_date(ep["published_date"])
    attribution = f"{ep['podcast_name']} ({ep['host_name']})" + (f", {disp_date}" if disp_date else "")

    return {
        "profile_id": f"bld-{ep['episode_id']}",
        "episode_id": ep["episode_id"],
        "podcast_slug": ep["podcast_slug"],
        "podcast_name": ep["podcast_name"],
        "host_name": ep["host_name"],
        "episode_title": ep["episode_title"],
        "published_date": ep["published_date"],
        "episode_url": ep["episode_url"],
        "transcript_source": ep["transcript_source"],
        "founder_or_guest": str(data.get("founder_or_guest") or "Not disclosed").strip()[:120],
        "company_name": str(data.get("company_name") or "Not disclosed").strip()[:140],
        "domain_sector": sector,
        "company_stage": stage,
        "what_they_build": str(data.get("what_they_build") or "").strip()[:480],
        "technical_or_manufacturing_edge": str(data.get("technical_or_manufacturing_edge") or "").strip()[:480],
        "bottleneck_or_insight": str(data.get("bottleneck_or_insight") or "").strip()[:480],
        "theme_tags": "|".join(tags),
        "attributed_quote": quote,
        "source_attribution_line": attribution,
        "ingested_at": ingested_at,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Ingest industrial & hard-tech podcasts to R2 Lance.")
    parser.add_argument("--transcript-tag-limit", type=int, default=120)
    parser.add_argument("--transcribe-limit", type=int, default=16)
    parser.add_argument("--extract-limit", type=int, default=64)
    args = parser.parse_args()

    ingested_at = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    print(f"[1/5] Fetching {len(FEEDS)} industrial-tech podcast RSS feeds in parallel...")
    all_eps: list[dict[str, Any]] = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=10) as pool:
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
    print(f"[5/5] Extracting structured builder profiles from {len(ext_candidates)} episodes ({GEMINI_EXTRACT_MODEL})...")
    profiles: list[dict[str, Any]] = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=6) as pool:
        for res in pool.map(lambda e: extract_builder_profile(e, ingested_at), ext_candidates):
            if res is not None:
                profiles.append(res)

    profiles.sort(key=lambda p: p["published_date"], reverse=True)
    if not profiles:
        raise RuntimeError("Zero builder profiles extracted!")

    lance.write_dataset(
        pa.Table.from_pylist(profiles, schema=PROFILE_SCHEMA),
        PROFILES_URI,
        mode="overwrite",
        data_storage_version="2.1",
        storage_options=STORAGE_OPTIONS,
    )
    print("\n=== SUMMARY ===")
    print(f"  episodes_total: {len(episodes):,}")
    print(f"  episodes[gemini_audio_transcription]: {sum(1 for e in episodes if e['transcript_source']=='gemini_audio_transcription')}")
    print(f"  episodes[podcast_transcript_tag]: {sum(1 for e in episodes if e['transcript_source']=='podcast_transcript_tag')}")
    print(f"  builder_profiles: {len(profiles)} across {len({p['podcast_slug'] for p in profiles})} shows & {len({p['domain_sector'] for p in profiles})} sectors")
    print(f"  profiles_with_quote: {sum(1 for p in profiles if p['attributed_quote'])}")


if __name__ == "__main__":
    main()
