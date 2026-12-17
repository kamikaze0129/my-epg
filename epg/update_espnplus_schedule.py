#!/usr/bin/env python3
"""ESPN+ schedule updater (fixed 2026-12-17, workstream A).

The provider itself carries the truth: every ESPN+ stream is named
  USA ESPN+ 042: <event title> (YYYY-MM-DD HH:MM:SS)
with the start time in America/New_York (verified live 2026-12-17: 140
streams, slots 001-140, all that day's slate; 60 titles embed an explicit
"h:mmAM ET" that agrees with the parenthetical time in every case).

This replaces the old updater, which (a) invented channel ids
m3u-usa-espn-NNN that do not exist in the roster (real ids are fossilized
m3u-usa-espn-NNN-<sep-event-slug>), (b) wrote status "upcoming" while the
builder only accepts "future", (c) wrote espnplus_events.json next to the
builder instead of pubfeed/ where EVENT_FILES looks, and (d) distributed
ESPN-API college games across slot numbers arbitrarily, i.e. wrong event
on wrong channel even if the ids had matched. The staged file therefore
stayed at its Sep 24 contents and every event in it is in the past, so
inject_event_labels() correctly injected nothing.

Credentials: IPTV_HOST / IPTV_USER / IPTV_PASS env vars only (same GitHub
secrets pull_provider_epg.py already uses). Nothing credential-bearing is
ever printed. For a local run, --provider-refresh-base-file reads the BASE
constant from the existing local provider_refresh.py in-memory.
--streams-json replays a saved stream list (offline test).

Slot -> roster id: resolved from --roster-xml (previous build; display
name "USA ESPN+ NNN" -> channel id) or --slot-map JSON {number: id}.
espn_number is always emitted so the builder can also resolve by number.

Output: builder EVENT_FILES format, status future|past, start_utc.
Default outs are the two pubfeed/ locations; in CI pass
  --out epg/pubfeed/espnplus_events.json
before running weekly_build.py (no commit needed; the file is consumed
from the checkout). On fetch failure the existing file is left untouched
(builder filters past events, so stale is harmless) and exit is 0.
"""
import argparse
import json
import os
import re
import sys
import time
import urllib.request
from datetime import datetime, timezone
from zoneinfo import ZoneInfo

CATEGORY_ID = 400  # "ESPN Events 200 VIP channels" (verified Sep + Dec)
EVENT_RE = re.compile(
    r"^USA ESPN\+\s*0*(?P<num>\d+)\s*:\s*(?P<title>.+?)\s*"
    r"\((?P<dt>\d{4}-\d{2}-\d{2} \d{2}:\d{2}(?::\d{2})?)\)\s*$", re.I)
ET = ZoneInfo("America/New_York")  # DST-correct; Sep stage script hardcoded EDT
DURATION_MIN = 180  # provider gives no end time


def log(msg):
    print(f"[espnplus] {msg}", flush=True)


def clean_title(title):
    t = title.strip()
    t = re.sub(r"^(?:Mon|Tue|Wed|Thu|Fri|Sat|Sun)_\s*\d{1,2}/\d{1,2}\s*_\s*", "", t)
    t = re.sub(r"\s+(?:Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)\s+\d{1,2}\s+"
               r"\d{1,2}:\d{2}\s*[AP]M\s*ET\s*$", "", t, flags=re.I)
    # drop a trailing parenthetical that merely repeats the title
    m = re.match(r"^(?P<main>.+?)\s*\((?P<paren>[^()]*)\)\s*$", t)
    if m and m.group("paren").strip().lower() in m.group("main").lower():
        t = m.group("main").strip()
    return t


def parse_stream_names(streams, slot_map, now=None):
    """streams: iterable of {stream_id, name}. Returns (events, stats)."""
    now = now or datetime.now(timezone.utc)
    events, seen = [], set()
    for st in streams:
        name = (st.get("name") or st.get("stream_name") or "").strip()
        m = EVENT_RE.match(name)
        if not m:
            continue
        num = int(m.group("num"))
        if num in seen:  # provider occasionally duplicates a slot; keep first
            continue
        seen.add(num)
        d = m.group("dt")
        fmt = "%Y-%m-%d %H:%M:%S" if len(d) > 16 else "%Y-%m-%d %H:%M"
        start = datetime.strptime(d, fmt).replace(tzinfo=ET).astimezone(timezone.utc)
        events.append({
            "stream_id": st.get("stream_id"),
            "stream_name": name,
            "espn_number": num,
            "epg_channel_id": slot_map.get(num) or slot_map.get(str(num)),
            "event_title": clean_title(m.group("title")),
            "start_utc": start.strftime("%Y%m%d%H%M%S +0000"),
            "tz_assumed": "America/New_York",
            "duration_min_estimated": DURATION_MIN,
            "status": "future" if start > now else "past",
            "missing_from_epg": not (slot_map.get(num) or slot_map.get(str(num))),
        })
    events.sort(key=lambda e: e["espn_number"])
    stats = {"streams_seen": len(seen), "events": len(events),
             "future": sum(1 for e in events if e["status"] == "future"),
             "missing_from_epg": sum(1 for e in events if e["missing_from_epg"])}
    return events, stats


def salvage_stream_list(data):
    text = data.decode("utf-8", errors="ignore")
    try:
        j = json.loads(text)
        if isinstance(j, list):
            return [o for o in j if isinstance(o, dict) and "stream_id" in o], True
    except Exception:
        pass
    dec, objs, idx = json.JSONDecoder(), [], 0
    while idx < len(text):
        if text[idx] != "{":
            idx += 1
            continue
        try:
            obj, end = dec.raw_decode(text, idx)
            if isinstance(obj, dict) and "stream_id" in obj:
                objs.append(obj)
            idx = end
        except Exception:
            break
    return objs, False


def fetch_streams(base):
    url = base + f"&action=get_live_streams&category_id={CATEGORY_ID}"
    streams = {}
    for attempt in range(6):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
            with urllib.request.urlopen(req, timeout=60) as r:
                data = r.read()
        except Exception as e:  # never log the URL (carries credentials)
            log(f"fetch attempt {attempt + 1}: {type(e).__name__}")
            time.sleep(2 + attempt)
            continue
        objs, complete = salvage_stream_list(data)
        for o in objs:
            streams[o["stream_id"]] = o
        log(f"fetch attempt {attempt + 1}: {len(objs)} streams "
            f"({len(streams)} total, complete={complete})")
        if complete and streams:
            break
        time.sleep(1.5)
    return list(streams.values())


def base_from_env():
    host = os.environ.get("IPTV_HOST", "").strip().rstrip("/")
    user = os.environ.get("IPTV_USER", "").strip()
    pw = os.environ.get("IPTV_PASS", "").strip()
    if host and user and pw:
        return f"{host}/player_api.php?username={user}&password={pw}"
    return None


def base_from_file(path):
    txt = open(os.path.expanduser(path), encoding="utf-8", errors="ignore").read()
    m = re.search(r'^BASE\s*=\s*"([^"]+)"', txt, re.M)
    return m.group(1) if m else None


def slot_map_from_roster_xml(path):
    """display-name 'USA ESPN+ NNN' -> channel id, from a previous build.
    (The Sep stage script regexed ids and mapped slot 002 to
    m3u-usa-espn-2-backup = ESPN 2 Backup; display names cannot do that.)"""
    out = {}
    chan_re = re.compile(r'<channel id="([^"]+)">')
    disp_re = re.compile(r"<display-name>([^<]*)</display-name>")
    name_re = re.compile(r"^USA ESPN\+\s*0*(\d+)$")
    pending = None
    with open(os.path.expanduser(path), encoding="utf-8", errors="replace") as f:
        for line in f:
            m = chan_re.search(line)
            if m:
                pending = m.group(1)
                continue
            if pending is not None:
                dm = disp_re.search(line)
                if dm:
                    nm = name_re.match(dm.group(1).strip())
                    if nm:
                        out[int(nm.group(1))] = pending
                    pending = None
                elif "</channel>" in line:
                    pending = None
    return out


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", action="append", default=[])
    ap.add_argument("--roster-xml")
    ap.add_argument("--slot-map")
    ap.add_argument("--streams-json", help="offline: saved [{stream_id,name}] list")
    ap.add_argument("--provider-refresh-base-file",
                    help="local only: read BASE from provider_refresh.py")
    args = ap.parse_args(argv)

    slot_map = {}
    if args.slot_map:
        slot_map = {int(k): v for k, v in json.load(open(args.slot_map)).items()}
    if args.roster_xml:
        slot_map.update(slot_map_from_roster_xml(args.roster_xml))
    log(f"slot map: {len(slot_map)} slots")

    if args.streams_json:
        raw = json.load(open(args.streams_json))
        streams = raw["streams"] if isinstance(raw, dict) else raw
        streams = [{"stream_id": s.get("stream_id"),
                    "name": s.get("name") or s.get("stream_name")} for s in streams]
    else:
        base = base_from_env()
        if not base and args.provider_refresh_base_file:
            base = base_from_file(args.provider_refresh_base_file)
        if not base:
            log("no IPTV_HOST/IPTV_USER/IPTV_PASS env; leaving existing file untouched")
            return 0
        streams = fetch_streams(base)
    if not streams:
        log("no streams fetched; leaving existing file untouched")
        return 0

    events, stats = parse_stream_names(streams, slot_map)
    log(f"parsed {stats['events']} ESPN+ events "
        f"({stats['future']} future, {stats['missing_from_epg']} missing from EPG)")
    if not events:
        log("no ESPN+ event names parsed; leaving existing file untouched")
        return 0

    outs = args.out or [
        os.path.expanduser("~/workspace/epg_build/pubfeed/espnplus_events.json"),
        os.path.expanduser("~/workspace/epg_actions/epg/pubfeed/espnplus_events.json"),
    ]
    for path in outs:
        os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
        tmp = path + ".tmp"
        with open(tmp, "w") as f:
            json.dump(events, f, indent=1)
        os.replace(tmp, path)
        log(f"wrote {path}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
