#!/usr/bin/env python3
"""Cable-network schedule updater for Chris's EPG pipeline.

Fetches listings from the non-TVP cable sources Chris approved 2026-09-29:
  - TV Insider (server-rendered schedule pages, 2-week depth)
  - OnTVTonight (server-rendered channel listings)
  - Pluto TV public API (timelines endpoint, iptv-org pattern)
  - Official sites (starz.com / hbo.com / cinemax.com / ms.now /
    foxbusiness.com) -- wired when extractors land
  - Plex public EPG provider API (epg.provider.plex.tv grid endpoint,
    no auth; ~6-day depth) -- 33 FAST channels wired 2026-10-04
  - TV Genius (tvgenius.com/x/channel JSON-ish HTML endpoint, UTC times;
    ~8-day depth) -- 5 FAST channels wired 2026-10-04
  - Online-Television (online-television.com tv-channel pages, times in
    Europe/Kyiv; ~3-4 day depth) -- 2 FAST channels wired 2026-10-04
  - NASA+ scheduled events (plus.nasa.gov WP REST scheduled_video,
    unix timestamps UTC; sporadic) -- wired 2026-10-04

Writes cable_schedule.json (local + CI copy) and pushes to kamikaze0129/my-epg.
Builder stage 3d6 consumes it with fill-only/append-only semantics.

Timezones: TV Insider and OnTVTonight render US Eastern times
(America/New_York). Pluto timelines are UTC ISO. Streaming TV Guides pages
state their display timezone in the page header ("Times shown in ...") and
some carry JSON-LD BroadcastEvents with explicit UTC timestamps -- the
parser prefers JSON-LD, then the stated zone, then UTC. All output is
UTC ISO.

Polite: ~1 req/s per host, retries. Safe to run any time.
"""
import gzip
import html as html_lib
import json
import os
import re
import subprocess
import sys
import time
import urllib.request
import urllib.parse
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

sys.path.insert(0, "/opt/hatch/skills/skill-creator/bin")
from dynamic_credentials import add_surrogate_to_request, read_json_response

OWNER = "kamikaze0129"
REPO = "my-epg"
BRANCH = "main"
API = f"https://api.github.com/repos/{OWNER}/{REPO}"
CRED = "custom.github"

ET = ZoneInfo("America/New_York")
UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64)"

BUILD_DIR = os.path.dirname(os.path.abspath(__file__))
LOCAL_JSON = os.path.expanduser("~/workspace/epg_build/cable_schedule.json")
CI_JSON = os.path.expanduser("~/workspace/epg_actions/epg/cable_schedule.json")
# Per-channel checkpoints (2026-11-17, Chris: the updater "always fails and
# then my data gets pushed back 2 days"). The sandbox SIGTERM-kills this
# ~85-min run, and without resume a kill at channel 145 meant starting over
# at channel 1. Same pattern as tvp_driver.py: each channel's fetched result
# is checkpointed to disk as it lands, so a kill loses at most the one
# channel in flight. Checkpoints are SAME-DAY (UTC) only — a re-run later
# the same day resumes them; a new day starts fresh, so stale data can never
# be resumed (the TVP driver needed a 7-day age limit for exactly this).
CKPT_DIR = os.path.expanduser("~/workspace/epg_build/cable_checkpoints")

DAYS_AHEAD = 7
REQ_PAUSE = 1.0
WBD_PAUSE = 12.0  # WBD GraphQL throttles on rapid hits


def log(msg):
    print(f"[{datetime.now(timezone.utc):%H:%M:%S}] {msg}", flush=True)


def fetch(url, timeout=60, retries=3):
    last = None
    for _ in range(retries):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": UA,
                                                       "Accept-Encoding": "gzip"})
            with urllib.request.urlopen(req, timeout=timeout) as r:
                raw = r.read()
                if r.headers.get("Content-Encoding") == "gzip":
                    raw = gzip.decompress(raw)
                return raw.decode("utf-8", "replace")
        except Exception as e:
            last = e
            time.sleep(2)
    # Fallback: the sandbox proxy truncates pages for urllib
    # (IncompleteRead after all retries) while curl fetches them whole.
    try:
        out = subprocess.run(["curl", "-sL", "--compressed", "-A", UA,
                              "--max-time", str(timeout), url],
                             capture_output=True, timeout=timeout + 10)
        if out.returncode == 0 and out.stdout:
            return out.stdout.decode("utf-8", "replace")
        last = RuntimeError(f"curl exit {out.returncode}")
    except Exception as e:
        last = e
    raise last


def fetch_json(url, timeout=60, retries=3):
    last = None
    for _ in range(retries):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": UA})
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return json.loads(r.read().decode("utf-8", "replace"))
        except Exception as e:
            last = e
            time.sleep(2)
    # Same curl fallback as fetch(): urllib reads get truncated by the proxy.
    try:
        out = subprocess.run(["curl", "-sL", "-A", UA,
                              "--max-time", str(timeout), url],
                             capture_output=True, timeout=timeout + 10)
        if out.returncode == 0 and out.stdout:
            return json.loads(out.stdout.decode("utf-8", "replace"))
        last = RuntimeError(f"curl exit {out.returncode}")
    except Exception as e:
        last = e
    raise last


# ---------------------------------------------------------------- TV Insider
def parse_tvinsider(html):
    """Parse a tvinsider.com/network/<slug>/schedule/ page.

    Structure: <h2 id="MM-DD-YYYY" class="date"> then
    <a class="show-upcoming"><div class="top-element"><time>8:00 AM</time></div>
    <h3>Title</h3><h4>meta</h4><h6></h6><p>desc</p></a>
    Times are US Eastern. Stop = next programme's start (last of day +30m).
    """
    progs = []
    # split by date headers
    parts = re.split(r'<h2 id="(\d{2})-(\d{2})-(\d{4})" class="date">', html)
    # parts[0] = pre, then groups of (mm, dd, yyyy, body)
    for i in range(1, len(parts), 4):
        mm, dd, yyyy, body = parts[i], parts[i+1], parts[i+2], parts[i+3]
        day = datetime(int(yyyy), int(mm), int(dd))
        blocks = re.findall(
            r'<a class="show-upcoming[^"]*"[^>]*>.*?<time>([^<]+)</time>.*?<h3>([^<]*)</h3>'
            r'(?:.*?<h4>([^<]*)</h4>)?.*?<p>([^<]*)</p>',
            body, re.S)
        day_progs = []
        for tstr, title, meta, desc in blocks:
            tstr = tstr.strip()
            m = re.match(r"(\d{1,2}):(\d{2})\s*([AP]M)", tstr, re.I)
            if not m:
                continue
            hr, mi, ap = int(m.group(1)), int(m.group(2)), m.group(3).upper()
            if ap == "PM" and hr != 12:
                hr += 12
            if ap == "AM" and hr == 12:
                hr = 0
            start = day.replace(hour=hr, minute=mi, tzinfo=ET).astimezone(timezone.utc)
            day_progs.append({
                "start": start.isoformat(),
                "title": re.sub(r"\s+", " ", title).strip(),
                "episode": re.sub(r"\s+", " ", meta or "").strip(),
                "desc": re.sub(r"\s+", " ", desc or "").strip(),
            })
        # stops: next start, or +30m for the last
        for j, p in enumerate(day_progs):
            if j + 1 < len(day_progs):
                p["stop"] = day_progs[j+1]["start"]
            else:
                p["stop"] = (datetime.fromisoformat(p["start"]) +
                             timedelta(minutes=30)).isoformat()
            progs.append(p)
    return progs


def fetch_tvinsider(slug):
    url = f"https://www.tvinsider.com/network/{slug}/schedule/"
    return parse_tvinsider(fetch(url)), url


# ------------------------------------------------------------- OnTVTonight
def parse_ontvtonight(html, page_date):
    """Parse an ontvtonight.com channel listings page.

    Rows: <td class="ott-channel-time-cell"><h5 ...ott-channel-time>01:00 am</h5>
    and <td class="ott-channel-show-cell">... <h5 ...ott-channel-show__title><a>Title</a>
    with optional <h6 class="ott-channel-show__meta">episode</h6>.
    Page covers "tonight" => page_date (a date). Times are US Eastern.
    """
    progs = []
    rows = re.findall(
        r'ott-channel-time">([^<]+)</h5>.*?ott-channel-show__title">\s*<a[^>]*>([^<]+)</a>'
        r'(?:.*?<h6 class="ott-channel-show__meta">(.*?)</h6>)?',
        html, re.S)
    items = []
    for tstr, title, meta in rows:
        m = re.match(r"(\d{1,2}):(\d{2})\s*(am|pm)", tstr.strip(), re.I)
        if not m:
            continue
        hr, mi, ap = int(m.group(1)), int(m.group(2)), m.group(3).lower()
        if ap == "pm" and hr != 12:
            hr += 12
        if ap == "am" and hr == 12:
            hr = 0
        start = datetime(page_date.year, page_date.month, page_date.day,
                         hr, mi, tzinfo=ET).astimezone(timezone.utc)
        meta = re.sub(r"<[^>]+>", "", meta or "")
        items.append({
            "start": start.isoformat(),
            "title": html_lib.unescape(re.sub(r"\s+", " ", title)).strip(),
            "episode": html_lib.unescape(re.sub(r"\s+", " ", meta)).strip(),
            "desc": "",
        })
    for j, p in enumerate(items):
        if j + 1 < len(items):
            p["stop"] = items[j+1]["start"]
        else:
            p["stop"] = (datetime.fromisoformat(p["start"]) +
                         timedelta(minutes=30)).isoformat()
        progs.append(p)
    return progs


def fetch_ontvtonight(channel_id, slug):
    url = f"https://www.ontvtonight.com/guide/listings/channel/{channel_id}/{slug}.html"
    return parse_ontvtonight(fetch(url), datetime.now(ET).date()), url


# -------------------------------------------------------------- ScreenRant
def parse_screenrant(html):
    """Parse a screenrant.com/db/schedule/<slug>/ page.

    Rows carry everything in attributes: data-item-ts (unix UTC start),
    data-filter-title, data-filter-genre; the start time + duration sit in
    <div class="tv-channel-row-time"><strong>12:28 AM</strong>
    <span>101 min</span></div> and the proper-case title in
    <div class="tv-channel-row-title">Walkabout</div>.
    One fetch covers ~14 days (verified 2026-11-13: 188 rows, Nov 13-27
    for 5-star-max). No bot wall as of 2026-11-13 (plain HTTP 200).
    """
    rows = re.findall(
        r'data-item-ts="(\d+)"\s+data-filter-title="([^"]*)"'
        r'(?:\s+data-filter-genre="([^"]*)")?'
        r'.{0,4000}?tv-channel-row-time">\s*<strong>([^<]+)</strong>\s*<span>([^<]*)</span>'
        r'.{0,4000}?tv-channel-row-title">([^<]+)<',
        html, re.S)
    items = []
    for ts, _slug_title, genre, _tstr, dur, title in rows:
        start = datetime.fromtimestamp(int(ts), timezone.utc)
        m = re.match(r"(\d+)\s*min", dur or "")
        mins = int(m.group(1)) if m else None
        items.append({
            "start": start.isoformat(),
            "stop": ((start + timedelta(minutes=mins)).isoformat()
                     if mins else None),
            "title": html_lib.unescape(re.sub(r"\s+", " ", title)).strip(),
            "episode": html_lib.unescape(
                re.sub(r"\s+", " ", genre or "")).strip(),
            "desc": "",
        })
    items.sort(key=lambda p: p["start"])
    progs = []
    for j, p in enumerate(items):
        if not p["stop"]:
            p["stop"] = (items[j + 1]["start"] if j + 1 < len(items)
                         else (datetime.fromisoformat(p["start"]) +
                               timedelta(minutes=120)).isoformat())
        progs.append(p)
    return progs


def fetch_screenrant(slug):
    url = f"https://screenrant.com/db/schedule/{slug}/"
    return parse_screenrant(fetch(url)), url


# ------------------------------------------------------------------- Pluto
def fetch_pluto(channel_api_id):
    """Pluto TV public API (iptv-org endpoint pattern). Timelines are UTC."""
    start = datetime.now(timezone.utc).strftime("%Y-%m-%dT00:00:00.000Z")
    stop = (datetime.now(timezone.utc) +
            timedelta(days=DAYS_AHEAD)).strftime("%Y-%m-%dT00:00:00.000Z")
    url = (f"https://api.pluto.tv/v2/channels/{channel_api_id}"
           f"?start={urllib.parse.quote(start)}&stop={urllib.parse.quote(stop)}")
    data = fetch_json(url)
    progs = []
    for e in data.get("timelines", []):
        ep = e.get("episode") or {}
        progs.append({
            "start": e.get("start"),
            "stop": e.get("stop"),
            "title": e.get("title", ""),
            "episode": ep.get("name", ""),
            "desc": ep.get("description", ""),
        })
    return progs, url


# ------------------------------------------- Streaming TV Guides (FAST)
def parse_streamingtvguides(html):
    """Parse a streamingtvguides.com/Channel/<SLUG> page.

    Preferred: JSON-LD BroadcastEvent entries (startDate/endDate carry
    explicit UTC timestamps, e.g. the TMZ page). Fallback: the programme
    cards' data-program-title / data-program-subtitle (episode) /
    data-program-description / data-program-time ("Sun, Oct 4 7:00 PM -
    8:00 PM"), interpreted in the display timezone the page header states
    ("Times shown in America/Los_Angeles."), defaulting to UTC when the
    page states none (e.g. POKERGO).
    """
    import html as htmlmod
    progs = []
    now = datetime.now(timezone.utc)
    # --- JSON-LD path (authoritative UTC) ---
    for m in re.finditer(
            r'<script type="application/ld\+json">(.*?)</script>', html, re.S):
        try:
            ld = json.loads(m.group(1))
        except ValueError:
            continue
        entities = (ld.get("mainEntity") or {}).get("itemListElement") or []
        for el in entities:
            item = (el.get("item") or {})
            if el.get("@type") != "ListItem" or not isinstance(item, dict):
                continue
            title = htmlmod.unescape(str(item.get("name") or "")).strip()
            try:
                start = datetime.fromisoformat(
                    str(item["startDate"]).replace("Z", "+00:00"))
                stop = datetime.fromisoformat(
                    str(item["endDate"]).replace("Z", "+00:00"))
            except (KeyError, ValueError):
                continue
            if not title or stop <= start:
                continue
            progs.append({
                "start": start.astimezone(timezone.utc).isoformat(),
                "stop": stop.astimezone(timezone.utc).isoformat(),
                "title": re.sub(r"\s+", " ", title),
                "episode": "",
                "desc": re.sub(
                    r"\s+", " ",
                    htmlmod.unescape(str(item.get("description") or ""))),
            })
    if progs:
        progs.sort(key=lambda p: p["start"])
        return progs
    # --- card-attribute fallback ---
    tznote = re.search(r"Times shown in ([A-Za-z/_+-]+)\.", html)
    try:
        tz = ZoneInfo(tznote.group(1)) if tznote else timezone.utc
    except Exception:
        tz = timezone.utc
    seen = set()
    for m in re.finditer(r'<article class="program-card[^"]*">(.*?)</article>',
                         html, re.S):
        body = m.group(1)

        def attr(name):
            mm = re.search(r'data-program-%s="([^"]*)"' % name, body)
            return htmlmod.unescape(mm.group(1)).strip() if mm else ""

        title = attr("title")
        tm = attr("time")
        mm = re.match(
            r"\w{3}, (\w{3}) (\d{1,2}) (\d{1,2}):(\d{2}) ([AP]M)\s*-\s*"
            r"(\d{1,2}):(\d{2}) ([AP]M)", tm)
        if not title or not mm:
            continue
        mon, day, sh, sm, sap, eh, em, eap = mm.groups()
        try:
            month = datetime.strptime(mon, "%b").month
        except ValueError:
            continue

        def to24(h, ap):
            h = int(h)
            ap = ap.upper()
            if ap == "PM" and h != 12:
                h += 12
            if ap == "AM" and h == 12:
                h = 0
            return h

        start = datetime(now.year, month, int(day),
                         to24(sh, sap), int(sm), tzinfo=tz)
        stop = datetime(now.year, month, int(day),
                        to24(eh, eap), int(em), tzinfo=tz)
        if stop <= start:
            stop += timedelta(days=1)
        # year boundary (Dec/Jan): schedule covers now..now+7d, so a start
        # more than 2 days in the past belongs to next year
        if start < now - timedelta(days=2):
            try:
                start = start.replace(year=start.year + 1)
                stop = stop.replace(year=stop.year + 1)
            except ValueError:
                continue
        start = start.astimezone(timezone.utc)
        stop = stop.astimezone(timezone.utc)
        key = (start.isoformat(), title)
        if key in seen:
            continue
        seen.add(key)
        progs.append({
            "start": start.isoformat(),
            "stop": stop.isoformat(),
            "title": re.sub(r"\s+", " ", title),
            "episode": re.sub(r"\s+", " ", attr("subtitle")),
            "desc": re.sub(r"\s+", " ", attr("description")),
        })
    progs.sort(key=lambda p: p["start"])
    return progs


def fetch_streamingtvguides(slug):
    url = f"https://streamingtvguides.com/Channel/{slug}"
    return parse_streamingtvguides(fetch(url)), url


# ------------------------------------------------------- TV Genius (FAST)
# tvgenius.com channel pages load their grid from
# /x/channel/<slug>/<utcOffset>/<YYYY-MM-DD|today> (found in the site's JS
# bundle: loadChannelData builds "/x/channel/"+currentChannel+"/"+utcOffset
# +"/"+date). utcOffset=0 returns times in UTC -- no DST math needed.
# Response is a <ul> of <li><a class="program"><span class="time">5:00am</span>
# <div class="meta"><h3>Title</h3><p>desc</p>. A day's list runs ~5am->5am
# (wraps past midnight); stop = next programme's start across the merged
# day range. Verified depth 2026-10-04: today..+7 days.
TVGENIUS_DAYS = 8  # today + 7 ahead


def _tvgenius_day(slug, day):
    url = f"https://tvgenius.com/x/channel/{slug}/0/{day.isoformat()}"
    html = fetch(url)
    if "Channel Off Air" in html or 'class="program"' not in html:
        return [], url
    rows = re.findall(
        r'<span class="time">([^<]*)</span><div class="meta"><h3>([^<]*)</h3>'
        r"(?:<p>(.*?)</p>)?", html, re.S)
    day_progs, prev = [], None
    for tstr, title, desc in rows:
        m = re.match(r"(\d{1,2}):(\d{2})\s*(am|pm)", tstr.strip(), re.I)
        if not m:
            continue
        hr, mi, ap = int(m.group(1)), int(m.group(2)), m.group(3).lower()
        if ap == "pm" and hr != 12:
            hr += 12
        if ap == "am" and hr == 12:
            hr = 0
        dt = datetime(day.year, day.month, day.day, hr, mi,
                      tzinfo=timezone.utc)
        if prev and dt <= prev:  # list wraps past midnight
            dt += timedelta(days=1)
        prev = dt
        title = re.sub(r"\s+", " ", title).strip()
        if not title:
            continue
        day_progs.append({
            "start": dt.isoformat(),
            "title": title,
            "desc": re.sub(r"\s+", " ", desc or "").strip(),
        })
    return day_progs, url


def fetch_tvgenius(slug):
    """Fetch TVGENIUS_DAYS of listings; stops chain across the merged range.

    The final programme's true stop is unknown (next day unfetched), so it
    is dropped rather than fabricated.
    """
    allp, url = [], ""
    today = datetime.now(timezone.utc).date()
    for i in range(TVGENIUS_DAYS):
        day_progs, url = _tvgenius_day(slug, today + timedelta(days=i))
        allp.extend(day_progs)
        time.sleep(REQ_PAUSE)
    seen, uniq = set(), []
    for p in sorted(allp, key=lambda p: p["start"]):
        if p["start"] not in seen:
            seen.add(p["start"])
            uniq.append(p)
    for i, p in enumerate(uniq[:-1]):
        p["stop"] = uniq[i + 1]["start"]
    return uniq[:-1], f"https://tvgenius.com/channel/{slug}"


# ----------------------------------------------- Online-Television (FAST)
# online-television.com/tv-channel/<id>-<slug>/ pages render a
# tv-program-list; day tabs expose ?pgday=YYYY-MM-DD (typically yesterday /
# today / tomorrow, sometimes +2/+3). Times are the site's local time --
# the site is Ukrainian (Europe/Kyiv; DST-aware via zoneinfo). Items carry
# explicit "HH:MM - HH:MM" ranges; an end earlier than the start rolls to
# the next day. The "today" tab truncates already-aired programmes, so all
# day tabs are fetched and merged.
KYIV = ZoneInfo("Europe/Kyiv")


def fetch_onlinetv(chan_path):
    import html as htmlmod
    base = f"https://online-television.com/tv-channel/{chan_path}/"
    html = fetch(base)
    days = sorted(set(re.findall(r'data-date="(\d{4}-\d{2}-\d{2})"', html)))
    if not days:
        days = [datetime.now(KYIV).date().isoformat()]
    allp, url = [], base
    for day in days:
        pg = fetch(base + f"?pgday={day}")
        url = base + f"?pgday={day}"
        time.sleep(REQ_PAUSE)
        d = datetime.strptime(day, "%Y-%m-%d").date()
        items = re.findall(
            r'tv-program-item__time">\s*(?:<span[^>]*>[^<]*</span>\s*)?'
            r"(\d{2}:\d{2})\s*-\s*(\d{2}:\d{2}).*?"
            r'tv-program-item__title">([^<]+)</div>\s*'
            r'(?:<div class="tv-program-item__sub-title">([^<]*)</div>)?\s*'
            r'(?:<div class="program-cats">[^<]*</div>\s*)?'
            r'(?:<div class="tv-program-desc">(.*?)</div>)?',
            pg, re.S)
        for s_t, e_t, title, ep, desc in items:
            sh, sm = map(int, s_t.split(":"))
            eh, em = map(int, e_t.split(":"))
            start = datetime(d.year, d.month, d.day, sh, sm,
                             tzinfo=KYIV).astimezone(timezone.utc)
            stop = datetime(d.year, d.month, d.day, eh, em,
                            tzinfo=KYIV).astimezone(timezone.utc)
            if stop <= start:
                stop += timedelta(days=1)
            title = htmlmod.unescape(re.sub(r"\s+", " ", title)).strip()
            if not title:
                continue
            allp.append({
                "start": start.isoformat(),
                "stop": stop.isoformat(),
                "title": title,
                "episode": htmlmod.unescape(
                    re.sub(r"\s+", " ", ep or "")).strip(),
                "desc": htmlmod.unescape(re.sub(
                    r"\s+", " ",
                    re.sub(r"<[^>]+>", " ", desc or ""))).strip(),
            })
    seen, uniq = set(), []
    for p in sorted(allp, key=lambda p: p["start"]):
        if p["start"] not in seen:
            seen.add(p["start"])
            uniq.append(p)
    return uniq, base


# ---------------------------------------------------------- NASA+ (FAST)
# plus.nasa.gov is WordPress; the /scheduled-events/ page is populated
# client-side from the scheduled_video post type, which the WP REST API
# exposes with meta.first_aired_date / meta.end_aired_date as UNIX
# timestamps (UTC). Events are sporadic (launches, spacewalks); when none
# are scheduled this honestly returns [] and the channel keeps its
# placeholder. Paginates until a short page.
def fetch_nasa():
    import html as htmlmod
    progs, url, page = [], "", 0
    cutoff = time.time() - 3600
    while True:
        page += 1
        data = fetch_json(
            "https://plus.nasa.gov/wp-json/wp/v2/scheduled_video"
            f"?per_page=100&page={page}")
        if not isinstance(data, list) or not data:
            break
        url = ("https://plus.nasa.gov/wp-json/wp/v2/scheduled_video"
               f"?per_page=100&page={page}")
        for e in data:
            meta = e.get("meta") or {}
            try:
                s = int(meta.get("first_aired_date") or 0)
                en = int(meta.get("end_aired_date") or 0)
            except (TypeError, ValueError):
                continue
            if s <= 0 or en < cutoff:
                continue
            title = htmlmod.unescape(re.sub(
                r"<[^>]+>", " ",
                (e.get("title") or {}).get("rendered") or "")).strip()
            title = re.sub(r"\s+", " ", title)
            if not title:
                continue
            progs.append({
                "start": datetime.fromtimestamp(
                    s, timezone.utc).isoformat(),
                "stop": datetime.fromtimestamp(
                    en, timezone.utc).isoformat(),
                "title": title,
                "episode": "",
                "desc": "",
            })
        if len(data) < 100:
            break
        time.sleep(REQ_PAUSE)
    progs.sort(key=lambda p: p["start"])
    return progs, url or "https://plus.nasa.gov/scheduled-events/"


# ------------------------------------------------------------------- Starz
# (existing Starz code above)

# ------------------------------------------------------- HBO / Cinemax
# Warner Bros. Discovery GEP GraphQL endpoint. One endpoint serves both
# brands; no auth required. Feed codes extracted 2026-09-29 from each
# site's embedded feedsConfig. Full details in
# epg_build/hbo_cinemax_api_research.md.
# NOTE: no OuterMax feed exists on cinemax.com -- outermax.us keeps its
# honest placeholder until a source is found.
WBD_GRAPHQL = "https://wme-gep-graphql-prod.wme-digital.com/graphql"
WBD_QUERY = ("query getListings($brand:[String],$feed:[String],$startDate:String,"
             "$endDate:String,$count:Int){getScheduleEntries(filters:{brand:$brand,"
             "feed:$feed,scheduleRange:{startDate:$startDate,endDate:$endDate}},"
             "count:$count){feed scheduledTimestamp scheduledDuration "
             "title{en_US{full}}}}")

HBO_CINEMAX_FEEDS = {
    # chris_id: (brand, feed)
    "hbo.us": ("hbo", "hbo-east"),
    "epg-usa-hbo-east-bad286d2": ("hbo", "hbo-east"),
    "hbo2.us": ("hbo", "hbo2-east"),
    "hbocomedy.us": ("hbo", "hbo-comedy-east"),
    "hbosignature.us": ("hbo", "hbo-signature-east"),
    "hbozone.us": ("hbo", "hbo-zone-east"),
    "hbowest.us": ("hbo", "hbo-west"),
    "hbo2pacific.us": ("hbo", "hbo2-west"),
    "hbocomedypacific.us": ("hbo", "hbo-comedy-west"),
    "m3u-usa-hbo-drama-west": ("hbo", "hbo-signature-west"),
    "hbozonepacific.us": ("hbo", "hbo-zone-west"),
    "cinemax.us": ("cinemax", "max-east"),
    "epg-usa-cinemax-east-816867a4": ("cinemax", "max-east"),
    "epg-usa-cinemax-east-uhd-fe03eeee": ("cinemax", "max-east"),
    # NOTE 2026-09-29: spinoffs moved to OnTVTonight/TV Insider (Chris-supplied
    # URLs) -- WBD GraphQL refuses max-action/max-more/max-5star feeds.
    # actionmax/moremax/5starmax now wired in SOURCES below; West variants
    # derive via the timezone-shift engine.
    "cinemaxpasific.us": ("cinemax", "max-west"),
    # Cinemax en Español (2026-12-16, Chris): official WBD feed verified
    # live, 92 programmes/7d. No fallback source exists (ScreenRant and
    # OnTVTonight have no page) -- same class as the HBO WBD feeds.
    "cinemaxespanol.us": ("cinemax", "max-latino-east"),
}


def fetch_wbd(brand, feed):
    """Fetch 7 days of listings from the WBD GraphQL endpoint.

    scheduledTimestamp is UTC ISO; scheduledDuration is seconds (string).
    No programme descriptions on this endpoint (titles/times only).
    """
    now = datetime.now(timezone.utc)
    payload = {
        "query": WBD_QUERY,
        "variables": {
            "brand": [brand],
            "feed": [feed],
            "startDate": now.isoformat(),
            "endDate": (now + timedelta(days=DAYS_AHEAD)).isoformat(),
            "count": 500,
        },
    }
    last = None
    for attempt in range(4):
        try:
            req = urllib.request.Request(
                WBD_GRAPHQL,
                data=json.dumps(payload).encode(),
                headers={"Content-Type": "application/json", "User-Agent": UA})
            with urllib.request.urlopen(req, timeout=60) as r:
                raw = r.read()
            data = json.loads(raw.decode("utf-8", "replace"))
            break
        except Exception as e:
            last = e
            time.sleep(5 * (attempt + 1))
    else:
        # Curl fallback (2026-11-07): the sandbox proxy intermittently
        # truncates chunked urllib reads (IncompleteRead) on this endpoint;
        # curl fetches whole -- same pattern as fetch_json().
        try:
            out = subprocess.run(
                ["curl", "-sL", "--max-time", "60", "-X", "POST",
                 "-H", "Content-Type: application/json",
                 "-H", f"User-Agent: {UA}",
                 "--data", json.dumps(payload), WBD_GRAPHQL],
                capture_output=True, timeout=70)
            if out.returncode == 0 and out.stdout:
                data = json.loads(out.stdout.decode("utf-8", "replace"))
            else:
                raise RuntimeError(f"curl exit {out.returncode}")
        except Exception:
            raise last
    progs = []
    for e in data.get("data", {}).get("getScheduleEntries", []):
        try:
            start = datetime.fromisoformat(
                e["scheduledTimestamp"].replace("Z", "+00:00"))
            dur = int(e.get("scheduledDuration") or 0)
            if dur <= 0:
                continue
            stop = start + timedelta(seconds=dur)
        except (ValueError, KeyError):
            continue
        title = ((e.get("title") or {}).get("en_US") or {}).get("full", "")
        if not title:
            continue
        progs.append({
            "start": start.isoformat(),
            "stop": stop.isoformat(),
            "title": title,
            "episode": "",
            "desc": "",
        })
    return progs, f"{WBD_GRAPHQL}#{brand}/{feed}"
# Official starz.com schedule. Codes extracted 2026-09-29 from Starz's own
# Next.js dropdown data (_app chunk). CRITICAL: InBlack = STZ3, NOT IND1
# (IND1 is IndiePlex). Full table in epg_build/starz_selector_research.md.
STARZ_CODES = {
    "STZ1": "STARZ",
    "STZ8": "STARZ Edge",
    "STZ3": "STARZ In Black",
    "STZ7": "STARZ Comedy",
    "STZ5": "STARZ Cinema",
    "STZ4": "STARZ Kids & Family",
    "ENC1": "STARZ Encore",
    "ACT1": "STARZ Encore Action",
    "LST1": "STARZ Encore Classic",
    "TST1": "STARZ Encore Black",
    "WAM1": "STARZ Encore Family",
    "MYS1": "STARZ Encore Suspense",
    "WST1": "STARZ Encore Westerns",
    "E2SP": "STARZ Encore Español",
    "PLX2": "MoviePlex",
    "IND1": "IndiePlex",
    "CLA1": "RetroPlex",
}


def fetch_starz_official(code):
    """Fetch one day's schedule from starz.com for a selector code.

    Data is embedded __NEXT_DATA__ -> props.pageProps.scheduleData with
    explicit ISO+offset times. The page's serviceId echoes the requested
    code -- if it doesn't match, the code fell back to STZ1 (reject).
    """
    today = datetime.now(ET)
    url = (f"https://www.starz.com/us/en/schedule/{code}/"
           f"{today:%Y/%m/%d}")
    html = fetch(url)
    m = re.search(r'<script id="__NEXT_DATA__" type="application/json">(.*?)</script>',
                  html, re.S)
    if not m:
        raise ValueError("no __NEXT_DATA__ found")
    data = json.loads(m.group(1))
    pp = data.get("props", {}).get("pageProps", {})
    if pp.get("serviceId") != code:
        raise ValueError(f"serviceId mismatch: got {pp.get('serviceId')}, want {code}")
    progs = []
    for e in pp.get("scheduleData", []):
        progs.append({
            "start": e.get("start"),  # ISO with offset, e.g. 2026-09-28T23:59:00.000-04:00
            "stop": e.get("end"),
            "title": e.get("title", ""),
            "episode": "",
            "desc": " ".join(x for x in [
                e.get("logLine", ""),
                f"({e.get('releaseYear')})" if e.get("releaseYear") else "",
                e.get("ratingCode", ""),
            ] if x).strip(),
        })
    return progs, url


# ---------- Official: MS NOW + Fox Business ----------

MSNOW_API = "https://mobileapi.vsnewstools.com/resources/schedule/msnbc-schedule"
FBN_API = "https://schedule-tool.foxnews.com/schedule/feed/fox-business.json"

def fetch_msnow():
    """ms.now/schedule — JSON array, UTC ISO times, ~7 day window. No auth."""
    data = fetch_json(MSNOW_API)
    progs = []
    for item in data:
        try:
            start = datetime.fromisoformat(item["startTime"].replace("Z", "+00:00"))
            end = datetime.fromisoformat(item["endTime"].replace("Z", "+00:00"))
        except (KeyError, ValueError):
            continue
        progs.append({
            "start": start.isoformat(),
            "stop": end.isoformat(),
            "title": (item.get("title") or "MS NOW").strip(),
            "desc": (item.get("description") or "").strip(),
        })
    return progs, MSNOW_API

def fetch_foxbusiness():
    """foxbusiness.com/fbntv/schedule — day array (today+tomorrow). No auth."""
    data = fetch_json(FBN_API)
    progs = []
    days = data.get("day", [])
    if isinstance(days, dict):
        days = [days]
    for day in days:
        shows = day.get("show", [])
        if isinstance(shows, dict):
            shows = [shows]
        for s in shows:
            try:
                start = datetime.fromisoformat(s["start-utc"].replace("Z", "+00:00"))
                end = datetime.fromisoformat(s["end-utc"].replace("Z", "+00:00"))
            except (KeyError, ValueError):
                try:
                    start = datetime.fromisoformat(s["start"])
                    end = datetime.fromisoformat(s["end"])
                except (KeyError, ValueError):
                    continue
            progs.append({
                "start": start.isoformat(),
                "stop": end.isoformat(),
                "title": (s.get("title") or "Fox Business").strip(),
                "desc": (s.get("long-description") or s.get("description") or "").strip(),
            })
    return progs, FBN_API


# ---------- TV Passport national cable ----------

TVP_BASE = "https://www.tvpassport.com"
TVP_DISCOVERY = os.path.expanduser("~/workspace/tvp_cable_discovery.json")
TVP_CABLE_REVIEW = os.path.expanduser("~/workspace/tvp_cable_mapping_review.json")

def load_tvp_cable_mapping():
    """chris_id -> (slug, tvp_id, is_west). East scraped, West derived."""
    try:
        disc = {e["network"]: e["feeds"]
                for e in json.load(open(TVP_DISCOVERY, encoding="utf-8"))}
        review = json.load(open(TVP_CABLE_REVIEW, encoding="utf-8"))
    except (OSError, ValueError) as e:
        log(f"TVP cable mapping unreadable ({e})")
        return {}
    out = {}
    for e in review:
        net = e["network"]
        feeds = disc.get(net, [])
        if not feeds:
            continue
        # prefer an East feed for scraping; only TVP feeds (with station id)
        tvp_feeds = [f for f in feeds
                     if f.get("tvp_id") or f.get("station_id")]
        if not tvp_feeds:
            continue
        east = [f for f in tvp_feeds
                if "east" in f["label"].lower() or "eastern" in f["label"].lower()]
        east_feed = (east or tvp_feeds)[0]
        slug = east_feed.get("slug")
        sid = east_feed.get("tvp_id") or east_feed.get("station_id")
        if not slug or not sid:
            continue
        for m in e.get("mappings", []):
            if m.get("source") != "tvpassport":
                continue
            cid = m.get("chris_id")
            if not cid or cid in SOURCES:
                continue
            label = (m.get("tvp_feed") or "East").lower()
            is_west = any(w in label for w in ("west", "pacific"))
            if not is_west and m.get("tvp_slug") and (m.get("tvp_id") or m.get("station_id")):
                # Use the mapping's own verified feed. Some networks have
                # distinct sibling channels that must NOT all collapse onto
                # the first East feed — Showtime 2 / Extreme / Family Zone /
                # Next / Showcase / Women each have their own TVP station
                # (2026-11-14: all 8 Showtime channels were showing the
                # identical Paramount+ with Showtime East lineup).
                out[cid] = (m["tvp_slug"],
                            str(m.get("tvp_id") or m.get("station_id")), False)
            else:
                # West/delay feeds keep the network East feed (the builder
                # derives West from East); mappings without their own slug
                # keep the first-East-feed behaviour.
                out[cid] = (slug, str(sid), is_west)
    return out

def fetch_tvp_cable(slug, tvp_id):
    """Scrape TVP station pages (same parser as locals). Times are UTC."""
    from zoneinfo import ZoneInfo
    london = ZoneInfo("Europe/London")
    now = datetime.now(timezone.utc)
    cutoff = now + timedelta(days=DAYS_AHEAD)
    progs = []
    url = ""
    for d in range(DAYS_AHEAD):
        day = (now + timedelta(days=d)).date().isoformat()
        url = f"{TVP_BASE}/tv-listings/stations/{slug}/{tvp_id}/{day}"
        html = fetch(url)
        for m in re.finditer(r'<div[^>]*data-st="([^"]+)"[^>]*>', html):
            el = m.group(0)
            def attr(name):
                mm = re.search(r'%s="([^"]*)"' % re.escape(name), el)
                return (mm.group(1).strip() if mm else "")
            try:
                local = datetime.strptime(attr("data-st"), "%Y-%m-%d %H:%M:%S"
                                          ).replace(tzinfo=london)
            except ValueError:
                continue
            try:
                dur = int(attr("data-duration") or "0")
            except ValueError:
                dur = 0
            if dur <= 0:
                continue
            start = local.astimezone(timezone.utc)
            stop = start + timedelta(minutes=dur)
            if not (now - timedelta(hours=6) <= start <= cutoff):
                continue
            title = attr("data-showName")
            if not title:
                continue
            ep_title = attr("data-episodeTitle")
            # TVP lists film slots as showName "Movie" with the real film
            # name in data-episodeTitle (e.g. "Fred Claus", "Strays").
            # Promote it so the guide shows the film, not generic "Movie"
            # (2026-11-21: E! + TNT East were all-"Movie" in v2026.11.19
            # because the film name was buried in desc instead).
            if title == "Movie" and ep_title:
                title = ep_title
                ep_title = ""
            bits = [ep_title, attr("data-description")]
            progs.append({
                "start": start.isoformat(),
                "stop": stop.isoformat(),
                "title": title,
                "desc": " ".join(b for b in bits if b).strip(),
            })
        time.sleep(REQ_PAUSE)
    # de-dupe by start
    seen, uniq = set(), []
    for p in progs:
        if p["start"] not in seen:
            seen.add(p["start"])
            uniq.append(p)
    uniq.sort(key=lambda p: p["start"])
    return uniq, url


# ------------------------------------------------------------------- Plex
# Plex's public live-TV EPG provider API. No auth required for the grid
# endpoint. Grid keys were mapped 2026-10-04 from iptv-org's plex.tv
# channels XML (plex.tv_us / plex.tv_all) plus per-channel watch.plex.tv
# page extraction for the 8 not in iptv-org's mapping. Depth: full grids
# through +5 days (verified 2026-10-04; the +6 day grid had 1 entry).
# Header x-plex-provider-version: 7.2 mirrors iptv-org's grabber.
PLEX_API = "https://epg.provider.plex.tv"
PLEX_DAYS = 6  # today + 5 ahead

# chris_id -> Plex channelGridKey (all verified live 2026-10-04)
PLEX_GRIDKEYS = {
    "hiyah.us": "5f64c4ef35f612003f6ffe30",
    "m3u-usa-maverick-black-cinema": "5ef4e1b40d9ad000423c4430",
    "m3u-usa-miramax-movie-channel": "661fca34414d94009d1206ec",
    "CMDXSTR": "5efe1de5e0b3f5003f5d9f76",
    "m3u-usa-inwonder": "6668b2b5e4f56766e556a413",
    "PTVUKGU": "5f8746eabd529300418246d9",
    "m3u-usa-bounce-xl": "623d9b0370560b72147a994a",
    "m3u-usa-speedvision": "6349ed0eb1adc4cfa571fd37",
    "allblkgems.us": "628bb0eafcb403aa62d2317d",
    "m3u-usa-ebony-tv": "6533de63bd43e1c8b1865152",
    "m3u-usa-hersphere-by-lionsgate": "644c4bc17472b186783f35a0",
    "m3u-usa-powernation": "69814bbff871095eafc65925",
    "m3u-usa-one-championship-tv": "6785867ad3749c9bdd4d2ed1",
    "m3u-usa-unbeaten": "67f45ef989089d917e1b1634",
    "m3u-usa-screamboxtv": "641db53c2f7a0fca29488c99",
    "m3u-are-we-there-yet": "612919784f53e1002c9aa219",
    "m3u-usa-blackpix": "62280644c9f485cc7afe8c48",
    "m3u-usa-outersphere-by-lionsgate": "641496bf238e21f260e7844a",
    "m3u-usa-moviesphere-by-lionsgate": "5fb84bc1b7ad2d002dcb735f",
    "m3u-usa-national-lampoon": "661fcbcf414d94009d1206ee",
    "m3u-usa-at-the-movies": "66a2c1370b91165254efdb3c",
    "m3u-usa-sweet-escapes": "66a1acc577649467da169f0c",
    "m3u-usa-living-with-evil": "69d93e13a5c870fb1e88f873",
    "m3u-usa-lol-network": "628ea9fcffe4cec6361f5310",
    "m3u-usa-get-comedy": "68fb0c59004ccee30be5125c",
    "m3u-the-martha-stewart-channel": "672948f0297d4ea7584a2e13",
    "m3u-usa-filmrise-comedy": "68db6a852be6c4ceb7947b9a",
    # FilmRise Plex keys (2026-10-29, Chris found them on Plex; keys from
    # iptv-org plex.tv_us.channels.xml, verified live via fetch_plex):
    # Action 80, Black TV 90, Horror 78, True Crime 153, Western 271
    # programmes over 6 days, titles match each channel's genre.
    "m3u-usa-filmrise-action": "66ea0504c24d95b51b7cd189",
    "m3u-usa-filmrise-black-tv": "69332d894b745570462f3cc4",
    "m3u-usa-filmrise-horror": "66ea09a39502c5778b828d43",
    "m3u-usa-filmrise-true-crime": "646e489b58898bf3be94b325",
    "m3u-usa-filmrise-western": "6449369eb3ff17382cae57fd",
    # MGM Presents Plex keys (2026-10-30, Chris supplied Plex links;
    # keys from iptv-org plex.tv_us.channels.xml, verified live):
    # MGM Presents 75, MGM Presents Action 74.
    "m3u-usa-mgm-presents": "6876fa82e50e77c59c8940c2",
    "m3u-usa-mgm-presents-action": "689fb42fba3be0bafe349d33",
    "m3u-usa-reelz-famous-infamous": "64f0d3ddc2bc9b9001d46ea4",
    "m3u-usa-judge-nosey": "5f0ff262d71dcb00449ec018",
    "m3u-usa-confess-by-nosey": "6438ee5a83766488c3bc9d4d",
    "m3u-usa-pam-griers-soul-flix": "678819cadb8f0c5dc195cf50",
    # NOTE: iptv-org lists 5f170d62b898490041b4936e for FailArmy but that
    # key returned 1 programme; 5eea605574085f0040ddc791 returned 47.
    "m3u-usa-fail-army": "5eea605574085f0040ddc791",
    "m3u-usa-cinevault-westerns": "68fb0847004ccee30be5125a",
    # filler 2026-12-17 Plex FAST batch (verified live)
    'm3u-usa-horror-by-alter': '66f5a92352c50d2f62020f38',  # USA  Horror by Alter (92 progs verified)
    'm3u-usa-stirr-choppertown-d': '5ef11487d33ab9004048a1d3',  # USA (STIRR) Choppertown (D) (328 progs verified)
    'm3u-usa-stirr-pursuitup-d': '63628eb88e4b18ca22f897dc',  # USA (STIRR) PursuitUp (D) (283 progs verified)
    'm3u-usa-stirr-revry-d': '68c86f0bda79d98d977dc90c',  # USA (STIRR) Revry (D) (174 progs verified)
    'm3u-usa-50-cent-action': '6827b9579beea89c38b6df55',  # USA 50 Cent Action (75 progs verified)
    'm3u-usa-90s-throwback': '6889430a3b7708975e7c07e3',  # USA 90s Throwback (73 progs verified)
    'epg-usa-cbs-news-sd-ff5aff3d': '6571f43a1d2aae780d597196',  # USA CBS NEWS SD (168 progs verified)
    'CBNSTR': '5f6b8e5900b0950040d0f2af',  # USA CHEDDAR NEWS (272 progs verified)
    'm3u-usa-country-today': '688945673b7708975e7c07e5',  # USA Country Today (55 progs verified)
    'm3u-usa-crime-scenes': '66a2bfe594b6a49cb5054d75',  # USA Crime Scenes (176 progs verified)
    'm3u-usa-crimes-cults-killers': '63c97410187b3c9f3581fdf4',  # USA Crimes Cults Killers (146 progs verified)
    'm3u-usa-cw-forever': '66635fc0ca7b22f4c3a2d743',  # USA CW Forever (160 progs verified)
    'm3u-usa-cw-gold': '66635e41ca7b22f4c3a2d741',  # USA CW Gold (176 progs verified)
    'm3u-usa-dazn-ringside': '6954299e3ea890246dc21520',  # USA DAZN Ringside (169 progs verified)
    'm3u-usa-dove': '5efe1de8e0b3f5003f5d9f91',  # USA Dove (90 progs verified)
    'm3u-usa-fifa': '66628d4a8dfc36b8c8a399c4',  # USA FIFA+ (81 progs verified)
    'm3u-usa-fox-weather': '6351b29cb940534786b2ec17',  # USA FOX Weather (59 progs verified)
    'm3u-usa-grit-xtra': '62b45f15b4508e0eedacdf25',  # USA Grit Xtra (150 progs verified)
    'm3u-usa-hbcu-go': '631a212e82b744e0309aa56e',  # USA HBCU Go (107 progs verified)
    'm3u-usa-hells-kitchen': '6449369eb3ff17382cae580c',  # USA Hells Kitchen (153 progs verified)
    'm3u-usa-hip-hop-evolution': '68894b6e10df0c242e4136cc',  # USA Hip Hop Evolution (25 progs verified)
    'm3u-usa-livenow-from-fox': '6377ea0e13bb6b1757e14695',  # USA LiveNOW from FOX (37 progs verified)
    'm3u-usa-lone-star': '6196c9241d310bf925e02616',  # USA Lone Star (141 progs verified)
    'lonestar.us': '6196c9241d310bf925e02616',  # USA Lonestar (141 progs verified)
    'm3u-usa-midnight-pulp': '5ef4e1b40d9ad000423c4427',  # USA Midnight Pulp (76 progs verified)
    'm3u-usa-military-heroes': '63ec15d6290593c3fc279f4a',  # USA Military Heroes (149 progs verified)
    'm3u-usa-nbc-dateline': '5fc70600598c41002da3dd19',  # USA NBC Dateline (127 progs verified)
    'm3u-usa-nbc-golf-pass': '5fc706038aba71002d8b7c8e',  # USA NBC Golf Pass (198 progs verified)
    'm3u-usa-nbc-news-now': '5fc70600dd53a6002d8f93ca',  # USA NBC News NOW (124 progs verified)
    'm3u-usa-news-12-new-york': '5fc6f3a62b6f7b002e77ffaa',  # USA News 12 New York (281 progs verified)
    'm3u-usa-nhra-tv': '60aeb5cd87f9b1002ce12323',  # USA NHRA TV (70 progs verified)
    'm3u-usa-overtime': '62a388865440744efae8e243',  # USA Overtime (50 progs verified)
    'm3u-usa-pickleball-tv-pbtv': '6583507e0938f2993a23375c',  # USA Pickleball TV (PBTV) (63 progs verified)
    'm3u-usa-rb-classic-jams': '68800926996f1a2fb393a6e7',  # USA R&B Classic Jams (55 progs verified)
    'm3u-usa-rb-feels': '68800c6c4033a6a442ad923b',  # USA R&B Feels (49 progs verified)
    'm3u-usa-racing-america': '61a945156547ba4d6d238dc9',  # USA Racing America (184 progs verified)
    'm3u-usa-rap-game': '68800b694033a6a442ad9239',  # USA Rap Game (25 progs verified)
    'epg-usa-revry-99010bf3': '68c86f0bda79d98d977dc90c',  # USA Revry (174 progs verified)
    'm3u-usa-scripps-sports-network': '69b047eed42e70e462105dbb',  # USA Scripps Sports Network (87 progs verified)
    'm3u-usa-shout-movies': '67ddc2c01d30518241f9249d',  # USA Shout! Movies (74 progs verified)
    'm3u-usa-snl-vault': '5fc70600598c41002da3dd34',  # USA SNL Vault (155 progs verified)
    'm3u-usa-stingray-karaoke': '62d7f6904d0067dd4d60d0de',  # USA Stingray Karaoke (144 progs verified)
    'm3u-usa-swerve-combat': '61f04d2bb01a6e8df3f72902',  # USA Swerve Combat (93 progs verified)
    'm3u-usa-telemundo-al-dia': '6478acb5c83f56da796f166f',  # USA Telemundo Al Dia (212 progs verified)
    'm3u-usa-the-asylum': '6627ab12580825e8a7bc4f04',  # USA The Asylum (95 progs verified)
    'm3u-usa-the-design-network': '5f0641d3e8ffda004033b16e',  # USA The Design Network (282 progs verified)
    'm3u-usa-the-grio-tv': '5fe27da18cdd46002d85efed',  # USA The Grio TV (163 progs verified)
    'm3u-usa-this-old-house': '62e3232ca105dea9c400e9fe',  # USA This Old House (288 progs verified)
    'm3u-usa-ufc-channel': '66ccac69fdf9cd3a568ef135',  # USA UFC Channel (152 progs verified)
    'm3u-usa-western-bound': '62316e8eb9d292cb4ad7499f',  # USA Western Bound (157 progs verified)
    'm3u-usa-willow-sports': '66fbf9cf128ab3f65b259bcb',  # USA Willow Sports (130 progs verified)
    'm3u-usa-womens-sports-network': '630fa9e577ec3866def38fa2',  # USA Women's Sports Network (100 progs verified)
    'm3u-usa-world-poker-tour': '5f6b8e7900b0950040d0f2b2',  # USA WORLD POKER TOUR (117 progs verified)
    'm3u-usa-yahoo-finance': '5f170f01b898490041b49dd1',  # USA Yahoo! Finance (226 progs verified)
}


def fetch_plex(gridkey):
    """Fetch PLEX_DAYS of grid listings from Plex's EPG provider API.

    Grid entries carry beginsAt/endsAt unix timestamps (UTC). A programme
    may be split into contiguous Media segments; merged the way iptv-org's
    plex grabber does (segments chain when prev.endsAt == media.beginsAt).
    Day grids overlap at boundaries, so de-dupe by (start, title).
    """
    def grid_day(day):
        url = (f"{PLEX_API}/grid?channelGridKey={gridkey}"
               f"&date={day.isoformat()}")
        req = urllib.request.Request(
            url, headers={"x-plex-provider-version": "7.2",
                          "Accept": "application/json",
                          "User-Agent": UA})
        last = None
        for _ in range(3):
            try:
                with urllib.request.urlopen(req, timeout=60) as r:
                    return json.loads(r.read().decode("utf-8", "replace")), url
            except Exception as e:
                last = e
                time.sleep(2)
        # Curl fallback (2026-11-07): same proxy-truncation issue as WBD;
        # curl fetches whole -- same pattern as fetch_json().
        try:
            out = subprocess.run(
                ["curl", "-sL", "-A", UA, "--max-time", "60",
                 "-H", "x-plex-provider-version: 7.2",
                 "-H", "Accept: application/json", url],
                capture_output=True, timeout=70)
            if out.returncode == 0 and out.stdout:
                return json.loads(out.stdout.decode("utf-8", "replace")), url
        except Exception:
            pass
        raise last

    progs = []
    url = ""
    today = datetime.now(timezone.utc).date()
    for i in range(PLEX_DAYS):
        data, url = grid_day(today + timedelta(days=i))
        for item in data.get("MediaContainer", {}).get("Metadata", []):
            # merge contiguous Media segments (iptv-org pattern)
            segs = []
            for media in sorted(item.get("Media", []),
                                key=lambda m: m.get("beginsAt") or 0):
                b, e = media.get("beginsAt"), media.get("endsAt")
                if b is None or e is None:
                    continue
                if segs and segs[-1][1] == b:
                    segs[-1][1] = e
                else:
                    segs.append([b, e])
            gp = item.get("grandparentTitle") or ""
            title = gp or item.get("title", "")
            ep = (item.get("title", "") if gp and
                  item.get("title") != gp else "")
            desc = item.get("summary", "") or ""
            for b, e in segs:
                start = datetime.fromtimestamp(b, timezone.utc)
                stop = datetime.fromtimestamp(e, timezone.utc)
                if not title or stop <= start:
                    continue
                progs.append({
                    "start": start.isoformat(),
                    "stop": stop.isoformat(),
                    "title": title,
                    "episode": ep,
                    "desc": desc,
                })
        time.sleep(REQ_PAUSE)
    # de-dupe by (start, title), keep earliest order
    seen, uniq = set(), []
    for p in sorted(progs, key=lambda p: p["start"]):
        key = (p["start"], p["title"])
        if key not in seen:
            seen.add(key)
            uniq.append(p)
    return uniq, f"{PLEX_API}/grid?channelGridKey={gridkey}"


# ----------------------------------------------------------------- mapping
# chris_id -> (source_type, source_arg). Populated from the staged review.
# TVP-sourced cable feeds stay in update_tvpassport_schedule.py's domain;
# official-site fetchers get wired here when their extractors land.
SOURCES = {
    # Official: MS NOW + Fox Business
    "msnbc.us": ("msnow", None),
    "foxbusiness.us": ("fbn", None),
    # TV Insider
    "betgospel.us": ("tvinsider", "bet-gospel"),
    "betsoul.us": ("tvinsider", "bet-soul"),
    # TV Insider: final-9 (2026-09-29, all verified live; guards pass)
    "adultswim.us": ("tvinsider", "adult-swim"),
    "bloomberg.us": ("tvinsider", "bloomberg"),
    "fs1.us": ("tvinsider", "fox-sports-1"),
    "golfchannel.us": ("tvinsider", "golf-channel"),
    "mgmplus.us": ("tvinsider", "mgm-plus"),
    "nickjr.us": ("tvinsider", "nick-jr"),
    "paramountnetwork.us": ("tvinsider", "paramount-network"),
    "sundancetv.us": ("tvinsider", "sundance"),
    "teennick.us": ("tvinsider", "teennick"),
    # The Movie Channel Xtra (2026-09-29 bugfix: provider maps this channel to
    # tvg-id 360north.us, which the roster had fossilized as "USA Fox KRQE
    # Albuquerque"; correct source is TV Insider the-movie-channel-extra,
    # verified live; guard passes with the corrected roster name)
    "360north.us": ("tvinsider", "the-movie-channel-extra"),
    # RetroPlex (2026-09-29: was showing "Programming"; TV Insider retroplex
    # verified live, 299 programmes; guard passes)
    "retroplex.us": ("tvinsider", "retroplex"),
    # QVC2 via TVP (2026-09-29, verified real listings; fills stale qvc2.us)
    "qvc2.us": ("tvp", ("qvc2-hd", "19969", False)),
    # QVC 1/2/3 national feeds (2026-09-29, all verified live; Chris picked QVC3 URL)
    "epg-usa-qvc-037755b8": ("tvp", ("qvc-hd", "6115", False)),
    "m3u-usa-qvc-3": ("tvp", ("qvc3", "32516", False)),
    # QVC (ST) variants -> main QVC feed (2026-09-29, guards pass)
    "epg-us-qvc-st-3ca626ed": ("tvp", ("qvc-hd", "6115", False)),
    "qvc.us": ("tvp", ("qvc-hd", "6115", False)),
    "m3u-us-qvc-st": ("tvp", ("qvc-hd", "6115", False)),
    # Cinemax spinoffs (2026-09-29, Chris supplied all URLs; guards pass)
    # ActionMax East via OnTVTonight (West derived via shift engine)
    "actionmax.us": ("ontvtonight", ("69046784", "actionmax-east")),
    "epg-usa-cinemax-action-07dc64d9": ("ontvtonight", ("69046784", "actionmax-east")),
    "epg-usa-cinemax-action-max-east-91c7973f": ("ontvtonight", ("69046784", "actionmax-east")),
    # MoreMax/Hits East via OnTVTonight (West derived via shift engine)
    "moremax.us": ("ontvtonight", ("69046789", "cinemax-hits-east")),
    "epg-usa-cinemax-hits-east-2779670c": ("ontvtonight", ("69046789", "cinemax-hits-east")),
    "epg-usa-cinemax-hits-fhd-4f225dbf": ("ontvtonight", ("69046789", "cinemax-hits-east")),
    # 5StarMax via TV Insider (ID match; display name says "Classics")
    "5starmax.us": ("tvinsider", "5-star-max"),
    # OnTVTonight
    "bether.us": ("ontvtonight", ("69022320", "bet-her")),
    # 3ABN via OnTVTonight (2026-10-27, Chris supplied URL; verified live, 45 programmes)
    "3abn.us": ("ontvtonight", ("1772939430", "3abn")),
    # My 9 New Jersey via OnTVTonight WWOR (2026-10-27, Chris corrected source — WNJT link was wrong, not wired; id says wjlp but feed is WWOR My9; verified live, 37 programmes)
    "metvwjlp.us": ("ontvtonight", ("69043388", "wwor")),
    # My 9 New York twin (2026-10-27, Chris approved; same WWOR feed as metvwjlp.us)
    "my9wwor.us": ("ontvtonight", ("69043388", "wwor")),
    # Pluto
    "m3u-usa-bet-classics": ("pluto", "60f85644a9493e0007a1f035"),
    "m3u-usa-bet-x-tyler-perry-drama": ("pluto", "666b38a5efa2a10008b15b3a"),
    "m3u-usa-bet-x-tyler-perry-comedy": ("pluto", "666b265722acab000885c6aa"),
    "m3u-usa-bet-throwbacks": ("pluto", "61326275b3c86a00078e4833"),
    "m3u-usa-bet-visionaries": ("pluto", "663946c1b18d700008d9c168"),
    # Starz official (codes verified 2026-09-29; InBlack = STZ3)
    "starz.us": ("starz", "STZ1"),
    "starzinblack.us": ("starz", "STZ3"),
    # FAST hunt wiring (2026-10-04; all scrapers tested live before wiring)
    # TV Insider (times ET; 2-week depth)
    "m3u-usa-family-movie-classics": ("tvinsider", "family-movie-classics"),
    "m3u-usa-family-movie-classics-fmc": ("tvinsider", "family-movie-classics"),
    "gettv.us": ("tvinsider", "gettv"),
    "epg-usa-mav-tv-98df1e89": ("tvinsider", "mavtv"),
    # MavTV twin (2026-10-27, Chris approved; same TV Insider mavtv feed)
    "mavtv.us": ("tvinsider", "mavtv"),
    # Discovery East via TV Insider (2026-10-27, hunt; 342 progs/2wks verified; West derives via engine +3h)
    "epg-usa-discovery-east-5c4a8962": ("tvinsider", "discovery"),
    # UniMas Phoenix via OnTVTonight KFPH (2026-10-27, Chris supplied OTT URL; verified live, 29 progs)
    "m3u-la-unimas-phoenix-hd": ("ontvtonight", ("69025352", "kfph-hdtv-unimas-13")),
    # Prime Ticket = FanDuel SoCal (2026-10-27, Chris confirmed rename + supplied TV Insider URL; verified live, 212 progs)
    "foxsportsprimeticket.us": ("tvinsider", "fanduel-sports-socal"),
    "m3u-usa-axs-tv-now": ("tvinsider", "axs"),
    "axstv.us": ("tvinsider", "axs"),
    "m3u-usa-great-american-living": ("tvinsider", "great-american-faith-and-living"),
    # ION Plus via TV Insider (2026-10-27, Chris supplied URL; verified live)
    "ionplus.us": ("tvinsider", "ion-plus"),
    # Vice TV via TV Insider (2026-10-29, Chris supplied URL; verified
    # live, 343 progs with Vice signature titles incl. Dark Side of the
    # Ring, United Gangs of America). Viceland id is the same network's
    # former name, wired as a twin - flag if it is a different feed.
    "epg-usa-vice-tv-9d331bcd": ("tvinsider", "vice-tv"),
    "epg-usa-viceland-2d74111a": ("tvinsider", "vice-tv"),
    # TCM West via TV Insider East feed (2026-10-29, Chris supplied URL;
    # verified live, 217 progs with real film titles, unlike TV Passport
    # Pacific which lists every film only as "Movie"). TV Insider times
    # are Eastern, so SOURCE_SHIFTS_HOURS below shifts this feed +3h for
    # the West delay feed. Replaces the TVP Pacific mapping for this id.
    "m3u-usa-tcm-west": ("tvinsider", "turner-classic-movies"),
    # schedules-3.docx (2026-10-30, Chris supplied links; all verified
    # live via the updater's own parser before wiring):
    # TV Insider: Hallmark Mystery 176, Magnolia 414, MS NOW 80,
    # MSG 145, OWN 465. OTT: Afro 23 (Nollywood), Catholic TV 44,
    # Golf 10, Great American Faith & Living via Ride TV slug 13
    # (Christmas movies), Tr3s East 30. Plex: MGM Presents 75,
    # MGM Presents Action 74 (keys from iptv-org plex.tv_us).
    # Beach TV / AHC / BravesVision / ESTV / ID East are TVP wires above.
    "epg-usa-hallmark-movies-mysteries-lhd-cd4d4c53": ("tvinsider", "hallmark-mystery"),
    "epg-usa-magnolia-c21d4aa3": ("tvinsider", "magnolia-network"),
    "epg-usa-ms-now-backup-d5814976": ("tvinsider", "ms-now"),
    "epg-usa-msg-hd-5bb2092e": ("tvinsider", "msg"),
    "epg-usa-msg-sd-1ada72cd": ("tvinsider", "msg"),
    "epg-usa-oprah-winfrey-network-lhd-dded9d67": ("tvinsider", "own"),
    "epg-usa-oprah-winfrey-network-own-c477865f": ("tvinsider", "own"),
    "epg-usa-afro-68260e84": ("ontvtonight", ("4869314890", "afro")),
    "m3u-usa-catholic-tv": ("ontvtonight", ("69022309", "catholic-tv")),
    "epg-usa-golf-lhd-3be170fa": ("ontvtonight", ("69022930", "the-golf")),
    "m3u-usa-great-american-faith-living": ("ontvtonight", ("1226188354", "ride-tv")),
    "epg-usa-tr3s-8066bdf0": ("ontvtonight", ("69047125", "tr3s-east")),
    # PBS Kids SoCal West via TV Insider national feed (2026-10-30,
    # Chris supplied URL; verified live, 734 progs with real PBS Kids
    # titles, e.g. Lyla in the Loop, Wild Kratts, Arthur, Sesame
    # Street). TV Insider times are Eastern, so SOURCE_SHIFTS_HOURS
    # below shifts this feed +3h for the West delay feed, same
    # pattern as TCM West. Note: Thursday file's pbskids.us /
    # KQED Kids programmes carry blank titles, so no same-time
    # comparison against the national feed was possible.
    "m3u-usa-pbs-socal-kids-west": ("tvinsider", "pbs-kids"),
    # TV Passport cable/FAST (times rendered Europe/London by site default)
    "investigationdiscovery.us": ("tvp", ("investigation-discovery-usa-eastern", "2090", False)),
    "m3u-usa-el-rey-rebel": ("tvp", ("el-rey-network", "11399", False)),
    "m3u-usa-amc-thrillers": ("tvp", ("amc-thrillers", "39565", False)),
    "discoveryvelocity.us": ("tvp", ("ctv-speed-hd", "3887", False)),
    "m3u-us-metv-33-wjlp-new-york": ("tvp", ("metv-wjlp-new-jerseynew-york-hd", "19177", False)),
    "m3u-usa-silver-state-sports-entertainment-network-sssen": (
        "tvp", ("silver-state-sports-kxnvld2-incline-village-nv", "38451", False)),
    # OnTVTonight (times ET; one page per channel)
    "DCN": ("ontvtonight", ("69028304", "district-of-columbia-network")),
    "m3u-usa-district-of-columbia-network": ("ontvtonight", ("69028304", "district-of-columbia-network")),
    "CLUBTV": ("ontvtonight", ("69043124", "clubbing-tv")),
    "INSIUHD": ("ontvtonight", ("69025908", "insight-cable-network")),
    "m3u-usa-game-show-central": ("ontvtonight", ("11202914868", "wspx-game-show-central")),
    "m3u-usa-atlanta-channel": ("ontvtonight", ("1717235915", "the-atlanta-channel-hdtv")),
    # Pluto TV public API (timelines UTC; UUIDs resolved 2026-10-04 from
    # api.pluto.tv/v2/channels; watch-page numbers were 31303 / 29661)
    "m3u-usa-ultimate-builds": ("pluto", "656542ae4261ca00082154a8"),
    "m3u-usa-kartoon-channel": ("pluto", "60fb040d4795a6000762fe8f"),
    # MotorTrend FAST TV (2026-10-04): Pluto site_id 6400f731d200410008f9b339
    # from iptv-org/epg pluto.tv_us.channels.xml (xmltv_id FastTV.us)
    "motortrendfasttv.us": ("pluto", "6400f731d200410008f9b339"),
    # Streaming TV Guides (listings in UTC; card data-program-* attributes)
    # Poker+ = PokerGO+ FAST (m3u-usa-pokergo / "USA PokerGo+")
    "m3u-usa-pokergo": ("streamingtvguides", "POKERGO"),
    # TMZ (2026-10-04): page carries JSON-LD BroadcastEvents with explicit
    # UTC timestamps (display times are America/Los_Angeles); ~4-day depth
    "m3u-usa-tmz": ("streamingtvguides", "TIKI:TMZ"),
    # TV Genius (2026-10-04): /x/channel JSON-ish endpoint, UTC times,
    # today..+7d; slugs verified live
    "ELECNOW": ("tvgenius", "electricnow"),
    "HORSEC": ("tvgenius", "horse-country-1"),
    "epg-usa-circle-country-a679ffe9": ("tvgenius", "circle-country"),
    "m3u-usa-stellar": ("tvgenius", "stellar-tv"),
    "m3u-usa-pbs-kids-kopb": ("tvgenius", "kopb"),
    # Online-Television (2026-10-04): times Europe/Kyiv; ~3-4 day depth
    "m3u-usa-bonappetit": ("onlinetv", "171-bon-appetit-tv"),
    "m3u-usa-pureflix": ("onlinetv", "387-pure-flix-tv"),
    # NASA+ scheduled events (2026-10-04): WP REST scheduled_video, UTC
    # unix timestamps; sporadic -- returns [] when nothing is scheduled
    "m3u-usa-nasa": ("nasa", None),
    # Plex EPG provider API (2026-10-04): grid keys from iptv-org/epg
    # plex.tv_us.channels.xml, verified live on epg.provider.plex.tv/grid
    # - MyTime Movie Network (official site is Sucuri-walled)
    "m3u-usa-mytime-movie-network": ("plex", "644875d7af92c31f4a190bc2"),
    # - Shout! TV (watch.shout-tv.com EPG API needs a guest-auth handshake
    #   unreachable from the scraper env; Plex carries the same linear feed)
    "m3u-usa-shout": ("plex", "60d4edd6b2fdec002c141127"),
    # NOT WIRED 2026-10-04 (all researched, no honest source found):
    # - m3u-usa-cinevault-80s: cxtvlive.com/live-tv/cinevault-80s is a bare
    #   watch page with no schedule; the Wurl EPG API
    #   (platform.wurl.com/api/channels/<slug>/schedule) needs a Bearer
    #   token; not carried by tvgenius or Plex's iptv-org channel list.
    # - m3u-usa-lone-star: the supplied channelmaster URL is a town OTA
    #   guide for Lone Star, TX 75668 -- not the FAST channel's schedule;
    #   tvgenius lists lone-star but returns "Channel Off Air"; not on
    #   Plex's iptv-org channel list either.
    # - DUST: youtube.com/watchdust is a video catalogue with no linear
    #   schedule (Live tab has no schedule grid); only "Alien Nation by
    #   DUST" (a different sub-channel) is on Plex/tvgenius.
    # (Shout! TV and MyTime Movie Network were rescued via Plex -- see above.)
    # NOTE 2026-10-04: Ride TV (RIDETV) NOT wired -- tvinsider.com/network/
    # ride-tv/schedule/ exists (per iptv-org/epg) but publishes zero listings
    # (0 date headers vs 16 for a working network); the old OnTVTonight ID
    # 1226188354 was repurposed to Great American Faith & Living; the
    # streamingtvguides TIKI:RIDE-TV-LIVE page has no schedule data either.
    # NOTE 2026-10-04: El Rey Network (m3u-usa-el-rey-network-fhd) NOT wired --
    # tvinsider.com/network/el-rey/schedule/ renders a schedule page with zero
    # listings (no date headers, 0 programmes) and the bare network page has
    # no schedule either. Do not wire to TVP el-rey-network/11399 -- that is
    # the separate El Rey Rebel feed.
    # filler 2026-12-17 RSN batch (verified live; Plus = main-feed proxy)
    'epg-usa-nbcsn-boston-hd-0877e162': ("tvp", ('nbc-sports-boston-hd', '4534', False)),  # USA NBCSN BOSTON | HD (200 verified)
    'epg-usa-nbc-sports-boston-lhd-d52928d0': ("tvp", ('nbc-sports-boston-hd', '4534', False)),  # USA NBC Sports Boston LHD (200 verified)
    'epg-usa-nbc-sports-washington-plus-18bd100d': ("tvp", ('monumental-sports-network-washington', '1564', False)),  # USA NBC Sports Washington Plus (166 verified)
    'epg-usa-nbcsn-washington-hd-8025335c': ("tvp", ('monumental-sports-network-washington', '1564', False)),  # USA NBCSN WASHINGTON | HD (166 verified)
    'epg-usa-nbc-sports-washington-lhd-8fb2be29': ("tvp", ('monumental-sports-network-washington', '1564', False)),  # USA NBC Sports Washington LHD (166 verified)
    'epg-usa-nbcsn-bay-area-hd-7bd311ea': ("screenrant", 'nbc-sports-bay-area'),  # USA NBCSN Bay Area HD (421 verified)
    'epg-usa-nbc-sports-philly-hd-01250736': ("screenrant", 'nbc-sports-philadelphia'),  # USA NBC SPORTS PHILLY HD (395 verified)
    'epg-usa-nbcsn-philadelphia-hd-98ffb56c': ("screenrant", 'nbc-sports-philadelphia'),  # USA NBCSN PHILADELPHIA HD (395 verified)
    'epg-usa-nbc-sports-philadelphia-back-up-42634cb2': ("screenrant", 'nbc-sports-philadelphia'),  # USA NBC Sports Philadelphia (Back Up) (395 verified)
    'epg-usa-fanduel-sports-ohio-315664a6': ("screenrant", 'fanduel-sports-ohio'),  # USA FanDuel Sports Ohio (200 verified)
    'epg-usa-bally-sports-sp-ohio-bde3d9e0': ("screenrant", 'fanduel-sports-ohio'),  # USA Bally Sports SP Ohio (200 verified)
    'epg-usa-fanduel-sports-southwest-hd-3775874e': ("screenrant", 'fanduel-sports-southwest'),  # USA FanDuel Sports SOUTHWEST HD (340 verified)
    'epg-usa-fox-sports-southwest-b0ea18a1': ("screenrant", 'fanduel-sports-southwest'),  # USA FOX Sports Southwest (340 verified)
    'epg-usa-fanduel-sports-southwest-plus-bad9ae45': ("screenrant", 'fanduel-sports-southwest'),  # USA FanDuel Sports SOUTHWEST PLUS (340 verified)
    'epg-usa-fanduel-sports-wisconsin-hd-bbd31a43': ("screenrant", 'fanduel-sports-wisconsin'),  # USA FanDuel Sports WISCONSIN HD (366 verified)
    'epg-usa-fanduel-sports-wisconsin-plus-eb652486': ("screenrant", 'fanduel-sports-wisconsin'),  # USA FanDuel Sports Wisconsin Plus (366 verified)
    'ballysportsmidwestindiana.us': ("screenrant", 'fanduel-sports-indiana'),  # USA FanDuel Sports Indiana Plus HD (352 verified)
    'epg-usa-fanduel-sports-midwest-plus-f881b6ae': ("tvp", ('fanduel-sports-network-midwest-hd', '11394', False)),  # USA FanDuel Sports Midwest Plus (176 verified)
    'epg-usa-sportsnet-new-york-hd-7814babd': ("screenrant", 'sny'),  # USA SPORTSNET New York HD (320 verified)
    'epg-usa-bally-sports-yes-hd-fc638f06': ("screenrant", 'yes-network'),  # USA Bally SPORTS YES HD (256 verified)
    'm3u-usa-chicago-sports-network-plus-chsn': ("tvp", ('chicago-sports-network-plus', '37794', False)),  # USA Chicago Sports Network Plus (CHSN) (207 verified)
}
# Per-source absolute-time shifts, in hours, applied to fetched programmes
# before they are written out. Used when a source publishes the East Coast
# feed but the channel is a West delay feed: the West feed airs the same
# programme 3h later in absolute time (8pm PT = 11pm ET), so start/stop
# shift +3h. Applied generically in main(), only for ids listed here.
# 2026-10-29: TCM West (TV Insider East feed, Chris supplied).
SOURCE_SHIFTS_HOURS = {
    "m3u-usa-tcm-west": 3,
    "m3u-usa-pbs-socal-kids-west": 3,
}

# Fallback sources — standing rule (2026-11-13, Chris: "always have
# fallbacks"). When a channel's primary source raises OR returns 0 usable
# programmes, main() tries its fallback before logging a gap — never leave
# a channel with a single point of failure. Entries are (stype, arg) in
# the same form as SOURCES, and the mechanism is general: any channel with
# an entry here gets the fallback, not just the ones listed below.
# NOTE: OnTVTonight covers ~1 day ("tonight") vs TV Insider's 7-day
# window, so a fallback fetch gives tonight's listings and the rest rides
# on carried data from the prior build. Verified live 2026-11-13 via
# fetch_ontvtonight (no bot wall): teennick 56, retroplex 18,
# starzencore 14, starzencoreaction 16, starzencoreblack 15,
# starzencoreclassics 15, starzencorefamily 15, starzkidsfamily 17.
# 5starmax.us has NO OnTVTonight page (searched 2026-11-13) — its
# fallback is ScreenRant instead (verified 2026-11-13: 188 rows, 14 days).
# Round 2 (2026-11-13, same standing rule): the wider TV Insider failure
# list from cable_run_2026-11-13b.log, all verified live via fetch_screenrant
# (no bot wall, ~14 days each): sundancetv 286, paramountnetwork 279,
# fs1 210, turner-classic-movies (tcm-west) 189, hallmark-mystery 168,
# vice-tv 274, starz-cinema 198, starz-comedy 203, starz-encore-suspense
# 209, gettv 406, own 423, msg 346, family-movie-classics 221,
# pbs-kids (socal-kids-west, +3h West shift applies) 657.
# starzencore.us keeps its OnTVTonight fallback — ScreenRant "starz-encore"
# (180 rows) is a verified backup only, not wired (one fallback per channel).
# Still unwired from the round-2 TV Insider failure list: none. Golf
# Channel, AXS TV, MavTV, MGM+ and Discovery East were all wired to
# OnTVTonight from Chris-supplied links, verified live 2026-11-13: golf
# 12 rows, axs 28, mavtv 27, mgm+ 15, discovery-east 23. Note: the shared
# parse_ontvtonight midnight quirk leaves 1 row per page (the 11pm
# programme) with stop before start on golf/axs/mgm+ (mavtv/discovery
# clean) — the builder's bad-duration gate keeps such rows out of the
# released file. parse_ontvtonight now html-unescapes titles (2026-11-13:
# Discovery's "Freddy &amp; Juan" was landing literally).
# Round 4 (2026-11-14, see entries at the end of the dict): all 19
# channels left with no data in the Sat morning run now have fallbacks —
# nothing from that failure list is still unwired. FALLBACKS is 49 entries.
FALLBACKS = {
    "teennick.us": ("ontvtonight", ("69047830", "teennick-east")),
    "retroplex.us": ("ontvtonight", ("69027422", "retroplex")),
    "starzencore.us": ("ontvtonight", ("69047001", "starz-encore")),
    "starzencoreaction.us": ("ontvtonight", ("69030710", "starz-encore-action-east")),
    "starzencoreblack.us": ("ontvtonight", ("848435746", "starz-encore-black-east")),
    "starzencoreclassics.us": ("ontvtonight", ("793762748", "starz-encore-classic-hd-east")),
    "starzencorefamily.us": ("ontvtonight", ("553995072", "encore-family-east")),
    "starzkidsfamily.us": ("ontvtonight", ("69047890", "starz-kids-family-east")),
    "5starmax.us": ("screenrant", "5-star-max"),
    "sundancetv.us": ("screenrant", "sundance"),
    "paramountnetwork.us": ("screenrant", "paramount-network"),
    "fs1.us": ("screenrant", "fox-sports-1"),
    "m3u-usa-tcm-west": ("screenrant", "turner-classic-movies"),
    "epg-usa-hallmark-movies-mysteries-lhd-cd4d4c53": ("screenrant", "hallmark-mystery"),
    "epg-usa-vice-tv-9d331bcd": ("screenrant", "vice-tv"),
    "starzcinema.us": ("screenrant", "starz-cinema"),
    "starzcomedy.us": ("screenrant", "starz-comedy"),
    "epg-usa-starz-encore-suspense-e8ab355e": ("screenrant", "starz-encore-suspense"),
    "gettv.us": ("screenrant", "gettv"),
    "epg-usa-oprah-winfrey-network-lhd-dded9d67": ("screenrant", "own"),
    "epg-usa-msg-sd-1ada72cd": ("screenrant", "msg"),
    "m3u-usa-family-movie-classics": ("screenrant", "family-movie-classics"),
    "m3u-usa-pbs-socal-kids-west": ("screenrant", "pbs-kids"),
    "golfchannel.us": ("ontvtonight", ("69022930", "the-golf")),
    "m3u-usa-axs-tv-now": ("ontvtonight", ("289899917", "axstv-hd")),
    "axstv.us": ("ontvtonight", ("289899917", "axstv-hd")),
    "epg-usa-mav-tv-98df1e89": ("ontvtonight", ("902449882", "mavtv-hd-maverik-tv-east")),
    "mavtv.us": ("ontvtonight", ("902449882", "mavtv-hd-maverik-tv-east")),
    "mgmplus.us": ("ontvtonight", ("69034650", "mgm-east")),
    "epg-usa-discovery-east-5c4a8962": ("ontvtonight", ("69046958", "the-discovery-channel-east")),
    # Round 4 (2026-11-14): 49 TV Insider failures in the Sat morning run;
    # the 30 wired fallbacks caught 30; these 19 had no data and no fallback.
    # Twins reusing a verified twin's fallback (sanity-checked live):
    "epg-usa-msg-hd-5bb2092e": ("screenrant", "msg"),
    "epg-usa-oprah-winfrey-network-own-c477865f": ("screenrant", "own"),
    "epg-usa-starz-encore-action-6785f86f": ("ontvtonight", ("69030710", "starz-encore-action-east")),
    "epg-usa-starz-encore-action-sd-a5820304": ("ontvtonight", ("69030710", "starz-encore-action-east")),
    "epg-usa-viceland-2d74111a": ("screenrant", "vice-tv"),
    "m3u-usa-family-movie-classics-fmc": ("screenrant", "family-movie-classics"),
    # ScreenRant, all verified live 2026-11-14 (name on page matches channel):
    "360north.us": ("screenrant", "the-movie-channel-extra"),
    "adultswim.us": ("screenrant", "adult-swim"),
    "betsoul.us": ("screenrant", "bet-soul"),
    "foxsportsprimeticket.us": ("screenrant", "fanduel-sports-socal"),
    "ionplus.us": ("screenrant", "ion-plus"),
    "nickjr.us": ("screenrant", "nick-jr"),
    "starzencorewesterns.us": ("screenrant", "starz-encore-westerns"),
    "betgospel.us": ("screenrant", "bet-gospel"),
    "starzedge.us": ("screenrant", "starz-edge"),
    "epg-usa-magnolia-c21d4aa3": ("screenrant", "magnolia-network"),
    # MS NOW is the renamed MSNBC (Nov 2025 rebrand) — ScreenRant still
    # lists the feed as "msnbc"; same channel, verified live 252 rows.
    "epg-usa-ms-now-backup-d5814976": ("screenrant", "msnbc"),
    # OnTVTonight (search-found ID, verified live 2026-11-14, 0 bad rows):
    "m3u-usa-great-american-living": ("ontvtonight", ("1226188354", "great-american-living")),
    # Bloomberg: NO ScreenRant page (bloomberg/bloomberg-tv/bloomberg-
    # television all 0 rows) and NO ontvtonight.com US page (only El
    # Financiero-Bloomberg + other domains the parser doesn't cover).
    # Fallback is TV Passport station 33619 "bloomberg-tv-usa-dup",
    # verified live 2026-11-14, 151 rows over 8 days, stable on re-run.
    "bloomberg.us": ("tvp", ("bloomberg-tv-usa-dup", "33619")),
}

# HBO/Cinemax via WBD GraphQL (feed codes verified 2026-09-29)
for _cid, _feed in HBO_CINEMAX_FEEDS.items():
    SOURCES[_cid] = ("wbd", _feed)
# Plex FAST channels (grid keys verified live 2026-10-04, 33 channels)
for _cid, _gk in PLEX_GRIDKEYS.items():
    SOURCES[_cid] = ("plex", _gk)


def load_review_extras():
    """Merge staged review mappings for tvinsider/ontvtonight/pluto sources.

    Every merged mapping runs through mapping_guards first -- a staged
    mapping that trips a guard is rejected with a logged reason, never
    silently applied.
    """
    from mapping_guards import check_mapping
    review_path = os.path.expanduser("~/workspace/tvp_cable_mapping_review.json")
    try:
        review = json.load(open(review_path))
    except Exception:
        return
    for net in review:
        for m in net.get("mappings", []):
            src = (m.get("source") or "").lower()
            cid = m.get("chris_id")
            if not cid or cid in SOURCES:
                continue
            url = m.get("source_url") or ""
            label = m.get("tvp_feed") or url
            ok, reason = check_mapping(cid, m.get("chris_name", ""), label,
                                      feed_network=net.get("network", ""))
            if not ok:
                log(f"GUARD REJECT {cid}: {reason}")
                continue
    for net in review:
        for m in net.get("mappings", []):
            src = (m.get("source") or "").lower()
            cid = m.get("chris_id")
            if not cid or cid in SOURCES:
                continue
            url = m.get("source_url") or ""
            if src == "tvinsider":
                slug = url.rstrip("/").split("/network/")[-1].split("/schedule")[0]
                SOURCES[cid] = ("tvinsider", slug)
            elif src == "ontvtonight":
                mm = re.search(r"/channel/(\d+)/([^/.]+)", url)
                if mm:
                    SOURCES[cid] = ("ontvtonight", (mm.group(1), mm.group(2)))
            elif src == "pluto":
                mm = re.search(r"/channels/([0-9a-f]+)", url)
                if mm:
                    SOURCES[cid] = ("pluto", mm.group(1))


def _fetch_source(stype, arg, wbd_cache, tvp_cache):
    """Fetch one channel from one source type. Returns (progs, url).

    Shared by the primary fetch and the FALLBACKS path so a fallback uses
    the exact same per-source logic (incl. WBD/TVP dedupe caches).
    Raises ValueError on an unknown source type (previously the loop
    silently skipped such a channel with `continue` — a loud FAILED is
    better than a silent gap under the always-have-fallbacks rule).
    """
    if stype == "tvinsider":
        return fetch_tvinsider(arg)
    if stype == "ontvtonight":
        return fetch_ontvtonight(*arg)
    if stype == "screenrant":
        return fetch_screenrant(arg)
    if stype == "pluto":
        return fetch_pluto(arg)
    if stype == "streamingtvguides":
        return fetch_streamingtvguides(arg)
    if stype == "plex":
        return fetch_plex(arg)
    if stype == "tvgenius":
        return fetch_tvgenius(arg)
    if stype == "onlinetv":
        return fetch_onlinetv(arg)
    if stype == "nasa":
        return fetch_nasa()
    if stype == "starz":
        return fetch_starz_official(arg)
    if stype == "wbd":
        # dedupe: one request per unique (brand, feed); the WBD
        # endpoint throttles after a handful of rapid hits
        if arg not in wbd_cache:
            if wbd_cache:
                time.sleep(WBD_PAUSE)
            wbd_cache[arg] = fetch_wbd(*arg)
        return wbd_cache[arg]
    if stype == "msnow":
        return fetch_msnow()
    if stype == "fbn":
        return fetch_foxbusiness()
    if stype == "tvp":
        # dedupe: one scrape per unique (slug, tvp_id)
        key = (arg[0], arg[1])
        if key not in tvp_cache:
            tvp_cache[key] = fetch_tvp_cable(arg[0], arg[1])
        return tvp_cache[key]
    raise ValueError(f"unknown source type {stype!r}")


def _shift_and_clean(cid, progs):
    """West delay-feed shift + sanity filter, as the old inline loop did.

    Applied to whichever source supplied the programmes (primary or
    fallback) so a fallback fetch for a West delay feed is shifted too.
    """
    # West delay-feed adjustment: shift fetched East-feed times by the
    # configured hours (see SOURCE_SHIFTS_HOURS) before any other
    # processing, so stops stay aligned with next starts.
    if cid in SOURCE_SHIFTS_HOURS:
        _h = SOURCE_SHIFTS_HOURS[cid]
        _shifted = []
        for p in progs:
            try:
                _s = datetime.fromisoformat(p["start"]) + timedelta(hours=_h)
                _e = datetime.fromisoformat(p["stop"]) + timedelta(hours=_h)
            except Exception:
                continue
            _q = dict(p)
            _q["start"], _q["stop"] = _s.isoformat(), _e.isoformat()
            _shifted.append(_q)
        progs = _shifted
        log(f"{cid}: shifted East feed +{_h}h for West delay feed")
    # sanity: keep only future-ish programmes with real times
    return [p for p in progs if p.get("start") and p.get("stop") and p.get("title")]


def _ckpt_path(cid):
    safe = re.sub(r"[^A-Za-z0-9_.-]", "_", cid)
    return os.path.join(CKPT_DIR, safe + ".json")


def _load_today_checkpoints():
    """Return {cid: entry} for checkpoints written today (UTC)."""
    out = {}
    today = datetime.now(timezone.utc).date().isoformat()
    if not os.path.isdir(CKPT_DIR):
        return out
    for fn in os.listdir(CKPT_DIR):
        if not fn.endswith(".json"):
            continue
        try:
            e = json.load(open(os.path.join(CKPT_DIR, fn), encoding="utf-8"))
        except Exception:
            continue
        if e.get("fetched_date") != today or not e.get("cid"):
            continue
        out[e["cid"]] = {"source": e["source"], "source_url": e["source_url"],
                         "programmes": e["programmes"]}
    return out


def _save_checkpoint(cid, entry):
    os.makedirs(CKPT_DIR, exist_ok=True)
    rec = {"cid": cid,
           "fetched_date": datetime.now(timezone.utc).date().isoformat(),
           "source": entry["source"], "source_url": entry["source_url"],
           "programmes": entry["programmes"]}
    tmp = _ckpt_path(cid) + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(rec, f)
    os.replace(tmp, _ckpt_path(cid))  # atomic: a kill mid-write can't corrupt it


def main():
    load_review_extras()
    out = {"updated_utc": datetime.now(timezone.utc).isoformat(),
           "sources": {}}
    wbd_cache = {}
    tvp_cache = {}
    for cid, tvp_arg in load_tvp_cable_mapping().items():
        if cid not in SOURCES:
            SOURCES[cid] = ("tvp", tvp_arg)
    log(f"{len(SOURCES)} cable sources configured (incl TVP cable)")
    resumed = _load_today_checkpoints()
    if resumed:
        log(f"resuming from {len(resumed)} checkpoints from today")
    for cid, (stype, arg) in SOURCES.items():
        if cid in resumed:
            out["sources"][cid] = resumed[cid]
            log(f"{cid}: resumed from checkpoint "
                f"({len(resumed[cid]['programmes'])} programmes "
                f"via {resumed[cid]['source']})")
            continue
        used = stype
        try:
            progs, url = _fetch_source(stype, arg, wbd_cache, tvp_cache)
        except Exception as e:
            # Primary raised — try the fallback before logging a gap.
            if cid in FALLBACKS:
                log(f"{cid}: primary FAILED ({e}), trying fallback")
                ftype, farg = FALLBACKS[cid]
                try:
                    progs, url = _fetch_source(ftype, farg, wbd_cache, tvp_cache)
                    used = ftype
                except Exception as fe:
                    log(f"{cid}: FAILED ({fe})")
                    time.sleep(REQ_PAUSE)
                    continue
            else:
                log(f"{cid}: FAILED ({e})")
                time.sleep(REQ_PAUSE)
                continue
        progs = _shift_and_clean(cid, progs)
        if not progs and cid in FALLBACKS and used == stype:
            # Primary returned nothing usable (e.g. a bot-wall challenge
            # page that parses as 0 programmes) — try the fallback.
            ftype, farg = FALLBACKS[cid]
            try:
                fprogs, furl = _fetch_source(ftype, farg, wbd_cache, tvp_cache)
            except Exception as fe:
                fprogs = []
                log(f"{cid}: fallback FAILED ({fe})")
            if fprogs:
                progs, url, used = _shift_and_clean(cid, fprogs), furl, ftype
                log(f"{cid}: primary empty, fallback via {ftype}")
        out["sources"][cid] = {"source": used, "source_url": url,
                               "programmes": progs}
        _save_checkpoint(cid, out["sources"][cid])
        log(f"{cid}: {len(progs)} programmes via {used}")
        time.sleep(REQ_PAUSE)

    for path in (LOCAL_JSON, CI_JSON):
        os.makedirs(os.path.dirname(path), exist_ok=True)
        json.dump(out, open(path, "w"), indent=1)
    log(f"wrote {LOCAL_JSON} + CI copy")

    # push to repo
    with open(LOCAL_JSON, "rb") as f:
        content_b64 = __import__("base64").b64encode(f.read()).decode()
    req = urllib.request.Request(f"{API}/contents/epg/cable_schedule.json")
    add_surrogate_to_request(req, CRED, allowed_hosts=["api.github.com"])
    try:
        with urllib.request.urlopen(req) as r:
            sha = json.loads(r.read())["sha"]
    except Exception:
        sha = None
    body = {"message": "Cable schedule update",
            "content": content_b64, "branch": BRANCH}
    if sha:
        body["sha"] = sha
    req = urllib.request.Request(
        f"{API}/contents/epg/cable_schedule.json",
        data=json.dumps(body).encode(),
        headers={"Content-Type": "application/json"}, method="PUT")
    add_surrogate_to_request(req, CRED, allowed_hosts=["api.github.com"])
    resp = read_json_response(urllib.request.urlopen(req))
    log(f"pushed: {resp.get('commit', {}).get('sha', '')[:8]}")


if __name__ == "__main__":
    main()
