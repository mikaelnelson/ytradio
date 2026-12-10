"""Finds which checked channels are live or about to be, and pushes the list to HA.

Cheap discovery, then one authoritative check:
  * each channel's RSS feed (free) gives its 15 newest uploads, which includes
    streams that started or were scheduled recently;
  * every PROBE_INTERVAL a channel's /live page is read, which catches 24/7
    streams that started long ago and dropped out of the feed;
  * candidate videos go to videos.list (1 quota unit per 50) for their real
    state. Videos known to be ordinary uploads are never asked about again.
"""

import asyncio
import logging
import re
import time
import xml.etree.ElementTree as ET
from datetime import datetime, timedelta

import httpx

from .google import Google, GoogleError, NotSignedIn

log = logging.getLogger("ytradio.poller")

RSS_URL = "https://www.youtube.com/feeds/videos.xml?channel_id={}"
LIVE_URL = "https://www.youtube.com/channel/{}/live"
YT_NS = "{http://www.youtube.com/xml/schemas/2015}"
CANONICAL = re.compile(r'<link rel="canonical" href="https://www\.youtube\.com/watch\?v=([\w-]{11})"')
PROBE_INTERVAL = 15 * 60
# Subscriptions that aren't checked are only shown in the web UI, so they
# are checked less often to keep the request rate to YouTube modest.
OTHER_FEED_INTERVAL = 15 * 60
OTHER_PROBE_INTERVAL = 60 * 60
OTHER_FEED_CAP = 320  # per poll; ~1500 channels / 5 polls per 15 min
OTHER_PROBE_CAP = 80  # per poll; ~1500 channels / 20 polls per hour
SUB_SYNC_INTERVAL = 24 * 3600
STALE_UPCOMING = 2 * 3600  # waiting rooms whose start time passed long ago are hidden
BROWSER_HEADERS = {
    "User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/131.0 Safari/537.36",
    "Accept-Language": "en-US,en;q=0.9",
    "Cookie": "CONSENT=YES+1; SOCS=CAI",
}


def parse_time(s):
    if not s:
        return None
    return datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp()


def classify(item: dict) -> dict:
    sn = item.get("snippet", {})
    lbc = sn.get("liveBroadcastContent", "none")
    duration = item.get("contentDetails", {}).get("duration")
    lsd = item.get("liveStreamingDetails", {})
    state = lbc if lbc in ("live", "upcoming") else "none"
    # A Premiere is a finished upload shown at a set time: it has a real
    # duration, where a live broadcast (scheduled or running) has P0D.
    if state != "none" and duration not in (None, "P0D"):
        state = "none"
    thumbs = sn.get("thumbnails", {})
    thumb = (thumbs.get("medium") or thumbs.get("high") or thumbs.get("default") or {}).get("url", "")
    return {
        "video_id": item["id"],
        "channel_id": sn.get("channelId", ""),
        "title": sn.get("title", ""),
        "thumb": thumb,
        "state": state,
        "scheduled_start": parse_time(lsd.get("scheduledStartTime")),
    }


class Poller:
    def __init__(self, db, google: Google, http: httpx.AsyncClient, cfg):
        self.db = db
        self.google = google
        self.http = http
        self.cfg = cfg
        self.lock = asyncio.Lock()
        self.wake = asyncio.Event()
        self.status = {
            "last_poll": None,
            "last_ok": None,
            "error": None,
            "live": 0,
            "upcoming": 0,
            "last_sync": db.get("last_sync"),
            "last_push": None,
            "push_error": None,
            "feed_errors": 0,
        }
        self.items: list[dict] = []

    # ------------------------------------------------------------------

    async def run_forever(self):
        while True:
            try:
                await self.poll_once()
            except Exception:
                log.exception("poll crashed")
            try:
                await asyncio.wait_for(self.wake.wait(), timeout=self.cfg.poll_seconds)
            except asyncio.TimeoutError:
                pass
            self.wake.clear()

    def poll_soon(self):
        self.wake.set()

    async def sync_subscriptions(self) -> dict:
        subs = await self.google.subscriptions()
        # The first sync that combines every sort order brings back hundreds
        # of channels the old single-order sync never saw: not new subscriptions.
        backfill = not self.db.get("union_sync_done")
        result = self.db.replace_subscriptions(subs, mark_new=not backfill)
        self.db.set("union_sync_done", True)
        now = time.time()
        self.db.set("last_sync", now)
        self.status["last_sync"] = now
        log.info("subscriptions synced: %s", result)
        return result

    async def poll_once(self):
        async with self.lock:
            self.status["last_poll"] = time.time()
            try:
                if not self.google.signed_in:
                    raise NotSignedIn("Not signed in to Google. Open ytradio.lan to sign in.")
                last_sync = self.db.get("last_sync") or 0
                if time.time() - last_sync > SUB_SYNC_INTERVAL:
                    await self.sync_subscriptions()
                await self._find_streams()
                self.status["error"] = None
                self.status["last_ok"] = time.time()
            except (NotSignedIn, GoogleError, httpx.HTTPError) as e:
                self.status["error"] = str(e) or e.__class__.__name__
                log.warning("poll failed: %s", self.status["error"])
            except Exception as e:
                self.status["error"] = f"Internal error: {e}"
                raise
            finally:
                self.items = self._build_items()
                self.status["live"] = sum(1 for i in self.items if i["state"] == "live")
                self.status["upcoming"] = sum(1 for i in self.items if i["state"] == "upcoming")
                await self.push()

    # discovery ----------------------------------------------------------

    async def _rss_ids(self, channel_id: str):
        try:
            r = await self.http.get(RSS_URL.format(channel_id), headers=BROWSER_HEADERS)
            if r.status_code != 200:
                return None
            root = ET.fromstring(r.content)
            return [e.text for e in root.iter(f"{YT_NS}videoId") if e.text]
        except (httpx.HTTPError, ET.ParseError):
            return None

    async def _probe_live(self, channel_id: str):
        try:
            r = await self.http.get(
                LIVE_URL.format(channel_id), headers=BROWSER_HEADERS, follow_redirects=True
            )
        except httpx.HTTPError:
            return None
        m = CANONICAL.search(r.text)
        return m.group(1) if m else None

    def _due(self, channels, now):
        """Which channels get their feed read and their /live page probed now.

        Checked channels feed the Echo: feed every poll, probe every
        PROBE_INTERVAL. All other subscriptions only feed the web UI's
        "live now" list: feed every OTHER_FEED_INTERVAL, probe every
        OTHER_PROBE_INTERVAL, oldest first and capped per poll so ~1500
        channels are spread out instead of hitting YouTube at once.
        """
        checked = [c for c in channels if c["checked"]]
        others = [c for c in channels if not c["checked"]]
        feed = [c["channel_id"] for c in checked]
        probe = [c["channel_id"] for c in checked if now - c["last_probe"] > PROBE_INTERVAL]
        stale_feed = sorted((c for c in others if now - c["last_feed"] > OTHER_FEED_INTERVAL),
                            key=lambda c: c["last_feed"])
        stale_probe = sorted((c for c in others if now - c["last_probe"] > OTHER_PROBE_INTERVAL),
                             key=lambda c: c["last_probe"])
        feed += [c["channel_id"] for c in stale_feed[:OTHER_FEED_CAP]]
        probe += [c["channel_id"] for c in stale_probe[:OTHER_PROBE_CAP]]
        return feed, probe

    async def _find_streams(self):
        sem = asyncio.Semaphore(8)

        async def limited(coro):
            async with sem:
                return await coro

        now = time.time()
        feed_ids, probe_ids = self._due(self.db.channels(), now)

        feeds = await asyncio.gather(*(limited(self._rss_ids(c)) for c in feed_ids))
        self.status["feed_errors"] = sum(1 for f in feeds if f is None)
        if feed_ids and all(f is None for f in feeds):
            raise httpx.HTTPError("Could not read any channel feed from YouTube")
        probed = await asyncio.gather(*(limited(self._probe_live(c)) for c in probe_ids))
        # Writes happen between awaits only in one transaction each: one disk
        # sync per batch instead of one per row (no transaction spans an await).
        with self.db.transaction():
            for c, f in zip(feed_ids, feeds):
                if f is not None:
                    self.db.mark_fed(c, now)
            for c in probe_ids:
                self.db.mark_probed(c)

        candidates = set()
        for feed in feeds:
            candidates.update(feed or [])
        candidates.update(v for v in probed if v)
        known = self.db.video_states(list(candidates))
        # Ask about anything new, plus everything currently live or upcoming
        # (that is how we notice a stream ending or a waiting room going live).
        ask = {v for v in candidates if v not in known}
        ask.update(self.db.active_video_ids())
        if not ask:
            return
        items = await self.google.videos(sorted(ask))
        seen = set()
        with self.db.transaction():
            for it in items:
                v = classify(it)
                seen.add(v["video_id"])
                self.db.upsert_video(v)
            # Deleted or private videos are simply missing from the answer.
            for vid in ask - seen:
                self.db.upsert_video(
                    {"video_id": vid, "channel_id": "", "title": "", "thumb": "",
                     "state": "none", "scheduled_start": None}
                )
            self.db.prune_videos()

    # output -------------------------------------------------------------

    def _when(self, ts: float) -> str:
        tz = self.cfg.tz
        t = datetime.fromtimestamp(ts, tz)
        today = datetime.now(tz).date()
        clock = t.strftime("%-I:%M %p")
        if t.date() == today:
            return f"Today {clock}"
        if t.date() == today + timedelta(days=1):
            return f"Tomorrow {clock}"
        return f"{t.strftime('%a')} {clock}"

    def _build_items(self) -> list[dict]:
        now = time.time()
        lookahead = float(self.db.get("lookahead_hours", 24)) * 3600
        live, upcoming = [], []
        for v in self.db.active_videos():
            uri = f"{self.cfg.stream_base}/live/{v['video_id']}.aac"
            base = {
                "video_id": v["video_id"],
                "name": v["channel_title"],
                "image": v["thumb"] or v["channel_thumb"],
                "uri": uri,
                "state": v["state"],
            }
            if v["state"] == "live":
                live.append({**base, "subtitle": v["title"], "meta": "● LIVE", "start": 0})
            else:
                start = v["scheduled_start"]
                if start is None or start < now - STALE_UPCOMING or start > now + lookahead:
                    continue
                upcoming.append(
                    {**base, "subtitle": f"Upcoming · {v['title']}", "meta": self._when(start),
                     "start": start}
                )
        live.sort(key=lambda i: i["name"].lower())
        upcoming.sort(key=lambda i: i["start"])
        return live + upcoming

    async def push(self):
        if not (self.cfg.ha_url and self.cfg.ha_webhook_id):
            self.status["push_error"] = "HA URL or webhook ID is not configured"
            return
        payload = {
            "items": [
                {k: i[k] for k in ("name", "subtitle", "meta", "uri", "image", "state")}
                for i in self.items
            ],
            "live": self.status["live"],
            "upcoming": self.status["upcoming"],
            "status": "error" if self.status["error"] else "ok",
            "error": self.status["error"] or "",
            "updated": datetime.now(self.cfg.tz).isoformat(timespec="seconds"),
        }
        try:
            r = await self.http.post(
                f"{self.cfg.ha_url}/api/webhook/{self.cfg.ha_webhook_id}", json=payload
            )
            r.raise_for_status()
            self.status["last_push"] = time.time()
            self.status["push_error"] = None
        except httpx.HTTPError as e:
            self.status["push_error"] = f"Push to Home Assistant failed: {e}"
            log.warning(self.status["push_error"])
