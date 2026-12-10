"""ytradio: YouTube live subscriptions as audio-only radio for Music Assistant."""

import asyncio
import logging
import os
import sys
import time
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import httpx
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import FileResponse
from pydantic import BaseModel

from .db import DB
from .google import Google, GoogleError, NotSignedIn
from .poller import Poller
from .stream import Streamer
from .ma import MusicAssistant

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
logging.getLogger("httpx").setLevel(logging.WARNING)
log = logging.getLogger("ytradio")
STATIC = Path(__file__).parent / "static"


@dataclass
class Config:
    config_dir: Path
    stream_base: str
    ha_url: str
    ha_webhook_id: str
    poll_seconds: int
    tz: ZoneInfo
    update_hour: int

    @classmethod
    def from_env(cls):
        e = os.environ.get
        return cls(
            config_dir=Path(e("YTR_CONFIG_DIR", "/config")),
            stream_base=e("YTR_STREAM_BASE_URL", "http://localhost:8080").rstrip("/"),
            ha_url=e("YTR_HA_URL", "").rstrip("/"),
            ha_webhook_id=e("YTR_HA_WEBHOOK_ID", ""),
            poll_seconds=int(e("YTR_POLL_SECONDS", "180")),
            tz=ZoneInfo(e("TZ", "America/Chicago")),
            update_hour=int(e("YTR_YTDLP_UPDATE_HOUR", "4")),
        )


cfg = Config.from_env()
db = DB(cfg.config_dir / "ytradio.db")
updater = {"version": None, "last_run": None, "error": None}


async def run(*args, timeout=300) -> tuple[int, str]:
    proc = await asyncio.create_subprocess_exec(
        *args, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.STDOUT
    )
    try:
        out, _ = await asyncio.wait_for(proc.communicate(), timeout=timeout)
    except asyncio.TimeoutError:
        proc.kill()
        return -1, "timed out"
    return proc.returncode, out.decode(errors="replace")


async def update_ytdlp():
    """Upgrade yt-dlp to the latest stable release; on failure keep what we have."""
    rc, out = await run(
        sys.executable, "-m", "pip", "install", "--no-cache-dir", "--disable-pip-version-check",
        "-q", "-U", "yt-dlp[default]",
    )
    updater["last_run"] = time.time()
    updater["error"] = None if rc == 0 else f"yt-dlp update failed: {out.strip()[-300:]}"
    if rc:
        log.warning(updater["error"])
    rc, out = await run("yt-dlp", "--version", timeout=30)
    updater["version"] = out.strip() if rc == 0 else None
    log.info("yt-dlp version %s", updater["version"])


async def nightly_updates():
    while True:
        now = datetime.now(cfg.tz)
        nxt = now.replace(hour=cfg.update_hour, minute=0, second=0, microsecond=0)
        if nxt <= now:
            nxt += timedelta(days=1)
        await asyncio.sleep((nxt - now).total_seconds())
        try:
            await update_ytdlp()
        except Exception:
            log.exception("yt-dlp update crashed")


@asynccontextmanager
async def lifespan(app: FastAPI):
    http = httpx.AsyncClient(timeout=20)
    app.state.google = Google(
        db, http, os.environ.get("YTR_GOOGLE_CLIENT_ID", ""),
        os.environ.get("YTR_GOOGLE_CLIENT_SECRET", ""),
    )
    app.state.poller = Poller(db, app.state.google, http, cfg)
    app.state.ma = app.state.poller.ma = MusicAssistant(
        db, http, os.environ.get("YTR_MA_URL", ""), os.environ.get("YTR_MA_TOKEN", ""),
    )
    app.state.streamer = Streamer(db)
    app.state.signin_task = None

    async def start():
        if os.environ.get("YTR_SKIP_YTDLP_UPDATE") != "1":
            await update_ytdlp()
        else:
            rc, out = await run("yt-dlp", "--version", timeout=30)
            updater["version"] = out.strip() if rc == 0 else None
        await app.state.poller.run_forever()

    tasks = [asyncio.create_task(start()), asyncio.create_task(nightly_updates())]
    yield
    for t in tasks:
        t.cancel()
    await http.aclose()


app = FastAPI(title="ytradio", lifespan=lifespan)


# web UI ---------------------------------------------------------------

@app.get("/")
async def index():
    return FileResponse(STATIC / "index.html", headers={"Cache-Control": "no-cache"})


@app.get("/api/state")
async def state(request: Request):
    g: Google = request.app.state.google
    p: Poller = request.app.state.poller
    s: Streamer = request.app.state.streamer
    return {
        "google": {
            "client_configured": bool(g.client_id and g.client_secret),
            "client_from_env": g.client_from_env,
            "client_id": g.client_id,
            "signed_in": g.signed_in,
            "pending": g.public_pending(),
            "quota_today": g.quota_used_today(),
        },
        "status": {
            **p.status,
            "poll_seconds": cfg.poll_seconds,
            "stream_error": s.last_error,
            "ha_configured": bool(cfg.ha_url and cfg.ha_webhook_id),
            "stream_base": cfg.stream_base,
            "ytdlp": updater,
        },
        "settings": {"lookahead_hours": db.get("lookahead_hours", 24)},
        "ma": {
            "url": request.app.state.ma.url,
            "configured": request.app.state.ma.configured,
            "error": request.app.state.ma.error,
        },
        "items": p.items,
        "scan": p.scan,
        "live_all": [
            {"video_id": v["video_id"], "channel_id": v["channel_id"], "name": v["channel_title"],
             "title": v["title"], "image": v["thumb"] or v["channel_thumb"],
             "checked": bool(v["checked"])}
            for v in db.all_live()
        ],
        "channels": [
            {"channel_id": c["channel_id"], "title": c["title"], "thumb": c["thumb"],
             "checked": bool(c["checked"]), "is_new": bool(c["is_new"])}
            for c in db.channels()
        ],
    }


class ClientIn(BaseModel):
    client_id: str
    client_secret: str


@app.post("/api/google/client")
async def set_client(body: ClientIn, request: Request):
    g: Google = request.app.state.google
    if g.client_from_env:
        raise HTTPException(409, "The client is set by environment variables")
    if not body.client_id.strip() or not body.client_secret.strip():
        raise HTTPException(400, "Both fields are needed")
    g.set_client(body.client_id, body.client_secret)
    return {"ok": True}


@app.post("/api/google/signin")
async def signin(request: Request):
    g: Google = request.app.state.google
    try:
        pending = await g.start_device_flow()
    except GoogleError as e:
        raise HTTPException(400, str(e))

    async def wait_for_user():
        while True:
            result = await g.poll_device_flow()
            if result == "done":
                log.info("signed in to Google")
                try:
                    await request.app.state.poller.sync_subscriptions()
                except Exception as e:
                    log.warning("first subscription sync failed: %s", e)
                request.app.state.poller.poll_soon()
                return
            if result == "failed":
                return
            await asyncio.sleep(2)

    old = request.app.state.signin_task
    if old and not old.done():
        old.cancel()
    request.app.state.signin_task = asyncio.create_task(wait_for_user())
    return pending


@app.post("/api/google/signout")
async def signout(request: Request):
    request.app.state.google.sign_out()
    request.app.state.poller.poll_soon()
    return {"ok": True}


@app.post("/api/subscriptions/refresh")
async def refresh_subscriptions(request: Request):
    try:
        result = await request.app.state.poller.sync_subscriptions()
    except (NotSignedIn, GoogleError, httpx.HTTPError) as e:
        raise HTTPException(400, str(e))
    request.app.state.poller.poll_soon()
    return result


class CheckIn(BaseModel):
    checked: bool


@app.post("/api/channels/clear-new")
async def clear_new():
    db.clear_new()
    return {"ok": True}


@app.post("/api/channels/{channel_id}")
async def check_channel(channel_id: str, body: CheckIn, request: Request):
    db.set_checked(channel_id, body.checked)
    request.app.state.poller.poll_soon()
    return {"ok": True}


class SettingsIn(BaseModel):
    lookahead_hours: float


@app.post("/api/settings")
async def settings(body: SettingsIn, request: Request):
    if not 0 <= body.lookahead_hours <= 24 * 60:
        raise HTTPException(400, "Look-ahead must be between 0 hours and 60 days")
    db.set("lookahead_hours", body.lookahead_hours)
    request.app.state.poller.poll_soon()
    return {"ok": True}


class MaIn(BaseModel):
    url: str
    token: str = ""


@app.post("/api/ma")
async def ma_settings(body: MaIn, request: Request):
    """Music Assistant address and token, for artwork on the Echo."""
    if body.url.strip() and not body.url.strip().startswith(("http://", "https://")):
        raise HTTPException(400, "The address must start with http:// or https://")
    ma = request.app.state.ma
    ma.set(body.url, body.token)
    if ma.configured:
        await ma.sync(request.app.state.poller.items)
        if ma.error:
            raise HTTPException(400, ma.error)
    return {"ok": True}


class ScanIn(BaseModel):
    force: bool = False


@app.post("/api/scan")
async def scan(body: ScanIn, request: Request):
    """Check every subscription for live streams (opening the page or the button)."""
    return request.app.state.poller.start_scan(force=body.force)


@app.post("/api/poll")
async def poll_now(request: Request):
    request.app.state.poller.poll_soon()
    return {"ok": True}


# audio ----------------------------------------------------------------

@app.api_route("/stream/{video_id}.aac", methods=["GET", "HEAD"])
@app.api_route("/live/{video_id}.aac", methods=["GET", "HEAD"])  # first URL scheme; MA caches per URL
async def live(video_id: str, request: Request):
    return await request.app.state.streamer.handle(
        video_id, head=request.method == "HEAD",
        want_icy=request.headers.get("icy-metadata") == "1",
    )


@app.get("/healthz")
async def healthz():
    return {"ok": True}
