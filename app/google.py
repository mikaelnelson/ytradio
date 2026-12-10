"""Google OAuth (device flow) and the few YouTube Data API calls we need."""

import time
from datetime import datetime
from zoneinfo import ZoneInfo

import httpx

DEVICE_URL = "https://oauth2.googleapis.com/device/code"
TOKEN_URL = "https://oauth2.googleapis.com/token"
API = "https://www.googleapis.com/youtube/v3"
SCOPE = "https://www.googleapis.com/auth/youtube.readonly"
PACIFIC = ZoneInfo("America/Los_Angeles")  # YouTube quota resets at Pacific midnight


class NotSignedIn(Exception):
    pass


class GoogleError(Exception):
    pass


class Google:
    def __init__(self, db, http: httpx.AsyncClient, client_id: str = "", client_secret: str = ""):
        self.db = db
        self.http = http
        self._env_id = client_id
        self._env_secret = client_secret
        self._access_token = None
        self._access_expiry = 0.0
        self.pending = None  # current device-flow attempt, shown in the UI

    # client credentials -------------------------------------------------

    @property
    def client_id(self) -> str:
        return self._env_id or self.db.get("google_client_id", "")

    @property
    def client_secret(self) -> str:
        return self._env_secret or self.db.get("google_client_secret", "")

    @property
    def client_from_env(self) -> bool:
        return bool(self._env_id and self._env_secret)

    def set_client(self, client_id: str, client_secret: str) -> None:
        self.db.set("google_client_id", client_id.strip())
        self.db.set("google_client_secret", client_secret.strip())

    @property
    def signed_in(self) -> bool:
        return bool(self.db.get("refresh_token"))

    def sign_out(self) -> None:
        self.db.delete("refresh_token")
        self._access_token = None

    # quota bookkeeping --------------------------------------------------

    def _charge(self, units: int) -> None:
        day = datetime.now(PACIFIC).strftime("%Y-%m-%d")
        q = self.db.get("quota", {})
        if q.get("day") != day:
            q = {"day": day, "used": 0}
        q["used"] += units
        self.db.set("quota", q)

    def quota_used_today(self) -> int:
        q = self.db.get("quota", {})
        return q.get("used", 0) if q.get("day") == datetime.now(PACIFIC).strftime("%Y-%m-%d") else 0

    # device flow --------------------------------------------------------

    async def start_device_flow(self) -> dict:
        if not (self.client_id and self.client_secret):
            raise GoogleError("Google client ID and secret are not set")
        r = await self.http.post(DEVICE_URL, data={"client_id": self.client_id, "scope": SCOPE})
        body = r.json()
        if r.status_code != 200:
            raise GoogleError(body.get("error_description") or body.get("error") or r.text)
        self.pending = {
            "device_code": body["device_code"],
            "user_code": body["user_code"],
            "verification_url": body.get("verification_url") or body.get("verification_uri"),
            "interval": int(body.get("interval", 5)),
            "expires_at": time.time() + int(body.get("expires_in", 1800)),
            "next_poll": 0.0,
            "error": None,
        }
        return self.public_pending()

    def public_pending(self):
        p = self.pending
        if not p:
            return None
        return {
            "user_code": p["user_code"],
            "verification_url": p["verification_url"],
            "expires_at": p["expires_at"],
            "error": p["error"],
        }

    async def poll_device_flow(self) -> str:
        """One poll of the token endpoint. Returns 'done', 'pending' or 'failed'."""
        p = self.pending
        if not p:
            return "failed"
        if time.time() > p["expires_at"]:
            p["error"] = "The code expired. Start again."
            return "failed"
        if time.time() < p["next_poll"]:
            return "pending"
        r = await self.http.post(
            TOKEN_URL,
            data={
                "client_id": self.client_id,
                "client_secret": self.client_secret,
                "device_code": p["device_code"],
                "grant_type": "urn:ietf:params:oauth:grant-type:device_code",
            },
        )
        body = r.json()
        if r.status_code == 200:
            self.db.set("refresh_token", body["refresh_token"])
            self._access_token = body["access_token"]
            self._access_expiry = time.time() + int(body.get("expires_in", 3600)) - 60
            self.pending = None
            return "done"
        err = body.get("error")
        if err == "authorization_pending":
            p["next_poll"] = time.time() + p["interval"]
            return "pending"
        if err == "slow_down":
            p["interval"] += 5
            p["next_poll"] = time.time() + p["interval"]
            return "pending"
        p["error"] = body.get("error_description") or err or "Sign-in failed"
        return "failed"

    # tokens -------------------------------------------------------------

    async def access_token(self) -> str:
        if self._access_token and time.time() < self._access_expiry:
            return self._access_token
        refresh = self.db.get("refresh_token")
        if not refresh:
            raise NotSignedIn("Not signed in to Google")
        r = await self.http.post(
            TOKEN_URL,
            data={
                "client_id": self.client_id,
                "client_secret": self.client_secret,
                "refresh_token": refresh,
                "grant_type": "refresh_token",
            },
        )
        body = r.json()
        if r.status_code != 200:
            if body.get("error") == "invalid_grant":
                # Revoked or expired: the stored token is useless from now on.
                self.sign_out()
                raise NotSignedIn("Google access was revoked or expired. Sign in again.")
            raise GoogleError(body.get("error_description") or body.get("error") or r.text)
        self._access_token = body["access_token"]
        self._access_expiry = time.time() + int(body.get("expires_in", 3600)) - 60
        return self._access_token

    async def _get(self, path: str, params: dict) -> dict:
        token = await self.access_token()
        r = await self.http.get(
            f"{API}/{path}", params=params, headers={"Authorization": f"Bearer {token}"}
        )
        self._charge(1)  # every call we make (list methods) costs 1 unit
        if r.status_code != 200:
            try:
                err = r.json()["error"]
                reason = (err.get("errors") or [{}])[0].get("reason", "")
                msg = f"YouTube API {r.status_code} {reason}: {err.get('message', '')}".strip()
            except Exception:
                msg = f"YouTube API {r.status_code}: {r.text[:200]}"
            raise GoogleError(msg)
        return r.json()

    # API calls ----------------------------------------------------------

    async def _subscription_pages(self, params: dict, into: dict) -> None:
        page = None
        while True:
            p = {"part": "snippet", "maxResults": 50, **params}
            if page:
                p["pageToken"] = page
            body = await self._get("subscriptions", p)
            for it in body.get("items", []):
                sn = it["snippet"]
                thumbs = sn.get("thumbnails", {})
                into[sn["resourceId"]["channelId"]] = {
                    "channel_id": sn["resourceId"]["channelId"],
                    "title": sn.get("title", ""),
                    "thumb": (thumbs.get("medium") or thumbs.get("default") or {}).get("url", ""),
                }
            page = body.get("nextPageToken")
            if not page:
                return

    async def subscriptions(self) -> list[dict]:
        """As many subscriptions as the API will reveal.

        subscriptions.list stops after about 1000 results whatever the
        account has, and reports that number as the total. Each sort order
        stops at a different 1000, so the union of every order, asked both as
        mine=true and by our channel ID, gets far more (about 120 units).
        """
        found: dict[str, dict] = {}
        me = await self._get("channels", {"part": "id", "mine": "true"})
        own = [it["id"] for it in me.get("items", [])]
        for order in ("alphabetical", "relevance", "unread"):
            await self._subscription_pages({"mine": "true", "order": order}, found)
            for cid in own:
                await self._subscription_pages({"channelId": cid, "order": order}, found)
        return list(found.values())

    async def videos(self, video_ids: list[str]) -> list[dict]:
        out = []
        for i in range(0, len(video_ids), 50):
            chunk = video_ids[i : i + 50]
            body = await self._get(
                "videos",
                {
                    "part": "snippet,liveStreamingDetails,contentDetails",
                    "id": ",".join(chunk),
                    "maxResults": 50,
                },
            )
            out.extend(body.get("items", []))
        return out
