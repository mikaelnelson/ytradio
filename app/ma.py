"""Artwork in Music Assistant.

Music Assistant shows a picture for a URL stream only when the URL is one of
its saved radio stations with an image. So every stream on the Echo list is
saved there (builtin/add_radio, name + thumbnail) and removed again once it
drops off the list. Only stations ytradio added are ever removed.
"""

import logging

import httpx

log = logging.getLogger("ytradio.ma")
REMOVE_RETRIES = 10  # checks to wait for Music Assistant to index a station before giving up


class MusicAssistantError(Exception):
    pass


class MusicAssistant:
    def __init__(self, db, http: httpx.AsyncClient, url: str = "", token: str = ""):
        self.db = db
        self.http = http
        self._env_url = url.rstrip("/")
        self._env_token = token
        self.error = None

    @property
    def url(self) -> str:
        return self._env_url or self.db.get("ma_url", "")

    @property
    def token(self) -> str:
        return self._env_token or self.db.get("ma_token", "")

    @property
    def configured(self) -> bool:
        return bool(self.url and self.token)

    def set(self, url: str, token: str) -> None:
        self.db.set("ma_url", url.strip().rstrip("/"))
        if token.strip():
            self.db.set("ma_token", token.strip())

    async def _call(self, command: str, **args):
        r = await self.http.post(
            f"{self.url}/api",
            json={"message_id": "ytradio", "command": command, "args": args},
            headers={"Authorization": f"Bearer {self.token}"},
        )
        if r.status_code != 200:
            raise MusicAssistantError(f"Music Assistant {command}: {r.status_code} {r.text[:200]}")
        return r.json() if r.content else None

    async def sync(self, items: list[dict]) -> None:
        """Make the saved stations match the Echo list."""
        if not self.configured:
            return
        registered: dict = self.db.get("ma_radios", {})
        wanted = {i["uri"]: i for i in items}
        try:
            for uri, i in wanted.items():
                key = f"{i['name']}|{i['image']}"
                if registered.get(uri) == key:
                    continue
                await self._call("builtin/add_radio", url=uri, name=i["name"], image_url=i["image"])
                registered[uri] = key
                log.info("saved %s in Music Assistant", i["name"])
            gone = [u for u in registered if u not in wanted]
            if gone:
                library = await self._call("music/radios/library_items", provider="builtin",
                                           limit=500) or []
                by_url = {m.get("item_id"): it.get("item_id")
                          for it in library for m in it.get("provider_mappings", [])}
                misses: dict = self.db.get("ma_remove_misses", {})
                for uri in gone:
                    lib_id = by_url.get(uri)
                    if lib_id is not None:
                        await self._call("music/library/remove_item", media_type="radio",
                                         library_item_id=lib_id)
                    elif misses.get(uri, 0) < REMOVE_RETRIES:
                        # Music Assistant indexes a new station a moment after it
                        # is saved: try again on the next check.
                        misses[uri] = misses.get(uri, 0) + 1
                        continue
                    del registered[uri]
                    misses.pop(uri, None)
                    log.info("removed %s from Music Assistant", uri)
                self.db.set("ma_remove_misses", misses)
            self.error = None
        except (httpx.HTTPError, MusicAssistantError) as e:
            self.error = f"Music Assistant: {e}"
            log.warning(self.error)
        finally:
            self.db.set("ma_radios", registered)
