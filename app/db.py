"""SQLite state: settings, subscribed channels, known videos.

One connection for the whole process; every caller runs on the event loop
thread, so there is no concurrent access to guard against.
"""

import json
import sqlite3
import time
from contextlib import contextmanager
from pathlib import Path

MISSING_LIMIT = 3

SCHEMA = """
CREATE TABLE IF NOT EXISTS settings (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS channels (
    channel_id TEXT PRIMARY KEY,
    title      TEXT NOT NULL,
    thumb      TEXT NOT NULL DEFAULT '',
    checked    INTEGER NOT NULL DEFAULT 0,
    is_new     INTEGER NOT NULL DEFAULT 0,
    added_at   REAL NOT NULL,
    last_probe REAL NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS videos (
    video_id        TEXT PRIMARY KEY,
    channel_id      TEXT NOT NULL,
    title           TEXT NOT NULL DEFAULT '',
    thumb           TEXT NOT NULL DEFAULT '',
    -- live | upcoming | none (ordinary upload, ended stream, premiere, gone)
    state           TEXT NOT NULL,
    scheduled_start REAL,
    checked_at      REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS videos_state ON videos(state);
"""


class DB:
    def __init__(self, path: Path):
        path.parent.mkdir(parents=True, exist_ok=True)
        self.conn = sqlite3.connect(path, isolation_level=None)
        self.conn.row_factory = sqlite3.Row
        self.conn.execute("PRAGMA journal_mode=WAL")
        # WAL + NORMAL syncs at checkpoints, not on every commit. Each sync on
        # Unraid's /mnt/user (FUSE) is slow, and this runs on the event loop.
        self.conn.execute("PRAGMA synchronous=NORMAL")
        self.conn.executescript(SCHEMA)
        cols = {r["name"] for r in self.conn.execute("PRAGMA table_info(channels)")}
        if "missing" not in cols:
            self.conn.execute("ALTER TABLE channels ADD COLUMN missing INTEGER NOT NULL DEFAULT 0")
        if "last_feed" not in cols:
            self.conn.execute("ALTER TABLE channels ADD COLUMN last_feed REAL NOT NULL DEFAULT 0")

    @contextmanager
    def transaction(self):
        """Group many writes into one commit (one sync instead of hundreds)."""
        self.conn.execute("BEGIN")
        try:
            yield
        except BaseException:
            self.conn.execute("ROLLBACK")
            raise
        self.conn.execute("COMMIT")

    # settings -----------------------------------------------------------

    def get(self, key: str, default=None):
        row = self.conn.execute("SELECT value FROM settings WHERE key=?", (key,)).fetchone()
        return json.loads(row["value"]) if row else default

    def set(self, key: str, value) -> None:
        self.conn.execute(
            "INSERT INTO settings(key, value) VALUES(?, ?) "
            "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            (key, json.dumps(value)),
        )

    def delete(self, key: str) -> None:
        self.conn.execute("DELETE FROM settings WHERE key=?", (key,))

    # channels -----------------------------------------------------------

    def channels(self) -> list[sqlite3.Row]:
        return self.conn.execute(
            "SELECT * FROM channels ORDER BY title COLLATE NOCASE"
        ).fetchall()

    def checked_channels(self) -> list[sqlite3.Row]:
        return self.conn.execute(
            "SELECT * FROM channels WHERE checked=1 ORDER BY title COLLATE NOCASE"
        ).fetchall()

    def replace_subscriptions(self, subs: list[dict], mark_new: bool = True) -> dict:
        """Make the channel table match the subscription list.

        New channels arrive unchecked and marked new; channels no longer
        subscribed are dropped with their check mark. Returns counts.
        """
        with self.transaction():
            return self._replace_subscriptions(subs, mark_new)

    def _replace_subscriptions(self, subs: list[dict], mark_new: bool) -> dict:
        known = {r["channel_id"] for r in self.conn.execute("SELECT channel_id FROM channels")}
        current = {s["channel_id"] for s in subs}
        first_sync = not known or not mark_new
        now = time.time()
        added = 0
        for s in subs:
            if s["channel_id"] in known:
                self.conn.execute(
                    "UPDATE channels SET title=?, thumb=?, missing=0 WHERE channel_id=?",
                    (s["title"], s["thumb"], s["channel_id"]),
                )
            else:
                # On the very first sync nothing is "new": everything is.
                self.conn.execute(
                    "INSERT INTO channels(channel_id, title, thumb, checked, is_new, added_at) "
                    "VALUES(?, ?, ?, 0, ?, ?)",
                    (s["channel_id"], s["title"], s["thumb"], 0 if first_sync else 1, now),
                )
                added += 1
        # The API hides part of large subscription lists, and which part varies
        # between syncs. Only drop a channel after MISSING_LIMIT syncs in a
        # row without it, so a check mark isn't lost to a fluke.
        removed = 0
        for cid in known - current:
            self.conn.execute("UPDATE channels SET missing = missing + 1 WHERE channel_id=?", (cid,))
            row = self.conn.execute("SELECT missing FROM channels WHERE channel_id=?", (cid,)).fetchone()
            if row["missing"] >= MISSING_LIMIT:
                self.conn.execute("DELETE FROM channels WHERE channel_id=?", (cid,))
                self.conn.execute("DELETE FROM videos WHERE channel_id=?", (cid,))
                removed += 1
        total = self.conn.execute("SELECT COUNT(*) FROM channels").fetchone()[0]
        return {"total": total, "added": added, "removed": removed}

    def set_checked(self, channel_id: str, checked: bool) -> None:
        self.conn.execute(
            "UPDATE channels SET checked=?, is_new=0 WHERE channel_id=?",
            (1 if checked else 0, channel_id),
        )

    def clear_new(self) -> None:
        self.conn.execute("UPDATE channels SET is_new=0")

    def mark_fed(self, channel_id: str, when: float) -> None:
        self.conn.execute("UPDATE channels SET last_feed=? WHERE channel_id=?", (when, channel_id))

    def mark_probed(self, channel_id: str) -> None:
        self.conn.execute(
            "UPDATE channels SET last_probe=? WHERE channel_id=?", (time.time(), channel_id)
        )

    # videos -------------------------------------------------------------

    def video_states(self, video_ids: list[str]) -> dict[str, str]:
        if not video_ids:
            return {}
        q = ",".join("?" * len(video_ids))
        rows = self.conn.execute(
            f"SELECT video_id, state FROM videos WHERE video_id IN ({q})", video_ids
        ).fetchall()
        return {r["video_id"]: r["state"] for r in rows}

    def active_video_ids(self, checked_only: bool = False) -> list[str]:
        rows = self.conn.execute(
            "SELECT v.video_id FROM videos v JOIN channels c ON c.channel_id = v.channel_id "
            "WHERE v.state IN ('live','upcoming')" + (" AND c.checked=1" if checked_only else "")
        ).fetchall()
        return [r["video_id"] for r in rows]

    def all_live(self) -> list[sqlite3.Row]:
        """Every live stream among all subscriptions, checked or not."""
        return self.conn.execute(
            "SELECT v.video_id, v.title, v.thumb, c.channel_id, c.title AS channel_title, "
            "c.thumb AS channel_thumb, c.checked "
            "FROM videos v JOIN channels c ON c.channel_id = v.channel_id "
            "WHERE v.state = 'live' ORDER BY c.checked DESC, c.title COLLATE NOCASE"
        ).fetchall()

    def upsert_video(self, v: dict) -> None:
        self.conn.execute(
            "INSERT INTO videos(video_id, channel_id, title, thumb, state, scheduled_start, checked_at) "
            "VALUES(:video_id, :channel_id, :title, :thumb, :state, :scheduled_start, :checked_at) "
            "ON CONFLICT(video_id) DO UPDATE SET channel_id=excluded.channel_id, "
            "title=excluded.title, thumb=excluded.thumb, state=excluded.state, "
            "scheduled_start=excluded.scheduled_start, checked_at=excluded.checked_at",
            {**v, "checked_at": time.time()},
        )

    def active_videos(self) -> list[sqlite3.Row]:
        return self.conn.execute(
            "SELECT v.*, c.title AS channel_title, c.thumb AS channel_thumb "
            "FROM videos v JOIN channels c ON c.channel_id = v.channel_id "
            "WHERE v.state IN ('live','upcoming') AND c.checked=1"
        ).fetchall()

    def prune_videos(self, older_than_days: int = 30) -> None:
        cutoff = time.time() - older_than_days * 86400
        self.conn.execute("DELETE FROM videos WHERE state='none' AND checked_at < ?", (cutoff,))
