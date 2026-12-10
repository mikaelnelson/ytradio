"""Audio-only proxy: /live/<video_id>.aac

yt-dlp checks the video is live, then downloads its audio-only HLS
rendition to a pipe; ffmpeg copies the AAC (no re-encode) out as ADTS over
plain HTTP, which Music Assistant plays like any internet radio station.
yt-dlp runs as a separate process so a nightly upgrade takes effect without
restarting the service.
"""

import asyncio
import json
import logging
import os
import re
import signal
import time
from pathlib import Path

from fastapi import HTTPException
from fastapi.responses import FileResponse, Response, StreamingResponse

log = logging.getLogger("ytradio.stream")

VIDEO_ID = re.compile(r"^[\w-]{11}$")
CHIME = Path(__file__).parent / "static" / "chime.aac"
INFO_TTL = 120  # MA may probe the URL before playing it: reuse that lookup
YTDLP = "yt-dlp"
NOT_LIVE_MESSAGES = (
    "live event will begin",
    "Premieres in",
    "recording is not available",
    "live stream has ended",
    "is offline",
    "not currently live",
)


class Streamer:
    def __init__(self):
        self._cache: dict[str, tuple[float, dict]] = {}
        self.last_error = None

    async def _info(self, video_id: str) -> dict:
        hit = self._cache.get(video_id)
        if hit and time.time() - hit[0] < INFO_TTL:
            return hit[1]
        proc = await asyncio.create_subprocess_exec(
            YTDLP, "-J", "--no-warnings", "--no-playlist",
            "-f", "bestaudio[vcodec=none]/bestaudio",
            f"https://www.youtube.com/watch?v={video_id}",
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
        )
        try:
            out, err = await asyncio.wait_for(proc.communicate(), timeout=60)
        except asyncio.TimeoutError:
            proc.kill()
            raise RuntimeError("yt-dlp timed out")
        if proc.returncode != 0:
            msg = err.decode(errors="replace").strip().splitlines()
            text = msg[-1] if msg else f"yt-dlp exited {proc.returncode}"
            # A stream that has not started or has already ended is an expected
            # answer (it gets the chime), not a yt-dlp failure.
            if any(p in text for p in NOT_LIVE_MESSAGES):
                info = {"live_status": "not_live"}
                self._cache[video_id] = (time.time(), info)
                return info
            raise RuntimeError(text)
        info = json.loads(out)
        self._cache[video_id] = (time.time(), info)
        return info

    async def handle(self, video_id: str, head: bool):
        if not VIDEO_ID.match(video_id):
            raise HTTPException(404)
        try:
            info = await self._info(video_id)
        except Exception as e:
            self.last_error = f"{video_id}: {e}"
            log.warning("yt-dlp failed for %s: %s", video_id, e)
            raise HTTPException(502, "Could not get the stream from YouTube")

        if info.get("live_status") != "is_live":
            # Upcoming, ended, or a normal video: a short chime, then nothing.
            return FileResponse(CHIME, media_type="audio/aac")

        if head:
            return Response(media_type="audio/aac")

        # yt-dlp's own HLS downloader copes with YouTube's segments (fMP4 named
        # .ts, which ffmpeg's HLS demuxer rejects); ffmpeg only repackages the
        # AAC into ADTS so it can be streamed. No re-encoding anywhere.
        pipeline = (
            f'{YTDLP} -q --no-warnings --no-playlist -f "bestaudio[vcodec=none]" -o - "$1"'
            ' | ffmpeg -hide_banner -loglevel error -nostdin -i pipe:0 -vn -c:a copy -f adts pipe:1'
        )
        proc = await asyncio.create_subprocess_exec(
            "bash", "-o", "pipefail", "-c", pipeline, "_",
            f"https://www.youtube.com/watch?v={video_id}",
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
            start_new_session=True,
        )
        log.info("streaming %s", video_id)
        self.last_error = None

        async def body():
            try:
                while True:
                    chunk = await proc.stdout.read(16384)
                    if not chunk:
                        break
                    yield chunk
            finally:
                # SIGKILL the whole group (bash, yt-dlp, yt-dlp's ffmpeg, our
                # ffmpeg): after the listener leaves, ffmpeg sits blocked
                # writing to a pipe nobody reads and never acts on SIGTERM.
                # This also runs when the response task is cancelled, so it
                # must not await before the kill.
                try:
                    os.killpg(proc.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
                log.info("stream %s closed", video_id)
                await proc.wait()

        return StreamingResponse(
            body(), media_type="audio/aac", headers={"Cache-Control": "no-store", "icy-name": video_id}
        )
