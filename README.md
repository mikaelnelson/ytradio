# ytradio

Turns the YouTube channels you pick into a live radio list for Home Assistant and
Music Assistant:

- A web UI lists **all your YouTube subscriptions**. You tick the ones that count.
- Every 3 minutes it checks those channels for **live streams** (24/7 streams included,
  Premieres excluded) and **upcoming streams** within a look-ahead window (24 h by default).
- Opening the web UI (or pressing **Check all now**) checks *every* subscription and lists all
  that are live, with a ✓ on the ones you selected.
- It pushes the list to a Home Assistant template sensor through a local webhook.
- Each entry's `uri` is an **audio-only stream** served by ytradio itself
  (`/stream/<video_id>.aac`), so Music Assistant plays it like an internet radio station.
  Tapping a stream that hasn't started plays a short chime.

The audio path is `yt-dlp` (audio-only HLS rendition) → `ffmpeg -c:a copy` → ADTS AAC over
HTTP, with no re-encoding and no video. yt-dlp updates itself at startup and every night.

## 1. Google Cloud (once, about 10 minutes)

1. Go to <https://console.cloud.google.com/>, create a project (e.g. `ytradio`).
2. **APIs & Services → Library**: enable **YouTube Data API v3**.
3. **APIs & Services → OAuth consent screen** (Google Auth Platform):
   - User type **External**, app name `ytradio`, your email as support and developer contact.
   - **Data access / Scopes**: add `https://www.googleapis.com/auth/youtube.readonly`.
   - **Audience**: press **Publish app** so the status is **In production**.
     In *Testing* mode Google expires the sign-in after 7 days. The app stays unverified,
     which is fine for your own account: you click through a warning once.
4. **Clients → Create client**: type **TVs and Limited Input devices**, name `ytradio`.
   Copy the **client ID** and **client secret**.

## 2. Run the container

Image: `ghcr.io/mikaelnelson/ytradio:latest`. On Unraid, use the template in
[`unraid/ytradio.xml`](unraid/ytradio.xml). With plain Docker:

```sh
docker run -d --name ytradio --init -p 8797:8080 \
  -v /path/to/appdata/ytradio:/config \
  -e YTR_STREAM_BASE_URL=http://<host-ip>:8797 \
  -e YTR_HA_URL=http://<home-assistant>:8123 \
  -e YTR_HA_WEBHOOK_ID=<random id> \
  -e TZ=America/Chicago \
  ghcr.io/mikaelnelson/ytradio:latest
```

| Variable | Meaning |
|---|---|
| `YTR_STREAM_BASE_URL` | How Music Assistant reaches this container (host IP + published port). |
| `YTR_HA_URL` | Home Assistant base URL. |
| `YTR_HA_WEBHOOK_ID` | Webhook ID of the template sensor below. Treat it like a password. |
| `YTR_GOOGLE_CLIENT_ID` / `YTR_GOOGLE_CLIENT_SECRET` | Optional; otherwise enter them in the web UI. |
| `YTR_POLL_SECONDS` | Check interval, default 180. |
| `YTR_YTDLP_UPDATE_HOUR` | Local hour of the nightly yt-dlp update, default 4. |
| `TZ` | Time zone for upcoming start times. |

Open the web UI, paste the client ID and secret, press **Sign in with Google**, and enter the
code shown at google.com/device. Then tick your channels.

## 3. Home Assistant

Add [`ha/ytradio.yaml`](ha/ytradio.yaml) to your configuration and put the webhook ID in
`secrets.yaml` as `ytradio_webhook_id`. This creates `sensor.youtube_live`, whose `items`
attribute holds the list.

With touch-music-card, add a category that reads it:

```yaml
- name: YouTube
  view: list
  source:
    entity: sensor.youtube_live
    attribute: items
    name_key: name
    subtitle_key: subtitle
    meta_key: meta
    uri_key: uri
    image_key: image
    play: true
  loading_indicator: false
```

Any other card or script can play an entry with `music_assistant.play_media` and the entry's `uri`.

## How live detection stays cheap

- Each checked channel's RSS feed (free) gives its newest uploads, which includes streams
  that started or were scheduled recently.
- Every 15 minutes each channel's `/live` page is read too, which finds 24/7 streams that
  started long ago.
- New candidates, plus anything currently live or upcoming, go to `videos.list`
  (1 quota unit per 50 videos). Ordinary uploads are remembered and never asked about again.

The subscription list reloads once a day or on demand. YouTube's API reveals only about 1000
subscriptions per query, so ytradio combines every sort order (about 120 units for ~1500 channels);
a channel is dropped only after 3 syncs in a row without it.
Normal use stays far below the free 10,000 units a day.
