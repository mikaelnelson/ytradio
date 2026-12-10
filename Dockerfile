FROM denoland/deno:bin AS deno

FROM python:3.12-slim

# ffmpeg repackages the audio; deno is the JavaScript runtime yt-dlp needs
# to solve YouTube's player challenges.
RUN apt-get update \
 && apt-get install -y --no-install-recommends ffmpeg ca-certificates \
 && rm -rf /var/lib/apt/lists/*
COPY --from=deno /deno /usr/local/bin/deno

# The venv belongs to the runtime user so the service can upgrade yt-dlp
# in place at startup and every night.
ENV VIRTUAL_ENV=/opt/venv PATH=/opt/venv/bin:$PATH PYTHONUNBUFFERED=1
COPY requirements.txt /tmp/requirements.txt
RUN python -m venv /opt/venv \
 && pip install --no-cache-dir -r /tmp/requirements.txt \
 && chown -R 99:100 /opt/venv

WORKDIR /srv
COPY app ./app

# Unraid's nobody:users, which owns /mnt/user/appdata.
USER 99:100
ENV YTR_CONFIG_DIR=/config HOME=/tmp
VOLUME /config
EXPOSE 8080
HEALTHCHECK --interval=60s --timeout=5s CMD python -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8080/healthz')"
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8080", "--proxy-headers", "--no-access-log"]
