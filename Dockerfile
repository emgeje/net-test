FROM python:3.12-slim

ARG TARGETARCH
ARG OOKLA_VERSION=1.2.0

RUN apt-get update \
 && apt-get install -y --no-install-recommends iputils-ping ca-certificates curl tzdata \
 && rm -rf /var/lib/apt/lists/*

# Hivatalos Ookla Speedtest CLI (ha nem sikerül letölteni, a speedtest-cli lesz a tartalék)
RUN set -e; \
    case "${TARGETARCH:-amd64}" in \
      amd64) A=x86_64 ;; arm64) A=aarch64 ;; arm) A=armhf ;; 386) A=i386 ;; *) A="" ;; \
    esac; \
    if [ -n "$A" ] && curl -fsSL -o /tmp/st.tgz "https://install.speedtest.net/app/cli/ookla-speedtest-${OOKLA_VERSION}-linux-${A}.tgz"; then \
      mkdir -p /tmp/st && tar -xzf /tmp/st.tgz -C /tmp/st speedtest \
      && install -m 0755 /tmp/st/speedtest /usr/local/bin/speedtest-ookla && rm -rf /tmp/st; \
    else echo "FIGYELEM: Ookla speedtest nem települt, speedtest-cli lesz használva"; fi; \
    rm -f /tmp/st.tgz

WORKDIR /app
COPY requirements.txt .
# Ha nincs előre fordított csomag (pl. 32 bites ARM), ideiglenesen fordítót telepítünk.
RUN pip install --no-cache-dir --only-binary=aiohttp,multidict,yarl,frozenlist,propcache -r requirements.txt \
 || ( apt-get update && apt-get install -y --no-install-recommends gcc libc6-dev \
      && pip install --no-cache-dir -r requirements.txt \
      && apt-get purge -y gcc libc6-dev && apt-get autoremove -y && rm -rf /var/lib/apt/lists/* )
COPY app/ /app/

ENV TZ=Europe/Budapest \
    DATA_DIR=/data \
    PYTHONUNBUFFERED=1
VOLUME /data
EXPOSE 8080
HEALTHCHECK --interval=60s --timeout=5s --start-period=60s \
  CMD curl -fs http://127.0.0.1:${PORT:-8080}/healthz || exit 1
CMD ["python", "/app/main.py"]
