FROM debian:bookworm-slim

RUN apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates tzdata curl procps \
 && rm -rf /var/lib/apt/lists/* \
 && useradd -u 10001 -d /data -M -s /bin/bash agy \
 && mkdir -p /data && chown agy:agy /data

# Optional: build with `--build-arg INSTALL_PI_CLI=1` to bundle Node 22 + official `pi` CLI for the isolated `pi-ultra/*` lane.
ARG INSTALL_PI_CLI=0
ARG PI_AGENT_VERSION=1.11.0
RUN if [ "$INSTALL_PI_CLI" = "1" ]; then \
      apt-get update \
   && apt-get install -y --no-install-recommends gnupg \
   && curl -fsSL https://deb.nodesource.com/setup_22.x | bash - \
   && apt-get install -y --no-install-recommends nodejs \
   && npm install -g "@earendil-works/pi-coding-agent@${PI_AGENT_VERSION}" \
   && npm cache clean --force \
   && rm -rf /var/lib/apt/lists/*; \
    fi

COPY bin/agy-acp-900k /app/bin/agy-acp-900k
RUN chmod 555 /app/bin/agy-acp-900k && ln -s /app/bin/agy-acp-900k /usr/local/bin/agy
COPY bin/agy-acp-gateway /app/bin/agy-acp-gateway
RUN chmod 755 /app/bin/agy-acp-gateway

ARG AGY_GW_SHA256=unknown
ARG AGY_RELEASE_NAME=manual
ARG AGY_BUILT_AT=unknown
LABEL io.agy.gateway.sha256="$AGY_GW_SHA256" \
      io.agy.gateway.release="$AGY_RELEASE_NAME" \
      org.opencontainers.image.created="$AGY_BUILT_AT"

# HOME=/data so `agy` login (docker exec) and the gateway's engine share one token + conversation store:
#   /data/.gemini/antigravity-cli/antigravity-oauth-token
ENV HOME=/data \
    TZ=Asia/Shanghai \
    GOMEMLIMIT=256MiB \
    AGY_GW_HOME=/app \
    AGY_ACP_BIN=/app/bin/agy-acp-900k \
    AGY_QUOTA_BIN=/app/bin/agy-acp-900k \
    AGY_PURE_API_HOME=/data/.gemini \
    AGY_DEFAULT_CWD=/data/workspace \
    AGY_STATE_DB=/data/gateway.db \
    AGY_PI_ACCOUNTS_DIR=/data/pi-accounts \
    AGY_TOS_TRIPPED_FILE=/data/tos-tripped \
    AGY_GW_LOG=/data/logs/gateway.log \
    AGY_CONV_KEEP_DAYS=4 \
    AGY_CONV_MAX_MB=1536 \
    AGY_ACP_LOG_KEEP_DAYS=3 \
    AGY_ACP_LOG_MAX_MB=64 \
    AGY_APP_CONV_DIR=off \
    AGY_LISTEN_HOST=0.0.0.0 \
    AGY_GW_PORT=18890 \
    AGY_DASH_PORT=18891

USER agy
WORKDIR /data
EXPOSE 18890 18891
HEALTHCHECK --interval=60s --timeout=5s --start-period=15s --retries=3 CMD ["/usr/bin/curl", "-fsS", "--max-time", "3", "http://127.0.0.1:18890/healthz"]
CMD ["/app/bin/agy-acp-gateway"]
