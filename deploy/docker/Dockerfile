FROM oven/bun:1.3.14-alpine

WORKDIR /app

COPY package.json bun.lock tsconfig.json ./
COPY src ./src
COPY public ./public
COPY scripts/dev-server.ts ./scripts/dev-server.ts

RUN mkdir -p /data && chown -R bun:bun /app /data

USER bun

ENV HOST=0.0.0.0 \
    PORT=8787 \
    TAKOS_STORAGE_DATA_DIR=/data

EXPOSE 8787
VOLUME ["/data"]

HEALTHCHECK --interval=30s --timeout=5s --start-period=5s --retries=3 \
  CMD bun -e 'fetch("http://127.0.0.1:" + (process.env.PORT || 8787) + "/healthz").then(r => process.exit(r.ok ? 0 : 1)).catch(() => process.exit(1))'

CMD ["bun", "run", "scripts/dev-server.ts"]
