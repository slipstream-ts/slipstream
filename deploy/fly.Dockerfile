# Used only by `fly.toml` (kept in `deploy/` so Railway & Render use native Bun without Docker)
FROM oven/bun:1-slim

WORKDIR /app
COPY package.json tsconfig.json ./
COPY src ./src

RUN mkdir -p /data
ENV NODE_ENV=production \
    HOST=0.0.0.0 \
    PORT=3000 \
    ELECTRIC_STORAGE_DIR=/data

EXPOSE 3000
CMD ["bun", "src/cli.ts"]
