# Used only by `fly.toml` (kept in `deploy/` so Railway & Render use native Node 24 without Docker)
FROM node:24-slim

WORKDIR /app
COPY package.json package-lock.json tsconfig.json ./
RUN npm ci --omit=dev
COPY src ./src

RUN mkdir -p /data && chmod 700 /data
ENV NODE_ENV=production \
    HOST=0.0.0.0 \
    PORT=3000 \
    ELECTRIC_STORAGE_DIR=/data

EXPOSE 3000
CMD ["node", "src/cli.ts"]
COPY bench/bulk-health.mjs ./bulk-health.mjs
