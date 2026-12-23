# Used only by `fly.toml` (kept in `deploy/` so Railway & Render use native Node 24 without Docker)
FROM node:24-alpine

WORKDIR /app
COPY package.json package-lock.json tsconfig.json ./
# Keep optional TypeScript tooling and the npm download cache out of the image.
RUN --mount=type=cache,target=/root/.npm npm ci --omit=dev --omit=optional --no-audit --no-fund
COPY src ./src

RUN mkdir -p /data && chmod 700 /data
ENV NODE_ENV=production \
    HOST=0.0.0.0 \
    PORT=3000 \
    SLIPSTREAM_STORAGE_DIR=/data

EXPOSE 3000
CMD ["node", "src/cli.ts"]
