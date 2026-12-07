# Used only by `fly.toml` (kept in `deploy/` so Railway & Render use native Node 24 without Docker)
FROM node:24-slim

WORKDIR /app
COPY package.json tsconfig.json ./
COPY src ./src

RUN mkdir -p /data && chown -R node:node /app /data && chmod 700 /data
ENV NODE_ENV=production \
    HOST=0.0.0.0 \
    PORT=3000 \
    ELECTRIC_STORAGE_DIR=/data

USER node
EXPOSE 3000
CMD ["node", "src/cli.ts"]
