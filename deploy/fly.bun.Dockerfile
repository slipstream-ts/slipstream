# Opt-in Bun image. The default image is `deploy/fly.Dockerfile` (Node 24).
# Use it with `npm run deploy:fly -- --runtime bun`, or directly with
# `fly deploy --ha=false --dockerfile deploy/fly.bun.Dockerfile`.
# electric-ts needs Bun 1.4+ (the first release with built-in `node:sqlite`).
FROM oven/bun:1.4-slim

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
