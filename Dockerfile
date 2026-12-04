# syntax=docker/dockerfile:1
FROM node:24-slim

WORKDIR /app

# Copy zero-dependency TypeScript source & package metadata
COPY package.json tsconfig.json ./
COPY src ./src

# Persistent directory for SQLite shape logs (`shapes.sqlite` + WAL files)
RUN mkdir -p /data && chown -R node:node /app /data

USER node

ENV NODE_ENV=production \
    HOST=0.0.0.0 \
    PORT=3000 \
    ELECTRIC_STORAGE_DIR=/data

VOLUME ["/data"]
EXPOSE 3000

HEALTHCHECK --interval=15s --timeout=5s --start-period=10s --retries=3 \
  CMD node -e "fetch('http://127.0.0.1:' + (process.env.ELECTRIC_PORT || process.env.PORT || 3000) + '/v1/health').then(r => process.exit(r.ok ? 0 : 1)).catch(() => process.exit(1))"

CMD ["node", "src/cli.ts"]
