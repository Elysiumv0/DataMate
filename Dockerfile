# Multi-Stage Production Dockerfile — Self-Hosted & Google Cloud Run ready (non-root, PORT=8080)
FROM node:22-alpine AS web-builder
WORKDIR /web
COPY web/package.json web/tsconfig.json web/vite.config.ts web/tailwind.config.js web/postcss.config.js web/index.html ./
COPY web/src ./src
RUN npm install --no-audit --no-fund && npx vite build --outDir /web/dist

FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PORT=8080 \
    DATAMATE_DATA_ROOT=/app/.datamate

WORKDIR /app

RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates && rm -rf /var/lib/apt/lists/*

COPY pyproject.toml ./
COPY src ./src
COPY migrations ./migrations
COPY --from=web-builder /web/dist ./src/datamate/interfaces/api/web/dist

RUN pip install --no-cache-dir ".[api,infra,observability]" \
    && useradd -m -u 10001 datamate \
    && mkdir -p /app/.datamate \
    && chown -R datamate:datamate /app

USER datamate
EXPOSE 8080

CMD ["sh", "-c", "uvicorn datamate.interfaces.api.server:create_production_app --factory --host 0.0.0.0 --port ${PORT:-8080}"]
