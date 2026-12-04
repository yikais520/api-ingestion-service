# syntax=docker/dockerfile:1

# ==============================================================================
# Stage 1: Builder — resolve locked dependencies and build wheel with uv
# ==============================================================================
FROM python:3.14-slim AS builder

# Pin uv to match pyproject.toml (uv_build>=0.13.9,<0.14.0)
COPY --from=ghcr.io/astral-sh/uv:0.13.9 /uv /uvx /bin/

ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PYTHON_DOWNLOADS=0

WORKDIR /app

# 1. Dependency layer: cached unless pyproject.toml or uv.lock changes
COPY pyproject.toml uv.lock ./
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --locked --no-dev --no-install-project

# 2. Application layer: install the package non-editably into /app/.venv
COPY README.md ./
COPY src ./src
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --locked --no-dev --no-editable


# ==============================================================================
# Stage 2: Runtime — minimal slim image, non-root user, no build tools or uv
# ==============================================================================
FROM python:3.14-slim AS runtime

# Create dedicated non-root system user and group
RUN groupadd --system --gid 10001 appgroup \
    && useradd --system --uid 10001 --gid appgroup --no-create-home --shell /usr/sbin/nologin appuser

WORKDIR /app

# Copy only the built virtualenv from builder (no uv binary, no dev deps, no caches)
COPY --from=builder --chown=appuser:appgroup /app/.venv /app/.venv

# Copy sample JSON for local fallback mode and ensure writable report directory
RUN mkdir -p /app/legacy_scripts && chown appuser:appgroup /app/legacy_scripts
COPY --chown=appuser:appgroup legacy_scripts/sample_api_payload.json /app/legacy_scripts/sample_api_payload.json

ENV PATH="/app/.venv/bin:$PATH" \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    INGESTION_HOST="0.0.0.0" \
    INGESTION_PORT="8000"

USER appuser

EXPOSE 8000

# Stdlib health probe against /healthz (avoids installing curl in the slim image)
HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
    CMD python -c "import os, urllib.request; port = os.environ.get('INGESTION_PORT', '8000'); urllib.request.urlopen(f'http://127.0.0.1:{port}/healthz', timeout=3)" || exit 1

# Exec form so Uvicorn runs as PID 1 and handles SIGTERM for graceful shutdown
CMD ["api-ingestion-server"]
