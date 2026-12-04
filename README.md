# Subscriber Churn API Ingestion Service

[![CI](https://github.com/yikais520/api-ingestion-service/actions/workflows/ci.yml/badge.svg)](https://github.com/yikais520/api-ingestion-service/actions/workflows/ci.yml)

Production-style Python service that ingests subscriber data (from an async paginated upstream API or local JSON fallback), strips PII at the validation boundary using Pydantic v2, scores churn risk, and exposes a typed FastAPI REST API packaged in a hardened multi-stage Docker container with GitHub Actions CI.

## Features

- **Strict Data Contracts & PII Stripping (`models.py`):** Pydantic v2 models coerce dirty numeric fields (`monthly_arpu`) via `mode="before"`, enforce `extra="forbid"` on inbound API request envelopes, and drop upstream PII (`customer_name`, `email`, `phone`) via `extra="ignore"`.
- **Validated Configuration (`config.py`):** `pydantic-settings` (`BaseSettings`) with `INGESTION_` environment variables, `.env` loading, `SecretStr` masking (including API keys, OAuth secrets, and database URLs), and cross-field validation.
- **Resilient Async Ingestion (`client.py`):** Pooled `httpx.AsyncClient`, bounded concurrent pagination (`asyncio.Semaphore` + `asyncio.gather`), and `tenacity` exponential backoff with jitter for `429`/`5xx`/timeouts while failing fast on `401`/`403`/`404`.
- **Inbound & Outbound Auth (`auth.py`):** Constant-time `X-API-Key` guard (`secrets.compare_digest`, fail-closed `503` when unconfigured) plus a coroutine-safe `OAuth2TokenManager` with `asyncio.Lock` double-checked locking, monotonic clock expiry checks, and reactive `401` refresh.
- **FastAPI REST API (`api.py`):** Managed `lifespan` connection pooling, `Depends()` injection, explicit `401`/`422`/`502`/`503` status mapping, and paginated/filterable flagged account reporting.
- **Automated Testing & CI (`tests/`, `.github/workflows/ci.yml`):** Unit, async HTTP/OAuth2 mocking (`pytest-asyncio` + `respx`), FastAPI integration tests (`ASGITransport`), and Docker build/non-root/smoke-test checks enforced on every pull request alongside `ruff` and `mypy --strict`.
- **Containerization & Local Stack (`Dockerfile`, `docker-compose.yml`, `.dockerignore`):** Two-stage `uv` + `python:3.14-slim` build with dependency layer caching, non-root `appuser` (`uid 10001`), stdlib `/healthz` `HEALTHCHECK`, and Docker Compose orchestration alongside PostgreSQL 17 (`pgvector/pgvector:pg17`).

## Quickstart (Local `uv`)

Requires Python 3.14+ and `uv`.

```bash
uv sync
cp .env.example .env
uv run api-ingestion-server
```

Interactive OpenAPI docs are available at `http://127.0.0.1:8000/docs`.

## Docker & Docker Compose

### Run the full local stack (API + PostgreSQL with `pgvector`)

```bash
cp .env.example .env   # optional; sensible local defaults are provided
docker compose up -d --build --wait
```

Verify the containerized stack:

```bash
# Public liveness probe
curl -s http://127.0.0.1:8000/healthz

# Trigger ingestion & churn scoring (uses X-API-Key from .env or default)
curl -s -X POST http://127.0.0.1:8000/v1/churn/ingest \
  -H "Content-Type: application/json" \
  -H "X-API-Key: replace-with-local-service-key" \
  -d '{"persist_report": true}'

# Query paginated flagged accounts
curl -s "http://127.0.0.1:8000/v1/churn/flagged?page=1&page_size=5" \
  -H "X-API-Key: replace-with-local-service-key"

# Inspect container health & logs
docker compose ps
docker compose logs -f api

# Tear down (add -v to also delete the Postgres volume)
docker compose down
```

### Container Hardening Highlights

- **Multi-stage build:** Installs locked production dependencies (`uv sync --locked --no-dev`) in a `builder` stage and copies only `/app/.venv` into a clean `python:3.14-slim` runtime image—no `uv`, dev tools, or build caches ship in production.
- **Layer caching:** `pyproject.toml` and `uv.lock` are copied and synced before `src/`, so application edits reuse the cached third-party dependency layer.
- **Least privilege:** Runs as dedicated non-root system user `appuser` (`uid=10001`).
- **Secret hygiene:** `.dockerignore` blocks `.env`, `.git`, caches, and tests from entering the build context; runtime secrets are injected via environment variables.
- **Graceful shutdown & health probing:** Uses exec-form `CMD ["api-ingestion-server"]` for direct `SIGTERM` delivery and a Python stdlib `HEALTHCHECK` against `/healthz` without installing `curl`.

## Quality Checks

```bash
uv run ruff check src tests
uv run mypy
uv run pytest -v
```
