# Subscriber Churn API Ingestion Service

Production-style Python service that ingests subscriber data (from an async paginated upstream API or local JSON fallback), strips PII at the validation boundary using Pydantic v2, scores churn risk, and exposes a typed FastAPI REST API with interactive OpenAPI docs.

## Features

- **Strict Data Contracts & PII Stripping (`models.py`):** Pydantic v2 models coerce dirty numeric fields (`monthly_arpu`) via `mode="before"`, enforce `extra="forbid"` on inbound API request envelopes, and drop upstream PII (`customer_name`, `email`, `phone`) via `extra="ignore"`.
- **Validated Configuration (`config.py`):** `pydantic-settings` (`BaseSettings`) with `INGESTION_` environment variables, `.env` loading, `SecretStr` masking, and cross-field validation.
- **Resilient Async Ingestion (`client.py`):** Pooled `httpx.AsyncClient`, bounded concurrent pagination (`asyncio.Semaphore` + `asyncio.gather`), and `tenacity` exponential backoff with jitter for `429`/`5xx`/timeouts while failing fast on `401`/`403`/`404`.
- **Inbound & Outbound Auth (`auth.py`):** Constant-time `X-API-Key` guard (`secrets.compare_digest`, fail-closed `503` when unconfigured) plus a coroutine-safe `OAuth2TokenManager` with `asyncio.Lock` double-checked locking, monotonic clock expiry checks, and reactive `401` refresh.
- **FastAPI REST API (`api.py`):** Managed `lifespan` connection pooling, `Depends()` injection, explicit `401`/`422`/`502`/`503` status mapping, and paginated/filterable flagged account reporting.

## Quickstart

Requires Python 3.14+ and `uv`.

```bash
uv sync
cp .env.example .env
