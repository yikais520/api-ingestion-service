# Subscriber Churn API Ingestion Service

[![CI](https://github.com/yikais520/api-ingestion-service/actions/workflows/ci.yml/badge.svg)](https://github.com/yikais520/api-ingestion-service/actions/workflows/ci.yml)

Production-style Python service that ingests subscriber data (from an async paginated upstream API or local JSON fallback), strips PII at the validation boundary using Pydantic v2, scores churn risk, persists runs to **PostgreSQL + `pgvector`**, and serves **SQL-level hybrid search** (`tsvector` full-text + cosine similarity + RBAC/metadata filtering via Reciprocal Rank Fusion) packaged in a hardened multi-stage Docker container with GitHub Actions CI.

## Features

- **Strict Data Contracts & PII Stripping (`models.py`):** Pydantic v2 models coerce dirty numeric fields (`monthly_arpu`) via `mode="before"`, enforce `extra="forbid"` on inbound API request envelopes, and drop upstream PII (`customer_name`, `email`, `phone`) via `extra="ignore"`.
- **Validated Configuration (`config.py`):** `pydantic-settings` (`BaseSettings`) with `INGESTION_` environment variables, `SecretStr` masking, `.env` loading **disabled in `production`** (secrets must come from cloud injection), strong production API key validation, and cross-field bounds checks.
- **Structured Cloud Observability (`logging_config.py`, `api.py`):** Single-line JSON `stdout` logging (`INGESTION_LOG_FORMAT=json` / auto in staging & production), `ContextVar`-propagated `X-Request-ID` correlation headers, and PII/secret-free HTTP access telemetry ready for Azure Log Analytics KQL queries.
- **Resilient Async Ingestion (`client.py`):** Pooled `httpx.AsyncClient`, bounded concurrent pagination (`asyncio.Semaphore` + `asyncio.gather`), and `tenacity` exponential backoff with jitter for `429`/`5xx`/timeouts while failing fast on `401`/`403`/`404`.
- **Inbound & Outbound Auth (`auth.py`):** Constant-time `X-API-Key` guard (`secrets.compare_digest`, fail-closed `503` when unconfigured) plus a coroutine-safe `OAuth2TokenManager` with `asyncio.Lock` double-checked locking, monotonic clock expiry checks, and reactive `401` refresh.
- **PostgreSQL + `pgvector` Hybrid Storage (`db.py`, `sql/001_init_schema.sql`, `repository.py`, `embeddings.py`):**
  - Async `psycopg_pool.AsyncConnectionPool` with `pgvector` wire codec registration (`register_vector_async`) and credential-redacted logging.
  - Persists scored churn runs (`churn_runs`, `scored_accounts`) and serves SQL-filtered/paginated `/v1/churn/flagged` queries (with graceful stateless fallback when `INGESTION_DATABASE_URL` is unset).
  - Hybrid `retention_knowledge` table combining relational metadata (`plan_tier`, `risk_tier`, `doc_type`, `created_at`), RBAC array permissions (`GIN (allowed_roles)`), weighted full-text search (`STORED` `tsvector` + `GIN`), and `vector(128)` embeddings (`HNSW vector_cosine_ops`).
  - Single-query SQL hybrid search (`HYBRID_SEARCH_SQL`) applying RBAC and relational pre-filters *before* ranking, then fusing OR-relaxed `ts_rank_cd` and cosine similarity (`<=>`) via weighted **Reciprocal Rank Fusion (RRF)**.
  - Pluggable `EmbeddingProvider` `Protocol` with an offline deterministic `HashedNgramEmbedder` (unit L2-normalized, zero-vector-safe).
- **FastAPI REST API (`api.py`):** Managed `AsyncExitStack` lifespan for HTTP + DB pools, `Depends()` injection, `/healthz` DB readiness probing, and explicit `401`/`422`/`502`/`503` status mapping.
- **Automated Testing & CI (`tests/`, `.github/workflows/ci.yml`):** Unit tests, async HTTP/OAuth2 mocking (`respx`), FastAPI tests (`ASGITransport`), **live `pgvector/pgvector:pg17` integration tests**, and Docker build/non-root/smoke checks enforced on every PR alongside `ruff` and `mypy --strict`.
- **Containerization & Local Stack (`Dockerfile`, `docker-compose.yml`, `.dockerignore`):** Two-stage `uv` + `python:3.14-slim` build with dependency layer caching, non-root `appuser` (`uid 10001`), stdlib `/healthz` `HEALTHCHECK`, and Docker Compose orchestration alongside `pgvector/pgvector:pg17`.
- **Azure Cloud Deployment & IaC (`infra/azure/`, `docs/azure-deployment.md`, `.github/workflows/publish-image.yml`):** Scale-to-zero **Azure Container Apps** (`min_replicas = 0`), **User-Assigned Managed Identity** with least-privilege **`Key Vault Secrets User`** RBAC, **Azure Key Vault** secret references (zero `.env` or plaintext secrets in Terraform state), **Log Analytics + Application Insights**, free `ghcr.io` `linux/amd64` publishing, and optional passwordless GitHub OIDC rollouts.

## Quickstart (Local `uv`)

Requires Python 3.14+ and `uv`.

```bash
uv sync
cp .env.example .env
uv run api-ingestion-server
```

Interactive OpenAPI docs are available at `http://127.0.0.1:8000/docs`.

## Docker & Docker Compose (API + PostgreSQL `pgvector`)

### Run the full local stack

```bash
cp .env.example .env   # optional; sensible local defaults are provided
docker compose up -d --build --wait
```

Verify the containerized stack end-to-end:

```bash
# 1. Public liveness + PostgreSQL readiness probe
curl -s http://127.0.0.1:8000/healthz

# 2. Trigger ingestion & churn scoring (persisted to churn_runs + scored_accounts)
curl -s -X POST http://127.0.0.1:8000/v1/churn/ingest \
  -H "Content-Type: application/json" \
  -H "X-API-Key: replace-with-local-service-key" \
  -d '{"persist_report": true}'

# 3. Query paginated, SQL-filtered flagged accounts
curl -s "http://127.0.0.1:8000/v1/churn/flagged?page=1&page_size=5&plan_tier=Magenta%20Max" \
  -H "X-API-Key: replace-with-local-service-key"

# 4. Upsert retention knowledge documents into pgvector
curl -s -X POST http://127.0.0.1:8000/v1/knowledge/documents \
  -H "Content-Type: application/json" \
  -H "X-API-Key: replace-with-local-service-key" \
  -d '{
    "documents": [
      {
        "doc_id": "PB-MM-DROPPED",
        "title": "Magenta Max Dropped Call Save Playbook",
        "content": "Offer promo code SAVE20 ($20/mo loyalty credit for 12 months) for high-risk Magenta Max subscribers with dropped calls.",
        "doc_type": "playbook",
        "plan_tier": "Magenta Max",
        "risk_tier": "HIGH",
        "allowed_roles": ["analyst", "retention_agent", "manager"],
        "metadata": {"promo_code": "SAVE20"}
      }
    ]
  }'

# 5. Execute RBAC + metadata-filtered SQL hybrid search (tsvector + pgvector RRF)
curl -s -X POST http://127.0.0.1:8000/v1/knowledge/search \
  -H "Content-Type: application/json" \
  -H "X-API-Key: replace-with-local-service-key" \
  -d '{
    "query": "Magenta Max dropped calls SAVE20",
    "caller_role": "analyst",
    "plan_tier": "Magenta Max",
    "risk_tier": "HIGH",
    "limit": 5
  }'

# Inspect container health, logs, or tear down (add -v to wipe Postgres volume)
docker compose ps
docker compose logs -f api
docker compose down
```

### Container Hardening Highlights

- **Multi-stage build:** Installs locked production dependencies (`uv sync --locked --no-dev`) in a `builder` stage and copies only `/app/.venv` into a clean `python:3.14-slim` runtime image—no `uv`, dev tools, or build caches ship in production.
- **Layer caching:** `pyproject.toml` and `uv.lock` are copied and synced before `src/`, so application edits reuse the cached third-party dependency layer.
- **Least privilege:** Runs as dedicated non-root system user `appuser` (`uid=10001`).
- **Secret hygiene:** `.dockerignore` blocks `.env`, `.git`, caches, and tests from entering the build context; runtime secrets are injected via environment variables.
- **Graceful shutdown & health probing:** Uses exec-form `CMD ["api-ingestion-server"]` for direct `SIGTERM` delivery and a Python stdlib `HEALTHCHECK` against `/healthz` without installing `curl`.

## Cloud Deployment (Azure Container Apps + Key Vault + Neon/Supabase)

Production infrastructure is defined as Terraform under `infra/azure/` and validated on every pull request in GitHub Actions (`terraform fmt -check` + `terraform validate`).

- **Zero `.env` in production:** `INGESTION_ENVIRONMENT=production` disables `.env` file loading and enforces strong injected API keys.
- **Least-privilege IAM:** User-Assigned Managed Identity receives only `Key Vault Secrets User` on the single Key Vault.
- **Cost efficiency:** Consumption Container Apps (`min_replicas = 0`) + free `ghcr.io` images + free-tier Neon/Supabase `pgvector` keeps idle portfolio hosting near **$0/month**.

See [`docs/azure-deployment.md`](docs/azure-deployment.md) for the complete 2-stage deployment steps, KQL Log Analytics queries, and passwordless GitHub OIDC setup.

## Quality Checks & Integration Tests

```bash
# Offline lint, strict typing, and unit tests
uv run ruff check src tests
uv run mypy
uv run pytest -v -m "not integration"

# Live PostgreSQL + pgvector integration tests (requires Docker)
docker compose up -d --wait db
TEST_DATABASE_URL=postgresql://ingestion:localdevpassword@127.0.0.1:5432/churn_db \
  uv run pytest -v -m integration
```
