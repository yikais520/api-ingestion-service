# Subscriber Churn API Ingestion Service

[![CI](https://github.com/yikais520/api-ingestion-service/actions/workflows/ci.yml/badge.svg)](https://github.com/yikais520/api-ingestion-service/actions/workflows/ci.yml)

Production-hardened Python microservice that ingests subscriber data (from an async paginated upstream API, inline batches, or local JSON fallback), strips PII at the validation boundary using Pydantic v2, quarantines malformed records to a **PII-safe Dead-Letter Queue (DLQ)**, scores churn risk, persists runs to **PostgreSQL + `pgvector`**, and serves **SQL-level hybrid search** (`tsvector` full-text + cosine similarity + RBAC/metadata filtering via Reciprocal Rank Fusion). Packaged as a non-root multi-stage Docker container, verified by GitHub Actions CI, and deployed via Terraform to **Azure Container Apps** + **Azure Key Vault** + **Neon PostgreSQL**.

---

## System Architecture

```mermaid
flowchart LR
    subgraph Clients["Callers & Triggers"]
        API_Client["Upstream Callers / Schedulers"]
        Upstream["Upstream Subscriber API\n(Paginated + OAuth2 / Bearer)"]
    end

    subgraph CICD["CI/CD Pipeline"]
        GHA["GitHub Actions CI\n(ruff, mypy --strict, pytest,\npgvector, Docker, terraform)"]
        GHCR["GHCR Public Image\n(linux/amd64)"]
        GHA --> GHCR
    end

    subgraph Azure["Azure Resource Group (rg-api-ingestion-prod)"]
        Ingress["HTTPS TLS Ingress\n(Auto-scale 0 to 3 replicas)"]
        subgraph Container["Azure Container App (non-root uid 10001)"]
            MW["Request-ID Middleware\n& Graceful Drain Gate"]
            Auth["Constant-Time X-API-Key Guard"]
            Probes["Probes:\n/healthz (liveness)\n/readyz (readiness)"]
            Boundary["Pydantic v2 Boundary\n(PII Stripper + Per-Record Partition)"]
            Scorer["Churn Risk Scoring Engine"]
            Hybrid["Hybrid RRF Search Engine\n(Embedder + SQL RRF)"]
        end
        UAMI["User-Assigned Managed Identity\n(Key Vault Secrets User only)"]
        KV["Azure Key Vault\n(RBAC: service-api-key, database-url)"]
        LAW["Azure Log Analytics\n& Application Insights"]
    end

    subgraph Neon["Neon PostgreSQL 17 + pgvector"]
        ChurnTbl["churn_runs &\nscored_accounts"]
        DLQTbl["dead_letter_records\n(PII-scrubbed JSONB)"]
        KnowTbl["retention_knowledge\n(HNSW vector + GIN tsvector + RBAC)"]
    end

    API_Client -- "HTTPS + X-API-Key\n+ X-Request-ID" --> Ingress
    Ingress --> MW
    Ingress --> Probes
    MW --> Auth --> Boundary
    Boundary -- "Async httpx + tenacity\n(429/5xx backoff, OAuth2 refresh)" --> Upstream
    Boundary -- "Valid records (PII stripped)" --> Scorer
    Boundary -- "Malformed records (allowlist-scrubbed)" --> DLQTbl
    Scorer -- "Atomic transaction\n(run_id FK)" --> ChurnTbl
    Auth --> Hybrid --> KnowTbl
    GHCR -. "Image pull" .-> Container
    Container -- "Secret refs" --> UAMI --> KV
    Container -- "Single-line JSON stdout" --> LAW
```

### Failure-Hardening Flow (Dead-Letter Quarantine & Graceful Shutdown)

```mermaid
flowchart TD
    subgraph DLQFlow["Per-Record Dead-Letter Quarantine"]
        In["Incoming Batch / Page"] --> EnvCheck{"Outer Envelope\nValid?"}
        EnvCheck -- "No (corrupt JSON / bad page)" --> Fail502["Fail Fast: HTTP 422 / 502\n(No retry burn)"]
        EnvCheck -- "Yes" --> PerRow{"Validate Each\nSubscriberRecord"}
        PerRow -- "Valid" --> Strip["Strip PII (extra=ignore)\nScore & Persist"]
        PerRow -- "ValidationError" --> Scrub["Allowlist Scrubber\n(Drop PII values, log key names only,\ninclude_input=False)"]
        Scrub --> PersistDLQ["Persist to dead_letter_records\n(linked via run_id & request_id)\n+ optional JSONL audit sink"]
        PersistDLQ --> Triage["Operator Triage via\nGET / PATCH /v1/dead-letters"]
    end

    subgraph ShutdownFlow["Zero-Drop Graceful Shutdown (SIGTERM)"]
        Sig["SIGTERM from Azure / Docker"] --> Flip["ShutdownState.begin_shutdown()"]
        Flip --> Ready503["GET /readyz returns 503\n(reason: shutting_down)"]
        Flip --> RejectNew["New non-probe requests get 503\n(Retry-After: 5, Connection: close)"]
        Flip --> Drain["Wait up to 25s for in-flight\nrequests to complete"]
        Drain --> ClosePools["Close httpx & psycopg pools\nvia AsyncExitStack"]
    end
```

---

## Key Engineering Highlights

- **Strict Data Contracts & PII Stripping (`models.py`):** Pydantic v2 models coerce dirty numeric fields (`monthly_arpu`) via `mode="before"`, enforce `extra="forbid"` on inbound API request envelopes, and drop upstream PII (`customer_name`, `email`, `phone`) via `extra="ignore"`.
- **PII-Safe Dead-Letter Queue (`dead_letter.py`, `repository.py`):** A single malformed subscriber row never aborts an entire batch or leaks PII into error logs. Each row is validated individually; failed rows are scrubbed against an explicit non-PII allowlist derived from `SubscriberRecord.model_fields` (recording only stripped key names in `_stripped_fields`, with Pydantic `include_input=False`), persisted atomically with `run_id` and `X-Request-ID` correlation to PostgreSQL `dead_letter_records` (or a bounded in-memory store / optional JSONL audit file), and triaged via `GET/PATCH /v1/dead-letters`.
- **Liveness vs. Readiness Separation & Graceful Shutdown (`api.py`):**
  - `GET /healthz` is a process liveness probe (always HTTP `200`, reporting `status: "ok" | "degraded"`) so transient DB blips never cause orchestrator restart loops.
  - `GET /readyz` is the traffic readiness & startup probe (returns `503` when `shutting_down` or when a configured database fails `SELECT 1`).
  - On `SIGTERM`, `_GracefulUvicornServer` immediately flips `ShutdownState`, fails `/readyz`, rejects new non-probe traffic with `503 + Retry-After: 5`, drains in-flight requests within `INGESTION_SHUTDOWN_TIMEOUT_SECONDS` (default `25s` inside Azure Container Apps' `30s` grace period), and only then closes shared `httpx` and `psycopg` pools.
- **Validated Production Config (`config.py`):** `pydantic-settings` (`BaseSettings`) with `INGESTION_` env vars, `SecretStr` masking, `.env` loading **disabled in `production`**, strong production API key validation, and cross-field bounds checks.
- **Structured Cloud Observability (`logging_config.py`, `api.py`):** Single-line JSON `stdout` logging (`INGESTION_LOG_FORMAT=json` / auto in staging & production), `ContextVar`-propagated `X-Request-ID` correlation headers, and secret/PII-free HTTP access telemetry for Azure Log Analytics KQL.
- **Resilient Async Ingestion & Auth (`client.py`, `auth.py`):** Pooled `httpx.AsyncClient`, bounded concurrent pagination (`asyncio.Semaphore`), `tenacity` exponential backoff with jitter (`429`/`5xx`/timeouts), constant-time inbound `X-API-Key` guard (`secrets.compare_digest`), and coroutine-safe `OAuth2TokenManager` with reactive `401` refresh.
- **PostgreSQL + `pgvector` Hybrid Storage (`db.py`, `sql/001_init_schema.sql`, `repository.py`, `embeddings.py`):** Async `psycopg_pool.AsyncConnectionPool` with `pgvector` codecs, idempotent schema bootstrapping and forward migrations, relational + RBAC pre-filtering (`GIN (allowed_roles)`), weighted full-text search (`STORED` `tsvector` + `GIN`), and `vector(128)` cosine search (`HNSW`) fused via single-query **Reciprocal Rank Fusion (RRF)**.

---

## API Endpoint Reference

| Method | Path | Auth | Purpose | Key Status Codes |
| :--- | :--- | :--- | :--- | :--- |
| `GET` | `/healthz` | Public | Process liveness probe (`status: ok \| degraded`) | `200` |
| `GET` | `/readyz` | Public | Traffic readiness & startup probe (draining + DB ping) | `200`, `503` |
| `POST` | `/v1/churn/score` | `X-API-Key` | Score an inline batch (quarantines malformed rows by default; `quarantine_invalid=false` enforces strict 422) | `200`, `401`, `422`, `503` |
| `POST` | `/v1/churn/ingest` | `X-API-Key` | Ingest from upstream API or local JSON fallback, quarantine malformed rows, and score | `200`, `401`, `502`, `503` |
| `GET` | `/v1/churn/flagged` | `X-API-Key` | Paginated, SQL-filtered list of `HIGH`/`MEDIUM` churn accounts from latest run | `200`, `401`, `422`, `503` |
| `GET` | `/v1/dead-letters` | `X-API-Key` | List PII-scrubbed malformed subscriber records (`status`, `source`, pagination) | `200`, `401`, `422`, `503` |
| `PATCH` | `/v1/dead-letters/{dlq_id}` | `X-API-Key` | Triage a quarantined record (`pending`, `replayed`, `discarded`) | `200`, `401`, `404`, `422`, `503` |
| `POST` | `/v1/knowledge/documents` | `X-API-Key` | Embed and upsert retention playbooks/policies into `pgvector` | `200`, `401`, `422`, `503` |
| `POST` | `/v1/knowledge/search` | `X-API-Key` | RBAC + metadata pre-filtered SQL hybrid search (`pgvector` + `tsvector` RRF) | `200`, `401`, `422`, `503` |

Interactive OpenAPI docs are available locally at `http://127.0.0.1:8000/docs`.

---

## Failure Modes & Hardening Matrix

| Failure Scenario | System Behavior | HTTP / Telemetry Signal | Operator Action |
| :--- | :--- | :--- | :--- |
| **Malformed subscriber row in batch/page** | Valid rows still score; bad row is scrubbed via non-PII allowlist and quarantined to `dead_letter_records` (+ optional JSONL) | `200 OK` with `dead_letter_count > 0`; `WARNING` log with `request_id` & `account_id` | Inspect `GET /v1/dead-letters?status=pending`, coordinate upstream fix, mark `replayed` or `discarded` |
| **Unexpected PII in malformed row** (e.g., `ssn`, `email`) | Dropped by allowlist scrubber; only key names saved in `_stripped_fields`; Pydantic `include_input=False` | Zero PII in DB, JSONL, API responses, or logs | Audit `_stripped_fields` to catch upstream schema drift early |
| **Corrupt outer page envelope** (bad JSON, `page: 0`) | Fails fast without burning HTTP retries | `502 Bad Gateway` (ingest) / `422` (inline envelope typo) | Trace `X-Request-ID` in Log Analytics; inspect upstream API contract change |
| **Upstream `429` / `5xx` / timeout** | Retries with exponential backoff + jitter (`tenacity`) | `WARNING` per retry; `503 Service Unavailable` if retries exhausted | Check upstream status; tune `INGESTION_HTTP_MAX_RETRIES` if persistent |
| **Upstream `401` expired OAuth2 token** | `OAuth2TokenManager` invalidates cache under `asyncio.Lock`, fetches fresh token once, and retries | `WARNING` log; transparent `200 OK` on recovery (`502` if refresh fails) | Verify OAuth2 client credentials in Key Vault if `502` persists |
| **PostgreSQL / Neon transient outage** | `/healthz` stays `200` (`status: degraded`) to avoid crash-loops; `/readyz` flips to `503` (`database_unavailable`); DB routes fail cleanly | `/readyz` -> `503`; DB endpoints -> `503` | See Runbook Playbook 1 below |
| **`SIGTERM` during revision rollout / scale-down** | Flips `shutting_down=True`, fails `/readyz`, rejects new traffic with `503 + Retry-After: 5`, drains in-flight work up to `25s`, closes pools | Structured `INFO` drain lifecycle logs | Zero action required; verify clean drain in Log Analytics |
| **Missing or weak `service-api-key` in prod** | Fails closed at startup (`ValidationError`) before serving traffic; `.env` files ignored in production | Container startup fails loudly | Rotate/set strong >=16-char secret in Azure Key Vault |

---

## Quickstart (Local `uv` & Docker Compose)

### Option A: Local Python (`uv`)

Requires Python 3.14+ and `uv`.

```bash
uv sync
cp .env.example .env
uv run api-ingestion-server
```

### Option B: Full Local Container Stack (API + PostgreSQL `pgvector`)

```bash
cp .env.example .env   # optional; sensible local defaults are provided
docker compose up -d --build --wait
```

Verify the stack end-to-end (probes, churn scoring, DLQ quarantine, and hybrid search):

```bash
# 1. Process liveness (/healthz) and traffic readiness (/readyz)
curl -sS http://127.0.0.1:8000/healthz
curl -sS http://127.0.0.1:8000/readyz

# 2. Trigger ingestion & churn scoring (persisted to churn_runs + scored_accounts)
curl -sS -X POST http://127.0.0.1:8000/v1/churn/ingest \
  -H "Content-Type: application/json" \
  -H "X-API-Key: replace-with-local-service-key" \
  -d '{"persist_report": true}'

# 3. Query paginated, SQL-filtered flagged accounts
curl -sS "http://127.0.0.1:8000/v1/churn/flagged?page=1&page_size=5&plan_tier=Magenta%20Max" \
  -H "X-API-Key: replace-with-local-service-key"

# 4. Test PII-safe dead-letter quarantine with 1 valid + 1 malformed record
curl -sS -X POST http://127.0.0.1:8000/v1/churn/score \
  -H "Content-Type: application/json" \
  -H "X-API-Key: replace-with-local-service-key" \
  -H "X-Request-ID: local-dlq-demo-001" \
  -d '{
    "subscribers": [
      {
        "account_id": "ACC-VALID-1",
        "customer_name": "Jordan Patel",
        "email": "j.patel@example.com",
        "plan_tier": "Magenta Max",
        "monthly_arpu": 85.5,
        "tenure_months": 3,
        "support_tickets_30d": 4,
        "dropped_call_rate": 0.08,
        "autopay_enabled": false,
        "promo_expiring_days": 10
      },
      {
        "account_id": "ACC-CORRUPT-1",
        "customer_name": "Should Never Leak",
        "email": "secret@example.com",
        "ssn": "123-45-6789",
        "plan_tier": "Magenta Max",
        "monthly_arpu": 85.0,
        "tenure_months": -4,
        "support_tickets_30d": 1,
        "dropped_call_rate": 1.5,
        "autopay_enabled": true,
        "promo_expiring_days": 30
      }
    ]
  }'

# 5. Inspect quarantined DLQ records (notice zero PII & _stripped_fields audit list)
curl -sS "http://127.0.0.1:8000/v1/dead-letters?status=pending" \
  -H "X-API-Key: replace-with-local-service-key"

# 6. Mark DLQ record #1 as replayed after upstream remediation
curl -sS -X PATCH http://127.0.0.1:8000/v1/dead-letters/1 \
  -H "Content-Type: application/json" \
  -H "X-API-Key: replace-with-local-service-key" \
  -d '{"status": "replayed"}'

# 7. Upsert & hybrid-search a retention playbook via pgvector + tsvector RRF
curl -sS -X POST http://127.0.0.1:8000/v1/knowledge/documents \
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

curl -sS -X POST http://127.0.0.1:8000/v1/knowledge/search \
  -H "Content-Type: application/json" \
  -H "X-API-Key: replace-with-local-service-key" \
  -d '{
    "query": "Magenta Max dropped calls SAVE20",
    "caller_role": "analyst",
    "plan_tier": "Magenta Max",
    "risk_tier": "HIGH",
    "limit": 5
  }'

# Inspect logs or tear down (add -v to wipe Postgres volume)
docker compose logs -f api
docker compose down
```

---

## Operational Runbook (Production — Azure Container Apps + Neon)

Production infrastructure is managed via Terraform in [`infra/azure/`](infra/azure/). For initial 2-stage cloud provisioning, see [`docs/azure-deployment.md`](docs/azure-deployment.md).

### 1. Pre-Flight & Live Health Verification

```bash
cd infra/azure
APP_URL="https://$(terraform output -raw app_fqdn)"

# Liveness (200 ok | degraded) & Readiness (200 ready | 503 not_ready)
curl -sS "${APP_URL}/healthz"
curl -sS -i "${APP_URL}/readyz"
```

### 2. Deploying Updates & Safe Rollback

Every push to `main` builds and pushes immutable `sha-<7chars>` and `latest` images (`linux/amd64`) to `ghcr.io/yikais520/api-ingestion-service`.

```bash
# Roll out the latest published image (or pin a specific commit SHA)
az containerapp update \
  --name ca-api-ingestion-prod \
  --resource-group rg-api-ingestion-prod \
  --image ghcr.io/yikais520/api-ingestion-service:latest

# Rollback: list recent revisions and pin the last known-good sha tag
az containerapp revision list \
  --name ca-api-ingestion-prod \
  --resource-group rg-api-ingestion-prod \
  -o table

az containerapp update \
  --name ca-api-ingestion-prod \
  --resource-group rg-api-ingestion-prod \
  --image ghcr.io/yikais520/api-ingestion-service:sha-<LAST_GOOD_SHA>
```

### 3. Incident Response Playbooks

#### Playbook 1: `GET /readyz` returns `503 Service Unavailable`
1. Inspect the JSON `reason` field:
   - **`reason: "shutting_down"`**: Expected briefly during a revision rollout or scale-down while in-flight requests drain (max `25s`). Wait 30s and re-probe.
   - **`reason: "database_unavailable"`**:
     1. Check Neon project status and compute auto-suspend/quota in the Neon Console.
     2. Confirm Key Vault secret `database-url` uses a **direct** SSL connection string (`?sslmode=require`, connection pooling OFF).
     3. Verify the Container App's User-Assigned Managed Identity still holds `Key Vault Secrets User` on `kv-apiingest-prod-*`.
     4. Check Log Analytics KQL query #1 below for `Database health check failed` stack traces.

#### Playbook 2: Spike in `dead_letter_count` (Upstream Schema Drift)
1. Query pending dead-letter records:
   ```bash
   curl -sS "${APP_URL}/v1/dead-letters?status=pending&page=1&page_size=20" \
     -H "X-API-Key: ${API_KEY}"
   ```
2. Inspect `validation_errors` and `sanitized_payload._stripped_fields` to identify which field drifted (e.g., negative `tenure_months`, out-of-range `dropped_call_rate`, or renamed field).
3. Use the `request_id` field from the DLQ row in Log Analytics KQL query #1 to see full batch latency and upstream context.
4. Once remediated (upstream fix or replay), update each triaged record via `PATCH /v1/dead-letters/{dlq_id}` with `{"status": "replayed"}` or `{"status": "discarded"}`.

#### Playbook 3: Upstream Ingestion `502` / `503` Errors
- **`502 Bad Gateway`**: Upstream returned a permanent `4xx` (`401`/`403`/`404`) or corrupt outer JSON envelope. Check upstream credentials/OAuth2 client config and upstream API schema.
- **`503 Service Unavailable`**: Upstream exhausted `INGESTION_HTTP_MAX_RETRIES` on `429`/`5xx`/timeouts, or local fallback JSON file is missing.

#### Playbook 4: Zero-Downtime Secret Rotation (Azure Key Vault)
Because `infra/azure/main.tf` uses **versionless** Key Vault secret URIs, rotating `service-api-key` or `database-url` requires zero Terraform changes:
```zsh
KV_NAME="$(terraform -chdir=infra/azure output -raw key_vault_name)"
read -rs "NEW_SECRET?Paste new secret value: " && echo
az keyvault secret set --vault-name "${KV_NAME}" --name service-api-key --value "${NEW_SECRET}" --output none
unset NEW_SECRET

# Restart active revision so Container Apps picks up the latest Key Vault version immediately
REV="$(az containerapp revision list -n ca-api-ingestion-prod -g rg-api-ingestion-prod --query "[0].name" -o tsv)"
az containerapp revision restart -n ca-api-ingestion-prod -g rg-api-ingestion-prod --revision "${REV}"
```

### 4. Azure Log Analytics KQL Queries

Open `rg-api-ingestion-prod` -> `law-api-ingestion-prod` -> **Logs**:

**1. Trace a single request end-to-end by `X-Request-ID`**
```kusto
ContainerAppConsoleLogs_CL
| extend parsed = parse_json(Log_s)
| where parsed.request_id == "smoke-live-001"
| project TimeGenerated, level = parsed.level, logger = parsed.logger, message = parsed.message, status = parsed.status_code, duration_ms = parsed.duration_ms
| order by TimeGenerated asc
```

**2. Route latency (p50 / p95) and 5xx error rates (24h)**
```kusto
ContainerAppConsoleLogs_CL
| where TimeGenerated > ago(24h)
| extend parsed = parse_json(Log_s)
| where parsed.message == "HTTP request completed"
| summarize
    requests = count(),
    errors_5xx = countif(toint(parsed.status_code) >= 500),
    p50_ms = percentile(todouble(parsed.duration_ms), 50),
    p95_ms = percentile(todouble(parsed.duration_ms), 95)
  by tostring(parsed.method), tostring(parsed.path)
```

**3. Dead-letter quarantine events & graceful shutdown drain audit (24h)**
```kusto
ContainerAppConsoleLogs_CL
| where TimeGenerated > ago(24h)
| extend parsed = parse_json(Log_s)
| where parsed.message has_any ("Quarantined malformed subscriber", "Graceful shutdown", "drained cleanly", "drain timed out")
| project TimeGenerated, level = parsed.level, request_id = parsed.request_id, message = parsed.message
| order by TimeGenerated desc
```

### 5. FinOps Guardrails & Clean Teardown

- **Cost controls:** `min_replicas = 0` (scale-to-zero), `INGESTION_DB_POOL_MIN_SIZE = 0` (lets Neon auto-suspend cleanly), free public `ghcr.io` images, `0.15 GB/day` Log Analytics cap, and optional $10/month Azure Consumption budget alerts (50% / 80%).
- **Single-command teardown:** All Azure resources live inside `rg-api-ingestion-prod`:
  ```bash
  cd infra/azure
  terraform destroy
  ```

---

## Quality Checks & Integration Tests

```bash
# Offline lint, strict typing, and unit/API tests
uv run ruff check src tests
uv run mypy
uv run pytest -v -m "not integration"

# Live PostgreSQL + pgvector integration tests (requires Docker)
docker compose up -d --wait db
TEST_DATABASE_URL=postgresql://ingestion:localdevpassword@127.0.0.1:5432/churn_db \
  uv run pytest -v -m integration

# Terraform format and static validation
terraform -chdir=infra/azure fmt -check -recursive
terraform -chdir=infra/azure validate
```
