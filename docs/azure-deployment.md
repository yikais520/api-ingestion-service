# Azure Container Apps Deployment Runbook

This runbook deploys `api-ingestion-service` to **Azure Container Apps** with **least-privilege Managed Identity**, **Azure Key Vault RBAC**, **Log Analytics + Application Insights**, free **GitHub Container Registry (`ghcr.io`)**, and free-tier **Neon / Supabase PostgreSQL + `pgvector`**.

## Architecture & Cost Profile

```mermaid
flowchart LR
    Client["HTTPS Client"] --> Ingress["Azure Container App\n(Scale 0 to 3, HTTPS TLS,\n/healthz + /readyz, 25s drain)"]
    GHCR["GitHub Container Registry\n(ghcr.io linux/amd64)"] -. "pull" .-> Ingress
    Ingress -- "User-Assigned Managed Identity\n(Key Vault Secrets User only)" --> KV["Azure Key Vault\n(RBAC Enabled)"]
    Ingress -- "psycopg SSL pool\n(min=0, check_connection)" --> DB["Neon / Supabase\nPostgreSQL + pgvector + DLQ"]
    Ingress -- "stdout single-line JSON\n(X-Request-ID)" --> LAW["Azure Log Analytics\n+ Application Insights"]
```

- **Monthly cost (~$0/mo when lightly used):**
  - Azure Container Apps Consumption tier scales to zero (`min_replicas = 0`) and includes a monthly free grant.
  - Pulling public images from `ghcr.io` avoids the ~$5/mo Azure Container Registry fee.
  - Log Analytics includes 5 GB/month free ingestion (capped at `0.15` GB/day in Terraform).
  - Neon / Supabase free tier hosts PostgreSQL + `pgvector`.

---

## Security Design Decisions

1. **Zero `.env` files in production:** When `INGESTION_ENVIRONMENT=production` is set, `PipelineConfig.settings_customise_sources` omits `.env` loading completely and rejects missing, short (<16 chars), or placeholder `INGESTION_SERVICE_API_KEY` values at boot.
2. **Zero secrets in Terraform state or Git:** Secrets (`service-api-key`, `database-url`) are populated directly in Azure Key Vault via `az keyvault secret set` and referenced by versionless Key Vault URIs in `infra/azure/main.tf`.
3. **Least-privilege IAM (Azure RBAC):** The Container App runs under a dedicated **User-Assigned Managed Identity** granted **only** `Key Vault Secrets User` scoped to the single Key Vault—no `Contributor`, no write/delete rights, no static service principal passwords.
4. **Structured JSON logging without secret/PII leakage:** In production, logs emit single-line JSON to `stdout` with `request_id`, `method`, `path` (query strings excluded), `status_code`, and `duration_ms`. Inbound `X-API-Key` headers and database passwords are never logged.

---

## Step-by-Step Live Deployment

### 1. Install local CLIs (macOS)

```bash
brew install azure-cli terraform
```

### 2. Provision free-tier PostgreSQL + `pgvector` (Neon or Supabase)

1. Create a free project on **Neon** (recommended: auto-suspends cleanly) or **Supabase**.
2. Copy the PostgreSQL connection string with SSL enabled (`postgresql://...?sslmode=require`).
   - Our service automatically executes `CREATE EXTENSION IF NOT EXISTS vector;` and creates all tables/indexes idempotently on first startup.

### 3. Make the GHCR package public (one-time)

After merging to `main`, `.github/workflows/publish-image.yml` pushes `ghcr.io/yikais520/api-ingestion-service:latest` (`linux/amd64`).
In GitHub → **Packages** → `api-ingestion-service` → **Package settings** → set visibility to **Public** so Azure Container Apps can pull without registry credentials.

### 4. Authenticate with Azure and configure Terraform variables

```bash
az login
az account show --query "{name:name, id:id, tenantId:tenantId}" -o table

cd infra/azure
cp terraform.tfvars.example terraform.tfvars
# Optional: edit terraform.tfvars to set budget_alert_email and location
```

### 5. Stage 1 — Provision Key Vault, Managed Identity, and Observability

Provision the vault and workload identity first so you can populate secrets out-of-band (keeping plaintext secrets out of Terraform state):

```bash
terraform init
terraform apply \
  -target=azurerm_log_analytics_workspace.main \
  -target=azurerm_application_insights.main \
  -target=azurerm_user_assigned_identity.app \
  -target=azurerm_key_vault.main \
  -target=azurerm_role_assignment.kv_secrets_user
```

### 6. Populate secrets in Key Vault (out-of-band)

Grant your own signed-in Azure user `Key Vault Secrets Officer` on the new vault, then write the two secrets without leaving them in shell history:

```bash
KV_NAME="$(terraform output -raw key_vault_name)"
KV_ID="$(az keyvault show --name "${KV_NAME}" --query id -o tsv)"
MY_OID="$(az ad signed-in-user show --query id -o tsv)"

az role assignment create \
  --role "Key Vault Secrets Officer" \
  --assignee-object-id "${MY_OID}" \
  --assignee-principal-type User \
  --scope "${KV_ID}"

# Wait ~30 seconds for Azure RBAC propagation, then store secrets silently:
read -rsp "Enter strong production API key (min 16 chars): " PROD_API_KEY && echo
az keyvault secret set --vault-name "${KV_NAME}" --name service-api-key --value "${PROD_API_KEY}" --output none
unset PROD_API_KEY

read -rsp "Enter Neon/Supabase DATABASE_URL (?sslmode=require): " PROD_DB_URL && echo
az keyvault secret set --vault-name "${KV_NAME}" --name database-url --value "${PROD_DB_URL}" --output none
unset PROD_DB_URL
```

*(Tip: generate a strong key with `python3 -c "import secrets; print(secrets.token_urlsafe(32))"`.)*

### 7. Stage 2 — Deploy the Azure Container App

```bash
terraform apply
```

Inspect the deployed HTTPS endpoint:

```bash
APP_URL="https://$(terraform output -raw app_fqdn)"
echo "Live API: ${APP_URL}"
```

### 8. Verify the live deployment end-to-end

```bash
# 1. Public process liveness (/healthz) and PostgreSQL readiness (/readyz) checks
curl -sS "${APP_URL}/healthz"
curl -sS "${APP_URL}/readyz"

# 2. Protected ingestion & scoring (persisted to Neon/Supabase)
curl -sS -X POST "${APP_URL}/v1/churn/ingest" \
  -H "Content-Type: application/json" \
  -H "X-API-Key: <YOUR_PROD_API_KEY>" \
  -H "X-Request-ID: smoke-live-001" \
  -d '{"persist_report": false}'

# 3. Verify PII-safe dead-letter quarantine & triage
curl -sS -X POST "${APP_URL}/v1/churn/score" \
  -H "Content-Type: application/json" \
  -H "X-API-Key: <YOUR_PROD_API_KEY>" \
  -H "X-Request-ID: smoke-dlq-001" \
  -d '{"subscribers":[{"account_id":"ACC-BAD-SMOKE","email":"never-leak@example.com","plan_tier":"Magenta Max","tenure_months":-1,"support_tickets_30d":0,"dropped_call_rate":0.01,"autopay_enabled":true,"promo_expiring_days":30}]}'

curl -sS "${APP_URL}/v1/dead-letters?status=pending" \
  -H "X-API-Key: <YOUR_PROD_API_KEY>"

# 4. Upsert & hybrid-search a retention playbook via pgvector + tsvector RRF
curl -sS -X POST "${APP_URL}/v1/knowledge/documents" \
  -H "Content-Type: application/json" \
  -H "X-API-Key: <YOUR_PROD_API_KEY>" \
  -d '{
    "documents": [
      {
        "doc_id": "PB-MM-DROPPED",
        "title": "Magenta Max Dropped Call Save Playbook",
        "content": "Offer promo code SAVE20 ($20/mo credit) for high-risk Magenta Max subscribers with dropped calls.",
        "doc_type": "playbook",
        "plan_tier": "Magenta Max",
        "risk_tier": "HIGH",
        "allowed_roles": ["analyst", "manager"]
      }
    ]
  }'

curl -sS -X POST "${APP_URL}/v1/knowledge/search" \
  -H "Content-Type: application/json" \
  -H "X-API-Key: <YOUR_PROD_API_KEY>" \
  -d '{
    "query": "Magenta Max dropped calls SAVE20",
    "caller_role": "analyst",
    "plan_tier": "Magenta Max",
    "limit": 5
  }'
```

---

## Querying Structured JSON Logs in Azure Log Analytics (KQL)

Open your Log Analytics Workspace (`law-api-ingestion-prod`) → **Logs** and run:

### Trace a single request end-to-end by `X-Request-ID`

```kusto
ContainerAppConsoleLogs_CL
| extend parsed = parse_json(Log_s)
| where parsed.request_id == "smoke-live-001"
| project TimeGenerated, level = parsed.level, logger = parsed.logger, message = parsed.message, status = parsed.status_code, duration_ms = parsed.duration_ms
| order by TimeGenerated asc
```

### Route latency (p50 / p95) and error rate over the last 24 hours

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

---

## Optional: Passwordless Continuous Deployment via GitHub OIDC

To let `.github/workflows/publish-image.yml` roll out new revisions automatically on merge to `main` without storing any Azure secrets in GitHub:

1. Create an Entra ID App Registration + Federated Credential for `repo:yikais520/api-ingestion-service:ref:refs/heads/main`.
2. Grant its Service Principal **`Contributor` scoped only to `rg-api-ingestion-prod`** (or a custom role limited to `Microsoft.App/containerApps/write`).
3. Set these five **Repository Variables** (non-secret) in GitHub → Settings → Secrets and variables → Actions → Variables:
   - `AZURE_CLIENT_ID`
   - `AZURE_TENANT_ID`
   - `AZURE_SUBSCRIPTION_ID`
   - `AZURE_RESOURCE_GROUP` (`rg-api-ingestion-prod`)
   - `AZURE_CONTAINER_APP_NAME` (`ca-api-ingestion-prod`)

---

## Clean Teardown

Because every Azure resource lives inside one Resource Group, destroying the stack is a single command:

```bash
cd infra/azure
terraform destroy
```
