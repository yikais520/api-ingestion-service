data "azurerm_client_config" "current" {}

resource "random_string" "kv_suffix" {
  length  = 6
  lower   = true
  upper   = false
  numeric = true
  special = false
}

locals {
  name_prefix = "${var.project_name}-${var.environment}"
  app_env     = var.environment == "prod" ? "production" : (var.environment == "staging" ? "staging" : "development")

  common_tags = {
    project     = var.project_name
    environment = var.environment
    managed_by  = "terraform"
  }
}

# ==============================================================================
# 1. Resource Group — single lifecycle boundary for clean management & teardown
# ==============================================================================
resource "azurerm_resource_group" "main" {
  name     = "rg-${local.name_prefix}"
  location = var.location
  tags     = local.common_tags
}

# ==============================================================================
# 2. Observability — Log Analytics Workspace + Workspace-based App Insights
# ==============================================================================
resource "azurerm_log_analytics_workspace" "main" {
  name                = "law-${local.name_prefix}"
  location            = azurerm_resource_group.main.location
  resource_group_name = azurerm_resource_group.main.name
  sku                 = "PerGB2018"
  retention_in_days   = var.log_retention_days
  daily_quota_gb      = var.log_daily_quota_gb
  tags                = local.common_tags
}

resource "azurerm_application_insights" "main" {
  name                = "appi-${local.name_prefix}"
  location            = azurerm_resource_group.main.location
  resource_group_name = azurerm_resource_group.main.name
  workspace_id        = azurerm_log_analytics_workspace.main.id
  application_type    = "web"
  tags                = local.common_tags
}

# ==============================================================================
# 3. Identity & Secrets — Least-Privilege Managed Identity + Key Vault RBAC
# ==============================================================================
resource "azurerm_user_assigned_identity" "app" {
  name                = "id-${local.name_prefix}"
  location            = azurerm_resource_group.main.location
  resource_group_name = azurerm_resource_group.main.name
  tags                = local.common_tags
}

resource "azurerm_key_vault" "main" {
  name                          = "kv-${var.project_short}-${var.environment}-${random_string.kv_suffix.result}"
  location                      = azurerm_resource_group.main.location
  resource_group_name           = azurerm_resource_group.main.name
  tenant_id                     = data.azurerm_client_config.current.tenant_id
  sku_name                      = "standard"
  rbac_authorization_enabled    = true
  soft_delete_retention_days    = 7
  purge_protection_enabled      = var.enable_key_vault_purge_protection
  public_network_access_enabled = true
  tags                          = local.common_tags
}

# Least-privilege RBAC: read-only access to secret values on this single vault.
# Never grant Contributor or Key Vault Administrator to an application workload.
resource "azurerm_role_assignment" "kv_secrets_user" {
  scope                = azurerm_key_vault.main.id
  role_definition_name = "Key Vault Secrets User"
  principal_id         = azurerm_user_assigned_identity.app.principal_id
}

# ==============================================================================
# 4. Serverless Container Hosting — Azure Container Apps (Scale-to-Zero)
# ==============================================================================
resource "azurerm_container_app_environment" "main" {
  name                       = "cae-${local.name_prefix}"
  location                   = azurerm_resource_group.main.location
  resource_group_name        = azurerm_resource_group.main.name
  log_analytics_workspace_id = azurerm_log_analytics_workspace.main.id
  tags                       = local.common_tags
}

resource "azurerm_container_app" "api" {
  name                         = "ca-${local.name_prefix}"
  container_app_environment_id = azurerm_container_app_environment.main.id
  resource_group_name          = azurerm_resource_group.main.name
  revision_mode                = "Single"
  tags                         = local.common_tags

  identity {
    type         = "UserAssigned"
    identity_ids = [azurerm_user_assigned_identity.app.id]
  }

  # Versionless Key Vault secret references populated out-of-band via Azure CLI
  # (zero plaintext secrets ever enter Terraform state or Git).
  secret {
    name                = "service-api-key"
    key_vault_secret_id = "${azurerm_key_vault.main.vault_uri}secrets/service-api-key"
    identity            = azurerm_user_assigned_identity.app.id
  }

  dynamic "secret" {
    for_each = var.enable_database_secret ? [1] : []
    content {
      name                = "database-url"
      key_vault_secret_id = "${azurerm_key_vault.main.vault_uri}secrets/database-url"
      identity            = azurerm_user_assigned_identity.app.id
    }
  }

  template {
    min_replicas = var.min_replicas
    max_replicas = var.max_replicas

    http_scale_rule {
      name                = "http-concurrency"
      concurrent_requests = "20"
    }

    container {
      name   = "api"
      image  = var.container_image
      cpu    = var.cpu
      memory = var.memory

      env {
        name  = "INGESTION_ENVIRONMENT"
        value = local.app_env
      }

      env {
        name  = "INGESTION_LOG_FORMAT"
        value = "json"
      }

      env {
        name  = "INGESTION_LOG_LEVEL"
        value = var.log_level
      }

      env {
        name  = "INGESTION_HOST"
        value = "0.0.0.0"
      }

      env {
        name  = "INGESTION_PORT"
        value = "8000"
      }

      # Drain in-flight HTTP requests within Azure Container Apps' 30s SIGTERM window.
      env {
        name  = "INGESTION_SHUTDOWN_TIMEOUT_SECONDS"
        value = "25"
      }

      # Allow pool min_size=0 so serverless Postgres (Neon) can auto-suspend when idle.
      env {
        name  = "INGESTION_DB_POOL_MIN_SIZE"
        value = "0"
      }

      env {
        name  = "INGESTION_DB_POOL_MAX_SIZE"
        value = "5"
      }

      env {
        name        = "INGESTION_SERVICE_API_KEY"
        secret_name = "service-api-key"
      }

      dynamic "env" {
        for_each = var.enable_database_secret ? [1] : []
        content {
          name        = "INGESTION_DATABASE_URL"
          secret_name = "database-url"
        }
      }

      startup_probe {
        transport               = "HTTP"
        port                    = 8000
        path                    = "/readyz"
        interval_seconds        = 5
        timeout                 = 5
        failure_count_threshold = 12
      }

      readiness_probe {
        transport               = "HTTP"
        port                    = 8000
        path                    = "/readyz"
        interval_seconds        = 15
        timeout                 = 5
        failure_count_threshold = 3
        success_count_threshold = 1
      }

      liveness_probe {
        transport               = "HTTP"
        port                    = 8000
        path                    = "/healthz"
        interval_seconds        = 30
        timeout                 = 5
        failure_count_threshold = 3
      }
    }
  }

  ingress {
    external_enabled           = true
    target_port                = 8000
    transport                  = "auto"
    allow_insecure_connections = false

    traffic_weight {
      percentage      = 100
      latest_revision = true
    }
  }

  depends_on = [azurerm_role_assignment.kv_secrets_user]
}

# ==============================================================================
# 5. FinOps Guardrail — Optional Monthly Resource Group Budget Alert
# ==============================================================================
resource "azurerm_consumption_budget_resource_group" "main" {
  count = var.budget_alert_email != null ? 1 : 0

  name              = "budget-${local.name_prefix}"
  resource_group_id = azurerm_resource_group.main.id
  amount            = var.monthly_budget_usd
  time_grain        = "Monthly"

  time_period {
    start_date = var.budget_start_date
  }

  notification {
    enabled        = true
    threshold      = 50.0
    operator       = "GreaterThan"
    contact_emails = [coalesce(var.budget_alert_email, "unused@example.com")]
  }

  notification {
    enabled        = true
    threshold      = 80.0
    operator       = "GreaterThan"
    contact_emails = [coalesce(var.budget_alert_email, "unused@example.com")]
  }
}
