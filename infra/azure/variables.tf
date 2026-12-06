variable "subscription_id" {
  description = "Azure subscription ID. Leave null to inherit from ARM_SUBSCRIPTION_ID or az login."
  type        = string
  default     = null
}

variable "project_name" {
  description = "Workload name used for Azure resource naming."
  type        = string
  default     = "api-ingestion"
}

variable "project_short" {
  description = "Short alphanumeric prefix (<= 10 chars) used for globally unique Key Vault names."
  type        = string
  default     = "apiingest"

  validation {
    condition     = can(regex("^[a-z][a-z0-9]{2,9}$", var.project_short))
    error_message = "project_short must be 3-10 lowercase alphanumeric characters starting with a letter."
  }
}

variable "environment" {
  description = "Deployment environment label (dev, staging, prod)."
  type        = string
  default     = "prod"

  validation {
    condition     = contains(["dev", "staging", "prod"], var.environment)
    error_message = "environment must be one of: dev, staging, prod."
  }
}

variable "location" {
  description = "Azure region for all deployed resources."
  type        = string
  default     = "westus2"
}

variable "container_image" {
  description = "Container image URI to deploy (defaults to free GHCR public package)."
  type        = string
  default     = "ghcr.io/yikais520/api-ingestion-service:latest"
}

variable "cpu" {
  description = "vCPU allocation per Container App replica."
  type        = number
  default     = 0.25
}

variable "memory" {
  description = "Memory allocation per Container App replica (must pair validly with cpu)."
  type        = string
  default     = "0.5Gi"
}

variable "min_replicas" {
  description = "Minimum replica count. Set to 0 for true scale-to-zero (~$0/mo when idle)."
  type        = number
  default     = 0
}

variable "max_replicas" {
  description = "Maximum replica count under burst traffic."
  type        = number
  default     = 3
}

variable "enable_database_secret" {
  description = "Mount Key Vault secret 'database-url' as INGESTION_DATABASE_URL (Neon/Supabase pgvector)."
  type        = bool
  default     = true
}

variable "log_level" {
  description = "Application log level (DEBUG, INFO, WARNING, ERROR, CRITICAL)."
  type        = string
  default     = "INFO"
}

variable "log_retention_days" {
  description = "Azure Log Analytics retention period in days (minimum 30 on PerGB2018)."
  type        = number
  default     = 30
}

variable "log_daily_quota_gb" {
  description = "Daily Log Analytics ingestion cap in GB to stay within the 5 GB/month free tier."
  type        = number
  default     = 0.15
}

variable "enable_key_vault_purge_protection" {
  description = "Enable 90-day purge protection on Key Vault. Keep false for study teardown; true in enterprise prod."
  type        = bool
  default     = false
}

variable "monthly_budget_usd" {
  description = "Monthly cost alert threshold in USD for the resource group."
  type        = number
  default     = 10
}

variable "budget_alert_email" {
  description = "Optional email address to receive 50% and 80% monthly budget alerts."
  type        = string
  default     = null
}

variable "budget_start_date" {
  description = "First-of-month RFC3339 start date for the monthly Azure Consumption budget."
  type        = string
  default     = "2026-12-01T00:00:00Z"
}
