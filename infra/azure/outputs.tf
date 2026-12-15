output "resource_group_name" {
  description = "Azure Resource Group containing the entire deployment."
  value       = azurerm_resource_group.main.name
}

output "key_vault_name" {
  description = "Name of the Azure Key Vault storing runtime secrets."
  value       = azurerm_key_vault.main.name
}

output "key_vault_uri" {
  description = "URI of the Azure Key Vault."
  value       = azurerm_key_vault.main.vault_uri
}

output "managed_identity_principal_id" {
  description = "Entra ID object/principal ID of the Container App's User-Assigned Managed Identity."
  value       = azurerm_user_assigned_identity.app.principal_id
}

output "log_analytics_workspace_id" {
  description = "Workspace ID for querying ContainerAppConsoleLogs_CL in Log Analytics."
  value       = azurerm_log_analytics_workspace.main.workspace_id
}

output "app_fqdn" {
  description = "Public HTTPS FQDN of the Azure Container App."
  value       = azurerm_container_app.api.ingress[0].fqdn
}

output "healthz_url" {
  description = "Public HTTPS process liveness endpoint."
  value       = "https://${azurerm_container_app.api.ingress[0].fqdn}/healthz"
}

output "readyz_url" {
  description = "Public HTTPS traffic readiness and database probe endpoint."
  value       = "https://${azurerm_container_app.api.ingress[0].fqdn}/readyz"
}
