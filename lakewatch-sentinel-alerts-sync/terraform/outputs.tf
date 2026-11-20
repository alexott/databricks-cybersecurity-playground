output "dce" {
  value       = azurerm_monitor_data_collection_endpoint.this.logs_ingestion_endpoint
  description = "Logs ingestion endpoint (bundle variable dce)"
}

output "dcr_id" {
  value       = azurerm_monitor_data_collection_rule.this.immutable_id
  description = "Immutable ID of the data collection rule (bundle variable dcr_id)"
}

output "dcs" {
  value       = local.stream_name
  description = "Stream name (bundle variable dcs)"
}

output "bundle_vars" {
  value       = "--var=dce=${azurerm_monitor_data_collection_endpoint.this.logs_ingestion_endpoint} --var=dcr_id=${azurerm_monitor_data_collection_rule.this.immutable_id} --var=dcs=${local.stream_name}"
  description = "Arguments for databricks bundle deploy"
}
