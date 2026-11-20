variable "subscription_id" {
  type        = string
  description = "Azure subscription with the Log Analytics workspace"
}

variable "rg_name" {
  type        = string
  description = "Resource group of the Log Analytics workspace, where the new resources are created"
}

variable "location" {
  type        = string
  description = "Location of the new resources (the Log Analytics workspace location)"
}

variable "log_analytics_workspace_name" {
  type        = string
  description = "Name of the existing Log Analytics workspace (with Sentinel enabled)"
}

variable "base_name" {
  type        = string
  description = "Prefix of the names of the data collection endpoint and rule"
}

variable "table_name" {
  type        = string
  default     = "LakewatchSignals_CL"
  description = "Name of the custom table for Lakewatch signals (must end with _CL)"
}

variable "retention_in_days" {
  type        = number
  default     = 30
  description = "Retention (interactive and total) of the custom table"
}

variable "sp_client_id" {
  type        = string
  description = "Application (client) ID of the service principal that sends the signals"
}

variable "grant_dce_role" {
  type        = bool
  default     = false
  description = "Also grant Monitoring Metrics Publisher on the data collection endpoint (only the rule is required)"
}

variable "tags" {
  type        = map(string)
  default     = {}
  description = "Tags of the new resources"
}
