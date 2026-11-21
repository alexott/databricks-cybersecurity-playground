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

variable "enable_analytics_rules" {
  type        = bool
  default     = false
  description = "Create the parser function and the Sentinel analytics and automation rules (needs Sentinel on the workspace)"
}

variable "user_context_keys" {
  type        = list(string)
  default     = ["user", "user_name", "actor", "requester"]
  description = "Context keys with the user of a signal, the first non-empty one wins"

  validation {
    condition     = length(var.user_context_keys) > 0
    error_message = "user_context_keys must not be empty."
  }
}

variable "ip_context_keys" {
  type        = list(string)
  default     = ["src_ip", "source_ip"]
  description = "Context keys with the source IP of a signal, the first non-empty one wins"

  validation {
    condition     = length(var.ip_context_keys) > 0
    error_message = "ip_context_keys must not be empty."
  }
}

variable "parser_function_name" {
  type        = string
  default     = "LakewatchSignals"
  description = "Name of the parser function in the workspace (change it for a second deployment in one workspace)"
}

variable "risk_threshold" {
  type        = number
  default     = 15
  description = "Risk score (Critical 10, High 5, Medium 3, Low 1) of an entity in 24 hours that raises a risk alert"
}

variable "distinct_rules_threshold" {
  type        = number
  default     = 3
  description = "Number of distinct Lakewatch rules for an entity in 24 hours that raises a risk alert"
}

variable "critical_playbook_id" {
  type        = string
  default     = ""
  description = "Resource ID of a Logic App playbook to run for Critical incidents (none when empty)"
}

# Renamed: fails instead of silently enabling the rules of an old terraform.tfvars
variable "analytics_rules_enabled" {
  type        = bool
  default     = null
  description = "Deprecated: use pause_analytics_rules"

  validation {
    condition     = var.analytics_rules_enabled == null
    error_message = "analytics_rules_enabled was renamed to pause_analytics_rules (pause_analytics_rules = true disables the rules)."
  }
}

variable "pause_analytics_rules" {
  type        = bool
  default     = false
  description = "Keep the analytics and automation rules, disabled"
}
