# Sentinel analytics and automation rules over the Lakewatch signals (enable_analytics_rules = true).

locals {
  analytics_rules = var.enable_analytics_rules ? 1 : 0

  # coalesce() needs two arguments at least: the trailing "" keeps a one-key list valid
  user_expr = "coalesce(${join(", ", [for k in var.user_context_keys : "tostring(Context[\"${k}\"])"])}, \"\")"
  ip_expr   = "coalesce(${join(", ", [for k in var.ip_context_keys : "tostring(Context[\"${k}\"])"])}, \"\")"

  # ingestion_time() isn't available after summarize, so it's kept as IngestionTime for the rules
  parser_query = <<-KQL
    ${var.table_name}
    | extend IngestionTime = ingestion_time()
    | summarize arg_max(IngestionTime, *) by SignalId
    | extend
        UserName = ${local.user_expr},
        SrcIp = ${local.ip_expr},
        SeverityScore = case(Severity == "Critical", 10, Severity == "High", 5,
                             Severity == "Medium", 3, Severity == "Low", 1, 0),
        SentinelSeverity = case(Severity == "Critical", "High",
                                Severity in ("High", "Medium", "Low"), Severity, "Informational")
  KQL
}

# Signals with normalized entities, without re-sent duplicates
resource "azurerm_log_analytics_saved_search" "lakewatch_signals" {
  count                      = local.analytics_rules
  name                       = "LakewatchSignals"
  log_analytics_workspace_id = data.azurerm_log_analytics_workspace.this.id
  category                   = "Lakewatch"
  display_name               = "Lakewatch signals (normalized)"
  function_alias             = "LakewatchSignals"
  query                      = local.parser_query

  depends_on = [azapi_resource.table]
}
