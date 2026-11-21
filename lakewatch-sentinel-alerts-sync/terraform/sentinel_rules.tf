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
                                Severity in ("High", "Medium", "Low"), Severity, "Informational"),
        // Lakewatch didn't raise an alert for the signal (e.g. suppression)
        Suppressed = AlertId == "suppressed"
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

data "azurerm_client_config" "current" {
}

locals {
  # One Sentinel alert per Lakewatch alert; suppressed signals have no alert and only count for the risk rules.
  # The age bound matters for the NRT rule (no query_period): a full refresh or a backfill doesn't re-raise old alerts.
  severity_query = <<-KQL
    LakewatchSignals()
    | where TimeGenerated > ago(2h) and not(Suppressed) and %s
    | summarize arg_max(TimeGenerated, *), Signals = count() by AlertId
  KQL

  severity_custom_details = {
    LakewatchAlertId = "AlertId"
    RuleName         = "RuleName"
    Severity         = "Severity"
    Signals          = "Signals"
  }

  risk_entities = var.enable_analytics_rules ? {
    user = { column = "UserName", entity = "Account", identifier = "FullName", title = "User" }
    ip   = { column = "SrcIp", entity = "IP", identifier = "Address", title = "IP" }
  } : {}
}

resource "azurerm_sentinel_alert_rule_nrt" "critical" {
  count                      = local.analytics_rules
  enabled                    = var.analytics_rules_enabled
  name                       = "lakewatch-critical-signal"
  display_name               = "Lakewatch - Critical signal"
  description                = "A Lakewatch alert with Critical signals"
  log_analytics_workspace_id = data.azurerm_log_analytics_workspace.this.id
  severity                   = "High"
  query                      = format(local.severity_query, "Severity == \"Critical\"")
  custom_details             = local.severity_custom_details

  entity_mapping {
    entity_type = "Account"
    field_mapping {
      identifier  = "FullName"
      column_name = "UserName"
    }
  }
  entity_mapping {
    entity_type = "IP"
    field_mapping {
      identifier  = "Address"
      column_name = "SrcIp"
    }
  }

  event_grouping {
    aggregation_method = "AlertPerResult"
  }

  alert_details_override {
    display_name_format  = "Lakewatch: {{Summary}}"
    severity_column_name = "SentinelSeverity"
  }

  incident {
    create_incident_enabled = true
    grouping {
      enabled                = true
      lookback_duration      = "P1D"
      entity_matching_method = "Selected"
      by_custom_details      = ["LakewatchAlertId"]
    }
  }

  depends_on = [azurerm_log_analytics_saved_search.lakewatch_signals]
}

resource "azurerm_sentinel_alert_rule_scheduled" "high_medium" {
  count                      = local.analytics_rules
  enabled                    = var.analytics_rules_enabled
  name                       = "lakewatch-high-medium-signal"
  display_name               = "Lakewatch - High/Medium signal"
  description                = "A Lakewatch alert with High or Medium signals"
  log_analytics_workspace_id = data.azurerm_log_analytics_workspace.this.id
  severity                   = "High"
  # The signals are selected by ingestion time: TimeGenerated (created_at) lags behind it (see README)
  query             = format(local.severity_query, "Severity in (\"High\", \"Medium\") and IngestionTime > ago(20m)")
  query_frequency   = "PT15M"
  query_period      = "PT2H"
  trigger_operator  = "GreaterThan"
  trigger_threshold = 0
  custom_details    = local.severity_custom_details

  entity_mapping {
    entity_type = "Account"
    field_mapping {
      identifier  = "FullName"
      column_name = "UserName"
    }
  }
  entity_mapping {
    entity_type = "IP"
    field_mapping {
      identifier  = "Address"
      column_name = "SrcIp"
    }
  }

  event_grouping {
    aggregation_method = "AlertPerResult"
  }

  alert_details_override {
    display_name_format  = "Lakewatch: {{Summary}}"
    severity_column_name = "SentinelSeverity"
  }

  incident {
    create_incident_enabled = true
    grouping {
      enabled                = true
      lookback_duration      = "P1D"
      entity_matching_method = "Selected"
      by_custom_details      = ["LakewatchAlertId"]
    }
  }

  depends_on = [azurerm_log_analytics_saved_search.lakewatch_signals]
}

# Many weak signals for one entity: fires when the entity got a new signal since the last run
resource "azurerm_sentinel_alert_rule_scheduled" "risk" {
  for_each                   = local.risk_entities
  enabled                    = var.analytics_rules_enabled
  name                       = "lakewatch-${each.key}-risk"
  display_name               = "Lakewatch - ${each.value.title} risk"
  description                = "A ${each.value.title} with a high Lakewatch risk score or many distinct Lakewatch rules in 24 hours"
  log_analytics_workspace_id = data.azurerm_log_analytics_workspace.this.id
  severity                   = "Medium"
  query                      = <<-KQL
    LakewatchSignals()
    | where TimeGenerated > ago(24h) and isnotempty(${each.value.column})
    | summarize Risk = sum(SeverityScore), Rules = dcount(RuleName), RuleNames = make_set(RuleName, 20),
                Alerts = make_set(AlertId, 20), LastIngested = max(IngestionTime) by ${each.value.column}
    | where (Risk >= ${var.risk_threshold} or Rules >= ${var.distinct_rules_threshold}) and LastIngested > ago(65m)
  KQL
  query_frequency            = "PT1H"
  query_period               = "P1D"
  trigger_operator           = "GreaterThan"
  trigger_threshold          = 0
  custom_details = {
    Risk      = "Risk"
    Rules     = "Rules"
    RuleNames = "RuleNames"
    Alerts    = "Alerts"
  }

  entity_mapping {
    entity_type = each.value.entity
    field_mapping {
      identifier  = each.value.identifier
      column_name = each.value.column
    }
  }

  event_grouping {
    aggregation_method = "AlertPerResult"
  }

  alert_details_override {
    display_name_format = "Lakewatch: risk {{Risk}} for {{${each.value.column}}}"
  }

  incident {
    create_incident_enabled = true
    grouping {
      enabled                = true
      lookback_duration      = "P1D"
      entity_matching_method = "Selected"
      by_entities            = [each.value.entity]
    }
  }

  depends_on = [azurerm_log_analytics_saved_search.lakewatch_signals]
}

resource "azurerm_sentinel_automation_rule" "label" {
  count                      = local.analytics_rules
  enabled                    = var.analytics_rules_enabled
  name                       = uuidv5("url", "lakewatch-sentinel-alerts-sync/label")
  display_name               = "Lakewatch - label incidents"
  log_analytics_workspace_id = data.azurerm_log_analytics_workspace.this.id
  order                      = 1
  triggers_on                = "Incidents"
  triggers_when              = "Created"
  condition_json = jsonencode([{
    conditionType = "Property"
    conditionProperties = {
      propertyName = "IncidentRelatedAnalyticRuleIds"
      operator     = "Contains"
      propertyValues = concat(
        [azurerm_sentinel_alert_rule_nrt.critical[0].id, azurerm_sentinel_alert_rule_scheduled.high_medium[0].id],
        [for r in azurerm_sentinel_alert_rule_scheduled.risk : r.id],
      )
    }
  }])

  action_incident {
    order  = 1
    labels = ["Lakewatch"]
  }
}

resource "azurerm_sentinel_automation_rule" "critical" {
  count                      = local.analytics_rules
  enabled                    = var.analytics_rules_enabled
  name                       = uuidv5("url", "lakewatch-sentinel-alerts-sync/critical")
  display_name               = "Lakewatch - Critical"
  log_analytics_workspace_id = data.azurerm_log_analytics_workspace.this.id
  order                      = 2
  triggers_on                = "Incidents"
  triggers_when              = "Created"
  condition_json = jsonencode([{
    conditionType = "Property"
    conditionProperties = {
      propertyName   = "IncidentRelatedAnalyticRuleIds"
      operator       = "Contains"
      propertyValues = [azurerm_sentinel_alert_rule_nrt.critical[0].id]
    }
  }])

  action_incident {
    order  = 1
    labels = ["Lakewatch-Critical"]
    status = "Active"
  }

  # Placeholder: set critical_playbook_id to run a playbook (see README)
  dynamic "action_playbook" {
    for_each = var.critical_playbook_id == "" ? [] : [var.critical_playbook_id]
    content {
      order        = 2
      logic_app_id = action_playbook.value
      tenant_id    = data.azurerm_client_config.current.tenant_id
    }
  }
}
