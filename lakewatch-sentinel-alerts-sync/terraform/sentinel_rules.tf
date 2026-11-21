# Sentinel analytics and automation rules over the Lakewatch signals (enable_analytics_rules = true).

locals {
  analytics_rules = var.enable_analytics_rules ? 1 : 0
  fn              = var.parser_function_name

  # jsonencode() escapes the keys for KQL string literals; coalesce() needs two arguments at least,
  # the trailing "" keeps a one-key list valid
  user_expr = "coalesce(${join(", ", [for k in var.user_context_keys : "tostring(Context[${jsonencode(k)}])"])}, \"\")"
  ip_expr   = "coalesce(${join(", ", [for k in var.ip_context_keys : "tostring(Context[${jsonencode(k)}])"])}, \"\")"

  parser_parameters = ["lookback:timespan=1d"]
  # The lookback filter comes before the deduplication, so it limits the scan. A re-sent signal keeps its
  # first ingestion time (arg_min), so the scheduled rules don't select it again. ingestion_time() isn't
  # available after summarize, so it's kept as IngestionTime for the rules.
  parser_query = <<-KQL
    ${var.table_name}
    | where TimeGenerated > ago(lookback)
    | extend IngestionTime = ingestion_time()
    | summarize arg_min(IngestionTime, *) by SignalId
    | extend
        UserName = ${local.user_expr},
        SrcIp = ${local.ip_expr},
        SeverityScore = case(Severity == "Critical", 10, Severity == "High", 5,
                             Severity == "Medium", 3, Severity == "Low", 1, 0),
        SentinelSeverity = case(Severity == "Critical", "High",
                                Severity in ("High", "Medium", "Low"), Severity, "Informational"),
        // Lakewatch didn't raise an alert for the signal (e.g. suppression)
        Suppressed = AlertId == "suppressed"
    // The Lakewatch alert, or the rule for signals without an alert: one Sentinel alert and incident per key
    | extend GroupKey = iff(Suppressed or isempty(AlertId), strcat("rule:", RuleId), AlertId)
  KQL

  rule_names = {
    critical    = "${var.base_name}-critical-signal"
    high_medium = "${var.base_name}-high-medium-signal"
    risk_user   = "${var.base_name}-user-risk"
    risk_ip     = "${var.base_name}-ip-risk"
  }
}

# Signals with normalized entities, without re-sent duplicates
resource "azurerm_log_analytics_saved_search" "lakewatch_signals" {
  count                      = local.analytics_rules
  name                       = local.fn
  log_analytics_workspace_id = data.azurerm_log_analytics_workspace.this.id
  category                   = "Lakewatch"
  display_name               = "Lakewatch signals (normalized)"
  function_alias             = local.fn
  function_parameters        = local.parser_parameters
  query                      = local.parser_query

  depends_on = [azapi_resource.table]
}

data "azurerm_client_config" "current" {
}

locals {
  # One Sentinel alert per Lakewatch alert (per rule for suppressed signals). The 2h lookback matters for the
  # NRT rules: a full refresh or a backfill doesn't re-raise old alerts.
  severity_query = <<-KQL
    ${local.fn}(2h)
    | where %s
    | summarize arg_max(TimeGenerated, *), Signals = count() by GroupKey
  KQL

  severity_custom_details = {
    LakewatchAlertId = "AlertId"
    GroupKey         = "GroupKey"
    RuleName         = "RuleName"
    Severity         = "Severity"
    Signals          = "Signals"
  }

  # NRT rules process the newly ingested signals exactly once: no gaps or overlaps between runs
  severity_rules = var.enable_analytics_rules ? {
    critical = {
      title  = "Critical signal"
      filter = "Severity == \"Critical\""
    }
    high_medium = {
      title  = "High/Medium signal"
      filter = "Severity in (\"High\", \"Medium\")"
    }
  } : {}

  risk_entity_defs = {
    user = { column = "UserName", entity = "Account", identifier = "FullName", title = "User" }
    ip   = { column = "SrcIp", entity = "IP", identifier = "Address", title = "IP" }
  }
  risk_entities = var.enable_analytics_rules ? local.risk_entity_defs : {}

  # Fires when the entity got a new signal since the last run (hourly, with 15 minutes of overlap)
  risk_queries = { for k, e in local.risk_entity_defs : k => <<-KQL
    ${local.fn}(1d)
    | where isnotempty(${e.column})
    | summarize Risk = sum(SeverityScore), Rules = dcount(RuleName), RuleNames = make_set(RuleName, 20),
                Alerts = make_set(AlertId, 20), LastIngested = max(IngestionTime) by ${e.column}
    | where (Risk >= ${var.risk_threshold} or Rules >= ${var.distinct_rules_threshold}) and LastIngested > ago(75m)
  KQL
  }
}

resource "azurerm_sentinel_alert_rule_nrt" "severity" {
  for_each                   = local.severity_rules
  name                       = local.rule_names[each.key]
  display_name               = "Lakewatch - ${each.value.title}"
  description                = "A Lakewatch alert (or a rule's suppressed signals) with ${each.value.title}s"
  log_analytics_workspace_id = data.azurerm_log_analytics_workspace.this.id
  enabled                    = !var.pause_analytics_rules
  severity                   = "High"
  query                      = format(local.severity_query, each.value.filter)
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
      by_custom_details      = ["GroupKey"]
    }
  }

  depends_on = [azurerm_log_analytics_saved_search.lakewatch_signals]
}

# Many weak signals for one entity
resource "azurerm_sentinel_alert_rule_scheduled" "risk" {
  for_each                   = local.risk_entities
  name                       = local.rule_names["risk_${each.key}"]
  display_name               = "Lakewatch - ${each.value.title} risk"
  description                = "A ${each.value.title} with a high Lakewatch risk score or many distinct Lakewatch rules in 24 hours"
  log_analytics_workspace_id = data.azurerm_log_analytics_workspace.this.id
  enabled                    = !var.pause_analytics_rules
  severity                   = "Medium"
  query                      = local.risk_queries[each.key]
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
  name                       = uuidv5("url", "lakewatch-sentinel-alerts-sync/${var.base_name}/label")
  display_name               = "Lakewatch - label incidents"
  log_analytics_workspace_id = data.azurerm_log_analytics_workspace.this.id
  enabled                    = !var.pause_analytics_rules
  order                      = 1
  triggers_on                = "Incidents"
  triggers_when              = "Created"
  condition_json = jsonencode([{
    conditionType = "Property"
    conditionProperties = {
      propertyName = "IncidentRelatedAnalyticRuleIds"
      operator     = "Contains"
      propertyValues = concat(
        [for r in azurerm_sentinel_alert_rule_nrt.severity : r.id],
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
  name                       = uuidv5("url", "lakewatch-sentinel-alerts-sync/${var.base_name}/critical")
  display_name               = "Lakewatch - Critical"
  log_analytics_workspace_id = data.azurerm_log_analytics_workspace.this.id
  enabled                    = !var.pause_analytics_rules
  order                      = 2
  triggers_on                = "Incidents"
  triggers_when              = "Created"
  condition_json = jsonencode([{
    conditionType = "Property"
    conditionProperties = {
      propertyName   = "IncidentRelatedAnalyticRuleIds"
      operator       = "Contains"
      propertyValues = [azurerm_sentinel_alert_rule_nrt.severity["critical"].id]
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
