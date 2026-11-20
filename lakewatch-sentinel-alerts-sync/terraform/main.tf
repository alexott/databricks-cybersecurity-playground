locals {
  stream_name = "Custom-${var.table_name}"
  # Columns of the custom table and of the DCR stream; the Databricks pipeline sends the same names
  # (src/sentinel_mapping.py)
  columns = [
    { name = "TimeGenerated", type = "datetime" },
    { name = "CreatedAt", type = "datetime" },
    { name = "EventTime", type = "datetime" },
    { name = "SignalId", type = "string" },
    { name = "RuleId", type = "string" },
    { name = "RuleName", type = "string" },
    { name = "RuleVersion", type = "string" },
    { name = "Severity", type = "string" },
    { name = "Summary", type = "string" },
    { name = "Context", type = "dynamic" },
    { name = "AlertId", type = "string" },
    { name = "CatalogId", type = "string" },
    { name = "LakewatchCatalog", type = "string" },
  ]
}

data "azurerm_log_analytics_workspace" "this" {
  name                = var.log_analytics_workspace_name
  resource_group_name = var.rg_name
}

data "azuread_service_principal" "this" {
  client_id = var.sp_client_id
}

resource "azurerm_monitor_data_collection_endpoint" "this" {
  name                          = "${var.base_name}-dce"
  resource_group_name           = var.rg_name
  location                      = var.location
  public_network_access_enabled = true
  tags                          = var.tags
}

resource "azapi_resource" "table" {
  name      = var.table_name
  parent_id = data.azurerm_log_analytics_workspace.this.id
  type      = "Microsoft.OperationalInsights/workspaces/tables@2022-10-01"
  body = {
    properties = {
      schema = {
        name    = var.table_name
        columns = local.columns
      }
      retentionInDays      = var.retention_in_days
      totalRetentionInDays = var.retention_in_days
    }
  }
}

resource "azurerm_monitor_data_collection_rule" "this" {
  name                        = "${var.base_name}-dcr"
  resource_group_name         = var.rg_name
  location                    = var.location
  data_collection_endpoint_id = azurerm_monitor_data_collection_endpoint.this.id
  tags                        = var.tags

  destinations {
    log_analytics {
      workspace_resource_id = data.azurerm_log_analytics_workspace.this.id
      name                  = "lakewatch-signals"
    }
  }

  data_flow {
    streams       = [local.stream_name]
    destinations  = ["lakewatch-signals"]
    output_stream = local.stream_name
  }

  stream_declaration {
    stream_name = local.stream_name
    dynamic "column" {
      for_each = local.columns
      content {
        name = column.value.name
        type = column.value.type
      }
    }
  }

  # The output stream must exist
  depends_on = [azapi_resource.table]
}

resource "azurerm_role_assignment" "dcr" {
  scope                = azurerm_monitor_data_collection_rule.this.id
  role_definition_name = "Monitoring Metrics Publisher"
  principal_id         = data.azuread_service_principal.this.object_id
}

resource "azurerm_role_assignment" "dce" {
  count                = var.grant_dce_role ? 1 : 0
  scope                = azurerm_monitor_data_collection_endpoint.this.id
  role_definition_name = "Monitoring Metrics Publisher"
  principal_id         = data.azuread_service_principal.this.object_id
}
