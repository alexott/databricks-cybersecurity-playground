# Synchronization of Lakewatch signals to Microsoft Sentinel

A Lakeflow Spark Declarative Pipeline that pushes new
Lakewatch signals to a Microsoft Sentinel (Log Analytics)
custom table, with the `ms-sentinel` sink of
[cyber-spark-data-connectors](https://github.com/alexott/cyber-spark-data-connectors). It's deployed
with a Databricks Asset Bundle; Terraform creates the Log Analytics side (data collection endpoint, data
collection rule, custom table, role assignment).

## How it works

```
<lakewatch_catalog>.__lakewatch.signals   view, batch read (full snapshot each update)
   │  dp.create_auto_cdc_from_snapshot_flow(keys=["signal_id"], stored_as_scd_type=1)
   ▼
signals_mirror                            streaming table with change data feed, in <catalog>.<schema>
   │  append flow: readChangeFeed, _change_type = 'insert', created_at >= start_from,
   │  Log Analytics column names
   ▼
sentinel                                  ms-sentinel sink → DCE → DCR → LakewatchSignals_CL
```

The signals view joins two internal tables, and a view with a join can't be read as a stream
(`UNEXPECTED_OPERATOR_IN_STREAMING_VIEW`), while sinks accept only streaming flows. So the pipeline
keeps a mirror of the view with snapshot Auto CDC, and streams the inserts from the mirror's change data
feed to Sentinel: every signal is sent once, when it first appears in the view.

A job runs the pipeline on a schedule (every 15 minutes by default).

| Column of `LakewatchSignals_CL` | Type | Source column |
|---|---|---|
| `TimeGenerated` | datetime | `created_at` |
| `CreatedAt` | datetime | `created_at` (Azure Monitor may replace a `TimeGenerated` older than ~2 days) |
| `EventTime` | datetime | `event_time` |
| `SignalId` | string | `signal_id` |
| `RuleId` | string | `rule_id` |
| `RuleName` | string | `rule_name` |
| `RuleVersion` | string | `rule_version` |
| `Severity` | string | `severity` |
| `Summary` | string | `summary` |
| `Context` | dynamic | `context`, parsed as `map<string,string>` |
| `AlertId` | string | `alert_id` |
| `CatalogId` | string | `catalog_id` |
| `LakewatchCatalog` | string | the Lakewatch catalog name |

## Prerequisites

- A Lakewatch v2 catalog, and `SELECT` on its `__lakewatch.signals` view for the identity that runs the
  pipeline (the bundle deployer, or the `run_as` identity).
- A Log Analytics workspace (with Microsoft Sentinel), and permissions to create resources in its
  resource group and role assignments.
- An Entra ID service principal for sending data, and a Databricks secret scope with its application
  (client) ID and secret. Only the client secret authentication is supported here.
- Terraform, the Azure CLI (logged in), and the Databricks CLI.

## Deployment

### 1. Log Analytics resources

```sh
cd terraform
cp terraform.tfvars.example terraform.tfvars   # fill in the IDs and names
terraform init
terraform apply
terraform output bundle_vars
```

| Variable | Default | Description |
|---|---|---|
| `subscription_id` | | Subscription of the Log Analytics workspace |
| `rg_name` | | Resource group of the workspace; the new resources are created there |
| `location` | | Location of the new resources |
| `log_analytics_workspace_name` | | Existing Log Analytics workspace |
| `base_name` | | Prefix of the DCE and DCR names |
| `table_name` | `LakewatchSignals_CL` | Custom table |
| `retention_in_days` | `30` | Retention of the custom table |
| `sp_client_id` | | Application (client) ID of the service principal |
| `grant_dce_role` | `false` | Also grant `Monitoring Metrics Publisher` on the DCE (the DCR grant is enough) |
| `tags` | `{}` | Tags of the new resources |

Outputs: `dce`, `dcr_id`, `dcs`, and `bundle_vars` (the three as `--var` arguments).

### 2. Pipeline and job

Pass the variables with `--var`, or put them into `.databricks/bundle/<target>/variable-overrides.json`
(git-ignored), for example:

```json
{
  "tenant_id": "<tenant ID>",
  "client_id_key": "<secret key with the client ID>",
  "client_secret_key": "<secret key with the secret>",
  "dce": "<terraform output dce>",
  "dcr_id": "<terraform output dcr_id>",
  "start_from": "2026-11-19"
}
```

```sh
databricks bundle deploy -t prod-az
databricks bundle run lakewatch_sentinel_sync -t prod-az
```

The `dev` target deploys in development mode with a paused schedule; set `lakewatch_catalog`, `catalog`
and `secret_scope` for it. `prod-az` is the target of the test workspace.

| Variable | Default | Description |
|---|---|---|
| `lakewatch_catalog` | | Lakewatch catalog |
| `signals_table` | `<lakewatch_catalog>.__lakewatch.signals` | Signals view |
| `start_from` | empty (all signals) | Forward only signals created at or after this ISO 8601 timestamp (UTC if no offset) |
| `catalog` | | Catalog of the pipeline schema |
| `schema` | `lakewatch_sentinel_sync` | Schema of the mirror, created by the bundle |
| `tenant_id` | | Entra ID tenant of the service principal |
| `secret_scope` | | Secret scope with the service principal credentials |
| `client_id_key` | | Secret key with the application (client) ID |
| `client_secret_key` | | Secret key with the secret |
| `dce` | | Terraform output `dce` |
| `dcr_id` | | Terraform output `dcr_id` |
| `dcs` | `Custom-LakewatchSignals_CL` | Terraform output `dcs` |
| `connector_version` | `0.0.10` | Version of cyber-spark-data-connectors |
| `schedule` | `0 */15 * * * ?` | Quartz cron schedule of the job |
| `timezone` | `UTC` | Time zone of the schedule |
| `pause_status` | `UNPAUSED` (`PAUSED` in `dev`) | Schedule status |

## Behaviour

- The first update mirrors all signals and sends those created at or after `start_from` (all signals when
  it's empty). Use it to avoid sending the whole history.
- `start_from` is checked as the stream reads the change feed: lowering it later doesn't send the
  signals that were skipped (the stream is past them), raising it sends fewer new signals. A malformed
  value fails the update.
- Only new signals are sent. A later change of a signal (e.g. its `alert_id`) isn't sent again.
- **A full refresh of the pipeline sends all signals again** (subject to `start_from`): sinks only
  append, and Log Analytics has no deduplication. Use `SignalId` to deduplicate in queries if needed.
- The connector doesn't retry failed uploads: a failed upload fails the update, and the next run
  restarts from the last checkpoint, so some signals may be sent twice.

## Querying in Sentinel

```kql
LakewatchSignals_CL
| where TimeGenerated > ago(1d)
| extend src_ip = tostring(Context.src_ip)
| summarize signals = count(), rules = make_set(RuleName) by Severity, src_ip
```

## Development

```sh
poetry install --with test
poetry run pytest
```

## Follow-ups

- A Sentinel scheduled analytics rule that creates incidents from `LakewatchSignals_CL` (severity
  mapping, entities from `Context`, link to the Lakewatch alert).
- Synchronization of Lakewatch alerts (rather than signals) through the Lakewatch REST API.
