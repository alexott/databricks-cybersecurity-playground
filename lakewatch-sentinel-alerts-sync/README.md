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
   │  temporary view signals_snapshot: one row per signal_id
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
feed to Sentinel: every signal is sent once, when it first appears in the view. The view can return the
same signal twice (seen on a test catalog: 1 identical duplicate in about 40,000 rows), and snapshot Auto
CDC fails on duplicate keys (`APPLY_CHANGES_FROM_SNAPSHOT_ERROR.DUPLICATE_KEY_VIOLATION`), so the snapshot
keeps one row per `signal_id`, preferring a row with an `alert_id`.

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

## Sentinel analytics rules

With `enable_analytics_rules = true` (needs Microsoft Sentinel on the workspace), Terraform also creates:

| Resource | What it does |
|---|---|
| Function `LakewatchSignals(lookback)` | Signals of the last `lookback` (default `1d`) without re-sent duplicates (the first copy of each `SignalId`), with `UserName` and `SrcIp` taken from `Context`, `SeverityScore` (Critical 10, High 5, Medium 3, Low 1), `SentinelSeverity` (Critical becomes High), `Suppressed`, `GroupKey`, and `IngestionTime` |
| `Lakewatch - Critical signal` (NRT) | One alert per `GroupKey` with Critical signals: the Lakewatch alert, or the rule for suppressed signals; incidents grouped by `GroupKey` (24h) |
| `Lakewatch - High/Medium signal` (every 15 minutes) | The same for High and Medium signals |
| `Lakewatch - User risk`, `Lakewatch - IP risk` (hourly) | A user or IP with a risk score of `risk_threshold` or more, or `distinct_rules_threshold` or more distinct rules, in 24 hours; incidents grouped by entity (24h) |
| Automation `Lakewatch - label incidents` | Label `Lakewatch` on their incidents |
| Automation `Lakewatch - Critical` | Label `Lakewatch-Critical`, status Active, and the playbook `critical_playbook_id` if set |

| Variable | Default | Description |
|---|---|---|
| `enable_analytics_rules` | `false` | Create the function and the rules |
| `pause_analytics_rules` | `false` | Keep the rules, disabled (replaces `analytics_rules_enabled`, which now fails when it's set) |
| `user_context_keys` | `["user", "user_name", "actor", "requester"]` | `Context` keys with the user, the first non-empty one wins |
| `ip_context_keys` | `["src_ip", "source_ip"]` | `Context` keys with the source IP |
| `risk_threshold` | `15` | Risk score of the risk rules |
| `distinct_rules_threshold` | `3` | Distinct rules of the risk rules |
| `critical_playbook_id` | empty | Logic App playbook for Critical incidents |
| `parser_function_name` | `LakewatchSignals` | Name of the function |

Things to know:

- **Suppressed signals.** Lakewatch sets `alert_id = "suppressed"` on signals that don't raise a Lakewatch
  alert (on the test catalog: all Low ones and part of the others). Suppressed Critical, High and Medium
  signals raise alerts grouped per Lakewatch rule (`GroupKey = rule:<RuleId>`, also used for signals without
  an alert ID), so a burst of them goes into one incident per rule and severity rule (for 24 hours after the
  incident's first alert, up to 150 alerts). The risk rules count all signals.
- **Ingestion time, not `TimeGenerated`.** `TimeGenerated` is the signal's `created_at`, which is behind the
  ingestion time (by up to ~25 minutes with the default schedule). The Critical rule is a near-real-time
  rule, which processes the newly ingested signals once a minute; the High/Medium rule runs every 15 minutes
  over the signals ingested in the last 20 minutes (the overlap covers its scheduling delay: a signal in it
  gives a second alert in the same incident). Both only consider signals created in the last 2 hours, so a
  backfill with `start_from` in the past, a full refresh, or signals after a sync outage of more than 2 hours
  don't raise alerts. The risk rules see 24 hours of signals, and fire when the entity got a new signal in
  the last 75 minutes (they run hourly).
- **Re-sent signals** (a full refresh, a retried upload) count once in the risk rules and the High/Medium
  rule. The Critical rule sees a re-sent signal of the last 2 hours as new: its alert usually joins the open
  incident (a closed incident isn't reopened).
- **Alert limits per run:** 30 for the near-real-time Critical rule (more results give 29 alerts and one
  summary alert; on the test catalog, a sync batch had up to 14 Critical Lakewatch alerts), 150 for the
  scheduled rules (a sync batch had up to 86 High/Medium Lakewatch alerts).
- **Entities.** Signals without a user or IP key in `Context` still raise severity alerts, without entities.
  Add keys to `user_context_keys`/`ip_context_keys` for the rules you have.
- **The playbook is a placeholder.** To run one, create a Logic App with the Microsoft Sentinel incident
  trigger, give Microsoft Sentinel the `Microsoft Sentinel Automation Contributor` role on its resource
  group, and set `critical_playbook_id` to its resource ID.
- **Several deployments in one workspace** need different `base_name`, `table_name` and
  `parser_function_name` values (rule names come from `base_name`).
- **Ad-hoc queries:** `LakewatchSignals(7d)` limits the scan to 7 days; `LakewatchSignals()` scans 1 day.
- **Sync failures** are reported by the job, not by Sentinel: set the bundle variable `notification_emails`
  (a list, so put it into `variable-overrides.json`).

### Testing the rules

`scripts/send_test_signals.py` sends synthetic signals (`LakewatchCatalog = "synthetic-test"`) through the
DCR: one Critical signal without entities, one High signal, one suppressed High signal, and 15 suppressed
Low signals of
`risk-user@synthetic.test` / `203.0.113.7` over 3 rules (risk score 15). With the service principal in
`AZURE_TENANT_ID`, `AZURE_CLIENT_ID`, `AZURE_CLIENT_SECRET`:

```sh
.venv/bin/python scripts/send_test_signals.py \
  --dce "$(terraform -chdir=terraform output -raw dce)" \
  --dcr-id "$(terraform -chdir=terraform output -raw dcr_id)"
```

`--alert-id <Critical alert ID>` reuses a Lakewatch alert ID, to check that the new alert joins the
existing incident. Exclude the synthetic signals in queries with `where LakewatchCatalog != "synthetic-test"`.

## Development

```sh
uv sync
uv run pytest
```

The tests of the Sentinel rules render the KQL with `terraform console`: they need `terraform init` in
`terraform/`, and are skipped otherwise.

## Follow-ups

- More Sentinel rules: correlation with other sources (threat intelligence, `SigninLogs`, Defender
  `SecurityAlert`), rule sequences defined in a watchlist, anomalies of the signal volume per rule.
- MITRE ATT&CK tactics and techniques of the signals (from the Lakewatch rules), for Sentinel's tactic fields
  and tactic-based correlation.
- Synchronization of Lakewatch alerts (rather than signals) through the Lakewatch REST API.
