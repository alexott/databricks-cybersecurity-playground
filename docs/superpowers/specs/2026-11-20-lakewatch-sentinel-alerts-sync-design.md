# lakewatch-sentinel-alerts-sync — design

Date: 2026-11-20

## Goal

A small working demo, in `lakewatch-sentinel-alerts-sync/`, that synchronizes Lakewatch v2 signals to
Microsoft Sentinel (a Log Analytics custom table) with the `ms-sentinel` sink of
[cyber-spark-data-connectors](https://github.com/alexott/cyber-spark-data-connectors):

- a Lakeflow Spark Declarative Pipeline does the sync;
- it is deployed with a Databricks Asset Bundle, and everything is configurable with bundle variables:
  authentication, schedule, DCE/DCR/stream, Lakewatch catalog, start timestamp;
- Terraform creates the Log Analytics side: DCE, DCR, custom table, role assignments.

Out of scope (follow-ups):

- A Sentinel scheduled analytics rule that turns `LakewatchSignals_CL` rows into Sentinel
  alerts/incidents (severity mapping, entities from `Context`, `AlertId` link).
- Syncing Lakewatch **alerts** (not signals) through the Lakewatch v2 REST API, probably as a
  streaming data source in cyber-spark-data-connectors itself.

## Decisions

| Topic | Decision |
|---|---|
| Source | `<lakewatch_catalog>.__lakewatch.signals` (a view) |
| Incremental read | Snapshot Auto CDC mirror + change data feed of the mirror (see below) |
| Destination | Log Analytics custom table `LakewatchSignals_CL`, custom table only |
| Authentication | Service principal client id + secret from a Databricks secret scope (the only reliable option) |
| `start_from` | Applied between the mirror and the sink; the mirror is always a full copy |
| Compute | Serverless, triggered pipeline, scheduled by a job (default every 15 minutes) |
| Language | Python (sinks are Python-only), modern `pyspark.pipelines` API |
| Log Analytics workspace | Existing (`sentinel-poc` in `alexott-fe-rg` for the test), looked up, not created |

### Why a snapshot CDC mirror

`__lakewatch.signals` is a view: a `LEFT JOIN` of
`system.__internal_lakewatch.signals_<catalog_id>` with `signals_to_alert_<catalog_id>`. The
underlying tables are not readable by users (`INSUFFICIENT_PERMISSIONS`), and a streaming read of the
view fails with `UNEXPECTED_OPERATOR_IN_STREAMING_VIEW` (a streaming view may contain only SELECT,
WHERE, UNION ALL). Sinks accept only streaming append flows, so the view is made incremental in the
pipeline:

1. `dp.create_auto_cdc_from_snapshot_flow` keeps `signals_mirror` (SCD type 1, key `signal_id`) in
   sync with a batch read of the view on every update.
2. `signals_mirror` has `delta.enableChangeDataFeed = true`; an append flow reads its change feed,
   keeps `_change_type = 'insert'` rows, and writes them to the sink.

Verified with a throwaway pipeline on `az-alexott` (2026-11-20) against `lwv2_aottdb`: a run with a
cutoff (548 signals), a run without it (+2473 new rows, 3021 total, all distinct), and a run without
changes (+0 rows).

## 1. Pipeline

```
<signals_table>                      view, batch read (full snapshot each update)
   │  dp.create_auto_cdc_from_snapshot_flow(keys=["signal_id"], stored_as_scd_type=1)
   ▼
signals_mirror                       streaming table, CDF on, in ${catalog}.${schema}
   │  @dp.append_flow: readStream + readChangeFeed
   │    _change_type = 'insert' AND (start_from = '' OR created_at >= start_from)
   │    → Log Analytics column names
   ▼
sentinel                             dp.create_sink(format="ms-sentinel")
```

Source file `src/lakewatch_sentinel_sync.py` (pipeline code) and `src/sentinel_mapping.py` (a pure
function that selects and renames the columns, unit-tested). The pipeline file:

- registers `MicrosoftSentinelDataSource` (`spark.dataSource.register`);
- reads its settings with `spark.conf.get` (pipeline `configuration`, section 2);
- reads the SP id and secret with `dbutils.secrets.get(secret_scope, key)`;
- `dp.create_sink("sentinel", "ms-sentinel", {"dce", "dcr_id", "dcs", "tenant_id", "client_id",
  "client_secret"})`.

### Column mapping

| Log Analytics column | Type | Source |
|---|---|---|
| `TimeGenerated` | datetime | `created_at` |
| `CreatedAt` | datetime | `created_at` (kept: Azure Monitor may replace a `TimeGenerated` older than ~2 days, which matters for the first backfill) |
| `EventTime` | datetime | `event_time` |
| `SignalId` | string | `signal_id` |
| `RuleId` | string | `rule_id` |
| `RuleName` | string | `rule_name` |
| `RuleVersion` | string | `rule_version` |
| `Severity` | string | `severity` |
| `Summary` | string | `summary` |
| `Context` | dynamic | `from_json(context, 'map<string,string>')`, sent as a JSON object |
| `AlertId` | string | `alert_id` |
| `CatalogId` | string | `catalog_id` |
| `LakewatchCatalog` | string | the configured Lakewatch catalog name (literal) |

`context` is parsed on the Databricks side: the connector serializes rows with
`row.asDict(recursive=True)`, so a map column arrives as a JSON object and fills the `dynamic`
column without a DCR transformation. On `lwv2_aottdb` every `context` (3021 of 3021) is a flat JSON
object with string values, so `map<string,string>` loses nothing; a malformed value becomes `null`.

### Behaviour

- The first update mirrors every signal and forwards those with `created_at >= start_from` (all
  of them when `start_from` is empty).
- `start_from` is checked against each change-feed row as the stream reads it. Lowering it later
  does not re-send signals already skipped (the checkpoint has passed them); raising it forwards
  fewer future signals.
- Only inserts are forwarded: a later change of a signal's `alert_id` is not sent again.
- A full refresh re-sends all forwarded signals (sinks only append). The README warns about it.
- The connector does not retry uploads. A failed upload fails the update; the next run restarts
  from the checkpoint, so a batch may be sent twice (at-least-once).

## 2. Bundle

```
lakewatch-sentinel-alerts-sync/
  databricks.yml
  resources/
    variables.yml
    lakewatch_sentinel_sync.schema.yml
    lakewatch_sentinel_sync.pipeline.yml
    lakewatch_sentinel_sync.job.yml
  src/
    lakewatch_sentinel_sync.py
    sentinel_mapping.py
  tests/
    test_sentinel_mapping.py
  terraform/          (section 3)
  pyproject.toml
  README.md
```

### Variables

| Variable | Default | Purpose |
|---|---|---|
| `lakewatch_catalog` | — | Lakewatch catalog (where `__lakewatch.signals` lives) |
| `signals_table` | `${var.lakewatch_catalog}.__lakewatch.signals` | Override if the view is elsewhere |
| `start_from` | `""` | Forward only signals with `created_at >=` this ISO timestamp |
| `catalog` | — | Catalog of the pipeline schema |
| `schema` | `lakewatch_sentinel_sync` | Schema of `signals_mirror` (created by the bundle) |
| `tenant_id` | — | Entra ID tenant |
| `secret_scope` | — | Secret scope with the SP credentials |
| `client_id_key` | — | Secret key holding the SP application (client) id |
| `client_secret_key` | — | Secret key holding the SP secret |
| `dce` | — | DCE logs ingestion endpoint (Terraform output) |
| `dcr_id` | — | DCR immutable id (Terraform output) |
| `dcs` | `Custom-LakewatchSignals_CL` | DCR stream name (Terraform output) |
| `connector_version` | `0.0.10` | Version of `cyber-spark-data-connectors` |
| `schedule` | `"0 */15 * * * ?"` | Quartz cron of the job |
| `timezone` | `UTC` | Time zone of the schedule |
| `pause_status` | `UNPAUSED` | `PAUSED` or `UNPAUSED` (the `dev` target sets `PAUSED`) |

### Resources

- Schema `${var.schema}` in `${var.catalog}`.
- Pipeline `lakewatch_sentinel_sync`: serverless, not continuous, catalog/schema from the schema
  resource, `environment.dependencies: ["cyber-spark-data-connectors==${var.connector_version}"]`,
  `configuration` carries every variable the code reads (`signals_table`, `lakewatch_catalog`,
  `start_from`, `tenant_id`, `secret_scope`, `client_id_key`, `client_secret_key`, `dce`, `dcr_id`,
  `dcs`).
- Job `lakewatch_sentinel_sync`: one `pipeline_task`, cron schedule from the variables,
  `max_concurrent_runs: 1`.

### Targets

- `dev` (default): development mode, `pause_status: PAUSED`.
- `prod-az`: production mode, profile `az-alexott`, `catalog: cybersecurity`,
  `lakewatch_catalog: lwv2_aottdb`, root path under the user's `.bundle` folder (as in
  `vuln-info-ingest`). Values that identify the tenant, SP, DCE and DCR are not committed: they are
  passed with `--var` or in `.databricks/bundle/<target>/variable-overrides.json` (git-ignored).

## 3. Terraform (`terraform/`)

Providers: `azurerm` ~> 4.0, `azapi` ~> 2.0, `azuread`. No Databricks provider.

| File | Content |
|---|---|
| `providers.tf` | Providers and versions |
| `variables.tf` | Variables below |
| `main.tf` | `data.azurerm_log_analytics_workspace`, `data.azuread_service_principal`, DCE, table, DCR, role assignments |
| `outputs.tf` | `dce`, `dcr_id`, `dcs`, `bundle_vars` |
| `terraform.tfvars.example` | Example values; the real `terraform.tfvars` and state are git-ignored |

Variables: `rg_name`, `location`, `log_analytics_workspace_name`, `base_name` (prefix of the
DCE/DCR names), `table_name` (default `LakewatchSignals_CL`), `retention_in_days` (default 30),
`sp_client_id`, `grant_dce_role` (default `false`), `tags`.

Resources:

- `azurerm_monitor_data_collection_endpoint` `${base_name}-dce` (public network access).
- `azapi_resource` `Microsoft.OperationalInsights/workspaces/tables` with the columns of section 1
  and the retention variables.
- `azurerm_monitor_data_collection_rule` `${base_name}-dcr`: the stream declaration
  `Custom-<table_name>` (the section 1 columns), a Log Analytics destination, and a data flow to
  output stream `Custom-<table_name>` (no transformation).
- `azurerm_role_assignment` `Monitoring Metrics Publisher` for the SP on the DCR; on the DCE too
  when `grant_dce_role = true`.

Outputs: `dce` (the DCE `logs_ingestion_endpoint`), `dcr_id` (the DCR `immutable_id`), `dcs`, and
`bundle_vars`, a string of `--var=dce=… --var=dcr_id=… --var=dcs=…` for `databricks bundle deploy`.

The test uses the existing `sentinel-poc` workspace in `alexott-fe-rg` (westeurope) with new
resources (`base_name` such as `lakewatch-signals-sync`), and the SP whose credentials are in the
`aott-kv` secret scope.

## 4. Testing

- Unit test (pytest, local Spark): `sentinel_mapping` produces the expected columns, names and
  types from a sample signals row (`Context` as a map), and the `start_from` filter keeps the right rows.
- `terraform validate` and `terraform plan`, then `terraform apply` (on request).
- `databricks bundle validate -t prod-az`, then deploy and run (on request), with `start_from` set
  to keep the first run small.
- KQL check in the workspace: `LakewatchSignals_CL | summarize count(), dcount(SignalId)` matches
  the forwarded count in the view, `Context.src_ip` style access works; a second run adds no rows.
- README: architecture, prerequisites (SP, secret scope, Lakewatch catalog access), Terraform, bundle
  deployment, `start_from` and full-refresh semantics, the follow-ups.
