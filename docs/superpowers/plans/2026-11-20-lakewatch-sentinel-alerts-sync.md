# lakewatch-sentinel-alerts-sync Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A demo that syncs Lakewatch v2 signals to a Microsoft Sentinel custom table with a declarative pipeline and the `ms-sentinel` sink, deployed with a bundle, with Terraform for the Log Analytics side.

**Architecture:** A serverless triggered pipeline keeps `signals_mirror` in sync with the `__lakewatch.signals` view through snapshot Auto CDC, reads the mirror's change feed (inserts, `created_at >= start_from`), maps the columns, and appends to an `ms-sentinel` sink. A job schedules the pipeline. Terraform creates the DCE, the custom table, the DCR and role assignments in an existing Log Analytics workspace.

**Tech Stack:** Lakeflow Spark Declarative Pipelines (`pyspark.pipelines`), Databricks Asset Bundles, `cyber-spark-data-connectors` 0.0.10, Terraform (`azurerm` ~> 4.0, `azapi` ~> 2.0, `azuread`), pytest + pytest-spark (poetry).

**Spec:** `docs/superpowers/specs/2026-11-20-lakewatch-sentinel-alerts-sync-design.md`

## Global Constraints

- Project directory: `lakewatch-sentinel-alerts-sync/` (all paths below are relative to it unless they start with `docs/` or `README.md` at the repo root).
- Modern pipeline API only: `from pyspark import pipelines as dp`; no `import dlt`.
- Authentication: SP client id + secret from a secret scope only.
- Connector: `cyber-spark-data-connectors==${var.connector_version}`, default `0.0.10`; module `cyber_connectors`.
- Table `LakewatchSignals_CL`, stream `Custom-LakewatchSignals_CL`.
- Public repo: no tenant/subscription/SP ids, DCE URLs or DCR ids in committed files; no mention of private repositories.
- Test workspace: profile `az-alexott`, Lakewatch catalog `lwv2_aottdb`; Log Analytics workspace `sentinel-poc` in `alexott-fe-rg` (westeurope); SP credentials in secret scope `aott-kv`.
- Commits end with `Co-authored-by: Isaac <no-reply@databricks.com>`.

## Review Focus

- A malformed `start_from` (`"yesterday"`, `"2026-13-01"`) must fail the update with a clear error, not silently forward nothing (Spark's cast would give `null`) — Task 1 `test_parse_start_from_rejects_garbage`.
- `start_from` as a date only (`"2026-11-01"`) or with an offset (`"2026-11-01T10:00:00+02:00"`) is accepted and compared in UTC — Task 1 `test_parse_start_from_formats`.
- Change-feed `update_preimage`/`update_postimage`/`delete` rows (an `alert_id` attached later, a signal removed) are never forwarded — Task 1 `test_filter_new_signals_inserts_only`.
- A `null` or malformed `context` sends the row with `Context = null`, it does not fail the batch — Task 1 `test_to_sentinel_columns_bad_context`.
- The row the connector serializes (`row.asDict(recursive=True)` + `DateTimeJsonEncoder`) is a JSON object whose `Context` is an object and timestamps are ISO strings — Task 1 `test_payload_serializes_like_connector`.

---

### Task 1: Project scaffolding and the column mapping module

**Files:**
- Create: `pyproject.toml`, `poetry.toml`, `pytest.ini`, `.gitignore`, `tests/conftest.py` (copy the shape of `../vuln-info-ingest/`: poetry, `package-mode = false`, test group `pytest`, `pytest-spark`, `pyspark >=4.0.1`, plus `cyber-spark-data-connectors = "0.0.10"`; same `pytest.ini` spark options; `conftest.py` adds `src/` to `sys.path`, sets `PYSPARK_PYTHON` and `TZ=UTC`)
- Create: `src/sentinel_mapping.py`
- Test: `tests/test_sentinel_mapping.py`

`.gitignore`: `.venv/`, `__pycache__/`, `.pytest_cache/`, `.databricks/`, `terraform/.terraform/`, `terraform/terraform.tfstate*`, `terraform/terraform.tfvars`, `terraform/*.log`.

**Interfaces:**
- Produces (in `src/sentinel_mapping.py`):
  - `parse_start_from(value: str) -> datetime | None` — `""`/whitespace → `None`; otherwise `datetime.fromisoformat`, naive values are UTC, result is a UTC-aware datetime; anything else raises `ValueError` with the message `start_from must be an ISO 8601 timestamp, got '<value>'`.
  - `filter_new_signals(changes: DataFrame, start_from: datetime | None) -> DataFrame` — keeps `_change_type = 'insert'` and, when `start_from` is set, `created_at >= start_from`.
  - `to_sentinel_columns(signals: DataFrame, lakewatch_catalog: str) -> DataFrame` — exactly the columns of the spec's mapping table, in that order: `TimeGenerated`, `CreatedAt`, `EventTime`, `SignalId`, `RuleId`, `RuleName`, `RuleVersion`, `Severity`, `Summary`, `Context` (`from_json(context, 'map<string,string>')`), `AlertId`, `CatalogId`, `LakewatchCatalog` (literal).
  - `CONTEXT_SCHEMA = "map<string,string>"`.

- [ ] **Step 1: Write the failing tests** in `tests/test_sentinel_mapping.py`, with a `signals_df(spark, rows)` helper building the 11 view columns (`signal_id, catalog_id, event_time, rule_id, rule_name, rule_version, created_at, summary, context, severity, alert_id`) plus `_change_type`:
  - `test_parse_start_from_empty`: `parse_start_from("")` and `parse_start_from("  ")` are `None`.
  - `test_parse_start_from_formats`: `"2026-11-01"` → `datetime(2026,11,1,tzinfo=UTC)`; `"2026-11-01T10:00:00+02:00"` → `datetime(2026,11,1,8,0,tzinfo=UTC)`; `"2026-11-01T10:00:00Z"` → 10:00 UTC.
  - `test_parse_start_from_rejects_garbage`: `pytest.raises(ValueError, match="start_from must be an ISO 8601 timestamp")` for `"yesterday"` and `"2026-13-01"`.
  - `test_filter_new_signals_inserts_only`: rows with `_change_type` in `insert, update_preimage, update_postimage, delete` → only the `insert` row's `signal_id` remains.
  - `test_filter_new_signals_start_from`: inserts created at `2026-10-31T23:59:59Z`, `2026-11-01T00:00:00Z`, `2026-11-02T00:00:00Z` with `start_from = 2026-11-01 UTC` → the last two; with `None` → all three.
  - `test_to_sentinel_columns`: one row with `context='{"src_ip":"1.2.3.4","asn":"64621"}'` and catalog `lwv2_aottdb` → `df.columns` equals the 13 names in order; `TimeGenerated == CreatedAt == created_at`; `Context == {"src_ip": "1.2.3.4", "asn": "64621"}`; `LakewatchCatalog == "lwv2_aottdb"`; `dict(df.dtypes)["Context"] == "map<string,string>"`.
  - `test_to_sentinel_columns_bad_context`: `context` `None` and `"not json"` → two rows, both `Context is None`.
  - `test_payload_serializes_like_connector`: `json.loads(json.dumps(row.asDict(recursive=True), cls=cyber_connectors.common.DateTimeJsonEncoder))` of a mapped row → `payload["Context"]` is a `dict`, `payload["TimeGenerated"]` is a `str` starting with `"2026-"`.

- [ ] **Step 2: Run the tests to verify they fail**

Run: `poetry install --with test && poetry run pytest -v`
Expected: FAIL with `ModuleNotFoundError: No module named 'sentinel_mapping'`

- [ ] **Step 3: Implement `src/sentinel_mapping.py`** with the three functions and the constant above (`pyspark.sql.functions` only; no Databricks imports, so it runs locally and in the pipeline).

- [ ] **Step 4: Run the tests to verify they pass**

Run: `poetry run pytest -v`
Expected: 8 passed

- [ ] **Step 5: Commit**

```bash
git add lakewatch-sentinel-alerts-sync
git commit -m "lakewatch-sentinel-alerts-sync: column mapping and start_from filter"
```

### Task 2: Pipeline code and the bundle

**Files:**
- Create: `src/lakewatch_sentinel_sync.py`
- Create: `databricks.yml`, `resources/variables.yml`, `resources/lakewatch_sentinel_sync.schema.yml`, `resources/lakewatch_sentinel_sync.pipeline.yml`, `resources/lakewatch_sentinel_sync.job.yml`

**Interfaces:**
- Consumes: `parse_start_from`, `filter_new_signals`, `to_sentinel_columns` from Task 1.
- Produces: pipeline resource key `lakewatch_sentinel_sync`, job resource key `lakewatch_sentinel_sync`, schema resource key `lakewatch_sentinel_sync`; pipeline configuration keys `signals_table`, `lakewatch_catalog`, `start_from`, `tenant_id`, `secret_scope`, `client_id_key`, `client_secret_key`, `dce`, `dcr_id`, `dcs`.

- [ ] **Step 1: Write `src/lakewatch_sentinel_sync.py`**, in this order:
  1. Read the configuration keys with `spark.conf.get` (`start_from` with default `""`); `start_from = parse_start_from(...)` at import time, so a bad value fails the update before any flow runs.
  2. `spark.dataSource.register(MicrosoftSentinelDataSource)` (`from cyber_connectors import MicrosoftSentinelDataSource`).
  3. `dp.create_streaming_table(name="signals_mirror", comment=..., table_properties={"delta.enableChangeDataFeed": "true"})` and `dp.create_auto_cdc_from_snapshot_flow(target="signals_mirror", source=signals_table, keys=["signal_id"], stored_as_scd_type=1)`.
  4. `dp.create_sink("sentinel", "ms-sentinel", {...})` with `dce`, `dcr_id`, `dcs`, `tenant_id`, and `client_id`/`client_secret` from `dbutils.secrets.get(secret_scope, key)` (`from databricks.sdk.runtime import dbutils`).
  5. `@dp.append_flow(name="push_signals_to_sentinel", target="sentinel")` returning `to_sentinel_columns(filter_new_signals(spark.readStream.option("readChangeFeed", "true").table("signals_mirror"), start_from), lakewatch_catalog)`.

- [ ] **Step 2: Write the bundle files** with the variables, defaults and targets of spec section 2:
  - `databricks.yml`: `bundle.name: lakewatch_sentinel_sync`, `engine: direct`, `include: resources/*.yml`, `sync.exclude` for `tests/**`, `terraform/**`, `.venv/**`, `**/__pycache__/**`; targets `dev` (default, `mode: development`, `pause_status: PAUSED`) and `prod-az` (`mode: production`, `workspace.profile: az-alexott`, `root_path: /Workspace/Users/${workspace.current_user.userName}/.bundle/${bundle.name}/prod`, `catalog: cybersecurity`, `lakewatch_catalog: lwv2_aottdb`, `secret_scope: aott-kv`).
  - Pipeline: `serverless: true`, `continuous: false`, `channel: CURRENT`, `catalog: ${var.catalog}`, `schema: ${resources.schemas.lakewatch_sentinel_sync.name}`, `libraries: [{file: {path: ../src/lakewatch_sentinel_sync.py}}]`, `root_path: ../src` (so `sentinel_mapping` is importable), `environment.dependencies: ["cyber-spark-data-connectors==${var.connector_version}"]`, `configuration` with the keys above.
  - Job: `max_concurrent_runs: 1`, one task `sync` with `pipeline_task.pipeline_id: ${resources.pipelines.lakewatch_sentinel_sync.id}`, `schedule` from `schedule`/`timezone`/`pause_status`.

- [ ] **Step 3: Validate both targets**

Run: `databricks bundle validate -t dev --profile az-alexott --var tenant_id=x --var client_id_key=x --var client_secret_key=x --var secret_scope=x --var dce=https://x --var dcr_id=x --var lakewatch_catalog=lwv2_aottdb --var catalog=cybersecurity` and `databricks bundle validate -t prod-az --var tenant_id=x --var client_id_key=x --var client_secret_key=x --var dce=https://x --var dcr_id=x`
Expected: `Validation OK!` for both (fix any warning about unknown fields).

- [ ] **Step 4: Run the unit tests again** — `poetry run pytest -v`, expected 8 passed.

- [ ] **Step 5: Commit**

```bash
git add lakewatch-sentinel-alerts-sync
git commit -m "lakewatch-sentinel-alerts-sync: pipeline and bundle"
```

### Task 3: Terraform for the Log Analytics side

**Files:**
- Create: `terraform/providers.tf`, `terraform/variables.tf`, `terraform/main.tf`, `terraform/outputs.tf`, `terraform/terraform.tfvars.example`

**Interfaces:**
- Produces: outputs `dce` (DCE `logs_ingestion_endpoint`), `dcr_id` (DCR `immutable_id`), `dcs` (`"Custom-${var.table_name}"`), `bundle_vars` (`"--var=dce=<dce> --var=dcr_id=<dcr_id> --var=dcs=<dcs>"`) — consumed by Task 4.

- [ ] **Step 1: Write the files** per spec section 3. Variables: `subscription_id` (azurerm 4.x needs it), `rg_name`, `location`, `log_analytics_workspace_name`, `base_name`, `table_name` (default `LakewatchSignals_CL`), `retention_in_days` (default 30, also `totalRetentionInDays`), `sp_client_id`, `grant_dce_role` (bool, default `false`), `tags` (default `{}`). Columns are one `locals` list (name/type, types `datetime`/`string`/`dynamic`, the 13 spec columns) shared by the `azapi_resource` table (`Microsoft.OperationalInsights/workspaces/tables@2022-10-01`, parent = the workspace data source id) and the DCR `stream_declaration` (`dynamic "column"`). DCR data flow: `streams`/`output_stream` = the stream name, no `transform_kql`; the DCR `depends_on` the table. Role `Monitoring Metrics Publisher` on the DCR for `data.azuread_service_principal.this.object_id`, and on the DCE with `count = var.grant_dce_role ? 1 : 0`. `terraform.tfvars.example` uses placeholders (`00000000-...`) for ids and the real names `alexott-fe-rg`, `westeurope`, `sentinel-poc`, `lakewatch-signals-sync`.

- [ ] **Step 2: Format and validate**

Run: `cd terraform && terraform init -backend=false && terraform fmt -check && terraform validate`
Expected: `Success! The configuration is valid.`, no files listed by `fmt -check`.

- [ ] **Step 3: Commit**

```bash
git add lakewatch-sentinel-alerts-sync/terraform
git commit -m "lakewatch-sentinel-alerts-sync: Terraform for DCE, DCR and custom table"
```

### Task 4: End-to-end test on az-alexott, README

**Files:**
- Create: `README.md`, `terraform/terraform.tfvars` (git-ignored; real ids)
- Modify: `../README.md` (add the project to the list, after `vuln-info-ingest`)

**Interfaces:**
- Consumes: Task 3 outputs, Task 2 bundle variables.

- [ ] **Step 1: Apply Terraform.** Fill `terraform/terraform.tfvars` (subscription and SP client id: `az account show`, and the client id of the SP whose secret is in `aott-kv`; ask the user if it can't be found without reading secrets). Run `terraform plan`, check that it only creates (DCE, table, DCR, 1 role assignment) and doesn't touch existing resources, then `terraform apply`.
Expected: `Apply complete! Resources: 4 added, 0 changed, 0 destroyed.`

- [ ] **Step 2: Deploy and run the bundle** with `start_from` set to keep the first run small (a timestamp with roughly 100-500 signals after it in `lwv2_aottdb`; pick it with a `count_if(created_at >= ...)` query). Put `tenant_id`, `client_id_key`, `client_secret_key` and the Terraform outputs in `.databricks/bundle/prod-az/variable-overrides.json`.
Run: `databricks bundle deploy -t prod-az && databricks bundle run lakewatch_sentinel_sync -t prod-az`
Expected: the job run ends `SUCCESS`; the pipeline event log shows `push_signals_to_sentinel` with the expected number of output rows.

- [ ] **Step 3: Check Sentinel** (ingestion can take a few minutes): `az monitor log-analytics query -w <workspace customer id> --analytics-query "LakewatchSignals_CL | summarize n=count(), d=dcount(SignalId), min(CreatedAt), ip=take_any(tostring(Context.src_ip))"`.
Expected: `n == d ==` the count of signals with `created_at >= start_from`; `ip` is non-empty when such signals have `src_ip`.

- [ ] **Step 4: Run the job a second time** and query again. Expected: `n` unchanged (plus any signals created in between).

- [ ] **Step 5: Write `README.md`**: what it does and the architecture diagram of spec section 1, why the mirror (the streaming-view limitation), prerequisites (SP, secret scope, Lakewatch catalog `SELECT`, `Monitoring Metrics Publisher`), Terraform steps, bundle variables table, deploy/run commands, `start_from` and full-refresh semantics, example KQL, follow-ups (analytics rule; alerts through the API). Add the line to the repo `README.md`.

- [ ] **Step 6: Commit**

```bash
git add lakewatch-sentinel-alerts-sync/README.md README.md
git commit -m "lakewatch-sentinel-alerts-sync: README"
```
