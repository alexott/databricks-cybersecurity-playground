# Lakewatch Sentinel analytics rules Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Sentinel analytics and automation rules over `LakewatchSignals_CL` (parser function, severity rules, entity risk rules, placeholder playbook), a synthetic-signal test script, and job failure notifications.

**Architecture:** Terraform in `lakewatch-sentinel-alerts-sync/terraform/sentinel_rules.tf`, all behind `enable_analytics_rules`: a saved-search function `LakewatchSignals()` normalizes entities from `Context`, and NRT/scheduled rules and automation rules query it. A Python script sends synthetic signals through the existing DCR to exercise the rules end-to-end.

**Tech Stack:** Terraform `azurerm` ~> 4.0 (`azurerm_log_analytics_saved_search`, `azurerm_sentinel_alert_rule_nrt`, `azurerm_sentinel_alert_rule_scheduled`, `azurerm_sentinel_automation_rule`), KQL, Python (`azure-monitor-ingestion`, `azure-identity`), pytest, Databricks Asset Bundles.

**Spec:** `docs/superpowers/specs/2026-11-20-lakewatch-sentinel-analytics-rules-design.md` (follow-up of `docs/superpowers/specs/2026-11-20-lakewatch-sentinel-alerts-sync-design.md`)

## Global Constraints

- Paths are relative to `lakewatch-sentinel-alerts-sync/` unless they start with `docs/`.
- Every new Terraform resource has `count`/`for_each` gated on `var.enable_analytics_rules` (default `false`).
- Rule display names start with `Lakewatch - `; automation rule names are UUIDs from `uuidv5("url", "lakewatch-sentinel-alerts-sync/<rule key>")`.
- New-row selection uses the parser's `IngestionTime` column, never `TimeGenerated`; `query_period` of the severity rule is `PT2H`.
- Sentinel severity comes from `SentinelSeverity` (`severity_column_name`); `Critical` → `High`.
- The 3 existing rules on `sentinel-poc` (Fusion, two IoC rules) must not appear in any plan as changed or destroyed.
- Synthetic rows have `LakewatchCatalog = "synthetic-test"`.
- Public repo: no tenant/subscription/SP ids, DCE URLs, DCR ids, Logic App ids in committed files.
- Tests: `.venv/bin/python -m pytest -q` (Poetry can't reach pypi.org here; dependencies go into `.venv` with pip, as in the previous plan).
- Commits end with `Co-authored-by: Isaac <no-reply@databricks.com>`.

## Review Focus

- A user or IP context key list with a single key must still render valid KQL (`coalesce` needs 2+ arguments) — Task 2 renders `coalesce(..., "")`; Task 5 Step 2 queries the function.
- A signal with no user and no IP (GenAI rules with only `conversation_id`) must still produce severity alerts, with empty entities, and never a risk alert — Task 1 `test_build_test_signals_critical_without_entities`; Task 5 Step 4 checks the incident.
- Re-sent signals (full refresh) must not inflate the risk score — Task 2 parser `arg_max` by `SignalId`; Task 5 Step 5 re-sends the risk batch and checks that `Risk` didn't change.
- `--alert-id` reuse must group into the existing incident, not open a new one — Task 1 `test_build_test_signals_reuses_alert_id`; Task 5 Step 5.
- Turning `enable_analytics_rules` off must destroy only the new resources — Task 3 Step 3 plans with `false` and checks the plan.

---

### Task 1: Synthetic signal script

**Files:**
- Create: `scripts/send_test_signals.py`
- Test: `tests/test_send_test_signals.py`
- Modify: `tests/conftest.py` (also put `scripts/` on `sys.path`), `pyproject.toml` (add `azure-monitor-ingestion = "^1.1.0"` and `azure-identity = "^1.25.1"` to the test group; they are already installed as connector dependencies)

**Interfaces:**
- Produces:
  - `build_test_signals(now: datetime, alert_id: str | None = None) -> list[dict]` — JSON-ready rows with exactly the 13 `LakewatchSignals_CL` columns (timestamps as ISO 8601 strings with `+00:00`, `Context` a dict), all `LakewatchCatalog = "synthetic-test"`, new `SignalId`s (`uuid4`) on every call.
  - `RISK_USER = "risk-user@synthetic.test"`, `RISK_IP = "203.0.113.7"`.
  - `main(argv: list[str] | None = None) -> int` — args `--dce`, `--dcr-id`, `--dcs` (default `Custom-LakewatchSignals_CL`), `--alert-id`; credentials from `AZURE_TENANT_ID`/`AZURE_CLIENT_ID`/`AZURE_CLIENT_SECRET` (`EnvironmentCredential`); uploads with `LogsIngestionClient(dce, credential).upload(rule_id=..., stream_name=..., logs=rows)`; prints the alert IDs used and returns 0.

Rows built by `build_test_signals` (alert IDs are `uuid4` strings unless `alert_id` is given, which replaces the Critical one):

| Rows | Severity | Rule names | Context | Alert ID |
|---|---|---|---|---|
| 1 | Critical | `synthetic.test.critical_rule` | `{"conversation_id": "conv-1"}` (no user, no IP) | `alert_id` or new |
| 1 | High | `synthetic.test.high_rule` | `{"user": "high-user@synthetic.test", "src_ip": "198.51.100.10"}` | new |
| 15 | Low | `synthetic.test.risk_rule_1`..`_3` (5 each) | `{"user": RISK_USER, "source_ip": RISK_IP}` | one new per rule name |

- [ ] **Step 1: Write the failing tests** in `tests/test_send_test_signals.py` (import `SENTINEL_COLUMNS` from `test_sentinel_mapping`):
  - `test_build_test_signals_columns`: every row's keys equal `set(SENTINEL_COLUMNS)`; `LakewatchCatalog == "synthetic-test"`; `TimeGenerated == CreatedAt == now.isoformat()` for `now = datetime(2026, 11, 20, 12, tzinfo=UTC)`; `json.dumps(rows)` succeeds.
  - `test_build_test_signals_severities`: 17 rows; counts `Critical: 1, High: 1, Low: 15`; `SignalId`s unique, and different between two calls.
  - `test_build_test_signals_risk_exceeds_thresholds`: rows with `Context.user == RISK_USER`: score sum with `Low=1` is `>= 15`, distinct `RuleName` `>= 3`, all have `Context["source_ip"] == RISK_IP`.
  - `test_build_test_signals_critical_without_entities`: the Critical row's `Context` has none of `user, user_name, actor, requester, src_ip, source_ip`.
  - `test_build_test_signals_reuses_alert_id`: `build_test_signals(now, alert_id="a-1")` → the Critical row's `AlertId == "a-1"`; without it, a UUID.

- [ ] **Step 2: Run the tests to verify they fail**

Run: `.venv/bin/python -m pytest tests/test_send_test_signals.py -q`
Expected: FAIL with `ModuleNotFoundError: No module named 'send_test_signals'`

- [ ] **Step 3: Implement `scripts/send_test_signals.py`** per the Interfaces block (`argparse`; module docstring with a usage example taking the DCE/DCR from `terraform output -raw`).

- [ ] **Step 4: Run the full suite** — `.venv/bin/python -m pytest -q`, expected 14 passed (9 existing + 5).

- [ ] **Step 5: Commit**

```bash
git add lakewatch-sentinel-alerts-sync
git commit -m "lakewatch-sentinel-alerts-sync: synthetic signal script for Sentinel rules"
```

### Task 2: Parser function and variables

**Files:**
- Create: `terraform/sentinel_rules.tf`
- Modify: `terraform/variables.tf`, `terraform/terraform.tfvars.example`

**Interfaces:**
- Produces: `azurerm_log_analytics_saved_search.lakewatch_signals[0]` with `function_alias = "LakewatchSignals"`; columns added by the function: `IngestionTime`, `UserName`, `SrcIp`, `SeverityScore`, `SentinelSeverity`; variables `enable_analytics_rules` (bool, `false`), `user_context_keys` (list(string), `["user", "user_name", "actor", "requester"]`), `ip_context_keys` (list(string), `["src_ip", "source_ip"]`), `risk_threshold` (number, `15`), `distinct_rules_threshold` (number, `3`), `critical_playbook_id` (string, `""`).

- [ ] **Step 1: Write the parser** per spec section 1. `locals` render the coalesce expressions: `coalesce(${join(", ", [for k in keys : "tostring(Context[\"${k}\"])"])}, "")` (the trailing `""` keeps one-key lists valid). Saved search: `name = "LakewatchSignals"`, `category = "Lakewatch"`, `display_name = "Lakewatch signals (normalized)"`, `depends_on = [azapi_resource.table]`. Add the variables with descriptions; add `enable_analytics_rules = true` (commented explanation: needs Sentinel on the workspace) to `terraform.tfvars.example`.

- [ ] **Step 2: Validate**

Run: `terraform fmt -check && terraform validate`
Expected: `Success! The configuration is valid.`

- [ ] **Step 3: Check the rendered query** with `echo 'local.<parser query local>' | terraform console` (works without Azure calls for locals of variables only; if it needs state, render with `-var 'enable_analytics_rules=true'` in `terraform plan` and read the `query` attribute).
Expected: one `coalesce(tostring(Context["user"]), tostring(Context["user_name"]), tostring(Context["actor"]), tostring(Context["requester"]), "")` and the IP equivalent; the query of spec section 1 otherwise.

- [ ] **Step 4: Commit**

```bash
git add lakewatch-sentinel-alerts-sync/terraform
git commit -m "lakewatch-sentinel-alerts-sync: LakewatchSignals() parser function"
```

### Task 3: Analytics and automation rules

**Files:**
- Modify: `terraform/sentinel_rules.tf`

**Interfaces:**
- Consumes: the parser (Task 2) and its columns; `azurerm_monitor_data_collection_rule.this`, `data.azurerm_log_analytics_workspace.this` (existing).
- Produces: `azurerm_sentinel_alert_rule_nrt.critical[0]`, `azurerm_sentinel_alert_rule_scheduled.high_medium[0]`, `azurerm_sentinel_alert_rule_scheduled.risk["user"|"ip"]`, `azurerm_sentinel_automation_rule.label[0]`, `azurerm_sentinel_automation_rule.critical[0]`.

- [ ] **Step 1: Write the analytics rules** per spec section 2:
  - Shared: `log_analytics_workspace_id = data.azurerm_log_analytics_workspace.this.id`, `custom_details = { LakewatchAlertId = "AlertId", RuleName = "RuleName", Severity = "Severity" }` (risk rules: `RuleNames`, `Alerts`, `Risk`), entity mappings `Account`/`FullName`/`UserName` and `IP`/`Address`/`SrcIp` (risk rules: only their entity), `event_grouping { aggregation_method = "AlertPerResult" }`, `depends_on` the saved search.
  - `critical` (NRT): query `LakewatchSignals() | where Severity == "Critical" | summarize arg_max(TimeGenerated, *), Signals = count() by AlertId`; `severity = "High"`; `alert_details_override { display_name_format = "Lakewatch: {{Summary}}", severity_column_name = "SentinelSeverity" }`; `incident { create_incident_enabled = true, grouping { enabled = true, lookback_duration = "P1D", entity_matching_method = "Selected", by_custom_details = ["LakewatchAlertId"] } }`.
  - `high_medium` (scheduled): the same with `Severity in ("High", "Medium") and IngestionTime > ago(20m)`, `query_frequency = "PT15M"`, `query_period = "PT2H"`, `trigger_operator = "GreaterThan"`, `trigger_threshold = 0`.
  - `risk` (`for_each = var.enable_analytics_rules ? { user = { column = "UserName", entity = "Account", identifier = "FullName", title = "User" }, ip = { column = "SrcIp", entity = "IP", identifier = "Address", title = "IP" } } : {}`): the risk query of spec section 2 with `var.risk_threshold`/`var.distinct_rules_threshold`, `query_frequency = "PT1H"`, `query_period = "P1D"`, `severity = "Medium"`, `display_name_format = "Lakewatch: risk {{Risk}} for {{<column>}}"`, incident grouping `by_entities = [<entity>]`, `entity_matching_method = "Selected"`, `P1D`.
  - If `terraform apply` (Task 5) rejects the function in the NRT rule, inline the parser query there and ledger it (spec section 2).

- [ ] **Step 2: Write the automation rules** per spec section 3: `triggers_on = "Incidents"`, `triggers_when = "Created"`; `condition_json = jsonencode([{ conditionType = "Property", conditionProperties = { propertyName = "IncidentRelatedAnalyticRuleIds", operator = "Contains", propertyValues = [<rule ids>] } }])`; `label` (order 1): all four rule ids, `action_incident { order = 1, labels = ["Lakewatch"] }`; `critical` (order 2): the NRT rule id, `action_incident { order = 1, labels = ["Lakewatch-Critical"], status = "Active" }`, and `dynamic "action_playbook"` with `for_each = var.critical_playbook_id == "" ? [] : [1]`, `order = 2`, `logic_app_id = var.critical_playbook_id`, `tenant_id = data.azurerm_client_config.current.tenant_id` (add the data source).

- [ ] **Step 3: Validate and plan both toggles**

Run: `terraform fmt -check && terraform validate && terraform plan -no-color -var enable_analytics_rules=true | grep -E "^  # |Plan:"` and the same with `=false`.
Expected: `true` → `Plan: 7 to add, 0 to change, 0 to destroy.` (saved search, NRT rule, High/Medium rule, 2 risk rules, 2 automation rules); `false` → `No changes.`; no existing resource listed.

- [ ] **Step 4: Commit**

```bash
git add lakewatch-sentinel-alerts-sync/terraform
git commit -m "lakewatch-sentinel-alerts-sync: Sentinel analytics and automation rules"
```

### Task 4: Job failure notifications

**Files:**
- Modify: `resources/variables.yml`, `resources/lakewatch_sentinel_sync.job.yml`

**Interfaces:**
- Produces: bundle variable `notification_emails` (`type: complex`, default `[]`).

- [ ] **Step 1: Add the variable and `email_notifications: { on_failure: ${var.notification_emails} }`** to the job.

- [ ] **Step 2: Validate**

Run: `databricks bundle validate --strict -t prod-az` and `databricks bundle validate -t prod-az --var 'notification_emails=["a@example.com"]' -o json | jq .resources.jobs.lakewatch_sentinel_sync.email_notifications`
Expected: `Validation OK!`; `{"on_failure": ["a@example.com"]}`. (If `--var` can't set a complex variable, check the override through `variable-overrides.json` instead and ledger it.)

- [ ] **Step 3: Commit**

```bash
git add lakewatch-sentinel-alerts-sync/resources
git commit -m "lakewatch-sentinel-alerts-sync: job failure notifications"
```

### Task 5: Apply, end-to-end test, README

**Files:**
- Modify: `README.md`, `terraform/terraform.tfvars` (git-ignored: `enable_analytics_rules = true`)

- [ ] **Step 1: Plan and apply.** Show the `terraform plan` to the user and wait for approval before `apply` (outward-facing change).
Expected: `Apply complete! Resources: 7 added, 0 changed, 0 destroyed.`

- [ ] **Step 2: Query the parser:** `LakewatchSignals() | summarize n=count(), users=countif(isnotempty(UserName)), ips=countif(isnotempty(SrcIp)), crit=countif(SentinelSeverity == "High" and Severity == "Critical")`.
Expected: `n == 163`, `users > 0`, `ips > 0`.

- [ ] **Step 3: Send the synthetic signals** with the SP credentials exported from the secret scope by the user (ask the user to run `! export AZURE_TENANT_ID=... AZURE_CLIENT_ID=... AZURE_CLIENT_SECRET=...` or run the script themselves; never read the secret): `.venv/bin/python scripts/send_test_signals.py --dce "$(terraform -chdir=terraform output -raw dce)" --dcr-id "$(terraform -chdir=terraform output -raw dcr_id)"`.
Expected: prints the alert IDs; returns 0.

- [ ] **Step 4: Check incidents** after up to ~70 minutes (the risk rules run hourly): `SecurityIncident | where Labels has "Lakewatch" | summarize arg_max(LastModifiedTime, *) by IncidentNumber | project Title, Severity, Labels, Status`.
Expected: one incident from `Lakewatch - Critical signal` with labels `Lakewatch` and `Lakewatch-Critical`, status `Active`, no entities; one `Lakewatch - High/Medium signal` incident for the High row with the `Account` entity; `Lakewatch - User risk` and `Lakewatch - IP risk` incidents for `RISK_USER` and `RISK_IP` (`Risk == 15`).

- [ ] **Step 5: Re-send** with `--alert-id <Critical alert ID from Step 3>`.
Expected: the Critical alert joins the existing incident (no new `Lakewatch - Critical signal` incident); the next risk alert for `RISK_USER` has `Risk == 30` (new signals, new `SignalId`s) and joins the open risk incident (no new one).

- [ ] **Step 6: README** section "Sentinel analytics rules": rules table, variables, `ingestion_time()` semantics (no alerts for backfills or sync outages > 2h), placeholder playbook (incident trigger, `Microsoft Sentinel Automation Contributor` on the playbook's resource group), the test script, `where LakewatchCatalog != "synthetic-test"`, `notification_emails`; move the analytics-rule item out of "Follow-ups" and add the spec's new follow-ups.

- [ ] **Step 7: Commit**

```bash
git add lakewatch-sentinel-alerts-sync/README.md
git commit -m "lakewatch-sentinel-alerts-sync: README for Sentinel analytics rules"
```
