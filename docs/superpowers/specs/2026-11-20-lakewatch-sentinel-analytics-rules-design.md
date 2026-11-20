# lakewatch-sentinel-alerts-sync: Sentinel analytics rules — design

Date: 2026-11-20

Follow-up of `2026-11-20-lakewatch-sentinel-alerts-sync-design.md` ("A Sentinel scheduled analytics rule
that turns `LakewatchSignals_CL` rows into Sentinel alerts/incidents").

## Goal

Turn the Lakewatch signals that the sync writes to `LakewatchSignals_CL` into Sentinel alerts and
incidents, with Terraform in `lakewatch-sentinel-alerts-sync/terraform/`:

- a parser function that normalizes the signal entities out of the dynamic `Context`;
- severity-based rules: one Sentinel alert per Lakewatch alert, actions depending on severity;
- entity risk accumulation rules (correlation that doesn't depend on rule names or context shape);
- automation rules, with the playbook action as a placeholder;
- a script that sends synthetic signals, to test the rules end-to-end without waiting for Lakewatch.

Out of scope (recorded as follow-ups): cross-source correlation (threat intelligence, `SigninLogs`,
Defender `SecurityAlert`), rule-name sequences driven by a watchlist, rule volume anomalies, MITRE
tactics/techniques enrichment of the signals in the pipeline (from the Lakewatch rules API), a real
playbook.

## Decisions

| Topic | Decision |
|---|---|
| Correlation key | Entities extracted from `Context` (user, IP), not rule names |
| Normalization | KQL function `LakewatchSignals()` (saved search), not the pipeline or the DCR: aliases change without re-ingestion |
| Alert granularity | One Sentinel alert per Lakewatch `AlertId` (Lakewatch already collates signals: 3021 signals → 956 alerts on `lwv2_aottdb`) |
| Severity | Lakewatch severity drives the Sentinel alert severity (`Critical` → `High`, Sentinel has no Critical) |
| Critical | Near-real-time (NRT) rule, incident, automation rule with labels and the placeholder playbook |
| High, Medium | Scheduled rule every 15 minutes, incident |
| Low, Informational | No Sentinel alert; counted only by the risk rules |
| New-row selection | `ingestion_time()`, not `TimeGenerated` (see below) |
| Playbook | Placeholder: variable `critical_playbook_id`, empty by default, no playbook action when empty |
| Sync health | Job failure notifications in the bundle, not a Sentinel "no data" rule (see below) |
| Toggle | `enable_analytics_rules` (default `false`): the base demo works on a workspace without Sentinel |

### Why `ingestion_time()`

Scheduled rules filter `TimeGenerated` over their lookback (`query_period`). The sync sets
`TimeGenerated = created_at`, which is up to ~25 minutes behind ingestion in steady state (schedule
15 minutes, pipeline run, Azure ingestion), and hours or days behind for a backfill (on `sentinel-poc`
the first sync had lags of 195-2396 minutes). So the rules:

- use `query_period = 2h` (covers the steady-state lag with margin);
- select new rows with `ingestion_time() > ago(<query_frequency> + 5m)`, the 5 minutes covering rule
  scheduling jitter; an overlap creates the same alert twice at most, and incident grouping by
  `AlertId` puts both into one incident.

Signals older than 2 hours at ingestion (a backfill with `start_from` in the past, a long sync outage)
don't raise alerts. That is wanted for a backfill and documented for outages.

### Why not a Sentinel "no data" rule for sync health

`LakewatchSignals_CL` has no rows when Lakewatch produces no signals (on `lwv2_aottdb` there were none
between 13:00 and 17:00 on 2026-11-20), so "no rows for N hours" can't tell a quiet period from a broken
sync. The job knows: the bundle gets a `notification_emails` variable (default empty list) for
`email_notifications.on_failure` of the sync job.

## 1. Parser function `LakewatchSignals()`

`azurerm_log_analytics_saved_search` in the workspace: `category = "Lakewatch"`,
`function_alias = "LakewatchSignals"`, generated from variables:

| Variable | Default | Purpose |
|---|---|---|
| `user_context_keys` | `["user", "user_name", "actor", "requester"]` | Context keys holding the user, first non-empty wins |
| `ip_context_keys` | `["src_ip", "source_ip"]` | Context keys holding the source IP |

Defaults come from profiling `lwv2_aottdb`: `user` is in 73 of 134 rules, the IP is `src_ip` in 10 and
`source_ip` in 8, `actor`/`requester` in 12 and 7.

Query (keys rendered with `Context["<key>"]`):

```kql
LakewatchSignals_CL
| extend IngestionTime = ingestion_time()
| summarize arg_max(IngestionTime, *) by SignalId        // drops re-sent signals (full refresh, retries)
| extend
    UserName = coalesce(tostring(Context["user"]), tostring(Context["user_name"]), ...),
    SrcIp = coalesce(tostring(Context["src_ip"]), tostring(Context["source_ip"])),
    SeverityScore = case(Severity == "Critical", 10, Severity == "High", 5,
                         Severity == "Medium", 3, Severity == "Low", 1, 0),
    SentinelSeverity = case(Severity == "Critical", "High", Severity in ("High", "Medium", "Low"), Severity,
                            "Informational")
```

`ingestion_time()` isn't available after the `summarize`, so the function keeps it as the column
`IngestionTime`, and the rules filter on that column.

## 2. Analytics rules

All rules: `log_analytics_workspace_id` from the onboarded workspace, query on `LakewatchSignals()`,
`custom_details` `LakewatchAlertId = AlertId`, `RuleName = RuleName`, `Severity = Severity`,
entity mapping `Account` (`FullName` ← `UserName`) and `IP` (`Address` ← `SrcIp`), alert details
override `display_name_format = "Lakewatch: {{Summary}}"` (risk rules: their own), name prefix
`Lakewatch -`.

| Rule | Resource | Selection | Frequency / period | Event grouping | Incident |
|---|---|---|---|---|---|
| `Lakewatch - Critical signal` | `azurerm_sentinel_alert_rule_nrt` | `Severity == "Critical"` | NRT | alert per result, one row per `AlertId` | yes, grouped by custom detail `LakewatchAlertId`, 24h |
| `Lakewatch - High/Medium signal` | `azurerm_sentinel_alert_rule_scheduled` | `Severity in ("High", "Medium")`, `IngestionTime > ago(20m)` | 15m / 2h | alert per result, one row per `AlertId` | yes, grouped by `LakewatchAlertId`, 24h |
| `Lakewatch - User risk` | scheduled, `for_each` over the two entities | see below | 1h / 24h | alert per result (one row per entity) | yes, grouped by entity, 24h |
| `Lakewatch - IP risk` | (same) | | | | |

The severity rules summarize the signals of one Lakewatch alert into one row:
`summarize arg_max(TimeGenerated, *), Signals = count() by AlertId`, and set the alert severity from
`SentinelSeverity` (`severity_column_name`); their static `severity` is `High`.

NRT rules process newly ingested rows by design. If an NRT rule rejects the function (an NRT
query restriction), the implementation inlines the parser query in that rule and records it.

### Risk rules

```kql
LakewatchSignals()
| where TimeGenerated > ago(24h) and isnotempty(<entity column>)
| summarize Risk = sum(SeverityScore), Rules = dcount(RuleName), RuleNames = make_set(RuleName, 20),
            Alerts = make_set(AlertId, 20), LastIngested = max(IngestionTime) by <entity column>
| where (Risk >= <risk_threshold> or Rules >= <distinct_rules_threshold>) and LastIngested > ago(65m)
```

`LastIngested > ago(65m)` fires only when the entity got a new signal since the last run; while it stays
above the threshold, new alerts join the entity's open incident (grouping by entity, 24h). Severity
`Medium`, display name `Lakewatch: risk {{Risk}} for {{<entity column>}}`.

| Variable | Default |
|---|---|
| `risk_threshold` | `15` |
| `distinct_rules_threshold` | `3` |

## 3. Automation rules

`azurerm_sentinel_automation_rule`, triggered on incident creation:

| Rule | Condition | Actions |
|---|---|---|
| `Lakewatch - label incidents` (order 1) | incident from any of the rules above | label `Lakewatch` |
| `Lakewatch - Critical` (order 2) | incident from `Lakewatch - Critical signal` | label `Lakewatch-Critical`, status `Active`; run `critical_playbook_id` when it isn't empty |

Placeholder: `critical_playbook_id` (Logic App resource ID, default `""`). The README explains what a
playbook needs: the Sentinel incident trigger, and the `Microsoft Sentinel Automation Contributor` role
for Sentinel on the playbook's resource group. Terraform doesn't create the playbook or that role.

## 4. Files and variables

- `terraform/sentinel_rules.tf`: parser, analytics rules, automation rules, all with
  `count`/`for_each` on `enable_analytics_rules`. The rules depend on the parser and the table.
- `terraform/variables.tf`: `enable_analytics_rules`, `user_context_keys`, `ip_context_keys`,
  `risk_threshold`, `distinct_rules_threshold`, `critical_playbook_id`.
- `resources/lakewatch_sentinel_sync.job.yml` and `resources/variables.yml`: `notification_emails`
  for `email_notifications.on_failure`.
- `scripts/send_test_signals.py`: sends synthetic signals with the same columns through the DCR
  (`azure-monitor-ingestion`, the SP credentials from environment variables, DCE/DCR/stream from
  `terraform output`), with `LakewatchCatalog = "synthetic-test"` and new UUIDs, current timestamps:
  one Critical signal, one High, and a set of Low/Medium signals for one user over 3 rule names that
  exceeds both risk thresholds. `--alert-id` reuses a Lakewatch alert ID instead of a new UUID.
- README: the rules, the variables, the `ingestion_time()` semantics (no alerts for old backfills or
  after a sync outage longer than 2h), the placeholder playbook, the test script, KQL to exclude
  `synthetic-test` rows.

## 5. Testing

- `terraform validate`, `terraform plan` (only creations, the 3 existing rules untouched), `apply` with
  `enable_analytics_rules = true` on `sentinel-poc`.
- `LakewatchSignals()` returns 163 rows with non-empty `UserName` or `SrcIp` where the context has them.
- `scripts/send_test_signals.py`, then within ~30 minutes: `SecurityIncident` has a Critical-derived
  incident labelled `Lakewatch-Critical`, a High incident, a `Lakewatch - User risk` incident; the
  alerts carry the `Account` entity and the `LakewatchAlertId` custom detail.
- Running the script again with `--alert-id` of the first run adds alerts to the existing incident,
  not a new incident.
