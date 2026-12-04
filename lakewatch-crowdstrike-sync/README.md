# Synchronization of Lakewatch signals and alerts to CrowdStrike Falcon Next-Gen SIEM

A Lakeflow Spark Declarative Pipeline that sends new Lakewatch signals and alerts to a
[CrowdStrike Falcon Next-Gen SIEM](https://www.crowdstrike.com/platform/next-gen-siem/) HEC data
connector, with the `splunk` sink and the `lakewatch-alerts` data source of
[cyber-spark-data-connectors](https://github.com/alexott/cyber-spark-data-connectors). The sink sends
the connector API key as `Authorization: Bearer <key>` (`auth_scheme=Bearer`). The pipeline is deployed
with a Databricks Asset Bundle.

Use it to see Lakewatch detections next to the Falcon data, and to build Falcon correlation rules,
detections and cases from them.

## How it works

```
<lakewatch_catalog>.__lakewatch.signals   view, batch read (full snapshot each update)
   │  temporary view signals_snapshot: one row per signal_id
   │  dp.create_auto_cdc_from_snapshot_flow(keys=["signal_id"], stored_as_scd_type=1)
   ▼
signals_mirror                            streaming table with change data feed, in <catalog>.<schema>
   │  append flow: readChangeFeed, _change_type = 'insert', created_at >= start_from, min_severity
   ▼
crowdstrike_signals                       splunk sink, sourcetype lakewatch:signal ──┐
                                                                                     ├─► Falcon HEC connector
Lakewatch REST API /api/2.0/lakewatch/alerts                                         │
   │  append flow: lakewatch-alerts stream (new alerts by create_time), min_severity │
   ▼                                                                                 │
crowdstrike_alerts                        splunk sink, sourcetype lakewatch:alert ───┘
```

- **Signals.** The signals view joins two internal tables. A view with a join can't be read as a stream
  (`UNEXPECTED_OPERATOR_IN_STREAMING_VIEW`), and sinks accept only streaming flows. So the pipeline keeps
  a mirror of the view with snapshot Auto CDC, and streams the inserts from the mirror's change data feed.
  Every signal is sent once, when it first appears in the view. The view can return the same signal
  twice (seen on a test catalog: 1 identical duplicate in about 40,000 rows), and snapshot Auto CDC fails
  on duplicate keys, so the snapshot keeps one row per `signal_id`, preferring a row with an `alert_id`.
- **Alerts.** Alerts are not stored in a table. The `lakewatch-alerts` data source reads new alerts from
  the Lakewatch REST API, and the stream checkpoint keeps the position.

A job runs the pipeline on a schedule (every 15 minutes by default).

## Events

Each event is a HEC event with `sourcetype` (`lakewatch:signal` or `lakewatch:alert`), `source`
(`lakewatch:<lakewatch_catalog>`), `time`, and an `event` object with these fields:

| Signal field | Source |
|---|---|
| `vendor`, `product`, `lakewatch_type` | `Databricks`, `Lakewatch`, `signal` |
| `lakewatch_catalog`, `catalog_id` | Lakewatch catalog name and ID |
| `signal_id` | Unique key of the signal |
| `created_at` | When Lakewatch created the signal; also the HEC `time` |
| `event_time` | Time of the matched event |
| `rule_id`, `rule_name`, `rule_version` | Detection rule (`rule_name` is `catalog.schema.rule`) |
| `severity` | `Informational`, `Low`, `Medium`, `High`, `Critical` |
| `summary` | Signal summary |
| `context` | JSON object with the matched fields (for example `src_ip`, `user`) |
| `alert_id` | Lakewatch alert of the signal, or `suppressed` |
| `suppressed` | `true` if the signal doesn't raise a Lakewatch alert |

| Alert field | Source |
|---|---|
| `vendor`, `product`, `lakewatch_type` | `Databricks`, `Lakewatch`, `alert` |
| `lakewatch_catalog`, `catalog_id` | Lakewatch catalog name and ID |
| `alert_id` | Unique key of the alert; links the alert to its signals |
| `seq_id` | Display ID, for example `sec-42` (not unique across workspaces) |
| `name`, `alert_type`, `alert_state`, `classification`, `severity` | Alert resource name, type, state, triage result, severity |
| `title`, `description`, `first_event_summary`, `total_event_count` | Alert text and event count |
| `create_time` | When the alert was created; also the HEC `time` |
| `update_time`, `first_event_time`, `last_event_time` | Other alert times |
| `rule_resource_name`, `rule_display_name` | Detection rule of the alert |
| `assignee_email`, `annotations` | Assignee and annotations, at the time the alert was read |
| `alert_url` | Link to the alert in Lakewatch |

## Prerequisites

- A Lakewatch catalog, and `SELECT` on its `__lakewatch.signals` view for the identity that runs the
  pipeline (the bundle deployer, or the `run_as` identity).
- For alerts: read access to the Lakewatch alerts for the pipeline identity. The `lakewatch-alerts` data
  source runs in Python workers that don't have the pipeline's credentials, so the pipeline passes them
  explicitly. By default, it takes an OAuth token of the pipeline identity when the update starts (the
  token is valid for about an hour, enough for one update). To use a service principal instead, put its
  client ID and OAuth secret into the secret scope and set `lakewatch_client_id_key` and
  `lakewatch_client_secret_key`.
- cyber-spark-data-connectors **0.0.11 or later** (the HEC `auth_scheme` option and the `lakewatch-alerts`
  data source). Until it's on PyPI, build the wheel, upload it to a volume, and set `connector_dependency`
  to its path.
- In Falcon:
  1. A data connector of type *HEC / HTTP Event Connector*. Copy its API URL and API key when you create
     it (the key is shown only once). The pipeline uses the URL that ends with `/services/collector`.
  2. A parser for the connector. The event body is the JSON object described in [Events](#events).
     For a custom source, follow the
     [CrowdStrike Parsing Standard](https://developer.crowdstrike.com/ngsiem/cps/overview/). Use
     `lakewatch_type` to tell signals from alerts.
  3. [Correlation rules](https://developer.crowdstrike.com/ngsiem/correlation-rules/) over the ingested
     events, if Lakewatch signals or alerts should create Falcon detections or cases. Ingested events don't
     become detections without them.
- Network access from serverless compute to the connector host (`*.ingest.<region>.crowdstrike.com`). If
  the workspace has a serverless network policy that restricts egress, allow this host.
- A Databricks secret scope with these keys:

  | Key (default name) | Value |
  |---|---|
  | `crowdstrike-hec-key` | API key of the HEC data connector |
  | for example `lakewatch-client-id` | Optional: client ID of a service principal that reads the alerts |
  | for example `lakewatch-client-secret` | Optional: OAuth secret of that service principal |

## Deployment

### 1. Check the connector

`scripts/send_test_event.py` sends one synthetic signal and one synthetic alert
(`lakewatch_catalog = "synthetic-test"`). Use it to check the URL, the key, the network path and the
Falcon parser:

```sh
uv sync
CROWDSTRIKE_HEC_KEY=<api key> uv run python scripts/send_test_event.py \
  --url https://<connector-id>.ingest.<region>.crowdstrike.com/services/collector
```

`--auth basic` sends the key as the password of HTTP Basic auth instead. If the connector accepts it,
the Lakewatch alert webhook export (it supports only Basic auth in the URL) could also send to it
directly.

### 2. Pipeline and job

Pass the variables with `--var`, or put them into `.databricks/bundle/<target>/variable-overrides.json`
(git-ignored), for example:

```json
{
  "lakewatch_catalog": "<Lakewatch catalog>",
  "catalog": "<catalog for the mirror schema>",
  "secret_scope": "<secret scope>",
  "hec_url": "https://<connector-id>.ingest.<region>.crowdstrike.com/services/collector",
  "start_from": "2026-12-01"
}
```

```sh
databricks bundle deploy -t dev --profile <profile>
databricks bundle run lakewatch_crowdstrike_sync -t dev --profile <profile>
```

The `dev` target deploys in development mode with a paused schedule. `prod` deploys in production mode.

| Variable | Default | Description |
|---|---|---|
| `lakewatch_catalog` | | Lakewatch catalog |
| `signals_table` | `<lakewatch_catalog>.__lakewatch.signals` | Signals view |
| `workspace_url` | empty (detected) | Workspace URL, for the Lakewatch API and `alert_url` |
| `start_from` | empty (all) | Send only signals and alerts created at or after this ISO 8601 timestamp (UTC if no offset) |
| `min_severity` | `Informational` | Send only signals and alerts of this severity or higher |
| `forward_signals` | `true` | Send signals |
| `forward_alerts` | `true` | Send alerts |
| `alert_type` | `security` | `security` (from detection rules), `system`, or `all` |
| `catalog` | | Catalog of the pipeline schema |
| `schema` | `lakewatch_crowdstrike_sync` | Schema of the mirror, created by the bundle |
| `secret_scope` | | Secret scope with the keys above |
| `hec_url` | | URL of the HEC data connector |
| `hec_key_name` | `crowdstrike-hec-key` | Secret key with the connector API key |
| `hec_batch_size` | `200` | Events per HEC request |
| `hec_max_payload_bytes` | `1000000` | Maximum size of a HEC request body |
| `lakewatch_client_id_key` | empty (pipeline identity) | Secret key with the client ID of a service principal that reads the alerts |
| `lakewatch_client_secret_key` | empty (pipeline identity) | Secret key with its OAuth secret |
| `connector_dependency` | `cyber-spark-data-connectors==0.0.11` | pip requirement or wheel path of the connectors |
| `schedule` | `0 */15 * * * ?` | Quartz cron schedule of the job |
| `timezone` | `UTC` | Time zone of the schedule |
| `pause_status` | `UNPAUSED` (`PAUSED` in `dev`) | Schedule status |
| `notification_emails` | `[]` | Emails notified when the job fails |

## Behaviour

- The first update mirrors all signals and sends the signals and alerts created at or after
  `start_from` (all of them when it's empty). Use it to avoid sending the whole history.
- `start_from` and `min_severity` apply as the streams read new data: changing them later doesn't send
  what was skipped before.
- **Only new signals and alerts are sent.** Later changes are not sent again: the `alert_id` of a signal,
  and the state, assignee and classification of an alert. A signal can be sent before Lakewatch links it
  to an alert (in the test, 166 of 873 signals had no `alert_id` yet). In Falcon, the alert fields show the values at
  the time the alert was read.
- **A full refresh of the pipeline sends everything again** (subject to `start_from`): sinks only append.
  Use `signal_id` and `alert_id` to remove duplicates in Falcon queries.
- A failed HEC request fails the update. The next run restarts from the last checkpoint, so some events
  may be sent twice. Delivery is at least once.
- Setting `forward_signals` to `false` removes the `signals_mirror` table on the next update. Setting it back
  to `true` mirrors all signals again, and sends them subject to `start_from`.

## Testing without a Falcon tenant

`scripts/hec_stub_app/` is a HEC stub to deploy as a Databricks App. It keeps the received events in
memory: `POST /services/collector`, `GET /stats`, `GET /events?sourcetype=&limit=`, `POST /reset`. The
Databricks Apps proxy accepts only a Databricks token, so use a short-lived OAuth token of a user or
service principal with `CAN_USE` on the app as the "HEC key" in the secret scope (note: the proxy also
accepts the token as a Basic-auth password, so the stub can't prove the Bearer scheme by itself).

```sh
databricks workspace import-dir scripts/hec_stub_app /Workspace/Users/<you>/hec-stub --profile <profile>
databricks apps create hec-stub --profile <profile>
databricks apps deploy hec-stub --source-code-path /Workspace/Users/<you>/hec-stub --profile <profile>
databricks auth token --profile <profile>   # access_token = HEC key, valid for about an hour
```

Set `hec_url` to `https://<app URL>/services/collector`.

Results on a test catalog (2026-12-04, `start_from = 2026-12-01`): the first successful update sent
713 alerts and 873 signals (equal to the distinct signals in the view), with no duplicates; the next
updates sent only new data.

## Development

```sh
uv sync
uv run pytest
```

`pyproject.toml` takes cyber-spark-data-connectors from a local checkout next to this repository
(`../../cyber-spark-data-connectors`) until version 0.0.11 is on PyPI.

## Follow-ups

- A Falcon parser and correlation rules for the Lakewatch events (like the Sentinel analytics rules in
  [lakewatch-sentinel-alerts-sync](../lakewatch-sentinel-alerts-sync/)).
- Alert updates (state, assignee, classification, closing), when the alerts API can be read by
  `update_time`.
- MITRE ATT&CK tactics and techniques of the signals and alerts (from the Lakewatch rules).
- Synchronization back: Falcon case status to the Lakewatch alert state.
