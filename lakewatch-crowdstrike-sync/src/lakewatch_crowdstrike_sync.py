"""Synchronization of Lakewatch signals and alerts to CrowdStrike Falcon Next-Gen SIEM.

Both go to a Falcon HEC data connector through the `splunk` sink of cyber-spark-data-connectors, with
`auth_scheme=Bearer`.

- Signals: the signals view (`<catalog>.__lakewatch.signals`) can't be read as a stream (it contains a
  join), so the pipeline keeps a mirror of it with snapshot Auto CDC and forwards the inserts of the
  mirror's change data feed.
- Alerts: they aren't in a table, so the pipeline streams new alerts from the Lakewatch REST API with the
  `lakewatch-alerts` data source.
"""

from crowdstrike_mapping import (
    alerts_start_time,
    dedupe_signals,
    filter_alerts,
    filter_new_signals,
    lakewatch_auth_options,
    parse_bool,
    parse_start_from,
    severities_from,
    to_alert_events,
    to_signal_events,
)
from cyber_connectors import LakewatchAlertsDataSource, SplunkDataSource
from databricks.sdk import WorkspaceClient
from databricks.sdk.runtime import dbutils
from pyspark import pipelines as dp

lakewatch_catalog = spark.conf.get("lakewatch_catalog")
signals_table = spark.conf.get("signals_table")
# The pipeline driver has credentials, so the SDK resolves the workspace URL (used for API calls and alert links)
workspace_url = (spark.conf.get("workspace_url", "") or WorkspaceClient().config.host).rstrip("/")
secret_scope = spark.conf.get("secret_scope")
# Malformed values fail the update before any flow runs
start_from = parse_start_from(spark.conf.get("start_from", ""))
severities = severities_from(spark.conf.get("min_severity", "Informational"))
forward_signals = parse_bool("forward_signals", spark.conf.get("forward_signals", "true"))
forward_alerts = parse_bool("forward_alerts", spark.conf.get("forward_alerts", "true"))
if not (forward_signals or forward_alerts):
    raise ValueError("Nothing to forward: set forward_signals or forward_alerts to true")

spark.dataSource.register(SplunkDataSource)
spark.dataSource.register(LakewatchAlertsDataSource)

hec_options = {
    "url": spark.conf.get("hec_url"),
    "token": dbutils.secrets.get(secret_scope, spark.conf.get("hec_key_name")),
    # Falcon Next-Gen SIEM / LogScale HEC expects "Authorization: Bearer <API key>"
    "auth_scheme": "Bearer",
    "source": f"lakewatch:{lakewatch_catalog}",
    "batch_size": spark.conf.get("hec_batch_size", "200"),
    "max_payload_bytes": spark.conf.get("hec_max_payload_bytes", "1000000"),
}

if forward_signals:
    dp.create_streaming_table(
        name="signals_mirror",
        comment=f"Mirror of {signals_table}, one row per signal",
        table_properties={"delta.enableChangeDataFeed": "true"},
    )

    @dp.temporary_view(name="signals_snapshot", comment=f"{signals_table}, one row per signal_id")
    def signals_snapshot():
        return dedupe_signals(spark.read.table(signals_table))

    dp.create_auto_cdc_from_snapshot_flow(
        target="signals_mirror",
        source="signals_snapshot",
        keys=["signal_id"],
        stored_as_scd_type=1,
    )

    dp.create_sink(
        name="crowdstrike_signals",
        format="splunk",
        options={**hec_options, "sourcetype": "lakewatch:signal", "time_column": "created_at"},
    )

    @dp.append_flow(name="push_signals_to_crowdstrike", target="crowdstrike_signals")
    def push_signals_to_crowdstrike():
        changes = spark.readStream.option("readChangeFeed", "true").table("signals_mirror")
        return to_signal_events(filter_new_signals(changes, start_from, severities), lakewatch_catalog)


if forward_alerts:
    # Resolved when the update starts: a service principal from the secret scope, or the pipeline identity
    lakewatch_auth = lakewatch_auth_options(
        spark.conf.get("lakewatch_client_id_key", ""),
        spark.conf.get("lakewatch_client_secret_key", ""),
        lambda key: dbutils.secrets.get(secret_scope, key),
        lambda: WorkspaceClient().config.authenticate()["Authorization"].removeprefix("Bearer "),
    )

    dp.create_sink(
        name="crowdstrike_alerts",
        format="splunk",
        options={**hec_options, "sourcetype": "lakewatch:alert", "time_column": "create_time"},
    )

    @dp.append_flow(name="push_alerts_to_crowdstrike", target="crowdstrike_alerts")
    def push_alerts_to_crowdstrike():
        alerts = (
            spark.readStream.format("lakewatch-alerts")
            # Explicit credentials: the data source runs in Python workers without the pipeline's credentials
            .option("databricks_host", workspace_url)
            .options(**lakewatch_auth)
            .option("catalog_name", lakewatch_catalog)
            .option("alert_type", spark.conf.get("alert_type", "security"))
            .option("start_time", alerts_start_time(start_from))
            .load()
        )
        return to_alert_events(filter_alerts(alerts, severities), lakewatch_catalog, workspace_url)
