"""Synchronization of Lakewatch signals to a Microsoft Sentinel (Log Analytics) custom table.

The signals view (`<catalog>.__lakewatch.signals`) can't be read as a stream (it contains a join), so
the pipeline keeps a mirror of it (one row per signal_id) with snapshot Auto CDC and forwards the
inserts of the mirror's change data feed to the `ms-sentinel` sink of cyber-spark-data-connectors.
"""

from cyber_connectors import MicrosoftSentinelDataSource
from databricks.sdk.runtime import dbutils
from pyspark import pipelines as dp
from sentinel_mapping import dedupe_signals, filter_new_signals, parse_start_from, to_sentinel_columns

signals_table = spark.conf.get("signals_table")
lakewatch_catalog = spark.conf.get("lakewatch_catalog")
# Fails the update before any flow runs if the value is malformed
start_from = parse_start_from(spark.conf.get("start_from", ""))
secret_scope = spark.conf.get("secret_scope")

spark.dataSource.register(MicrosoftSentinelDataSource)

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
    name="sentinel",
    format="ms-sentinel",
    options={
        "dce": spark.conf.get("dce"),
        "dcr_id": spark.conf.get("dcr_id"),
        "dcs": spark.conf.get("dcs"),
        "tenant_id": spark.conf.get("tenant_id"),
        "client_id": dbutils.secrets.get(secret_scope, spark.conf.get("client_id_key")),
        "client_secret": dbutils.secrets.get(secret_scope, spark.conf.get("client_secret_key")),
    },
)


@dp.append_flow(name="push_signals_to_sentinel", target="sentinel")
def push_signals_to_sentinel():
    changes = spark.readStream.option("readChangeFeed", "true").table("signals_mirror")
    return to_sentinel_columns(filter_new_signals(changes, start_from), lakewatch_catalog)
