"""Mapping of Lakewatch signals to the columns of the LakewatchSignals_CL Log Analytics table."""

from datetime import UTC, datetime

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

# Lakewatch serializes the signal context as a flat JSON object with string values.
CONTEXT_SCHEMA = "map<string,string>"


def parse_start_from(value: str) -> datetime | None:
    """Parse the start_from setting: empty means no filter, naive timestamps are UTC."""
    value = value.strip()
    if not value:
        return None
    try:
        ts = datetime.fromisoformat(value)
    except ValueError:
        raise ValueError(f"start_from must be an ISO 8601 timestamp, got '{value}'") from None
    if ts.tzinfo is None:
        ts = ts.replace(tzinfo=UTC)
    return ts.astimezone(UTC)


def dedupe_signals(signals: DataFrame) -> DataFrame:
    """One row per signal_id, preferring a row with an alert_id.

    The signals view can return the same signal more than once (seen on a test catalog: identical rows),
    and snapshot Auto CDC fails on duplicate keys.
    """
    order = Window.partitionBy("signal_id").orderBy(F.col("alert_id").isNull(), F.col("alert_id"))
    return signals.withColumn("_rn", F.row_number().over(order)).filter(F.col("_rn") == 1).drop("_rn")


def filter_new_signals(changes: DataFrame, start_from: datetime | None) -> DataFrame:
    """Keep the change feed rows of new signals, created at or after start_from when it's set."""
    df = changes.filter(F.col("_change_type") == "insert")
    if start_from is not None:
        df = df.filter(F.col("created_at") >= F.lit(start_from))
    return df


def to_sentinel_columns(signals: DataFrame, lakewatch_catalog: str) -> DataFrame:
    """Select the signal columns under their Log Analytics names."""
    return signals.select(
        F.col("created_at").alias("TimeGenerated"),
        F.col("created_at").alias("CreatedAt"),
        F.col("event_time").alias("EventTime"),
        F.col("signal_id").alias("SignalId"),
        F.col("rule_id").alias("RuleId"),
        F.col("rule_name").alias("RuleName"),
        F.col("rule_version").alias("RuleVersion"),
        F.col("severity").alias("Severity"),
        F.col("summary").alias("Summary"),
        F.from_json("context", CONTEXT_SCHEMA).alias("Context"),
        F.col("alert_id").alias("AlertId"),
        F.col("catalog_id").alias("CatalogId"),
        F.lit(lakewatch_catalog).alias("LakewatchCatalog"),
    )
