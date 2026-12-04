"""Mapping of Lakewatch signals and alerts to the JSON events sent to CrowdStrike Falcon Next-Gen SIEM.

Each output row becomes the `event` object of one HEC event, so the column names are the field names
that the Falcon parser sees.
"""

from collections.abc import Callable
from datetime import UTC, datetime

from pyspark.sql import DataFrame
from pyspark.sql import Window
from pyspark.sql import functions as F

# Lakewatch serializes the signal context as a flat JSON object with string values.
CONTEXT_SCHEMA = "map<string,string>"

SEVERITIES = ["Informational", "Low", "Medium", "High", "Critical"]

VENDOR = "Databricks"
PRODUCT = "Lakewatch"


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


def parse_bool(name: str, value: str) -> bool:
    """Parse a true/false pipeline setting; anything else fails the update."""
    normalized = value.strip().lower()
    if normalized not in ("true", "false"):
        raise ValueError(f"{name} must be true or false, got '{value}'")
    return normalized == "true"


def severities_from(min_severity: str) -> list[str]:
    """Severities at or above min_severity (case-insensitive)."""
    names = {s.lower(): i for i, s in enumerate(SEVERITIES)}
    key = min_severity.strip().lower()
    if key not in names:
        raise ValueError(f"min_severity must be one of {', '.join(SEVERITIES)}, got '{min_severity}'")
    return SEVERITIES[names[key] :]


def lakewatch_auth_options(
    client_id_key: str,
    client_secret_key: str,
    get_secret: Callable[[str], str],
    get_token: Callable[[], str],
) -> dict[str, str]:
    """Credentials of the lakewatch-alerts data source.

    With both secret keys set, a service principal (OAuth M2M; the data source gets a new token for every
    micro-batch).  With none, an OAuth token of the pipeline identity, taken when the update starts.
    """
    client_id_key, client_secret_key = client_id_key.strip(), client_secret_key.strip()
    if client_id_key and client_secret_key:
        return {"client_id": get_secret(client_id_key), "client_secret": get_secret(client_secret_key)}
    if client_id_key or client_secret_key:
        raise ValueError("Set both lakewatch_client_id_key and lakewatch_client_secret_key, or none of them")
    return {"databricks_token": get_token()}


def alerts_start_time(start_from: datetime | None) -> str:
    """start_time option of the lakewatch-alerts stream: all alerts when start_from is empty."""
    if start_from is None:
        return "earliest"
    return start_from.strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def dedupe_signals(signals: DataFrame) -> DataFrame:
    """One row per signal_id, preferring a row with an alert_id.

    The signals view can return the same signal more than once (seen on a test catalog: identical rows),
    and snapshot Auto CDC fails on duplicate keys.
    """
    order = Window.partitionBy("signal_id").orderBy(F.col("alert_id").isNull(), F.col("alert_id"))
    return signals.withColumn("_rn", F.row_number().over(order)).filter(F.col("_rn") == 1).drop("_rn")


def filter_new_signals(changes: DataFrame, start_from: datetime | None, severities: list[str]) -> DataFrame:
    """Keep the change feed rows of new signals with a selected severity, created at or after start_from."""
    df = changes.filter(F.col("_change_type") == "insert").filter(F.col("severity").isin(severities))
    if start_from is not None:
        df = df.filter(F.col("created_at") >= F.lit(start_from))
    return df


def to_signal_events(signals: DataFrame, lakewatch_catalog: str) -> DataFrame:
    """Select the signal fields sent to CrowdStrike."""
    return signals.select(
        F.lit(VENDOR).alias("vendor"),
        F.lit(PRODUCT).alias("product"),
        F.lit("signal").alias("lakewatch_type"),
        F.lit(lakewatch_catalog).alias("lakewatch_catalog"),
        "catalog_id",
        "signal_id",
        "created_at",
        "event_time",
        "rule_id",
        "rule_name",
        "rule_version",
        "severity",
        "summary",
        F.from_json("context", CONTEXT_SCHEMA).alias("context"),
        "alert_id",
        # Lakewatch sets alert_id = "suppressed" on signals that don't raise an alert.
        F.coalesce(F.col("alert_id") == F.lit("suppressed"), F.lit(False)).alias("suppressed"),
    )


def filter_alerts(alerts: DataFrame, severities: list[str]) -> DataFrame:
    """Keep the alerts with a selected severity."""
    return alerts.filter(F.col("severity").isin(severities))


def to_alert_events(alerts: DataFrame, lakewatch_catalog: str, workspace_url: str) -> DataFrame:
    """Select the alert fields sent to CrowdStrike, with a link back to the alert in Lakewatch."""
    alerts_url = workspace_url.rstrip("/") + "/lakewatch/explore/alerts/"
    return alerts.select(
        F.lit(VENDOR).alias("vendor"),
        F.lit(PRODUCT).alias("product"),
        F.lit("alert").alias("lakewatch_type"),
        F.lit(lakewatch_catalog).alias("lakewatch_catalog"),
        "catalog_id",
        "alert_id",
        "seq_id",
        "name",
        "alert_type",
        "alert_state",
        "classification",
        "severity",
        "title",
        "description",
        "first_event_summary",
        "total_event_count",
        "first_event_time",
        "last_event_time",
        "create_time",
        "update_time",
        F.col("origin.resource_name").alias("rule_resource_name"),
        F.col("origin.display_name").alias("rule_display_name"),
        F.col("assignee.email").alias("assignee_email"),
        "annotations",
        F.concat(F.lit(alerts_url), F.col("seq_id")).alias("alert_url"),
    )
