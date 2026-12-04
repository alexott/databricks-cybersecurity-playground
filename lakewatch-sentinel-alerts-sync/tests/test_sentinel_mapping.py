import json
from datetime import UTC, datetime

import pytest
from cyber_connectors.common import DateTimeJsonEncoder
from pyspark.sql import functions as F
from sentinel_mapping import dedupe_signals, filter_new_signals, parse_start_from, to_sentinel_columns

SIGNALS_SCHEMA = (
    "signal_id string, catalog_id string, event_time timestamp, rule_id string, rule_name string, "
    "rule_version string, created_at timestamp, summary string, context string, severity string, "
    "alert_id string, _change_type string"
)

SENTINEL_COLUMNS = [
    "TimeGenerated",
    "CreatedAt",
    "EventTime",
    "SignalId",
    "RuleId",
    "RuleName",
    "RuleVersion",
    "Severity",
    "Summary",
    "Context",
    "AlertId",
    "CatalogId",
    "LakewatchCatalog",
]


def signal(signal_id, created_at="2026-11-01T00:00:00", context='{"src_ip":"1.2.3.4"}', change_type="insert"):
    return (
        signal_id,
        "cat-1",
        datetime.fromisoformat("2026-10-31T12:00:00"),
        "rule-1",
        "lwv2_aottdb.detection.rule_1",
        "1",
        datetime.fromisoformat(created_at),
        f"Summary of {signal_id}",
        context,
        "High",
        f"alert-{signal_id}",
        change_type,
    )


def signals_df(spark, rows):
    return spark.createDataFrame(rows, SIGNALS_SCHEMA)


def ids(df):
    return sorted(r["signal_id"] for r in df.collect())


def test_parse_start_from_empty():
    assert parse_start_from("") is None
    assert parse_start_from("  ") is None


def test_parse_start_from_formats():
    assert parse_start_from("2026-11-01") == datetime(2026, 11, 1, tzinfo=UTC)
    assert parse_start_from("2026-11-01T10:00:00+02:00") == datetime(2026, 11, 1, 8, 0, tzinfo=UTC)
    assert parse_start_from("2026-11-01T10:00:00Z") == datetime(2026, 11, 1, 10, 0, tzinfo=UTC)


@pytest.mark.parametrize("value", ["yesterday", "2026-13-01"])
def test_parse_start_from_rejects_garbage(value):
    with pytest.raises(ValueError, match="start_from must be an ISO 8601 timestamp"):
        parse_start_from(value)


def test_dedupe_signals(spark_session):
    """One row per signal_id: the view can return identical duplicates, and snapshot Auto CDC fails on them."""
    df = signals_df(spark_session, [signal("dup"), signal("dup"), signal("linked"), signal("one")]).drop("_change_type")
    # The same signal without an alert yet: the row with the alert wins
    no_alert = (
        signals_df(spark_session, [signal("linked")]).drop("_change_type").withColumn("alert_id", F.lit(None).cast("string"))
    )
    result = dedupe_signals(df.unionByName(no_alert))
    assert ids(result) == ["dup", "linked", "one"]
    assert result.filter("signal_id = 'linked'").first()["alert_id"] == "alert-linked"
    assert result.columns == df.columns


def test_filter_new_signals_inserts_only(spark_session):
    df = signals_df(
        spark_session,
        [
            signal("s1", change_type="insert"),
            signal("s2", change_type="update_preimage"),
            signal("s3", change_type="update_postimage"),
            signal("s4", change_type="delete"),
        ],
    )
    assert ids(filter_new_signals(df, None)) == ["s1"]


def test_filter_new_signals_start_from(spark_session):
    df = signals_df(
        spark_session,
        [
            signal("s1", created_at="2026-10-31T23:59:59"),
            signal("s2", created_at="2026-11-01T00:00:00"),
            signal("s3", created_at="2026-11-02T00:00:00"),
        ],
    )
    assert ids(filter_new_signals(df, datetime(2026, 11, 1, tzinfo=UTC))) == ["s2", "s3"]
    assert ids(filter_new_signals(df, None)) == ["s1", "s2", "s3"]


def test_to_sentinel_columns(spark_session):
    df = to_sentinel_columns(
        signals_df(spark_session, [signal("s1", context='{"src_ip":"1.2.3.4","asn":"64621"}')]),
        "lwv2_aottdb",
    )
    assert df.columns == SENTINEL_COLUMNS
    assert dict(df.dtypes)["Context"] == "map<string,string>"
    row = df.collect()[0]
    assert row["TimeGenerated"] == row["CreatedAt"] == datetime(2026, 11, 1)
    assert row["EventTime"] == datetime(2026, 10, 31, 12, 0)
    assert row["SignalId"] == "s1"
    assert row["AlertId"] == "alert-s1"
    assert row["Context"] == {"src_ip": "1.2.3.4", "asn": "64621"}
    assert row["LakewatchCatalog"] == "lwv2_aottdb"


def test_to_sentinel_columns_bad_context(spark_session):
    df = to_sentinel_columns(
        signals_df(spark_session, [signal("s1", context=None), signal("s2", context="not json")]),
        "lwv2_aottdb",
    )
    rows = df.collect()
    assert len(rows) == 2
    assert all(r["Context"] is None for r in rows)


def test_payload_serializes_like_connector(spark_session):
    row = to_sentinel_columns(signals_df(spark_session, [signal("s1")]), "lwv2_aottdb").collect()[0]
    # The same conversion as cyber_connectors' AzureMonitorWriter.write
    payload = json.loads(json.dumps(row.asDict(recursive=True), cls=DateTimeJsonEncoder))
    assert payload["Context"] == {"src_ip": "1.2.3.4"}
    assert isinstance(payload["TimeGenerated"], str)
    assert payload["TimeGenerated"].startswith("2026-")
