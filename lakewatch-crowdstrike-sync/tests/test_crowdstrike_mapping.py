import json
from datetime import UTC, datetime
from unittest.mock import Mock, patch

import pytest
from pyspark.sql import functions as F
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
from cyber_connectors.Lakewatch import ALERT_SCHEMA
from cyber_connectors.Splunk import SplunkHecBatchWriter

SIGNALS_SCHEMA = (
    "signal_id string, catalog_id string, event_time timestamp, rule_id string, rule_name string, "
    "rule_version string, created_at timestamp, summary string, context string, severity string, "
    "alert_id string, _change_type string"
)

ALL = ["Informational", "Low", "Medium", "High", "Critical"]


def signal(signal_id, created_at="2026-11-01T00:00:00", severity="High", alert_id=None, change_type="insert"):
    return (
        signal_id,
        "cat-1",
        datetime.fromisoformat("2026-10-31T12:00:00"),
        "rule-1",
        "lw.detection.rule_1",
        "1",
        datetime.fromisoformat(created_at),
        f"Summary of {signal_id}",
        '{"src_ip":"1.2.3.4","user":"u1"}',
        severity,
        alert_id if alert_id is not None else f"alert-{signal_id}",
        change_type,
    )


def signals_df(spark, rows):
    return spark.createDataFrame(rows, SIGNALS_SCHEMA)


def alert(seq, severity="High"):
    created = datetime.fromisoformat("2026-11-01T10:00:00")
    return (
        f"rules/r1/alerts/a{seq}",
        f"a{seq}",
        f"sec-{seq}",
        "cat-1",
        "SECURITY_ALERT",
        "OPEN",
        None,
        severity,
        f"Alert {seq}",
        "Description",
        ("ORIGIN_RULE", "rules/r1", "rule_1"),
        ("42", "REGULAR_USER", "analyst@example.com", "Analyst"),
        "First event",
        3,
        created,
        created,
        created,
        created,
        {"k": "v"},
    )


def ids(df, column):
    return sorted(r[column] for r in df.collect())


# --- settings ---


def test_parse_start_from():
    assert parse_start_from("") is None
    assert parse_start_from("2026-11-01") == datetime(2026, 11, 1, tzinfo=UTC)
    assert parse_start_from("2026-11-01T12:00:00+02:00") == datetime(2026, 11, 1, 10, tzinfo=UTC)
    with pytest.raises(ValueError, match="start_from"):
        parse_start_from("yesterday")


@pytest.mark.parametrize(("value", "expected"), [("true", True), (" TRUE ", True), ("false", False)])
def test_parse_bool(value, expected):
    assert parse_bool("x", value) is expected


def test_parse_bool_invalid():
    with pytest.raises(ValueError, match="forward_alerts"):
        parse_bool("forward_alerts", "yes")


def test_severities_from():
    assert severities_from("Informational") == ALL
    assert severities_from("medium") == ["Medium", "High", "Critical"]
    assert severities_from("Critical") == ["Critical"]
    with pytest.raises(ValueError, match="min_severity"):
        severities_from("Severe")


def test_alerts_start_time():
    assert alerts_start_time(None) == "earliest"
    assert alerts_start_time(datetime(2026, 11, 1, tzinfo=UTC)) == "2026-11-01T00:00:00.000000Z"


# --- signals ---


def test_dedupe_signals(spark_session):
    rows = [
        signal("dup"),
        signal("dup"),
        signal("linked-later", alert_id="a1"),
        signal("one"),
    ]
    df = signals_df(spark_session, rows).drop("_change_type")
    # The same signal without an alert yet: the row with the alert wins
    no_alert = signals_df(spark_session, [signal("linked-later")]).drop("_change_type").withColumn("alert_id", F.lit(None))
    result = dedupe_signals(df.unionByName(no_alert))
    assert ids(result, "signal_id") == ["dup", "linked-later", "one"]
    assert result.filter("signal_id = 'linked-later'").first()["alert_id"] == "a1"
    assert result.columns == df.columns


def test_filter_new_signals_inserts_only(spark_session):
    df = signals_df(spark_session, [signal("s1"), signal("s2", change_type="update_postimage")])
    assert ids(filter_new_signals(df, None, ALL), "signal_id") == ["s1"]


def test_filter_new_signals_start_from_and_severity(spark_session):
    df = signals_df(
        spark_session,
        [
            signal("old", created_at="2026-10-01T00:00:00"),
            signal("new", created_at="2026-11-02T00:00:00"),
            signal("low", created_at="2026-11-02T00:00:00", severity="Low"),
        ],
    )
    result = filter_new_signals(df, datetime(2026, 11, 1, tzinfo=UTC), severities_from("Medium"))
    assert ids(result, "signal_id") == ["new"]


def test_to_signal_events(spark_session):
    df = signals_df(spark_session, [signal("s1"), signal("s2", alert_id="suppressed")])
    no_alert = signals_df(spark_session, [signal("s3")]).withColumn("alert_id", F.lit(None).cast("string"))
    rows = {r["signal_id"]: r.asDict(recursive=True) for r in to_signal_events(df.unionByName(no_alert), "lw").collect()}
    assert rows["s3"]["suppressed"] is False
    s1 = rows["s1"]
    assert s1["vendor"] == "Databricks"
    assert s1["product"] == "Lakewatch"
    assert s1["lakewatch_type"] == "signal"
    assert s1["lakewatch_catalog"] == "lw"
    assert s1["context"] == {"src_ip": "1.2.3.4", "user": "u1"}
    assert s1["suppressed"] is False
    assert rows["s2"]["suppressed"] is True
    assert "_change_type" not in s1


# --- alerts ---


def test_filter_alerts(spark_session):
    df = spark_session.createDataFrame([alert(1), alert(2, severity="Informational")], ALERT_SCHEMA)
    assert ids(filter_alerts(df, severities_from("Low")), "alert_id") == ["a1"]


def test_to_alert_events(spark_session):
    df = spark_session.createDataFrame([alert(7)], ALERT_SCHEMA)
    row = to_alert_events(df, "lw", "https://host.example.com/").first().asDict(recursive=True)
    assert row["lakewatch_type"] == "alert"
    assert row["alert_url"] == "https://host.example.com/lakewatch/explore/alerts/sec-7"
    assert row["rule_resource_name"] == "rules/r1"
    assert row["rule_display_name"] == "rule_1"
    assert row["assignee_email"] == "analyst@example.com"
    assert row["annotations"] == {"k": "v"}


# --- what the sink sends ---


@pytest.fixture
def hec_session():
    """Patch TaskContext and the HTTP session of the splunk writer; yields the mocked session."""
    with (
        patch("pyspark.TaskContext") as task_context,
        patch("cyber_connectors.Splunk.get_http_session") as get_session,
    ):
        task_context.get.return_value = Mock(partitionId=Mock(return_value=0))
        session = Mock()
        session.post.return_value = Mock(status_code=200, text='{"text":"Success","code":0}')
        get_session.return_value = session
        session.get_session = get_session
        yield session


def test_signal_hec_payload(spark_session, hec_session):
    """The sink options of the pipeline produce Bearer auth and an event object with a parsed context."""
    events = to_signal_events(signals_df(spark_session, [signal("s1")]), "lw")
    writer = SplunkHecBatchWriter(
        {
            "url": "https://x.ingest.example.com/services/collector",
            "token": "key",
            "auth_scheme": "Bearer",
            "sourcetype": "lakewatch:signal",
            "source": "lakewatch:lw",
            "time_column": "created_at",
        }
    )
    writer.write(iter(events.collect()))
    assert hec_session.get_session.call_args[1]["additional_headers"]["Authorization"] == "Bearer key"
    sent = json.loads(hec_session.post.call_args[1]["data"])
    assert sent["sourcetype"] == "lakewatch:signal"
    assert sent["source"] == "lakewatch:lw"
    assert sent["time"] == datetime(2026, 11, 1, tzinfo=UTC).timestamp()
    assert sent["event"]["context"] == {"src_ip": "1.2.3.4", "user": "u1"}
    assert sent["event"]["created_at"].startswith("2026-11-01T00:00:00")


# --- Lakewatch credentials ---


def test_lakewatch_auth_service_principal():
    secrets = {"id-key": "client-1", "secret-key": "s3cret"}
    options = lakewatch_auth_options("id-key", "secret-key", secrets.__getitem__, lambda: pytest.fail("no token"))
    assert options == {"client_id": "client-1", "client_secret": "s3cret"}


def test_lakewatch_auth_pipeline_identity():
    options = lakewatch_auth_options("", " ", lambda key: pytest.fail("no secret"), lambda: "tok")
    assert options == {"databricks_token": "tok"}


def test_lakewatch_auth_needs_both_keys():
    with pytest.raises(ValueError, match="both"):
        lakewatch_auth_options("id-key", "", lambda key: "x", lambda: "tok")
