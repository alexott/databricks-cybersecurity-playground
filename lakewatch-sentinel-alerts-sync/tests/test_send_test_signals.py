import json
import uuid
from collections import Counter
from datetime import UTC, datetime

from send_test_signals import RISK_IP, RISK_USER, build_test_signals
from test_sentinel_mapping import SENTINEL_COLUMNS

NOW = datetime(2026, 11, 20, 12, tzinfo=UTC)
ENTITY_KEYS = {"user", "user_name", "actor", "requester", "src_ip", "source_ip"}


def by_severity(rows, severity):
    return [r for r in rows if r["Severity"] == severity]


def test_build_test_signals_columns():
    rows = build_test_signals(NOW)
    for row in rows:
        assert set(row) == set(SENTINEL_COLUMNS)
        assert row["LakewatchCatalog"] == "synthetic-test"
        assert row["TimeGenerated"] == row["CreatedAt"] == NOW.isoformat()
    json.dumps(rows)


def test_build_test_signals_severities():
    rows = build_test_signals(NOW)
    assert len(rows) == 18
    assert Counter(r["Severity"] for r in rows) == {"Critical": 1, "High": 2, "Low": 15}
    ids = {r["SignalId"] for r in rows}
    assert len(ids) == 18
    assert ids.isdisjoint(r["SignalId"] for r in build_test_signals(NOW))


def test_build_test_signals_risk_exceeds_thresholds():
    risk = [r for r in build_test_signals(NOW) if r["Context"].get("user") == RISK_USER]
    score = {"Critical": 10, "High": 5, "Medium": 3, "Low": 1}
    assert sum(score[r["Severity"]] for r in risk) >= 15
    assert len({r["RuleName"] for r in risk}) >= 3
    assert all(r["Context"]["source_ip"] == RISK_IP for r in risk)


def test_build_test_signals_critical_without_entities():
    (critical,) = by_severity(build_test_signals(NOW), "Critical")
    assert ENTITY_KEYS.isdisjoint(critical["Context"])


def test_build_test_signals_reuses_alert_id():
    (critical,) = by_severity(build_test_signals(NOW, alert_id="a-1"), "Critical")
    assert critical["AlertId"] == "a-1"
    (critical,) = by_severity(build_test_signals(NOW), "Critical")
    uuid.UUID(critical["AlertId"])


def test_build_test_signals_suppressed():
    # Lakewatch sets alert_id = "suppressed" on signals that don't raise an alert (all Low ones on lwv2_aottdb,
    # and some others): the Low ones and one High signal of its own rule (an incident per rule)
    rows = build_test_signals(NOW)
    assert all(r["AlertId"] == "suppressed" for r in by_severity(rows, "Low"))
    (suppressed_high,) = [r for r in by_severity(rows, "High") if r["AlertId"] == "suppressed"]
    assert suppressed_high["RuleName"] == "synthetic.test.suppressed_high_rule"
    assert {"user", "src_ip"} <= set(suppressed_high["Context"])
    (critical,) = by_severity(rows, "Critical")
    assert critical["AlertId"] != "suppressed"
