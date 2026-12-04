import base64
import json
from datetime import UTC, datetime
from unittest.mock import Mock, patch

import send_test_event


def test_build_events():
    signal, alert = send_test_event.build_events(datetime(2026, 12, 1, tzinfo=UTC))
    assert signal["sourcetype"] == "lakewatch:signal"
    assert alert["sourcetype"] == "lakewatch:alert"
    assert signal["event"]["lakewatch_catalog"] == "synthetic-test"
    # The alert and its signal are linked
    assert signal["event"]["alert_id"] == alert["event"]["alert_id"]
    assert signal["time"] == datetime(2026, 12, 1, tzinfo=UTC).timestamp()


def test_auth_header():
    assert send_test_event.auth_header("bearer", "k") == "Bearer k"
    user, password = base64.b64decode(send_test_event.auth_header("basic", "k")[6:]).decode().split(":")
    assert password == "k"


def test_main_posts_both_events(monkeypatch):
    monkeypatch.setenv("CROWDSTRIKE_HEC_KEY", "secret")
    with patch("send_test_event.requests.post", return_value=Mock(status_code=200, text="ok")) as post:
        assert send_test_event.main(["--url", "https://x/services/collector"]) == 0
    lines = post.call_args[1]["data"].split("\n")
    assert [json.loads(line)["sourcetype"] for line in lines] == ["lakewatch:signal", "lakewatch:alert"]
    assert post.call_args[1]["headers"]["Authorization"] == "Bearer secret"


def test_main_fails_on_error_status(monkeypatch):
    monkeypatch.setenv("CROWDSTRIKE_HEC_KEY", "secret")
    with patch("send_test_event.requests.post", return_value=Mock(status_code=401, text="denied")):
        assert send_test_event.main(["--url", "https://x/services/collector"]) == 1


def test_main_needs_key(monkeypatch):
    monkeypatch.delenv("CROWDSTRIKE_HEC_KEY", raising=False)
    assert send_test_event.main(["--url", "https://x/services/collector"]) == 2
