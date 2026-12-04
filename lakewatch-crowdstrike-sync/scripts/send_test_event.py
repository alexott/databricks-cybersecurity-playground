"""Send one synthetic Lakewatch signal and one synthetic alert to a Falcon Next-Gen SIEM HEC data connector.

Use it to check the connector URL, the API key, the network path and the Falcon parser before deploying
the pipeline.  The events have `lakewatch_catalog = "synthetic-test"`, so they're easy to exclude.

    CROWDSTRIKE_HEC_KEY=<api key> python scripts/send_test_event.py \
        --url https://<connector-id>.ingest.<region>.crowdstrike.com/services/collector

`--auth basic` sends the key as the password of HTTP Basic auth instead of a bearer token.  It shows if the
connector accepts it, so that the Lakewatch alert webhook (which supports only Basic auth) could send to it
directly.
"""

import argparse
import base64
import json
import os
import sys
import time
import uuid
from datetime import UTC, datetime

import requests

TEST_CATALOG = "synthetic-test"


def build_events(now: datetime) -> list[dict]:
    """HEC events with the same fields as the pipeline sends."""
    iso = now.strftime("%Y-%m-%dT%H:%M:%S.%f+00:00")
    alert_id = str(uuid.uuid4())
    common = {"vendor": "Databricks", "product": "Lakewatch", "lakewatch_catalog": TEST_CATALOG}
    signal = {
        **common,
        "lakewatch_type": "signal",
        "catalog_id": "00000000-0000-0000-0000-000000000000",
        "signal_id": str(uuid.uuid4()),
        "created_at": iso,
        "event_time": iso,
        "rule_id": "00000000-0000-0000-0000-000000000001",
        "rule_name": f"{TEST_CATALOG}.detection.test_rule",
        "rule_version": "1",
        "severity": "High",
        "summary": "Synthetic test signal from send_test_event.py",
        "context": {"user": "test-user@synthetic.test", "src_ip": "203.0.113.7"},
        "alert_id": alert_id,
        "suppressed": False,
    }
    alert = {
        **common,
        "lakewatch_type": "alert",
        "catalog_id": "00000000-0000-0000-0000-000000000000",
        "alert_id": alert_id,
        "seq_id": "sec-0",
        "alert_type": "SECURITY_ALERT",
        "alert_state": "OPEN",
        "severity": "High",
        "title": "Synthetic test alert from send_test_event.py",
        "first_event_summary": "Synthetic test signal from send_test_event.py",
        "total_event_count": 1,
        "create_time": iso,
        "rule_display_name": "test_rule",
    }
    ts = now.timestamp()
    return [
        {"sourcetype": "lakewatch:signal", "source": f"lakewatch:{TEST_CATALOG}", "time": ts, "event": signal},
        {"sourcetype": "lakewatch:alert", "source": f"lakewatch:{TEST_CATALOG}", "time": ts, "event": alert},
    ]


def auth_header(scheme: str, key: str) -> str:
    if scheme == "bearer":
        return f"Bearer {key}"
    return "Basic " + base64.b64encode(f"lakewatch:{key}".encode()).decode()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--url", required=True, help="HEC URL of the data connector (.../services/collector)")
    parser.add_argument("--auth", choices=["bearer", "basic"], default="bearer", help="Authorization scheme")
    parser.add_argument("--key-env", default="CROWDSTRIKE_HEC_KEY", help="Environment variable with the API key")
    args = parser.parse_args(argv)

    key = os.environ.get(args.key_env)
    if not key:
        print(f"Set the API key in {args.key_env}", file=sys.stderr)
        return 2

    body = "\n".join(json.dumps(e) for e in build_events(datetime.now(UTC)))
    started = time.monotonic()
    response = requests.post(
        args.url, data=body, headers={"Authorization": auth_header(args.auth, key)}, timeout=30
    )
    print(f"HTTP {response.status_code} in {time.monotonic() - started:.2f}s: {response.text[:500]}")
    return 0 if response.status_code < 300 else 1


if __name__ == "__main__":
    sys.exit(main())
