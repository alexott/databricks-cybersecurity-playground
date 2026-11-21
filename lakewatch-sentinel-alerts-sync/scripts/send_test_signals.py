"""Send synthetic Lakewatch signals to LakewatchSignals_CL, to test the Sentinel analytics rules.

The signals have LakewatchCatalog = "synthetic-test" and current timestamps: one Critical signal without
entities, one High signal, one suppressed High signal, and 15 suppressed Low signals for one user and IP over
3 rules (enough for the risk rules).
The service principal credentials come from AZURE_TENANT_ID, AZURE_CLIENT_ID and AZURE_CLIENT_SECRET.

    python scripts/send_test_signals.py \\
        --dce "$(terraform -chdir=terraform output -raw dce)" \\
        --dcr-id "$(terraform -chdir=terraform output -raw dcr_id)"

Pass --alert-id with the Critical alert ID of a previous run to check incident grouping.
"""

import argparse
import uuid
from datetime import UTC, datetime

RISK_USER = "risk-user@synthetic.test"
RISK_IP = "203.0.113.7"
CATALOG = "synthetic-test"


def _signal(now: datetime, severity: str, rule_name: str, context: dict, alert_id: str) -> dict:
    ts = now.isoformat()
    return {
        "TimeGenerated": ts,
        "CreatedAt": ts,
        "EventTime": ts,
        "SignalId": str(uuid.uuid4()),
        "RuleId": str(uuid.uuid5(uuid.NAMESPACE_URL, rule_name)),
        "RuleName": rule_name,
        "RuleVersion": "1",
        "Severity": severity,
        "Summary": f"Synthetic {severity} signal of {rule_name}",
        "Context": context,
        "AlertId": alert_id,
        "CatalogId": CATALOG,
        "LakewatchCatalog": CATALOG,
    }


def build_test_signals(now: datetime, alert_id: str | None = None) -> list[dict]:
    """Rows in the LakewatchSignals_CL format, ready for the Logs Ingestion API."""
    rows = [
        _signal(now, "Critical", "synthetic.test.critical_rule", {"conversation_id": "conv-1"},
                alert_id or str(uuid.uuid4())),
        _signal(now, "High", "synthetic.test.high_rule",
                {"user": "high-user@synthetic.test", "src_ip": "198.51.100.10"}, str(uuid.uuid4())),
        # A suppressed High signal: its incident is per rule, not per Lakewatch alert
        _signal(now, "High", "synthetic.test.suppressed_high_rule",
                {"user": "suppressed-user@synthetic.test", "src_ip": "198.51.100.20"}, "suppressed"),
    ]
    # Like Lakewatch, the Low signals don't raise an alert: alert_id is "suppressed"
    for i in range(1, 4):
        rule_name = f"synthetic.test.risk_rule_{i}"
        rows += [
            _signal(now, "Low", rule_name, {"user": RISK_USER, "source_ip": RISK_IP}, "suppressed")
            for _ in range(5)
        ]
    return rows


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--dce", required=True, help="Logs ingestion endpoint (terraform output dce)")
    parser.add_argument("--dcr-id", required=True, help="Immutable ID of the DCR (terraform output dcr_id)")
    parser.add_argument("--dcs", default="Custom-LakewatchSignals_CL", help="Stream name of the DCR")
    parser.add_argument("--alert-id", help="Lakewatch alert ID of the Critical signal (default: a new one)")
    args = parser.parse_args(argv)

    from azure.identity import EnvironmentCredential
    from azure.monitor.ingestion import LogsIngestionClient

    rows = build_test_signals(datetime.now(UTC), args.alert_id)
    client = LogsIngestionClient(args.dce, EnvironmentCredential())
    client.upload(rule_id=args.dcr_id, stream_name=args.dcs, logs=rows)

    print(f"Sent {len(rows)} signals")
    for row in rows:
        if row["Severity"] != "Low":
            print(f"{row['Severity']}: AlertId {row['AlertId']}")
    print(f"Risk user {RISK_USER}, IP {RISK_IP}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
