import pathlib
import re

RULES_TF = pathlib.Path(__file__).resolve().parent.parent / "terraform" / "sentinel_rules.tf"


def severity_query() -> str:
    """The KQL of the shared severity_query local (used by the NRT and the High/Medium rules)."""
    m = re.search(r"severity_query = <<-KQL\n(.*?)\n\s*KQL\n", RULES_TF.read_text(), re.S)
    assert m, "severity_query not found"
    return m.group(1)


def test_severity_query_bounds_signal_age():
    # NRT rules have no query_period: without this bound, a full refresh or a backfill re-raises
    # every historical Critical alert (README: signals older than 2 hours don't raise alerts)
    assert "TimeGenerated > ago(2h)" in severity_query()
