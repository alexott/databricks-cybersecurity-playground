"""Checks of the KQL that Terraform renders for the Sentinel rules (terraform console, no Azure calls)."""

import json
import pathlib
import shutil
import subprocess

import pytest

TERRAFORM_DIR = pathlib.Path(__file__).resolve().parent.parent / "terraform"

pytestmark = pytest.mark.skipif(
    shutil.which("terraform") is None or not (TERRAFORM_DIR / ".terraform").exists(),
    reason="needs terraform and 'terraform init' in terraform/",
)

# Values of the required variables, so the tests don't depend on terraform.tfvars
REQUIRED_VARS = {
    "subscription_id": "00000000-0000-0000-0000-000000000000",
    "rg_name": "rg",
    "location": "westeurope",
    "log_analytics_workspace_name": "ws",
    "base_name": "test-base",
    "sp_client_id": "00000000-0000-0000-0000-000000000000",
    "enable_analytics_rules": "true",
}


def console(expression: str, **variables) -> subprocess.CompletedProcess:
    args = ["terraform", f"-chdir={TERRAFORM_DIR}", "console"]
    for name, value in {**REQUIRED_VARS, **variables}.items():
        args += ["-var", f"{name}={value}"]
    return subprocess.run(args, input=f"jsonencode({expression})", capture_output=True, text=True)


def render(expression: str, **variables):
    result = console(expression, **variables)
    assert result.returncode == 0, result.stderr
    # console prints the jsonencode() result as an HCL string literal
    return json.loads(json.loads(result.stdout))


def test_parser_escapes_context_keys():
    query = render("local.parser_query", user_context_keys='["user", "a\\"b"]')
    assert 'coalesce(tostring(Context["user"]), tostring(Context["a\\"b"]), "")' in query


def test_parser_single_key():
    query = render("local.parser_query", ip_context_keys='["src_ip"]')
    assert 'SrcIp = coalesce(tostring(Context["src_ip"]), "")' in query


@pytest.mark.parametrize("variable", ["user_context_keys", "ip_context_keys"])
def test_empty_key_list_rejected(variable):
    result = console("local.parser_query", **{variable: "[]"})
    assert result.returncode != 0
    assert "must not be empty" in " ".join(result.stderr.split())


def test_parser_keeps_first_ingestion_within_lookback():
    query = render("local.parser_query")
    assert "summarize arg_min(IngestionTime, *) by SignalId" in query
    # The lookback filter runs before the deduplication, so it limits the scan
    assert query.index("where TimeGenerated > ago(lookback)") < query.index("summarize")
    assert render("local.parser_parameters") == ["lookback:timespan=1d"]


def test_parser_group_key():
    query = render("local.parser_query")
    assert 'GroupKey = iff(Suppressed or isempty(AlertId), strcat("rule:", RuleId), AlertId)' in query


def test_severity_query_groups_by_group_key():
    query = render('format(local.severity_query, "true")')
    # The age bound matters for the NRT rules: a full refresh or a backfill doesn't re-raise old alerts
    assert query.startswith("LakewatchSignals(2h)")
    assert "by GroupKey" in query
    assert "Suppressed" not in query
    assert render("local.severity_custom_details")["GroupKey"] == "GroupKey"


def test_risk_queries():
    queries = render("local.risk_queries")
    assert set(queries) == {"user", "ip"}
    for query in queries.values():
        assert query.startswith("LakewatchSignals(1d)")
        assert "ago(75m)" in query
        assert "ago(24h)" not in query


def test_function_name_is_configurable():
    query = render('format(local.severity_query, "true")', parser_function_name="LwSignals2")
    assert query.startswith("LwSignals2(2h)")


def test_names_include_base_name():
    names = render("local.rule_names")
    assert names == {
        "critical": "test-base-critical-signal",
        "high_medium": "test-base-high-medium-signal",
        "risk_user": "test-base-user-risk",
        "risk_ip": "test-base-ip-risk",
    }


def test_severity_rules_filters():
    rules = render("local.severity_rules")
    assert rules["critical"]["filter"] == 'Severity == "Critical"'
    # A scheduled rule (NRT rules cap at 30 alerts per run): the signals ingested since the last run,
    # with 5 minutes of overlap for the rule's scheduling delay
    assert rules["high_medium"]["filter"] == 'Severity in ("High", "Medium") and IngestionTime > ago(20m)'


def test_renamed_pause_variable_rejected():
    result = console("local.severity_rules", analytics_rules_enabled="false")
    # terraform console can exit with 0 after a variable validation error: check the message
    # Terraform wraps the message
    assert "renamed to pause_analytics_rules" in " ".join(result.stderr.split())
