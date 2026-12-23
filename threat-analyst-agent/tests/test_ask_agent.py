import importlib.util
import json
import sys
from pathlib import Path

spec = importlib.util.spec_from_file_location("ask_agent", Path(__file__).parent.parent / "scripts" / "ask_agent.py")
aa = importlib.util.module_from_spec(spec)
sys.modules["ask_agent"] = aa  # dataclasses look up their module
spec.loader.exec_module(aa)

ITEMS = json.loads((Path(__file__).parent / "fixtures" / "agent_events.json").read_text())
TI = "01f1fd567b9214338a555ef5eb22c5c4"


def test_parse_events_pairs_calls():
    run = aa.parse_events(ITEMS)
    assert [c.name for c in run.calls] == ["ask_genie_space", "ask_genie_space"]
    assert all(c.arguments["agent_id"] == TI for c in run.calls)
    assert "Latest Check Point bulletin" in run.calls[0].output
    assert run.answer.startswith("## Check Point bulletin CVEs")


def test_missing_agents():
    run = aa.parse_events(ITEMS)
    assert aa.missing_agents(run, {TI}) == set()
    assert aa.missing_agents(run, {TI, "other"}) == {"other"}


def test_not_ready_is_reported():
    run = aa.parse_events(ITEMS)
    # both outputs mean "index not ready": one quotes SOURCE_NOT_READY, one paraphrases it
    assert len(run.errors) == 2
    assert any("SOURCE_NOT_READY" in e for e in run.errors)


def test_http_error_output_is_reported():
    items = [{"type": "function_call", "call_id": "c1", "name": "content_search", "arguments": "{}"},
             {"type": "function_call_output", "call_id": "c1", "output": "Content Search returned an error (HTTP 400, BAD_REQUEST)"},
             {"type": "message", "content": [{"type": "output_text", "text": "x"}]}]
    run = aa.parse_events(items)
    assert run.errors == ["content_search: Content Search returned an error (HTTP 400, BAD_REQUEST)"]


def test_render_markdown_names_agents():
    run = aa.parse_events(ITEMS)
    md = aa.render_markdown("hunt", "Q?", run, {TI: "threat_intel_reports"}, ["threat_intel_reports"])
    assert md.startswith("# hunt")
    assert "threat_intel_reports" in md and "Q?" in md


def _run(output, name="ask_genie_space"):
    return aa.parse_events([
        {"type": "function_call", "call_id": "c1", "name": name, "arguments": '{"agent_id": "x"}'},
        {"type": "function_call_output", "call_id": "c1", "output": output},
        {"type": "message", "content": [{"type": "output_text", "text": "answer"}]}])


def test_paraphrased_not_ready_is_reported():
    run = _run("I couldn't answer. The search index for the reports volume isn't ready, so it returned no documents.")
    assert len(run.errors) == 1


def test_http_codes_in_data_are_not_errors():
    run = _run("The most common HTTP status codes were HTTP 404 (120 events) and HTTP 500 (3).")
    assert run.errors == []


def test_empty_answer_is_an_error():
    run = aa.parse_events([{"type": "message", "content": [{"type": "output_text", "text": "*[Query results]*"}]}])
    assert run.errors == ["no answer"]


def test_bundle_summary_command_passes_profile():
    assert aa.bundle_summary_cmd("default", "myprof") == [
        "databricks", "bundle", "summary", "-t", "default", "-p", "myprof", "-o", "json"]
    assert "-p" not in aa.bundle_summary_cmd("az-alexott", None)


MCP_ITEMS = [
    {"type": "mcp_call", "name": "get_domain_report", "server_label": "cat.sch.vt_mcp",
     "arguments": '{"domain": "c2.example.bad"}', "output": "Domain not found", "error": None},
    {"type": "message", "content": [{"type": "output_text", "text": "Not in VirusTotal."}]},
]


def test_mcp_calls_are_recorded():
    run = aa.parse_events(MCP_ITEMS)
    assert [(c.name, c.server) for c in run.calls] == [("get_domain_report", "cat.sch.vt_mcp")]
    assert run.calls[0].arguments == {"domain": "c2.example.bad"}
    assert aa.mcp_calls(run) == 1 and run.errors == []


def test_mcp_call_error_is_reported():
    items = [dict(MCP_ITEMS[0], output=None, error="access denied"), MCP_ITEMS[1]]
    assert aa.parse_events(items).errors == ["cat.sch.vt_mcp/get_domain_report: access denied"]


def test_top_agent_mcp_connections_from_summary():
    summary = {"resources": {"genie_spaces": {"threat_analyst": {"id": "1", "serialized_space":
               '{"data_sources": {"mcp_connections": [{"connection_name": "a.b.vt"}]}}'}}}}
    assert aa.mcp_connections(summary) == ["a.b.vt"]
    assert aa.mcp_connections({"resources": {"genie_spaces": {"threat_analyst": {"id": "1"}}}}) == []
