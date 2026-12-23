"""Ask the threat-analyst (or any Genie Agent) in Agent mode and record the answer and tool calls.

Agent mode is the only mode that uses sub-agents and documents. The script calls the
OpenAI-compatible Responses API at /api/2.0/genie/agents/<id> (model "genie-agent"),
collects the output items, and writes one Markdown file per scenario with the answer and
each tool call (which sub-agent, what it was asked, what it answered).

    python scripts/ask_agent.py -t az-alexott --out analysis-examples/          # all scenarios
    python scripts/ask_agent.py -t az-alexott --scenario triage --out /tmp/x/
    python scripts/ask_agent.py -t az-alexott --space-id <id> --scenario triage   # other agent

Agent ids come from `databricks bundle summary -t <target>`. Exit code 1 if an expected
sub-agent was not called, or a tool output reports an error (for example SOURCE_NOT_READY
while documents are still being indexed).
"""
from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys
import time
from dataclasses import dataclass, field
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
# Errors in a tool output. The top agent sees the sub-agent's prose, which may paraphrase
# SOURCE_NOT_READY ("the index isn't ready"); HTTP codes count only in "returned an error
# (HTTP 4xx" form, so HTTP status codes in the analyzed data are not errors.
_ERROR = re.compile(
    r"SOURCE_NOT_READY"
    r"|\b(?:index|source|volume)\b[^.\n]{0,120}\b(?:isn't|is not|not) (?:yet )?ready"
    r"|error \(HTTP [45]\d\d",
    re.IGNORECASE)


@dataclass
class ToolCall:
    name: str
    arguments: dict
    output: str
    server: str = ""  # MCP server label (Unity Catalog name) for mcp_call items


@dataclass
class AgentRun:
    answer: str
    calls: list[ToolCall] = field(default_factory=list)
    errors: list[str] = field(default_factory=list)
    seconds: float = 0.0


def _args(raw) -> dict:
    try:
        return json.loads(raw or "{}")
    except json.JSONDecodeError:
        return {"raw": raw}


def parse_events(items: list[dict]) -> AgentRun:
    """Build an AgentRun from Responses API output items (dicts, in any order).

    Sub-agent and document calls are `function_call` items with a matching
    `function_call_output`; MCP tool calls are `mcp_call` items with their own output/error.
    """
    outputs = {i["call_id"]: str(i.get("output", "")) for i in items if i.get("type") == "function_call_output"}
    calls, errors, answer = [], [], []
    for i in items:
        if i.get("type") == "mcp_call":
            server, name = i.get("server_label", ""), i.get("name", "")
            calls.append(ToolCall(name, _args(i.get("arguments")), str(i.get("output") or ""), server))
            if i.get("error"):
                errors.append(f"{server}/{name}: {i['error']}")
        elif i.get("type") == "function_call":
            args = _args(i.get("arguments"))
            out = outputs.get(i["call_id"], "")
            calls.append(ToolCall(i.get("name", ""), args, out))
            m = _ERROR.search(out)
            if m:
                line = out[out.rfind("\n", 0, m.start()) + 1:].split("\n", 1)[0].strip()
                errors.append(f"{i.get('name', '')}: {line}")
        elif i.get("type") == "message":
            answer += [c.get("text", "") for c in i.get("content", []) if c.get("type") == "output_text"]
    text = "\n".join(a for a in answer if a.strip() and a.strip() != "*[Query results]*")
    if not text:
        errors.append("no answer")
    return AgentRun(answer=text, calls=calls, errors=errors)


def mcp_calls(run: AgentRun) -> int:
    return sum(1 for c in run.calls if c.server)


def mcp_connections(summary: dict) -> list[str]:
    """MCP connections of the deployed threat_analyst, from `bundle summary` JSON."""
    top = summary["resources"].get("genie_spaces", {}).get("threat_analyst", {})
    body = json.loads(top.get("serialized_space") or "{}")
    return [m.get("connection_name") for m in (body.get("data_sources") or {}).get("mcp_connections", [])]


def missing_agents(run: AgentRun, expected_ids: set[str]) -> set[str]:
    called = {c.arguments.get("agent_id") for c in run.calls if c.name == "ask_genie_space"}
    return set(expected_ids) - called


def ask(space_id: str, question: str, profile: str) -> AgentRun:
    from databricks.sdk import WorkspaceClient
    from databricks_openai import DatabricksOpenAI

    w = WorkspaceClient(profile=profile)
    client = DatabricksOpenAI(workspace_client=w)
    client.base_url = f"{w.config.host}/api/2.0/genie/agents/{space_id}"
    start, items = time.time(), []
    stream = client.responses.create(
        model="genie-agent", stream=True,
        input=[{"type": "message", "role": "user", "content": [{"type": "input_text", "text": question}]}])
    for event in stream:
        if event.type == "response.output_item.done":
            items.append(event.item.model_dump())
        elif event.type == "response.failed":
            raise RuntimeError(f"agent failed: {event.response.error}")
    run = parse_events(items)
    run.seconds = round(time.time() - start, 1)
    return run


def render_markdown(name: str, question: str, run: AgentRun, id_to_key: dict[str, str], expected: list[str]) -> str:
    out = [f"# {name}", "", f"**Question:** {question}", "",
           f"**Expected sub-agents:** {', '.join(expected) or '-'}  ", f"**Time:** {run.seconds} s", "",
           "## Answer", "", run.answer or "_(no answer)_", "", "## Tool calls", ""]
    for n, c in enumerate(run.calls, 1):
        who = c.server or id_to_key.get(c.arguments.get("agent_id", ""), c.arguments.get("agent_id", c.name))
        asked = c.arguments.get("question") or json.dumps(c.arguments)
        out += [f"### {n}. {c.name} → {who}", "", f"> {asked}", "", "<details><summary>Output</summary>", "",
                c.output.strip(), "", "</details>", ""]
    if run.errors:
        out += ["## Errors", ""] + [f"- {e}" for e in run.errors] + [""]
    return "\n".join(out)


def bundle_summary_cmd(target: str, profile: str | None) -> list[str]:
    return ["databricks", "bundle", "summary", "-t", target] + (["-p", profile] if profile else []) + ["-o", "json"]


def bundle_summary(target: str, profile: str | None = None) -> dict:
    res = subprocess.run(bundle_summary_cmd(target, profile), cwd=ROOT, capture_output=True, text=True, check=True)
    return json.loads(res.stdout)


def bundle_ids(summary: dict) -> dict[str, str]:
    """{bundle key: Genie space id} of the deployed target."""
    spaces = summary["resources"].get("genie_spaces", {})
    return {k: v["id"] for k, v in spaces.items() if v.get("id")}


def main(argv=None) -> int:
    import yaml

    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("-t", "--target", default="az-alexott")
    p.add_argument("-p", "--profile", default=None, help="CLI profile (default: the target's)")
    p.add_argument("--scenarios", default=str(ROOT / "scenarios.yaml"))
    p.add_argument("--scenario", action="append", default=[], help="run only these scenarios (repeatable)")
    p.add_argument("--space-id", help="ask this agent instead of the bundle's threat_analyst")
    p.add_argument("--out", type=Path, help="write <scenario>.md files here")
    args = p.parse_args(argv)

    summary = bundle_summary(args.target, args.profile)
    ids = bundle_ids(summary)
    has_mcp = bool(mcp_connections(summary))
    id_to_key = {v: k for k, v in ids.items()}
    profile = args.profile or args.target
    top = args.space_id or ids["threat_analyst"]
    scenarios = yaml.safe_load(Path(args.scenarios).read_text())["scenarios"]
    if args.scenario:
        scenarios = [s for s in scenarios if s["name"] in args.scenario]
    failed = 0
    for s in scenarios:
        if s.get("expect_mcp") and not has_mcp and not args.space_id:
            print(f"SKIP {s['name']}: the target's threat_analyst has no MCP connections")
            continue
        expected = [k for k in s.get("expect", []) if k in ids]
        run = ask(top, s["question"], profile)
        missing = {id_to_key.get(i, i) for i in missing_agents(run, {ids[k] for k in expected})}
        if s.get("expect_mcp") and not mcp_calls(run):
            missing.add("an MCP tool")
        status = "OK" if not missing and not run.errors else "FAIL"
        failed += status == "FAIL"
        print(f"{status} {s['name']}: {len(run.calls)} calls, {run.seconds} s"
              + (f", missing {sorted(missing)}" if missing else "") + (f", errors {run.errors}" if run.errors else ""))
        if args.out:
            args.out.mkdir(parents=True, exist_ok=True)
            (args.out / f"{s['name']}.md").write_text(render_markdown(s["name"], s["question"], run, id_to_key, expected))
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
