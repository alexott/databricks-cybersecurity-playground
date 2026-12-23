# Threat analyst on Databricks Genie Agents

This folder contains an example of cybersecurity agent built on top of Databricks Genie
Agents, replacing [previous implementation](../threat-analyst-agentbricks/) that was built
on now deprecated components.  The code is a companion to the [blog
post](https://alexott.blogspot.com/2026/12/rebuilding-threat-analyst-agent-with.html).

This example contains materials obtained from different external sources:

- Threat Intelligence bulletins by [Check Point Research](https://research.checkpoint.com/intelligence-reports/).
- Threat Intelligence bulletins by [CYFIRMA](https://www.cyfirma.com/cyber-research/).
- [Playbooks examples from Microsoft Learn](https://learn.microsoft.com/en-us/security/operations/incident-response-playbooks).
- [AWS Security Incident Response User Guide](https://docs.aws.amazon.com/security-ir/latest/userguide/what-is.html)

## What is it

A SOC analyst agent built only from [Genie Agents](https://docs.databricks.com/aws/en/genie-agents/).
One top agent, `threat-analyst`, answers by asking specialist agents (sub-agents):

| Agent | Sources | Answers |
|---|---|---|
| `threat-analyst` | the sub-agents below; optional MCP connections | triage, hunts, guided investigations, exposure |
| `lakewatch-ocsf` | 15 Lakewatch tables in OCSF 1.9 (logons, processes, network, DNS, HTTP, email, files, cloud API, account and group changes, detection and vulnerability findings) | what happened in **our** environment |
| `vulnerability-intel` | `cves_v5`, CISA KEV, FIRST EPSS, OSV | severity, exploitation, fixed versions |
| `threat-intel-reports` | UC volume with threat-intelligence reports (`docs/ti-reports/`) | campaigns, IoCs, TTPs, CVEs |
| `ir-playbooks` | UC volume with incident response playbooks (`docs/playbooks/`) | response and mitigation steps |
| `ioc-analysis` (optional) | indicators of compromise from open feeds | is this indicator known as malicious? |

Everything is deployed with [Declarative Automation Bundles](https://docs.databricks.com/aws/en/dev-tools/bundles/).

> [!IMPORTANT]
> Use **Agent mode**. Genie uses sub-agents and documents only in Agent mode; in chat mode
> the top agent sees no data. Sub-agents are a Beta feature.

The previous version (Agent Bricks Supervisor Agent + Knowledge Assistants, with the
export/import scripts) is at the git tag `before-genie-agents`.

## Prerequisites

- Databricks CLI 1.32 or later, and [uv](https://docs.astral.sh/uv/).
- A SQL warehouse (Pro or serverless).
- Tables:
  - Lakewatch OCSF tables (`authentication`, `process_activity`, ...). The SOC demo data in
    `notebooks/demo-data-generators/` (or the Lakewatch SOC demo) gives matching data.
  - `cves_v5`, `kev_vulnerabilities`, `epss_scores`, `osv_vulnerabilities` in one schema.
  - Optional: an IoC table with the columns of `src/ioc_analysis.geniespace.json`.
- A schema for the two document volumes (the bundle creates the volumes).

## Deploy

```sh
uv sync
databricks bundle deploy -t default -p <profile> \
  --var="warehouse_name=<warehouse>" \
  --var="ocsf_schema=<catalog.schema>" --var="vuln_schema=<catalog.schema>" \
  --var="docs_catalog=<catalog>" --var="docs_schema=<schema>"
databricks bundle run load_documents -t default -p <profile>
```

`load_documents` copies `docs/playbooks` and `docs/ti-reports` into the volumes. Genie
indexes new files in the background: they are searchable after about 15 minutes. Until then,
a document question returns `SOURCE_NOT_READY`. There is no API status for the index.

The `default` target uses development mode, so the names get a `[dev <user>]` prefix. The
`az-alexott` target is the authoring workspace: it also deploys `ioc-analysis`.

### Variables

| Variable | Meaning | Default |
|---|---|---|
| `warehouse_name` | SQL warehouse for the agents | `Lakewatch Warehouse` |
| `ocsf_schema` | `catalog.schema` of the OCSF tables | `lwv2_aottdb.ocsf` |
| `vuln_schema` | `catalog.schema` of the CVE/KEV/EPSS/OSV tables | `cybersecurity.datasets` |
| `iocs_table` | IoC table (only with `ioc-analysis`) | `cybersecurity.threatintel.iocs` |
| `docs_catalog`, `docs_schema` | where the document volumes are created | `cybersecurity`, `threatintel` |
| `mcp_connections` | Unity Gateway MCP services (or managed MCP connectors) for `threat-analyst` (complex) | `[]` |
| `genie_sub_agents_skip` | sub-agents a target does not define (complex) | `[ioc_analysis]` |
| `genie_table_mapping` | rewrite rules from the names in `src/` to the target names | built from the variables above |

Complex variables are set in a target, or in `.databricks/bundle/<target>/variable-overrides.json`.

## How the bundle works

- Each agent is a `genie_spaces` resource with its definition in `src/<key>.geniespace.json`.
  The `genie_agents` resource type is not used: in CLI 1.32 it cannot hold sub-agents.
- `genie_agent_retarget.py` (vendored from
  [pydabs-genie-agent-retarget](https://github.com/alexott/pydabs-genie-agent-retarget)) is a
  PyDABs mutator. It rewrites catalog and schema names with `genie_table_mapping`, and turns
  each sub-agent `{"resource": "<key>"}` into `${resources.genie_spaces.<key>.id}`. The CLI
  resolves the reference and creates the sub-agents first. Keys listed in
  `genie_sub_agents_skip` are dropped: this is how `ioc-analysis` is optional.
- `mcp_mutator.py` replaces the marker `"mcp_connections": [{"variable": "mcp_connections"}]`
  in `src/threat_analyst.geniespace.json` with the connections from the variable.
- The document agents refer to their volumes as
  `/Volumes/${resources.volumes.<key>.catalog_name}/...`, so each agent is created after its volume.

## MCP connections

`threat-analyst` can call external MCP servers. Genie Agents accept only Databricks-managed MCP
connectors and **Unity Gateway MCP services**; a plain UC HTTP connection is rejected on
deploy ("Genie agents only support Databricks-managed MCP connectors and Unity Catalog MCP
services"). The `az-alexott` target uses VirusTotal as an example:

1. Get a VTAI Agent Token (<https://ai.virustotal.com/connect/mcp?client=other&transport=http&auth=token>).
   The server is `https://ai.virustotal.com/mcp` (Streamable HTTP, `Authorization: Bearer <token>`).
2. Create a schema-level UC HTTP connection. Use a name without hyphens: the MCP service API
   did not find a connection named `aott-virus-total`, with or without backticks.

   ```sh
   databricks connections create -p <profile> --parent "schemas/<catalog>.<schema>" --json '{
     "name": "virustotal_mcp_conn", "connection_type": "HTTP",
     "options": {"host": "https://ai.virustotal.com", "port": "443", "base_path": "/mcp",
                 "bearer_token": "<VTAI token>"}}'
   ```

3. Register a Unity Gateway MCP service on it. Expose only the read-only report tools
   (`get_*`); `submit_*` and `reanalyze_*` would send data to VirusTotal and use quota.
   VirusTotal allows 60 requests per minute and 1,000 per day for a token.

   ```sh
   databricks ai-gateway create-mcp-service "schemas/<catalog>.<schema>" virustotal_mcp -p <profile> --json '{
     "config": {"source_connection": {"name": "connections/<catalog>.<schema>.virustotal_mcp_conn"},
                "include_tool_selectors": ["get_*"],
                "rate_limits": [{"key": "RATE_LIMIT_KEY_SERVICE",
                                 "renewal_period": "RATE_LIMIT_RENEWAL_PERIOD_MINUTE", "requests": 60}]}}'
   ```

4. Grant `EXECUTE` on the MCP service to the users of the agent (not `USE CONNECTION` on the
   connection, which would bypass the service), and set the service name in the target:

   ```yaml
   variables:
     mcp_connections:
       - <catalog>.<schema>.virustotal_mcp
   ```

The `mcp_enrichment` scenario in `scenarios.yaml` checks that the agent calls an MCP tool; it
is skipped on targets without MCP connections. The agent instructions tell it not to send
internal host names, user names, or IPs to external tools; in the test run it sent only the
two external IP addresses. MCP servers that run as Databricks Apps are not tested yet.

## Ask the agent

In the workspace, open `threat-analyst` and switch to Agent mode. From the command line:

```sh
uv run python scripts/ask_agent.py -t default -p <profile> --scenario triage --out analysis-examples/
```

`scenarios.yaml` has the scenarios and the sub-agents each one must call. The script writes
the answer and every tool call (which sub-agent, its question, its answer) to Markdown, and
exits with 1 if an expected sub-agent was not called or a tool returned an error. The
output folder `analysis-examples/` is git-ignored, because the answers contain links to
your workspace.

## Change an agent

- Edit `src/<key>.geniespace.json`, then check every SQL statement in it on a warehouse:

  ```sh
  uv run python scripts/check_sql.py src/lakewatch_ocsf.geniespace.json -p <profile> --warehouse-id <id>
  ```

- Run the benchmarks of a table agent: `databricks genie genie-create-eval-run <space id>`.
- If you edit an agent in the UI, export it with `databricks bundle generate genie-space`.
  The export has the resolved values of the target, so put the bundle wiring back before
  you commit it:

  ```sh
  # authoring names (-m: target name = authoring name, only if the target uses other names)
  # and sub-agent ids -> bundle keys
  uv run python -m genie_agent_retarget src/threat_analyst.geniespace.json --in-place \
    -m <target_catalog.schema>=lwv2_aottdb.ocsf \
    --sub-agent-map <lakewatch-ocsf space id>=lakewatch_ocsf
  ```

  Then restore by hand what the tool does not restore:
  - in `threat_analyst`: `"mcp_connections": [{"variable": "mcp_connections"}]` instead of
    the connection names;
  - in `threat_intel_reports` / `ir_playbooks`: the volume path
    `/Volumes/${resources.volumes.<key>.catalog_name}/${resources.volumes.<key>.schema_name}/${resources.volumes.<key>.name}`
    instead of the resolved path (without it, the agent is not created after its volume).

  Check the result with `git diff`: only your UI change should remain.
- Renaming a resource key recreates the resource. For a volume, the files are deleted:
  run `load_documents` again.

## Tests

```sh
uv run pytest -q
```

