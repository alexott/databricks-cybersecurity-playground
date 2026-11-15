"""Bundle resources in Python: the Genie space (`--var genie=true`) and the dashboard (`--var dashboard=true`).

Genie checks the tables of the space when it is created, and the tables exist only after the
jobs ran. So `databricks bundle deploy` leaves the space out by default (genie=false), and a
deploy with `--var genie=true --var warehouse_id=<id>` adds it. The space file uses the names
`fe_lakewatch_catalog.lakewatch_field`; the genie_agent_retarget mutator rewrites them to
${var.catalog}.${var.schema}.

The dashboard needs a warehouse too, so it is also opt-in (dashboard=false by default). When
both are deployed, the dashboard links the Genie space ("Ask Genie").
"""
from __future__ import annotations

from databricks.bundles.core import Bundle, Resources, Variable, variables

from resources_py.dashboard import dashboard
from resources_py.genie import genie_space

GENIE_SPACE = "analysis_of_vulnerabilities"


@variables
class Variables:
    genie: Variable[bool]
    dashboard: Variable[bool]


def load_resources(bundle: Bundle) -> Resources:
    resources = Resources()
    genie = bundle.resolve_variable(Variables.genie)
    if genie:
        resources.add_genie_space(GENIE_SPACE, genie_space())
    if bundle.resolve_variable(Variables.dashboard):
        link = f"${{resources.genie_spaces.{GENIE_SPACE}.id}}" if genie else None
        resources.add_dashboard("vulnerability_intelligence", dashboard(link_genie_space=link))
    return resources
