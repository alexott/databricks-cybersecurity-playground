"""PyDABs mutator: fill a Genie Agent's MCP connections from the `mcp_connections` variable.

A complex variable cannot be interpolated into a JSON file, so a definition marks the place
with `"mcp_connections": [{"variable": "mcp_connections"}]` in `data_sources`. The mutator
replaces the marker with `[{"connection_name": name}, ...]` (sorted, as the API expects), or
removes the key when the list is empty.
"""
from __future__ import annotations

import copy
import json
from dataclasses import replace

from databricks.bundles.core import Bundle, Variable, genie_space_mutator
from databricks.bundles.genie_spaces import GenieSpace

VARIABLE = "mcp_connections"
MARKER = [{"variable": VARIABLE}]


def expand_mcp_connections(space: dict, names: list[str]) -> dict:
    """Return the space with the marker replaced by the connections (input not changed)."""
    if (space.get("data_sources") or {}).get("mcp_connections") != MARKER:
        return space
    out = copy.deepcopy(space)
    if names:
        out["data_sources"]["mcp_connections"] = [{"connection_name": n} for n in sorted(set(names))]
    else:
        del out["data_sources"]["mcp_connections"]
    return out


@genie_space_mutator
def add_mcp_connections(bundle: Bundle, space: GenieSpace) -> GenieSpace:
    serialized = space.serialized_space
    if serialized is None:
        return space
    body = json.loads(serialized) if isinstance(serialized, str) else serialized
    names = []
    if VARIABLE in bundle.variables:
        names = bundle.resolve_variable(Variable(path=f"var.{VARIABLE}", type=list[str])) or []
    new = expand_mcp_connections(body, names)
    if new is body:
        return space
    return replace(space, file_path=None, serialized_space=json.dumps(new, indent=2))
