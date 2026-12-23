import json

from databricks.bundles.core import Bundle
from databricks.bundles.genie_spaces import GenieSpace

import mcp_mutator as mm

MARK = {"data_sources": {"sub_agents": [{"id": "x"}], "mcp_connections": [{"variable": "mcp_connections"}]}}


def test_expand_fills_sorted_connections():
    out = mm.expand_mcp_connections(MARK, ["vt_mcp", "greynoise_mcp"])
    assert out["data_sources"]["mcp_connections"] == [{"connection_name": "greynoise_mcp"},
                                                      {"connection_name": "vt_mcp"}]
    assert MARK["data_sources"]["mcp_connections"] == [{"variable": "mcp_connections"}]


def test_expand_empty_list_removes_key():
    out = mm.expand_mcp_connections(MARK, [])
    assert "mcp_connections" not in out["data_sources"]
    assert out["data_sources"]["sub_agents"] == [{"id": "x"}]


def test_expand_without_marker_is_noop():
    s = {"data_sources": {"mcp_connections": [{"connection_name": "a"}]}}
    assert mm.expand_mcp_connections(s, ["b"]) is s


def test_mutator_uses_bundle_variable():
    space = GenieSpace(title="t", file_path="../src/t.json", serialized_space=json.dumps(MARK))
    out = mm.add_mcp_connections.function(Bundle(target="dev", variables={"mcp_connections": ["vt_mcp"]}), space)
    assert out.file_path is None
    assert json.loads(out.serialized_space)["data_sources"]["mcp_connections"] == [{"connection_name": "vt_mcp"}]
