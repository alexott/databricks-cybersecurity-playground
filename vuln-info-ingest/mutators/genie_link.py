"""Mutator: the "Ask Genie" button of the dashboards (resources/vulnerability_intelligence.dashboard.yml).

The link is a setting of the serialized dashboard, so YAML can't set it: this mutator adds it
to every dashboard of the bundle, with a reference to the id of the Genie space
(resources/analysis_of_vulnerabilities.genie_space.yml). The reference also orders the
dashboard after the space.
"""
from __future__ import annotations

import json
from dataclasses import replace

from databricks.bundles.core import Bundle, dashboard_mutator
from databricks.bundles.dashboards import Dashboard

GENIE_SPACE_ID = "${resources.genie_spaces.analysis_of_vulnerabilities.id}"


@dashboard_mutator
def link_genie_space(bundle: Bundle, dashboard: Dashboard) -> Dashboard:
    if dashboard.serialized_dashboard is None:
        return dashboard
    content = json.loads(dashboard.serialized_dashboard)
    content.setdefault("uiSettings", {})["genieSpace"] = {
        "isEnabled": True,
        "overrideId": GENIE_SPACE_ID,
        "enablementMode": "ENABLED",
    }
    # file_path and an inline serialized_dashboard are mutually exclusive.
    return replace(dashboard, file_path=None, serialized_dashboard=json.dumps(content, ensure_ascii=False))
