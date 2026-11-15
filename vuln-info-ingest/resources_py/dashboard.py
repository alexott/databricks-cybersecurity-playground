"""The AI/BI dashboard "Vulnerability Intelligence". Content: dashboards/vulnerability_intelligence.lvdash.json."""
from __future__ import annotations

import json
from pathlib import Path

from databricks.bundles.dashboards import Dashboard

DASHBOARD_FILE = Path(__file__).resolve().parents[1] / "dashboards" / "vulnerability_intelligence.lvdash.json"


def dashboard(link_genie_space: str | None = None) -> Dashboard:
    """The dataset queries use bare table names; dataset_catalog and dataset_schema point them to
    ${var.catalog}.${var.schema}. With link_genie_space (a Genie space id), the dashboard gets an
    "Ask Genie" button for that space."""
    content = json.loads(DASHBOARD_FILE.read_text())
    if link_genie_space:
        content.setdefault("uiSettings", {})["genieSpace"] = {
            "isEnabled": True,
            "overrideId": link_genie_space,
            "enablementMode": "ENABLED",
        }
    return Dashboard(
        display_name="Vulnerability Intelligence",
        warehouse_id="${var.warehouse_id}",
        dataset_catalog="${var.catalog}",
        dataset_schema="${var.schema}",
        serialized_dashboard=json.dumps(content, ensure_ascii=False),
    )
