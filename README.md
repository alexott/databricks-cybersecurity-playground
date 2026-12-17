# databricks-cybersecurity-playground

Different pieces of code related to doing cybersecurity on Databricks

* [uc-udfs](uc-udfs/) - cybersecurity-related user-defined functions for Unity Catalog.
* [vuln-info-ingest](vuln-info-ingest/) - ingestion of vulnerability data (CVE v5, GitHub advisories, OSV, CISA KEV, FIRST EPSS, MITRE CWE, MITRE ATT&CK, MITRE ATLAS) with Databricks Asset Bundles.
* [lakewatch-sentinel-alerts-sync](lakewatch-sentinel-alerts-sync/) - synchronization of Lakewatch signals to Microsoft Sentinel with Lakeflow Declarative Pipelines and Databricks Asset Bundles.
* [lakewatch-crowdstrike-sync](lakewatch-crowdstrike-sync/) - synchronization of Lakewatch signals and alerts to CrowdStrike Falcon Next-Gen SIEM with Lakeflow Declarative Pipelines and Databricks Asset Bundles.

## Source code/supporting materials for blog posts

* [iocs-ingest](iocs-ingest/) - source code for ingesting data with Filebeat's Threat Intel module.
* [dlt_modern_stuff](dlt_modern_stuff/) - source code that demonstrates the use of latest feature of DLT (append flows, sinks, direct publishing).
* [blog-posts/cve-weakness-attack-graph](blog-posts/cve-weakness-attack-graph/) - source code for blog post "Ranking CVEs by ATT&CK mapping breadth".
* [blog-posts/shared-component-blast-radius](blog-posts/shared-component-blast-radius/) - source code for blog post "Finding shared-component vulnerability families with GitHub Advisories and OSV".
* [blog-posts/new-sql-functions-spark43](blog-posts/new-sql-functions-spark43/) - source code for blog post "New SQL functions for security analytics in Apache Spark 4.3".
* [blog-posts/nearest-join-vulnerability-matching](blog-posts/nearest-join-vulnerability-matching/) - source code for blog post "Matching vulnerability records with NEAREST BY joins on Databricks".
* [blog-posts/vulnerability-exposure-paths](blog-posts/vulnerability-exposure-paths/) - source code for blog post "Which vulnerabilities are on a path to the domain controller?".
* [graph-analytics-blog](graph-analytics-blog/) - source code for blog post "Graph analytics for cybersecurity data in the lakehouse".
* [threat-analyst-agentbricks](threat-analyst-agentbricks/) - an example of cybersecurity agent built on top of Databricks Agent Bricks.
* [web-graph-analysis](web-graph-analysis/) - source code for blog post "Scoring and clustering domain indicators with the Common Crawl web graph".
