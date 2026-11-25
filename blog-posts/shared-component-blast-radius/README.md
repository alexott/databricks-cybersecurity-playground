# Companion code for the "Finding shared-component vulnerability families with GitHub Advisories and OSV" blog post

Source code for the blog post [Finding shared-component vulnerability families with
GitHub Advisories and OSV](https://alexott.blogspot.com/2026/11/finding-shared-component-vulnerability.html).

A CVE record usually names only the upstream product. Ecosystem advisories (GitHub
Advisory Database and OSV) connect the same CVE to more package coordinates. The analysis
uses these package links to build graphs with GraphFrames:

- An advisory-to-package graph from the GitHub Advisory Database. It is projected to a
  package co-occurrence graph, and Label Propagation finds component families.
- A CVE-to-package graph from OSV over language ecosystems and Linux distributions. It
  links language packages to their distribution packages ("twins") and finds
  cross-ecosystem components with connected components.
- Package rankings by CVE count, by CISA KEV CVE count, and by FIRST EPSS.

## Files

| File | Description |
|---|---|
| `cooccurrence_graph.py` | Notebook over `github_advisories`: scale numbers, co-occurrence graph, Label Propagation families, package load ranking, KEV overlap, and the Log4Shell example. |
| `osv_cross_ecosystem.py` | Notebook over `osv_vulnerabilities`: ecosystem fan-out per CVE, language-to-distribution twins (shared CVEs, Jaccard), connected components, and the Log4Shell footprint across ecosystems. |
| `epss_exploited_load.sql` | SQL script that compares the package ranking by KEV with EPSS. Runs on a SQL warehouse. |
| `run_analysis.sh` | Runner: imports both notebooks, runs them as one-time jobs on an existing cluster, and saves the results to `ghsa_results.json` and `osv_results.json`. |

Both notebooks return all numbers as one JSON string with `dbutils.notebook.exit`.

## Prerequisites

- A Databricks workspace with Unity Catalog.
- A classic cluster in dedicated (single user) access mode with GraphFrames (see
  [GraphFrames](#graphframes)). Serverless compute is not supported, because GraphFrames
  needs its JVM package on the cluster.
- A SQL warehouse for `epss_exploited_load.sql`.
- The [Databricks CLI](https://docs.databricks.com/aws/en/dev-tools/cli/) with a
  configured profile, if you use `run_analysis.sh`.

## Step 1. Load the vulnerability data

All input data is public. The [vuln-info-ingest](../../vuln-info-ingest/) project loads
it into Unity Catalog tables. Deploy that bundle with your catalog and schema (see its
README), then run these jobs once:

```sh
cd ../../vuln-info-ingest
databricks bundle deploy -t dev --var catalog=<catalog> --var schema=<schema> --profile <profile>

databricks bundle run vuln_ghsa -t dev --profile <profile>              # github_advisories
databricks bundle run vuln_osv_initial_load -t dev --profile <profile>  # osv_vulnerabilities
databricks bundle run vuln_kev -t dev --profile <profile>               # kev_vulnerabilities
databricks bundle run vuln_epss -t dev --profile <profile>              # epss_scores
```

The jobs do not depend on each other, so you can run them in any order. The OSV initial
load takes the longest time.

The analysis reads these tables from `<catalog>.<schema>`:

| Table | Use in the analysis |
|---|---|
| `github_advisories` | GitHub-reviewed advisories with the `affected_packages` array (ecosystem, package, version range) |
| `osv_vulnerabilities` | OSV records for language ecosystems and Linux distributions, with `aliases` and `upstream` CVE identifiers |
| `kev_vulnerabilities` | Current CISA KEV entries (`date_removed IS NULL`) |
| `epss_scores` | Newest FIRST EPSS scores |

## Step 2. Run the analysis notebooks

You can run the notebooks with the runner script, or import and run them manually.

### Option A. Use the runner script

```sh
CATALOG=<catalog> SCHEMA=<schema> CLUSTER_ID=<cluster id> PROFILE=<profile> \
  WS_DIR=/Workspace/Users/<you>/shared-component-blast-radius \
  ./run_analysis.sh
```

`CLUSTER_ID` is the ID of a cluster with GraphFrames (see [GraphFrames](#graphframes)).
The script imports the notebooks into `WS_DIR`, runs them one after the other on that
cluster, and writes `ghsa_results.json` and `osv_results.json` next to the script. Each
run can take some minutes.

### Option B. Run the notebooks manually

1. Import the notebooks into a workspace folder:

   ```sh
   D=/Workspace/Users/<you>/shared-component-blast-radius
   databricks workspace mkdirs "$D" --profile <profile>
   for name in cooccurrence_graph osv_cross_ecosystem; do
     databricks workspace import "$D/$name" --file "$name.py" \
       --language PYTHON --format SOURCE --overwrite --profile <profile>
   done
   ```

2. Open a notebook and set the widgets:

   | Widget | Description |
   |---|---|
   | `catalog` | Catalog of the vuln-info-ingest tables |
   | `schema` | Schema of the vuln-info-ingest tables |

3. Attach the notebook to a cluster with GraphFrames and run all cells. The last cell returns all numbers as a JSON string.

Your numbers can be different from the numbers in the blog post, because the advisory,
OSV, KEV, and EPSS data change every day. Each result has an `as_of` field with the time
of the run.

## Step 3. (Optional) Run the EPSS comparison

Open `epss_exploited_load.sql` in the SQL editor and set these parameters:

| Parameter | Description |
|---|---|
| `catalog` | Catalog of the vuln-info-ingest tables |
| `schema` | Schema of the vuln-info-ingest tables |
| `result_schema` | Schema in the same catalog for the 2 result tables. You must have the `CREATE TABLE` privilege on it. |

Run all statements. The script creates `blast_pkg_epss` and `blast_pkg_high_epss` in
`<catalog>.<result_schema>`, and then returns:

- EPSS coverage of the GHSA CVEs, and the number of packages with KEV CVEs or with a high
  chance of exploitation.
- The top packages by the chance that at least one CVE is exploited (`p_any`), with and
  without KEV CVEs.
- The KEV top 12 with their EPSS values.
- The rank correlation between the KEV, EPSS, and CVE-count rankings.
- Packages with the most high-EPSS CVEs (EPSS >= 0.5) that are not in KEV.

To remove the result tables after the analysis:

```sql
DROP TABLE IF EXISTS <catalog>.<result_schema>.blast_pkg_epss;
DROP TABLE IF EXISTS <catalog>.<result_schema>.blast_pkg_high_epss;
```

## GraphFrames

The notebooks use [GraphFrames](https://graphframes.io/) for Label Propagation
(`cooccurrence_graph.py`) and for connected components (`osv_cross_ecosystem.py`).
Connected components uses the `graphx` algorithm, so you do not need to set a checkpoint
directory.

Label Propagation is not deterministic, and its result depends on the GraphFrames
version and the number of iterations. The number of communities and the smaller
communities can be different from the blog post. The largest families are stable.

- Databricks Runtime ML includes GraphFrames, so you do not need to install it. This is
  the easiest option.
- On a standard Databricks Runtime, install GraphFrames as a cluster library from Maven.
  Select the package version that matches the Spark and Scala versions of your runtime.
