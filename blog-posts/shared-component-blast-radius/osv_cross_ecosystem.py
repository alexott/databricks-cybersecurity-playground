# Databricks notebook source
# MAGIC %md
# MAGIC # Same bug, many packagings: cross-ecosystem view over OSV
# MAGIC Companion to `cooccurrence_graph.py`. Bipartite CVE<->package from
# MAGIC `osv_vulnerabilities` across language ecosystems and Linux distributions,
# MAGIC ecosystem fan-out per CVE, language-package -> distro-package "twins" (shared
# MAGIC CVEs, Jaccard), connected components of twins, and the Log4Shell footprint.
# MAGIC Emits all numbers as JSON with `dbutils.notebook.exit`.
# MAGIC
# MAGIC Set the `catalog` and `schema` widgets (or job parameters) to where
# MAGIC vuln-info-ingest writes its tables. See README.md.
# MAGIC
# MAGIC Run it on a classic cluster in dedicated (single user) access mode with
# MAGIC GraphFrames. Databricks Runtime ML includes GraphFrames. On another runtime,
# MAGIC install GraphFrames as a cluster library (see README.md).

# COMMAND ----------
import datetime
import json
from graphframes import GraphFrame
from pyspark.sql import functions as F
R = {}
R["as_of"] = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
spark.conf.set("spark.sql.shuffle.partitions", "64")
dbutils.widgets.text("catalog", "", "Catalog of vuln-info-ingest tables")
dbutils.widgets.text("schema", "", "Schema of vuln-info-ingest tables")
catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
assert catalog and schema, "set the catalog and schema widgets"
PREFIX = f"{catalog}.{schema}"
OSV = f"{PREFIX}.osv_vulnerabilities"

LANG = ["npm", "PyPI", "Maven", "Go", "crates.io", "Packagist", "NuGet", "RubyGems"]
DISTRO = ["Debian", "Ubuntu", "Red Hat", "SUSE", "openSUSE", "AlmaLinux", "Rocky Linux",
          "Alpine", "Mageia", "openEuler", "Azure Linux", "Alpaquita"]
# Container-image distributions rebuild one advisory per image/package and would
# swamp the graph (Chainguard alone is ~1M records for ~12k CVEs).
IMAGE = ["Chainguard", "Wolfi", "MinimOS", "Echo", "CleanStart", "Root", "Bitnami",
         "BellSoft Hardened Containers"]

# All CVE ids of a record (id, aliases, upstream), not only cve_id: cve_id keeps the
# first CVE, and distro advisories (RHSA, SUSE-SU, USN) often fix many CVEs at once.
# MAL (malicious packages) are not vulnerabilities in a shared component; skip them.
e = (spark.table(OSV)
     .filter("date_withdrawn IS NULL AND id_prefix <> 'MAL'")
     .select(F.filter(F.array_distinct(F.concat(
                 F.array("id"), F.coalesce("aliases", F.array()),
                 F.coalesce("upstream", F.array()))),
             lambda c: c.startswith("CVE-")).alias("cves"), "affected_packages")
     .select(F.explode("cves").alias("cve"), F.size("cves").alias("rec_cves"), "affected_packages")
     .select("cve", "rec_cves", F.explode("affected_packages").alias("p"))
     .filter("p.package IS NOT NULL")
     .select("cve", "rec_cves",
             F.split_part(F.col("p.ecosystem"), F.lit(":"), F.lit(1)).alias("eco"),
             F.col("p.package").alias("pkg"))
     .filter(~F.col("eco").isin(IMAGE))
     # rec_cves = CVEs fixed by the most focused record naming this edge. Distro
     # advisories list packages per advisory, not per CVE, so a 18-CVE bundle
     # (e.g. a JBoss EAP RHSA) names packages that may carry only the other 17.
     .groupBy("cve", "eco", "pkg").agg(F.min("rec_cves").alias("rec_cves")))
R["cves"] = e.select("cve").distinct().count()
R["cve_pkg_edges"] = e.count()
R["packages"] = e.select("eco", "pkg").distinct().count()
R["ecosystems"] = e.select("eco").distinct().count()
R["edges_from_focused_records"] = e.filter("rec_cves <= 3").count()

# COMMAND ----------
# DBTITLE 1,Ecosystem fan-out per CVE; language CVEs that also reach a distro
n_eco = e.groupBy("cve").agg(F.countDistinct("eco").alias("n"))
R["eco_fanout"] = [r.asDict() for r in n_eco.withColumn("bucket",
    F.when(F.col("n") == 1, "1").when(F.col("n") <= 3, "2-3")
     .when(F.col("n") <= 9, "4-9").otherwise("10+"))
    .groupBy("bucket").count().orderBy("bucket").collect()]
R["top_eco_fanout"] = [r.asDict() for r in n_eco.orderBy(F.desc("n"), "cve").limit(10).collect()]
lang_cves = e.filter(F.col("eco").isin(LANG)).select("cve").distinct()
distro_cves = e.filter(F.col("eco").isin(DISTRO)).select("cve").distinct()
R["lang_cves"] = lang_cves.count()
R["distro_cves"] = distro_cves.count()
R["lang_and_distro_cves"] = lang_cves.join(distro_cves, "cve").count()

# COMMAND ----------
# DBTITLE 1,Language -> distro twins (shared CVEs, Jaccard)
# A distro package that shares most of its CVEs with a language package is the same
# component under a distro name (PyPI jinja2 = Debian jinja2 = SUSE python-Jinja2).
L = e.filter(F.col("eco").isin(LANG)).select("cve", F.col("eco").alias("le"), F.col("pkg").alias("lp"))
D = e.filter(F.col("eco").isin(DISTRO)).select("cve", F.col("eco").alias("de"), F.col("pkg").alias("dp"))
nL = L.groupBy("le", "lp").agg(F.count("*").alias("nL"))
nD = D.groupBy("de", "dp").agg(F.count("*").alias("nD"))
twins = (L.join(D, "cve").groupBy("le", "lp", "de", "dp").agg(F.count("*").alias("s"))
         .filter("s >= 3").join(nL, ["le", "lp"]).join(nD, ["de", "dp"])
         .withColumn("jac", F.col("s") / (F.col("nL") + F.col("nD") - F.col("s"))))
strong = twins.filter("jac >= 0.5")
R["twin_pairs_s3"] = twins.count()
R["twin_pairs_strong"] = strong.count()
R["lang_pkgs_with_twin"] = strong.select("le", "lp").distinct().count()
R["top_twinned"] = [r.asDict() for r in strong.groupBy("le", "lp").agg(
        F.countDistinct("de").alias("n_distros"), F.count("*").alias("n_dpkgs"),
        F.max("nL").alias("cves"),
        F.sort_array(F.collect_set(F.concat_ws(":", "de", "dp"))).alias("twins"))
    .orderBy(F.desc("n_distros"), F.desc("cves"), "le", "lp").limit(20).collect()]

# COMMAND ----------
# DBTITLE 1,Cross-ecosystem components (connected components over strong twins)
verts = (strong.select(F.concat_ws("::", "le", "lp").alias("id"))
         .union(strong.select(F.concat_ws("::", "de", "dp").alias("id"))).distinct())
edges = strong.select(F.concat_ws("::", "le", "lp").alias("src"),
                      F.concat_ws("::", "de", "dp").alias("dst"))
cc = GraphFrame(verts, edges).connectedComponents(algorithm="graphx")
cc = cc.withColumn("eco", F.split_part("id", F.lit("::"), F.lit(1)))
comp = cc.groupBy("component").agg(F.count("*").alias("size"),
                                   F.countDistinct("eco").alias("n_eco"),
                                   F.sort_array(F.collect_list("id")).alias("members"))
R["n_components"] = comp.count()
R["component_size_dist"] = [r.asDict() for r in comp.withColumn("bucket",
    F.when(F.col("size") == 2, "2").when(F.col("size") <= 5, "3-5")
     .when(F.col("size") <= 10, "6-10").otherwise("11+"))
    .groupBy("bucket").count().orderBy("bucket").collect()]
R["widest_components"] = [{"size": r["size"], "n_eco": r["n_eco"], "members": r["members"][:30]}
    for r in comp.orderBy(F.desc("n_eco"), F.desc("size")).limit(10).collect()]

# COMMAND ----------
# DBTITLE 1,Log4Shell across ecosystems
l4s = e.filter("cve = 'CVE-2021-44228'")
R["log4shell_packages"] = l4s.count()
R["log4shell_focused_packages"] = l4s.filter("rec_cves <= 3").count()
R["log4shell_ecosystems"] = [r.asDict() for r in l4s.groupBy("eco").agg(
        F.count("*").alias("n"), F.count_if(F.col("rec_cves") <= 3).alias("n_focused"),
        F.sort_array(F.collect_list("pkg")).alias("pkgs"))
    .orderBy(F.desc("n")).collect()]
dbutils.notebook.exit(json.dumps(R, default=str))
