# Databricks notebook source
# MAGIC %md
# MAGIC # Shared-component blast radius over GitHub Advisories
# MAGIC Bipartite advisory<->package from github_advisories (github_reviewed), package
# MAGIC co-occurrence projection, Label Propagation component families, blast-radius
# MAGIC load, KEV overlap, and the Log4Shell worked example. Emits all numbers as JSON
# MAGIC with `dbutils.notebook.exit`.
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
ADV = f"{PREFIX}.github_advisories"

# DISTINCT package per advisory: affected_packages holds one struct per
# (package, version range), so a package with N ranges must not be counted N times.
ap = (spark.table(ADV).filter(
          "github_reviewed = TRUE AND date_withdrawn IS NULL "
          "AND (summary IS NULL OR summary NOT LIKE 'Duplicate Advisory%')")
      .select("ghsa_id", "cve_id", "summary", "date_withdrawn",
              F.explode("affected_packages").alias("p"))
      .filter("p.package IS NOT NULL")
      .select("ghsa_id", "cve_id", "summary", "date_withdrawn",
              F.col("p.ecosystem").alias("eco"),
              F.concat_ws("::", "p.ecosystem", "p.package").alias("pkg"))
      .distinct())
R["adv_pkg_edges"] = ap.count()
R["packages"] = ap.select("pkg").distinct().count()
R["advisories"] = ap.select("ghsa_id").distinct().count()

# COMMAND ----------
# DBTITLE 1,Scale: ecosystems + per-advisory package-count distribution
R["ecosystem_counts"] = [r.asDict() for r in
    ap.select("eco", "pkg").distinct().groupBy("eco").count()
      .orderBy(F.desc("count")).limit(12).collect()]
pc = ap.groupBy("ghsa_id").agg(F.countDistinct("pkg").alias("np"))
R["pkg_count_distribution"] = [r.asDict() for r in pc.withColumn("bucket",
    F.when(F.col("np") == 1, "1").when(F.col("np").between(2, 5), "2-5")
     .when(F.col("np").between(6, 20), "6-20").otherwise("21+"))
    .groupBy("bucket").count().orderBy("bucket").collect()]

# COMMAND ----------
# DBTITLE 1,Co-occurrence projection (distinct packages; stable vs single-advisory)
a = ap.select("ghsa_id", F.col("pkg").alias("pa"), F.col("eco").alias("ea"))
b = ap.select("ghsa_id", F.col("pkg").alias("pb"), F.col("eco").alias("eb"))
pairs = (a.join(b, "ghsa_id").filter("pa < pb")
         .groupBy("pa", "pb", "ea", "eb").agg(F.countDistinct("ghsa_id").alias("w")))
R["cooccurrence_pairs"] = pairs.count()
R["stable_pairs"] = pairs.filter("w >= 2").count()
R["same_ecosystem_pairs"] = pairs.filter("ea = eb").count()
R["top_pairs"] = [r.asDict() for r in
    pairs.orderBy(F.desc("w"), "pa", "pb").select("pa", "pb", "w").limit(20).collect()]

# COMMAND ----------
# DBTITLE 1,Component families via Label Propagation
# Use recurring pairs only. A single advisory can otherwise create a large clique
# that Label Propagation treats as a community even when the relationship never
# appears again. GraphFrames Label Propagation does not use the pair weight.
community_pairs = pairs.filter("w >= 2")
verts = (community_pairs.select(F.col("pa").alias("id"))
         .union(community_pairs.select(F.col("pb").alias("id"))).distinct())
e = community_pairs.select(F.col("pa").alias("src"), F.col("pb").alias("dst"), "w")
e = e.unionByName(e.select(F.col("dst").alias("src"), F.col("src").alias("dst"), "w"))
g = GraphFrame(verts, e)
lpa = g.labelPropagation(maxIter=5)
sizes = lpa.groupBy("label").count().orderBy(F.desc("count"))
R["n_communities"] = sizes.count()
top_labels = [r["label"] for r in sizes.limit(12).collect()]
members = (lpa.filter(F.col("label").isin(top_labels)).groupBy("label")
           .agg(F.sort_array(F.collect_set("id")).alias("members")))
R["top_communities"] = sorted(
    [{"size": len(r["members"]), "sample": r["members"][:25]} for r in members.collect()],
    key=lambda d: -d["size"])

# COMMAND ----------
# DBTITLE 1,Blast-radius load + Log4Shell worked example
# The input already excludes withdrawn and duplicate advisories. This ranking is
# advisory history, not evidence of deployment or a patch-priority score.
def load_rank(df):
    return [r.asDict() for r in df.groupBy("pkg").agg(
        F.countDistinct("ghsa_id").alias("advisories"),
        F.countDistinct("cve_id").alias("cves"))
        .orderBy(F.desc("cves"), "pkg").limit(20).collect()]

R["blast_radius_clean"] = load_rank(ap)
R["log4shell_family"] = [r.asDict() for r in spark.table(ADV)
    .filter("ghsa_id = 'GHSA-jfh8-c2jp-5v3q'")
    .select(F.explode("affected_packages").alias("p"))
    .select("p.ecosystem", "p.package", "p.introduced", "p.fixed").distinct().collect()]

# KEV overlap and package ranking use the same clean GHSA edge set as the graph.
kev = (spark.table(f"{PREFIX}.kev_vulnerabilities")
       .filter("date_removed IS NULL").select("cve_id").distinct())
per_cve = (ap.filter("cve_id IS NOT NULL").groupBy("cve_id")
           .agg(F.countDistinct("pkg").alias("n_pkgs")))
R["shared_component_cves"] = per_cve.filter("n_pkgs >= 2").count()
R["shared_component_kev"] = per_cve.filter("n_pkgs >= 2").join(kev, "cve_id").count()
R["big_blast_kev"] = per_cve.filter("n_pkgs >= 5").join(kev, "cve_id").count()
pkg_cves = ap.filter("cve_id IS NOT NULL").select("pkg", "cve_id").distinct()
R["kev_package_rank"] = [r.asDict() for r in
    pkg_cves.join(kev.withColumn("is_kev", F.lit(1)), "cve_id", "left")
    .groupBy("pkg").agg(F.countDistinct("cve_id").alias("cves"),
        F.countDistinct(F.when(F.col("is_kev") == 1, F.col("cve_id"))).alias("kev_cves"))
    .filter("kev_cves > 0").orderBy(F.desc("kev_cves"), F.desc("cves"), "pkg")
    .limit(20).collect()]
dbutils.notebook.exit(json.dumps(R, default=str))
