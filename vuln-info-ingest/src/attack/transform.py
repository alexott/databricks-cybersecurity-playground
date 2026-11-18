"""Flatten raw MITRE ATT&CK STIX 2.1 VARIANT objects into the two silver tables:
attack_objects (every object except relationships: techniques, tactics, groups,
software, mitigations, campaigns, data sources, ...) and attack_relationships. Fields
are read with try_variant_get(raw, '$.path', '<TYPE>'); fields of other object types
are NULL. Each transform keeps only its own object types, so both silver tables can be
synced from the one raw change feed. The ATT&CK version and the soft-delete marker
(date_removed) are carried through from the raw table.

`view_sql` defines the per-type views over the silver tables. Links held in object
properties rather than relationships (detection strategy -> analytics -> data
components) and the external references are unnested from `raw` by the views.

No module-level pyspark import — the transforms take a pyspark DataFrame at call
time, so the module imports fine without a local Spark install."""

_REFS = "try_variant_get(raw, '$.external_references', 'ARRAY<STRUCT<source_name STRING, external_id STRING, url STRING>>')"
_CITATIONS = ("try_variant_get(raw, '$.external_references', "
              "'ARRAY<STRUCT<source_name STRING, external_id STRING, description STRING, url STRING>>')")
_ANALYTIC_REFS = "COALESCE(try_variant_get(raw, '$.x_mitre_analytic_refs', 'ARRAY<STRING>'), array())"
_LOG_SOURCES = ("try_variant_get(raw, '$.x_mitre_log_source_references', "
                "'ARRAY<STRUCT<x_mitre_data_component_ref STRING, name STRING, channel STRING>>')")


def transform_objects(df):
    """raw rows (+ attack_version, date_removed) -> attack_objects rows (no relationships)."""
    return df.filter("type <> 'relationship'").selectExpr(
        "stix_id",
        "type",
        "attack_id",
        "try_variant_get(raw, '$.name', 'string') as name",
        "try_variant_get(raw, '$.description', 'string') as description",
        "COALESCE(try_variant_get(raw, '$.x_mitre_domains', 'ARRAY<STRING>'), array()) as domains",
        "COALESCE(try_variant_get(raw, '$.x_mitre_platforms', 'ARRAY<STRING>'), array()) as platforms",
        # Kill-chain phases of the ATT&CK matrices (mitre-attack, mitre-mobile-attack, mitre-ics-attack)
        "transform(filter(COALESCE(try_variant_get(raw, '$.kill_chain_phases', "
        "'ARRAY<STRUCT<kill_chain_name STRING, phase_name STRING>>'), array()), "
        "k -> k.kill_chain_name LIKE 'mitre-%'), k -> k.phase_name) as tactics",
        "try_variant_get(raw, '$.x_mitre_shortname', 'string') as shortname",
        "CASE WHEN type = 'attack-pattern' THEN "
        "COALESCE(try_variant_get(raw, '$.x_mitre_is_subtechnique', 'boolean'), false) END as is_subtechnique",
        # groups and campaigns: aliases; software: x_mitre_aliases
        "COALESCE(try_variant_get(raw, '$.aliases', 'ARRAY<STRING>'), "
        "try_variant_get(raw, '$.x_mitre_aliases', 'ARRAY<STRING>'), array()) as aliases",
        f"get(filter({_REFS}, r -> r.source_name = 'mitre-attack'), 0).url as url",
        "COALESCE(try_variant_get(raw, '$.revoked', 'boolean'), false) as revoked",
        "COALESCE(try_variant_get(raw, '$.x_mitre_deprecated', 'boolean'), false) as deprecated",
        "try_variant_get(raw, '$.x_mitre_version', 'string') as version",
        "try_variant_get(raw, '$.created', 'timestamp') as created",
        "modified",
        "attack_version",
        "date_removed",
        "raw",
    )


def transform_relationships(df):
    """raw rows (+ attack_version, date_removed) -> attack_relationships rows."""
    return df.filter("type = 'relationship'").selectExpr(
        "stix_id",
        "try_variant_get(raw, '$.relationship_type', 'string') as relationship_type",
        "try_variant_get(raw, '$.source_ref', 'string') as source_ref",
        "try_variant_get(raw, '$.target_ref', 'string') as target_ref",
        "substring_index(try_variant_get(raw, '$.source_ref', 'string'), '--', 1) as source_type",
        "substring_index(try_variant_get(raw, '$.target_ref', 'string'), '--', 1) as target_type",
        "try_variant_get(raw, '$.description', 'string') as description",
        "COALESCE(try_variant_get(raw, '$.revoked', 'boolean'), false) as revoked",
        "COALESCE(try_variant_get(raw, '$.x_mitre_deprecated', 'boolean'), false) as deprecated",
        "try_variant_get(raw, '$.created', 'timestamp') as created",
        "modified",
        "attack_version",
        "date_removed",
        "raw",
    )


def view_sql(objects: str, relationships: str) -> dict[str, str]:
    """SELECT statements of the per-type views over the (fully qualified) silver tables.
    Rows removed from the source (date_removed set) are left out; revoked and
    deprecated objects are kept with their flags."""
    common = ", ".join(f"o.{c}" for c in
                       ("domains", "url", "revoked", "deprecated", "version", "modified", "attack_version", "stix_id"))

    def by_type(id_col: str, cols: str, types: str, joins: str = "") -> str:
        return (f"SELECT o.attack_id AS {id_col}, {cols}, {common} FROM {objects} o {joins}"
                f"WHERE o.type IN ({types}) AND o.date_removed IS NULL")

    # Detection strategy -> analytic: x_mitre_analytic_refs of the strategy, not a relationship.
    strategy_analytics = (f"SELECT stix_id AS strategy_ref, explode({_ANALYTIC_REFS}) AS analytic_ref FROM {objects} "
                          f"WHERE type = 'x-mitre-detection-strategy' AND date_removed IS NULL")
    detects = (f"SELECT source_ref, target_ref FROM {relationships} "
               f"WHERE relationship_type = 'detects' AND date_removed IS NULL AND NOT revoked AND NOT deprecated")

    def ids_of(key: str, ref: str, pairs: str, agg: str) -> str:
        """Subquery (ref, value): `agg` (a template) of the ATT&CK ids of the objects `ref` points to, by `key`."""
        return (f"(SELECT p.{key} AS ref, {agg.format('x.attack_id')} AS value FROM ({pairs}) p "
                f"JOIN {objects} x ON x.stix_id = p.{ref} AND x.date_removed IS NULL GROUP BY p.{key})")

    id_list = "sort_array(collect_set({}))"
    no_rel = "CAST(NULL AS STRING)"
    citation = ("ref.source_name AS citation_name, ref.external_id, ref.description AS citation, ref.url "
                "AS citation_url")
    return {
        "attack_techniques": by_type(
            "technique_id",
            "name, is_subtechnique, CASE WHEN is_subtechnique THEN substring_index(attack_id, '.', 1) END "
            "AS parent_technique_id, tactics, platforms, description", "'attack-pattern'"),
        "attack_tactics": by_type("tactic_id", "name, shortname, description", "'x-mitre-tactic'"),
        "attack_groups": by_type("group_id", "name, aliases, description", "'intrusion-set'"),
        "attack_software": by_type("software_id", "name, type AS software_type, aliases, platforms, description",
                                   "'malware', 'tool'"),
        "attack_mitigations": by_type("mitigation_id", "name, description", "'course-of-action'"),
        "attack_campaigns": by_type(
            "campaign_id", "name, aliases, try_variant_get(raw, '$.first_seen', 'timestamp') AS first_seen, "
            "try_variant_get(raw, '$.last_seen', 'timestamp') AS last_seen, description", "'campaign'"),
        "attack_detection_strategies": by_type(
            "detection_strategy_id",
            "o.name, COALESCE(t.value, array()) AS technique_ids, COALESCE(a.value, array()) AS analytic_ids",
            "'x-mitre-detection-strategy'",
            f"LEFT JOIN {ids_of('source_ref', 'target_ref', detects, id_list)} t ON t.ref = o.stix_id "
            f"LEFT JOIN {ids_of('strategy_ref', 'analytic_ref', strategy_analytics, id_list)} a "
            f"ON a.ref = o.stix_id "),
        "attack_analytics": by_type(
            "analytic_id",
            "o.name, s.value AS detection_strategy_id, o.platforms, "
            "COALESCE(try_variant_get(o.raw, '$.x_mitre_mutable_elements', "
            "'ARRAY<STRUCT<field STRING, description STRING>>'), array()) AS tunable_parameters, o.description",
            "'x-mitre-analytic'",
            # every analytic is in exactly one detection strategy
            f"LEFT JOIN {ids_of('analytic_ref', 'strategy_ref', strategy_analytics, 'min({})')} s ON s.ref = o.stix_id "),
        "attack_data_components": by_type(
            "data_component_id",
            "name, COALESCE(try_variant_get(raw, '$.x_mitre_log_sources', "
            "'ARRAY<STRUCT<name STRING, channel STRING>>'), array()) AS log_sources, description",
            "'x-mitre-data-component'"),
        # technique <- detects - strategy -> analytics -> log source references -> data components
        "attack_detections": (
            f"WITH a AS (SELECT stix_id, attack_id, name, platforms, url, explode_outer({_LOG_SOURCES}) AS ls "
            f"FROM {objects} WHERE type = 'x-mitre-analytic' AND date_removed IS NULL) "
            f"SELECT t.attack_id AS technique_id, t.name AS technique_name, "
            f"s.attack_id AS detection_strategy_id, s.name AS detection_strategy_name, "
            f"a.attack_id AS analytic_id, a.platforms AS analytic_platforms, "
            f"c.attack_id AS data_component_id, c.name AS data_component_name, "
            f"a.ls.name AS log_source_name, a.ls.channel AS log_source_channel, "
            f"s.url AS detection_strategy_url, a.url AS analytic_url "
            f"FROM ({detects}) d "
            f"JOIN {objects} t ON t.stix_id = d.target_ref AND t.date_removed IS NULL "
            f"JOIN {objects} s ON s.stix_id = d.source_ref AND s.date_removed IS NULL "
            f"LEFT JOIN ({strategy_analytics}) sa ON sa.strategy_ref = s.stix_id "
            f"LEFT JOIN a ON a.stix_id = sa.analytic_ref "
            f"LEFT JOIN {objects} c ON c.stix_id = a.ls.x_mitre_data_component_ref AND c.date_removed IS NULL"),
        # Citations of objects and of relationships (procedure examples, mitigations); the
        # mitre-attack reference is the object's own id and url.
        "attack_references": (
            f"SELECT stix_id, object_type, attack_id, name, relationship_type, source_id, target_id, {citation} "
            f"FROM (SELECT stix_id, type AS object_type, attack_id, name, {no_rel} AS relationship_type, "
            f"{no_rel} AS source_id, {no_rel} AS target_id, explode({_CITATIONS}) AS ref "
            f"FROM {objects} WHERE date_removed IS NULL "
            f"UNION ALL "
            f"SELECT r.stix_id, 'relationship', {no_rel}, {no_rel}, r.relationship_type, s.attack_id, t.attack_id, "
            f"explode({_CITATIONS.replace('(raw', '(r.raw')}) "
            f"FROM {relationships} r "
            f"LEFT JOIN {objects} s ON s.stix_id = r.source_ref "
            f"LEFT JOIN {objects} t ON t.stix_id = r.target_ref "
            f"WHERE r.date_removed IS NULL) "
            f"WHERE ref.source_name <> 'mitre-attack'"),
        # How many groups use a technique, as a threat-informed weight; prevalence is
        # group_count / the largest group_count.
        "attack_technique_prevalence": (
            f"WITH u AS (SELECT t.attack_id AS technique_id, t.name, g.attack_id AS group_id, t.attack_version "
            f"FROM {relationships} r "
            f"JOIN {objects} g ON g.stix_id = r.source_ref AND g.type = 'intrusion-set' "
            f"AND g.date_removed IS NULL AND NOT g.revoked AND NOT g.deprecated "
            f"JOIN {objects} t ON t.stix_id = r.target_ref AND t.type = 'attack-pattern' "
            f"AND t.date_removed IS NULL AND NOT t.revoked AND NOT t.deprecated "
            f"WHERE r.relationship_type = 'uses' AND r.date_removed IS NULL AND NOT r.revoked AND NOT r.deprecated), "
            f"c AS (SELECT technique_id, name, count(DISTINCT group_id) AS group_count, "
            f"sort_array(collect_set(group_id)) AS group_ids, max(attack_version) AS attack_version "
            f"FROM u GROUP BY technique_id, name) "
            f"SELECT technique_id, name, group_count, group_ids, "
            f"group_count / max(group_count) OVER () AS prevalence, attack_version FROM c"),
        "attack_relationships_resolved": (
            f"SELECT s.attack_id AS source_id, s.name AS source_name, r.source_type, r.relationship_type, "
            f"t.attack_id AS target_id, t.name AS target_name, r.target_type, r.description, "
            f"r.revoked, r.deprecated, r.modified, r.stix_id, r.source_ref, r.target_ref "
            f"FROM {relationships} r "
            f"LEFT JOIN {objects} s ON s.stix_id = r.source_ref "
            f"LEFT JOIN {objects} t ON t.stix_id = r.target_ref "
            f"WHERE r.date_removed IS NULL"),
    }
