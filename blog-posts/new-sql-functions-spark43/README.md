# Companion code for the "New SQL functions for security analytics in Apache Spark 4.3" blog post

Source code for the blog post [New SQL functions for security analytics in Apache Spark
4.3] (https://alexott.blogspot.com/2026/11/new-sql-functions-for-security.html).

The post shows how new SQL functions in Apache Spark 4.3 and Databricks SQL replace
user-defined functions, regular expressions, and arithmetic in security queries. There is
one SQL file for each section of the post.

## Files

| File | Functions | Data |
|---|---|---|
| `jaro_winkler_lookalikes.sql` | `jaro_winkler_similarity`, `levenshtein` | Inline values, `process_activity`, `dns_activity` |
| `counter_diff_examples.sql` | `counter_diff` | Inline SNMP-like values |
| `base32_dns_labels.sql` | `from_base32`, `to_base32` | Inline values, `dns_activity` |
| `hmac_pseudonymization.sql` | `hmac`, `secret` | Inline values, `authentication` |
| `collect_union_observables.sql` | `collect_union` | Inline values, `dns_activity` |
| `timestamp_nanos.sql` | `timestamp_nanos`, `unix_nanos` | Inline values |

The comments in each file tell which statements need data, and show the results from the
blog post.

## Prerequisites

- A Databricks SQL warehouse, or Databricks Runtime 19 and above. The functions are also
  in Apache Spark 4.3.0. The `IDENTIFIER(:catalog || ...)` parameters work in the SQL
  editor and in notebooks. In other tools, replace them with the table names.
- For the queries over data: OCSF tables `process_activity`, `dns_activity`, and
  `authentication`, for example the gold tables of Lakewatch. The queries use only a few
  OCSF fields (`time`, `process.file.name`, `device.hostname`, `query.hostname`,
  `answers`, `src_endpoint.ip`, `user.name`), so you can change them for other schemas
  easily.

The blog post uses the DNS data from the
[malware-traffic-analysis.net](https://www.malware-traffic-analysis.net/) packet
captures, processed with Zeek and ingested into the OCSF `dns_activity` table. Your
results will be different with other data.

## Running the queries

1. Open a file in the SQL editor (or paste it into a notebook SQL cell).
2. Set the parameters:

   | Parameter | Description |
   |---|---|
   | `catalog` | Catalog of the OCSF tables |
   | `schema` | Schema of the OCSF tables |

   The statements with inline values do not need the parameters.
3. Run the statements one by one.

`hmac_pseudonymization.sql` reads the HMAC key from a secret scope in its last statement.
Create the scope and the key first (or change the names in the query):

```sh
databricks secrets create-scope soc-pseudonymization --profile <profile>
databricks secrets put-secret soc-pseudonymization user-key --profile <profile>
```

## Notes

- `jaro_winkler_similarity` is case-sensitive. Apply `lower()` to both arguments.
- `counter_diff` needs `ORDER BY` in the window, and does not allow a custom frame. A
  negative value or a `start_time` that goes back in time fails the query.
- `from_base32` does not validate the input. Check the Base32 alphabet with a regular
  expression first.
- The argument order is `hmac(key, message)`. With the other order, you get a different
  value and no error.
- `timestamp_nanos` returns `TIMESTAMP_LTZ(9)`. PySpark 4.3 cannot read this type into
  Python, so cast it to `STRING` or `BIGINT` before `collect()`.
