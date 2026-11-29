-- Merging arrays with collect_union ("Merging arrays with collect_union" section).
--
-- Statements 1-3 need no data. Statement 4 reads the OCSF gold table dns_activity. Set
-- the :catalog and :schema parameters to the catalog and schema of this table.

-- 1. collect_union drops NULL arrays and NULL elements. The order of the values in the
--    result is not defined, so use array_sort to compare results.
SELECT host, array_sort(collect_union(iocs)) AS all_iocs
FROM VALUES ('ws1', array('1.2.3.4', 'evil.example')),
            ('ws1', array('evil.example', 'bad.example')),
            ('ws1', NULL),
            ('ws1', array(NULL, 'x.example')),
            ('ws2', array('5.6.7.8'))
  AS t(host, iocs)
GROUP BY host
ORDER BY host
;

-- 2. The same result as the older expression.
SELECT array_sort(array_distinct(flatten(collect_list(iocs)))) AS old_way,
       array_sort(collect_union(iocs))                         AS new_way
FROM VALUES (array('a', 'b')), (array('b', 'c')) AS t(iocs)
;

-- 3. Arrays of structs (for example, observables) work as well.
SELECT collect_union(o) AS observables
FROM VALUES (array(named_struct('type', 'ip', 'value', '1.2.3.4'))),
            (array(named_struct('type', 'ip', 'value', '1.2.3.4'),
                   named_struct('type', 'domain', 'value', 'evil.example'))) AS t(o)
;

-- 4. All external IP addresses that each client resolved. In the blog post, the filter
--    selects the Pikabot capture from malware-traffic-analysis.net with
--      _meta.file_path LIKE '%2023-12-18-TA577-Pikabot%'
--    Change the time range (or add a filter for your data) as you need. Remove the
--    ip_cidr_contains condition to keep internal addresses.
FROM IDENTIFIER(:catalog || '.' || :schema || '.dns_activity')
|> WHERE time > current_timestamp() - INTERVAL 7 DAYS
     AND src_endpoint.ip IS NOT NULL AND size(answers) > 0
|> EXTEND filter(transform(answers, a -> a.rdata),
                 r -> r RLIKE '^[0-9.]+$' AND NOT ip_cidr_contains('10.0.0.0/8', r)) AS ips
|> AGGREGATE collect_union(ips) AS resolved_ips, collect_set(lower(query.hostname)) AS names
   GROUP BY src_endpoint.ip AS client
|> SELECT client, size(names) AS n_names, size(resolved_ips) AS n_ips,
          array_sort(resolved_ips) AS resolved_ips
|> ORDER BY n_ips DESC
|> LIMIT 20
