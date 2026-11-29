-- Decoding DNS labels with from_base32 ("Decoding DNS labels with from_base32" section).
--
-- Statements 1-2 need no data. Statements 3-4 read the OCSF gold table dns_activity.
-- Set the :catalog and :schema parameters to the catalog and schema of this table.

-- 1. Encode and decode. from_base32 accepts lowercase letters and no '=' padding.
SELECT to_base32('secret data')                              AS encoded,  -- ONSWG4TFOQQGIYLUME======
       CAST(from_base32('onswg4tfoqqgiylume') AS STRING)     AS decoded   -- secret data
;

-- 2. from_base32 does not validate the input: characters outside of the Base32 alphabet
--    give some bytes and no error. Check the alphabet with a regular expression first.
SELECT hex(from_base32('abc1'))  AS has_1,
       hex(from_base32('abc8'))  AS has_8,
       hex(from_base32('ab-cd')) AS has_dash
;

-- 3. Candidates: long first labels that use only the Base32 alphabet and contain at least
--    one digit from 2 to 7, with the decoded length and the share of printable characters.
FROM IDENTIFIER(:catalog || '.' || :schema || '.dns_activity')
|> WHERE query.hostname IS NOT NULL
|> EXTEND lower(split(query.hostname, '\\.')[0]) AS label
|> WHERE length(label) >= 24 AND label RLIKE '^[a-z2-7]+$' AND label RLIKE '[2-7]'
|> EXTEND from_base32(label) AS decoded
|> EXTEND length(decoded) AS bytes,
          length(regexp_replace(CAST(decoded AS STRING), '[^\\x20-\\x7e]', ''))
            / length(decoded) AS printable_ratio
|> SELECT time, src_endpoint.ip AS client, lower(query.hostname) AS qname, label, bytes,
          round(printable_ratio, 2) AS printable_ratio
|> ORDER BY time
|> LIMIT 100
;

-- 4. The same candidates, grouped by the parent domain (the last 2 labels). A fixed
--    decoded length (for example 16 bytes) with a low printable ratio points to random
--    identifiers. Exfiltrated text has a printable ratio close to 1.
FROM IDENTIFIER(:catalog || '.' || :schema || '.dns_activity')
|> WHERE query.hostname IS NOT NULL
|> EXTEND lower(query.hostname) AS qname
|> EXTEND split(qname, '\\.')[0] AS label
|> WHERE length(label) >= 24 AND label RLIKE '^[a-z2-7]+$' AND label RLIKE '[2-7]'
|> EXTEND from_base32(label) AS decoded
|> AGGREGATE count(*) AS n,
             count(DISTINCT label) AS labels,
             round(avg(length(regexp_replace(CAST(decoded AS STRING), '[^\\x20-\\x7e]', ''))
                       / length(decoded)), 2) AS avg_printable,
             array_sort(collect_set(length(decoded))) AS byte_lengths,
             any_value(qname) AS example
   GROUP BY regexp_extract(qname, '([^.]+\\.[^.]+)$', 1) AS parent_domain
|> ORDER BY n DESC
|> LIMIT 20
