-- Lookalike names with jaro_winkler_similarity ("Lookalike names with
-- jaro_winkler_similarity" section).
--
-- Statement 1 needs no data. Statements 2 and 3 read the OCSF gold tables
-- process_activity and dns_activity. Set the :catalog and :schema parameters to the
-- catalog and schema of these tables.

-- 1. Basic behavior: values between 0 and 1, a boost for a common prefix, case-sensitive.
SELECT
  jaro_winkler_similarity('svchost.exe', 'svch0st.exe')          AS svchost,     -- 0.964
  jaro_winkler_similarity('microsoft.com', 'rnicrosoft.com')     AS rn,          -- 0.885
  jaro_winkler_similarity('microsoft.com', 'microsoft-login.com') AS suffix,     -- 0.914
  jaro_winkler_similarity('svchost.exe', 'SVCHOST.EXE')          AS other_case,  -- 0.394
  levenshtein('microsoft.com', 'microsoft-login.com')            AS lev_suffix   -- 6
;

-- 2. Process file names from the last 90 days that look like Windows system binaries.
WITH known AS (
  SELECT explode(array('svchost.exe', 'lsass.exe', 'explorer.exe', 'csrss.exe',
                       'winlogon.exe', 'services.exe', 'rundll32.exe', 'powershell.exe',
                       'smss.exe', 'spoolsv.exe', 'taskhostw.exe', 'conhost.exe',
                       'dllhost.exe', 'wininit.exe', 'regsvr32.exe', 'mshta.exe',
                       'cmd.exe')) AS good
)
FROM IDENTIFIER(:catalog || '.' || :schema || '.process_activity')
|> WHERE time > current_timestamp() - INTERVAL 90 DAYS
     AND process.file.name IS NOT NULL
|> AGGREGATE count(*) AS n, count(DISTINCT device.hostname) AS hosts
   GROUP BY lower(process.file.name) AS name
|> JOIN known
|> EXTEND jaro_winkler_similarity(name, good) AS sim
|> WHERE sim >= 0.9 AND name <> good
|> ORDER BY sim DESC
;

-- 3. Queried domains whose second-level label looks like a frequently impersonated
--    brand. Names that contain the brand itself are removed (mostly real brand
--    infrastructure). Remove the NOT contains(...) condition to see them.
WITH brands AS (
  SELECT explode(array('microsoft', 'office', 'outlook', 'google', 'paypal', 'apple',
                       'amazon', 'docusign', 'dropbox', 'adobe', 'linkedin', 'facebook',
                       'onedrive', 'sharepoint', 'wellsfargo', 'chase', 'netflix',
                       'github', 'okta', 'cloudflare')) AS brand
)
FROM IDENTIFIER(:catalog || '.' || :schema || '.dns_activity')
|> WHERE query.hostname LIKE '%.%'
|> EXTEND lower(query.hostname) AS qname
|> EXTEND try_element_at(split(qname, '\\.'), -2) AS label
|> WHERE length(label) >= 5
|> AGGREGATE count(DISTINCT src_endpoint.ip) AS clients, any_value(qname) AS example
   GROUP BY label
|> JOIN brands
|> EXTEND jaro_winkler_similarity(label, brand) AS jw, levenshtein(label, brand) AS lev
|> WHERE jw >= 0.9 AND NOT contains(label, brand)
|> ORDER BY jw DESC
