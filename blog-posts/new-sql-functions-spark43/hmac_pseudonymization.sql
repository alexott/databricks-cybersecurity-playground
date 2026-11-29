-- Keyed pseudonymization with hmac ("Keyed pseudonymization with hmac" section).
--
-- Statements 1-3 need no data. Statement 4 reads the OCSF gold table authentication and
-- a key from a Databricks secret scope. Set the :catalog and :schema parameters, and
-- change the scope and key names to your own.

-- 1. The argument order is hmac(key, message). The standard HMAC-SHA256 test vector
--    returns f7bc83f430538424b13298e6aa6fb143ef4d59a14946175997479dbc2d1a3cd8.
--    With the arguments in the other order, you get a different value and no error.
SELECT lower(hex(hmac('key', 'The quick brown fox jumps over the lazy dog'))) AS key_first,
       lower(hex(hmac('The quick brown fox jumps over the lazy dog', 'key'))) AS message_first
;

-- 2. A plain hash can be reversed with a list of user names; a keyed hash needs the key.
--    The result of hmac is BINARY, so convert it with hex() or base64().
SELECT sha2('alice', 256)                             AS plain_sha2,
       lower(hex(hmac('k', 'alice')))                 AS hmac_sha256,
       lower(hex(hmac('k', 'alice', 'SHA512')))       AS hmac_sha512,
       typeof(hmac('k', 'alice'))                     AS result_type
;

-- 3. NULL in any argument returns NULL. (An empty key fails the query with
--    INVALID_PARAMETER_VALUE.HMAC_CRYPTO_ERROR.)
SELECT hmac(NULL, 'alice') AS null_key, hmac('k', NULL) AS null_message
;

-- 4. Tokens for user names, with the key from a secret scope. The same user name gives
--    the same token in all tables, so joins and aggregations still work.
--    Create the scope and the key first, for example:
--      databricks secrets create-scope soc-pseudonymization
--      databricks secrets put-secret soc-pseudonymization user-key
FROM IDENTIFIER(:catalog || '.' || :schema || '.authentication')
|> WHERE user.name IS NOT NULL
|> AGGREGATE count(*) AS events
   GROUP BY lower(hex(hmac(secret('soc-pseudonymization', 'user-key'), lower(user.name))))
            AS user_token
|> ORDER BY events DESC
|> LIMIT 20
