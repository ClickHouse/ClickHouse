-- Tags: no-ordinary-database, no-replicated-database
-- Tag no-ordinary-database: a non-APPEND refreshable materialized view needs an Atomic database
-- Tag no-replicated-database: a Replicated database refuses a non-APPEND refreshable materialized view over a plain MergeTree

-- A refresh of a refreshable materialized view creates a table with the stored definition of the target.
-- It is not a new definition, so it must not be refused when the target has a function in its key
-- that `allow_unstable_functions_in_keys` does not allow. The refresh does not run with the settings of the session.

DROP TABLE IF EXISTS mv_unstable_key;

CREATE MATERIALIZED VIEW mv_unstable_key REFRESH EVERY 1 YEAR (url String) ENGINE = MergeTree ORDER BY removeGarbageParametersFromURL(url) EMPTY
AS SELECT 'https://example.com/?sid=d41d8cd98f00b204e9800998ecf8427e&lang=en' AS url; -- { serverError BAD_ARGUMENTS }

SET allow_unstable_functions_in_keys = 1;
CREATE MATERIALIZED VIEW mv_unstable_key REFRESH EVERY 1 YEAR (url String) ENGINE = MergeTree ORDER BY removeGarbageParametersFromURL(url) EMPTY
AS SELECT 'https://example.com/?sid=d41d8cd98f00b204e9800998ecf8427e&lang=en' AS url;
SET allow_unstable_functions_in_keys = 0;

SELECT count() FROM mv_unstable_key;

SYSTEM REFRESH VIEW mv_unstable_key;
-- Throws if the refresh has failed.
SYSTEM WAIT VIEW mv_unstable_key;

SELECT url FROM mv_unstable_key;

DROP TABLE mv_unstable_key;
