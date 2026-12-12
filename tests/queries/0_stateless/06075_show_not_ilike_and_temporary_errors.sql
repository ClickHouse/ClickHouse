-- `SHOW DATABASES` and `SHOW CLUSTERS` take `[NOT] LIKE | ILIKE '<pattern>'`: `ILIKE` matches
-- case-insensitively and `NOT` inverts the match, so `NOT LIKE '%'` selects nothing because every
-- name matches `%`. Syntax and semantics per docs/reference/statements/show.mdx, which is generated
-- from `ParserShowTablesQuery::getDocumentation`.
-- `INFORMATION_SCHEMA` and `information_schema` both exist in every server, so `ILIKE` on that name
-- returns two rows where `LIKE` returns one.

SELECT 'databases, LIKE INFORMATION_SCHEMA';
SHOW DATABASES LIKE 'INFORMATION_SCHEMA';
SELECT 'databases, ILIKE INFORMATION_SCHEMA';
SHOW DATABASES ILIKE 'INFORMATION_SCHEMA';
SELECT 'databases, NOT LIKE %';
SHOW DATABASES NOT LIKE '%';
SELECT 'databases, NOT ILIKE %';
SHOW DATABASES NOT ILIKE '%';

SELECT 'clusters, ILIKE TEST_SHARD_LOCALHOST';
SHOW CLUSTERS ILIKE 'TEST_SHARD_LOCALHOST';
SELECT 'clusters, NOT LIKE %';
SHOW CLUSTERS NOT LIKE '%';
SELECT 'clusters, NOT ILIKE %';
SHOW CLUSTERS NOT ILIKE '%';

-- A temporary table lives in the session and not in a database, and a dictionary is never
-- temporary, so `SHOW TABLES` rejects both combinations
-- (src/Interpreters/InterpreterShowTablesQuery.cpp, `getRewrittenQuery`).
SHOW TEMPORARY TABLES FROM system; -- { serverError SYNTAX_ERROR }
SHOW TEMPORARY DICTIONARIES; -- { serverError SYNTAX_ERROR }
-- Temporary line to make the flaky check run this test.
