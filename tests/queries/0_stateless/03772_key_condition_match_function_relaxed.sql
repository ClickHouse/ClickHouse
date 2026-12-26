-- Tags: no-replicated-database, no-parallel-replicas
-- no-replicated-database: EXPLAIN output differs for replicated database.
-- no-parallel-replicas: EXPLAIN output differs for parallel replicas.
SET explain_query_plan_default = 'legacy';
SET apply_string_filters_during_scan = 0; -- EXPLAIN output depends on it: it moves the match conditions to PREWHERE

-- A not relaxed key condition enables the exact count optimization, which requires projections.
SET optimize_use_projections = 1;
SET optimize_use_implicit_projections = 1;


DROP TABLE IF EXISTS 03772_table_match;

CREATE TABLE 03772_table_match
ENGINE = MergeTree()
ORDER BY url AS
SELECT 'http://example1.com/' AS url;

-- { echo }
SELECT count(*)
FROM 03772_table_match
WHERE NOT match(url, '^https?://clickhouse[.]com/');

EXPLAIN indexes = 1
SELECT count(*)
FROM 03772_table_match
WHERE NOT match(url, '^https?://clickhouse[.]com/');

SELECT count(*)
FROM 03772_table_match
WHERE NOT match(url, '^abcd');

EXPLAIN indexes = 1
SELECT count(*)
FROM 03772_table_match
WHERE NOT match(url, '^abcd');

SELECT count(*)
FROM 03772_table_match
WHERE match(url, '^abcd');

EXPLAIN indexes = 1
SELECT count(*)
FROM 03772_table_match
WHERE match(url, '^abcd');

SELECT count(*)
FROM 03772_table_match
WHERE match(url, '^https?://clickhouse[.]com/') = false;

EXPLAIN indexes = 1
SELECT count(*)
FROM 03772_table_match
WHERE match(url, '^https?://clickhouse[.]com/') = false;
