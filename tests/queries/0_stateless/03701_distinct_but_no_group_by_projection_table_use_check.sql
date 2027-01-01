-- Tags: no-replicated-database, no-parallel-replicas
-- no-replicated-database: EXPLAIN output differs for replicated database.
-- no-parallel-replicas: EXPLAIN output differs for parallel replicas.
SET explain_query_plan_default = 'legacy';

SET optimize_use_projections = 1;

SELECT 'Simple:';

DROP TABLE IF EXISTS tab;

CREATE TABLE tab (
  n UInt32, x UInt32, y UInt32, z UInt32,
  projection p (
    SELECT count()
    GROUP BY x, z
  )
) ENGINE = MergeTree
order by tuple();

INSERT INTO tab
SELECT number, number % 3, number % 5, number % 7
FROM numbers_mt(30);

SELECT 'Projection cols used:';
SELECT DISTINCT x, z FROM tab ORDER BY ALL;

EXPLAIN SELECT DISTINCT x, z FROM tab;

SELECT 'Some of projection cols used:';
SELECT DISTINCT z FROM tab ORDER BY ALL;

EXPLAIN SELECT DISTINCT z FROM tab;

SELECT 'Not all cols in projection:';
SELECT DISTINCT x, y FROM tab ORDER BY ALL;

EXPLAIN SELECT DISTINCT x, y FROM tab;

SELECT 'Filter present:';
SELECT DISTINCT x, z FROM tab WHERE x IN (1, 2) AND z < 5 ORDER BY ALL;

EXPLAIN SELECT DISTINCT x, z FROM tab WHERE x IN (1, 2) AND z < 5;

SELECT 'Expression in select:';

DROP TABLE IF EXISTS tab;

CREATE TABLE tab (
  n UInt32, x UInt32, y UInt32,
  projection p (
    SELECT count()
    GROUP BY x / 2, y % 10
  )
) ENGINE = MergeTree
order by tuple();

INSERT INTO tab
SELECT number, number % 3, number % 5
FROM numbers_mt(30);

SELECT 'Projection cols used:';
SELECT DISTINCT x / 2, y % 10 FROM tab ORDER BY ALL;

EXPLAIN SELECT DISTINCT x / 2, y % 10 FROM tab;

SELECT 'Some of projection cols used:';
SELECT DISTINCT x / 2 FROM tab ORDER BY ALL;

EXPLAIN SELECT DISTINCT x / 2 FROM tab;

SELECT 'Not all cols in projection:';
SELECT DISTINCT x / 2, y FROM tab ORDER BY ALL;

EXPLAIN SELECT DISTINCT x / 2, y FROM tab;
