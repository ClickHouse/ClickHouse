-- A materialized CTE named identically to a base table it reads inside its own
-- body must bind that self-reference to the base table (recursive CTEs are not
-- supported here), exactly like a non-materialized CTE. When the body is a set
-- operation the name-resolution guard used to check the wrong node, so a later
-- branch self-referenced the still-unmaterialized CTE and produced a read with
-- no `DelayedPortsProcessor` gate (`LOGICAL_ERROR`). STID 2467-2c2d.

SET enable_analyzer = 1;
SET enable_materialized_cte = 1;

DROP TABLE IF EXISTS test1 SYNC;
CREATE TABLE test1 (i Int64, j Int64) ENGINE = Memory;
INSERT INTO test1 SELECT number, number FROM numbers(100);

-- Minimal reproducer: threw `DelayedPortsProcessor gate is missing`.
WITH test1 AS MATERIALIZED ((SELECT i FROM test1) EXCEPT ALL (SELECT i FROM test1))
SELECT 4 AS i WHERE i IN (test1);

WITH test1 AS MATERIALIZED ((SELECT i FROM test1) UNION ALL (SELECT i FROM test1))
SELECT 4 AS i WHERE i IN (test1);

WITH test1 AS MATERIALIZED ((SELECT i FROM test1) INTERSECT (SELECT i FROM test1))
SELECT 4 AS i WHERE i IN (test1);

-- Correctness: both branches must read the base table, so a materialized CTE
-- gives the same result as the non-materialized one (200 = 100 + 100).
SELECT 'union count';
WITH test1 AS MATERIALIZED ((SELECT i FROM test1) UNION ALL (SELECT i FROM test1))
SELECT count() FROM test1
SETTINGS enable_materialized_cte = 1;
WITH test1 AS ((SELECT i FROM test1) UNION ALL (SELECT i FROM test1))
SELECT count() FROM test1
SETTINGS enable_materialized_cte = 0;

-- Two consumers of the same materialized CTE: the second reference reuses the
-- storage created by the first, and that path resolves its own copy of the body.
-- Without the guard there, the body's `FROM test1` bound back to the CTE and
-- recursed until `TOO_DEEP_SUBQUERIES`. A single consumer cannot catch this.
-- The counts below match the non-materialized CTE, so first assert the CTE really
-- is materialized once - otherwise they would also pass if it were inlined.
SELECT 'is materialized';
SELECT count() FROM (
    EXPLAIN
    WITH test1 AS MATERIALIZED ((SELECT i FROM test1) UNION ALL (SELECT i FROM test1))
    SELECT count() FROM test1, test1 AS t2
) WHERE explain ILIKE '%MaterializingCTE (Materializing CTE: test1)%'
SETTINGS enable_materialized_cte = 1;

SELECT 'two consumers';
WITH test1 AS MATERIALIZED ((SELECT i FROM test1) UNION ALL (SELECT i FROM test1))
SELECT count() FROM test1, test1 AS t2
SETTINGS enable_materialized_cte = 1;
WITH test1 AS ((SELECT i FROM test1) UNION ALL (SELECT i FROM test1))
SELECT count() FROM test1, test1 AS t2
SETTINGS enable_materialized_cte = 0;

-- A set operation is not required to reach that path - two consumers suffice.
SELECT 'two consumers, no set operation';
WITH test1 AS MATERIALIZED (SELECT i FROM test1)
SELECT count() FROM test1, test1 AS t2
SETTINGS enable_materialized_cte = 1;
WITH test1 AS (SELECT i FROM test1)
SELECT count() FROM test1, test1 AS t2
SETTINGS enable_materialized_cte = 0;

-- Original fuzzer shape (STID 2467-2c2d): two-column DISTINCT + EXCEPT ALL.
WITH test1 AS MATERIALIZED
(
    (SELECT DISTINCT i + 1, j + 1 FROM test1)
    EXCEPT ALL
    (SELECT DISTINCT i + 1, j + 1 FROM test1)
)
SELECT toInt64(4) AS i, toInt64(5) AS j FROM numbers(3) WHERE (i, j) IN (test1);

DROP TABLE test1;

-- A dead `if`/`multiIf` branch that throws while resolving the CTE body must not
-- hide the CTE from the live branch, which would then read the table `c` instead.
SELECT 'dead branch';
DROP TABLE IF EXISTS c SYNC;
CREATE TABLE c (i UInt64) ENGINE = Memory;
INSERT INTO c VALUES (2);
WITH c AS MATERIALIZED (SELECT x AS i)
SELECT if(1, (WITH 1 AS x SELECT 1 IN c), 1 IN c);
WITH c AS MATERIALIZED (SELECT x AS i)
SELECT multiIf(1, (WITH 1 AS x SELECT 1 IN c), 1 IN c);

-- An inner CTE of the same name reads the outer materialized CTE more than once:
-- the inner CTE keeps its mark, and the outer one reads the table `c` (2).
SELECT 'nested same name';
WITH c AS MATERIALIZED (SELECT 1 AS i)
SELECT (WITH c AS (SELECT (1 IN c, 2 IN c)) SELECT * FROM c);
WITH c AS MATERIALIZED (SELECT 1 AS i)
SELECT (WITH c AS MATERIALIZED (SELECT (1 IN c, 2 IN c) AS t) SELECT * FROM c);
WITH c AS MATERIALIZED (SELECT i + 1 AS i FROM c)
SELECT (WITH c AS (SELECT (2 IN c, 3 IN c)) SELECT * FROM c);

-- The same in `FROM` (https://github.com/ClickHouse/ClickHouse/issues/143702): the body of the outer
-- materialized CTE must read the table `c`, not recurse into itself (`TOO_DEEP_SUBQUERIES`).
SELECT 'nested same name in FROM';
WITH c AS MATERIALIZED (SELECT i + 1 AS i FROM c)
SELECT count()
FROM
(
    WITH c AS (SELECT i FROM c)
    SELECT i FROM c
);
WITH c AS MATERIALIZED (SELECT i + 1 AS i FROM c)
SELECT * FROM (WITH c AS (SELECT i FROM c) SELECT l.i, r.i FROM c AS l, c AS r);
WITH c AS (SELECT i + 1 AS i FROM c)
SELECT * FROM (WITH c AS (SELECT i FROM c) SELECT l.i, r.i FROM c AS l, c AS r)
SETTINGS enable_materialized_cte = 0;
WITH c AS MATERIALIZED (SELECT 1 AS i)
SELECT (WITH c AS (SELECT (SELECT max(i) FROM c) AS a, (SELECT max(i) FROM c) AS b) SELECT (a, b) FROM c);

-- A dead branch that throws while resolving the CTE body in `FROM` must not hide the CTE either.
SELECT 'dead branch in FROM';
WITH c AS MATERIALIZED (SELECT x AS i)
SELECT if(1, (WITH 1 AS x SELECT max(i) FROM c), (SELECT max(i) FROM c));
WITH c AS MATERIALIZED (SELECT x AS i)
SELECT multiIf(1, (WITH 1 AS x SELECT max(i) FROM c), (SELECT max(i) FROM c));
DROP TABLE c;
