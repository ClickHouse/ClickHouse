-- ORDER BY in a subquery must be kept if a stateful function above it depends on the order, whatever steps are in between.
-- https://github.com/ClickHouse/ClickHouse/issues/146129
-- https://github.com/ClickHouse/ClickHouse/issues/146298

SET max_threads = 1;
SET join_algorithm = 'hash', query_plan_join_swap_table = 'false', query_plan_optimize_join_order_randomize = 0;

DROP TABLE IF EXISTS t1;
DROP TABLE IF EXISTS t2;
CREATE TABLE t1 (a Int32) ENGINE = Memory;
CREATE TABLE t2 (a Int32) ENGINE = Memory;
INSERT INTO t1 VALUES (2), (1);
INSERT INTO t2 VALUES (4), (3);

SELECT '-- UNION ALL';

SELECT a, r
FROM (SELECT a, rowNumberInBlock() AS r FROM (SELECT a FROM t1 ORDER BY a UNION ALL SELECT a FROM t2 ORDER BY a))
ORDER BY a
SETTINGS query_plan_remove_redundant_sorting = 1;

SELECT a, r
FROM (SELECT a, rowNumberInBlock() AS r FROM (SELECT a FROM t1 ORDER BY a UNION ALL SELECT a FROM t2 ORDER BY a))
ORDER BY a
SETTINGS query_plan_remove_redundant_sorting = 0;

SELECT '-- DISTINCT';

SELECT x, rn
FROM (SELECT x, rowNumberInAllBlocks() AS rn FROM (SELECT DISTINCT x FROM (SELECT number AS x FROM numbers(5) ORDER BY x DESC)))
WHERE rn < 3
ORDER BY x
SETTINGS query_plan_remove_redundant_sorting = 1;

SELECT x, rn
FROM (SELECT x, rowNumberInAllBlocks() AS rn FROM (SELECT DISTINCT x FROM (SELECT number AS x FROM numbers(5) ORDER BY x DESC)))
WHERE rn < 3
ORDER BY x
SETTINGS query_plan_remove_redundant_sorting = 0;

SELECT '-- ARRAY JOIN';

SELECT x, y, rn
FROM (SELECT x, y, rowNumberInAllBlocks() AS rn FROM (SELECT number AS x, [10, 20] AS arr FROM numbers(3) ORDER BY x DESC) ARRAY JOIN arr AS y)
WHERE rn < 3
ORDER BY x, y
SETTINGS query_plan_remove_redundant_sorting = 1;

SELECT x, y, rn
FROM (SELECT x, y, rowNumberInAllBlocks() AS rn FROM (SELECT number AS x, [10, 20] AS arr FROM numbers(3) ORDER BY x DESC) ARRAY JOIN arr AS y)
WHERE rn < 3
ORDER BY x, y
SETTINGS query_plan_remove_redundant_sorting = 0;

SELECT '-- JOIN';

SELECT x, rn
FROM (SELECT x, rowNumberInAllBlocks() AS rn FROM (SELECT number AS x FROM numbers(5) ORDER BY x DESC) AS a INNER JOIN (SELECT number AS x FROM numbers(5)) AS b USING (x))
WHERE rn < 3
ORDER BY x
SETTINGS query_plan_remove_redundant_sorting = 1;

SELECT x, rn
FROM (SELECT x, rowNumberInAllBlocks() AS rn FROM (SELECT number AS x FROM numbers(5) ORDER BY x DESC) AS a INNER JOIN (SELECT number AS x FROM numbers(5)) AS b USING (x))
WHERE rn < 3
ORDER BY x
SETTINGS query_plan_remove_redundant_sorting = 0;

SELECT '-- JOIN ON';

SELECT x
FROM (SELECT a.x AS x FROM (SELECT number AS x FROM numbers(5) ORDER BY x DESC) AS a INNER JOIN (SELECT number AS x FROM numbers(5)) AS b ON a.x = b.x AND rowNumberInAllBlocks() < 2)
ORDER BY x
SETTINGS query_plan_remove_redundant_sorting = 1;

SELECT x
FROM (SELECT a.x AS x FROM (SELECT number AS x FROM numbers(5) ORDER BY x DESC) AS a INNER JOIN (SELECT number AS x FROM numbers(5)) AS b ON a.x = b.x AND rowNumberInAllBlocks() < 2)
ORDER BY x
SETTINGS query_plan_remove_redundant_sorting = 0;

DROP TABLE t1;
DROP TABLE t2;
