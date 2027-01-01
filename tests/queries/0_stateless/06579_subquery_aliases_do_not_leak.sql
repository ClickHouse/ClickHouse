-- The aliases of a subquery are visible only inside it, also when the subquery is the whole expression of a clause or of a lambda.

DROP TABLE IF EXISTS t;
CREATE TABLE t (a UInt64) ENGINE = MergeTree ORDER BY a;
INSERT INTO t VALUES (0), (1), (2);

SELECT 'where', a FROM t WHERE (SELECT 1 AS a) ORDER BY a;
SELECT 'prewhere', a FROM t PREWHERE (SELECT 1 AS a) ORDER BY a;
SELECT 'having', a FROM t GROUP BY a HAVING (SELECT 1 AS a) ORDER BY a;
SELECT 'qualify', a, count() OVER () FROM t QUALIFY (SELECT 1 AS a) ORDER BY a;
SELECT 'limit', a FROM t ORDER BY a LIMIT (SELECT 2 AS a);
SELECT 'limit with aggregate function', a FROM t ORDER BY a LIMIT (SELECT count() AS a FROM numbers(2));
SELECT 'offset', a FROM t ORDER BY a LIMIT 2 OFFSET (SELECT 1 AS a);
SELECT 'limit by', a FROM t ORDER BY a LIMIT (SELECT 1 AS a) BY a;
SELECT 'join on', a FROM t AS l INNER JOIN (SELECT 1 AS b) AS r ON (SELECT 1 AS a) ORDER BY a;
SELECT 'array join', a, x FROM t ARRAY JOIN (SELECT [5, 6] AS a) AS x ORDER BY a, x;
WITH 100 AS y SELECT 'lambda', arrayMap(k -> (SELECT y + 1 AS y), [1, 2]);

-- The same name outside of the subquery is not a duplicate.
SELECT 'outer alias', a AS z FROM t ORDER BY z LIMIT (SELECT 2 AS z);
SELECT 'lambda argument', arrayMap(x -> (SELECT 5 AS x), [1, 2]);

SELECT q FROM t WHERE (SELECT 1 AS q); -- { serverError UNKNOWN_IDENTIFIER }

DROP TABLE t;
