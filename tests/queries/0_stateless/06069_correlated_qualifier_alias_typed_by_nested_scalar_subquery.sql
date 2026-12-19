-- With `analyzer_alias_hides_table_name`, the type of an outer expression alias is first inferred without executing
-- scalar subqueries. A scalar subquery that contains another one has no type in that mode: the inference must fall
-- back to executing them instead of analyzing a query tree with a placeholder for the nested subquery.

SET enable_analyzer = 1;
SET analyzer_alias_hides_table_name = 1;

DROP TABLE IF EXISTS t;
CREATE TABLE t (val UInt64) ENGINE = Memory;
INSERT INTO t VALUES (10), (20), (30);

-- `x.val` reads the outer alias `x` = (1).
WITH CAST(tuple((SELECT (SELECT 1))), 'Tuple(val UInt64)') AS x
SELECT (SELECT count() FROM t AS c WHERE x.val < c.val);

WITH CAST(tuple(exists((SELECT (SELECT 1 FROM t LIMIT 1)))), 'Tuple(val UInt64)') AS x
SELECT (SELECT count() FROM t AS c WHERE x.val < c.val);

WITH CAST(tuple((SELECT (SELECT max(val) FROM t) - 5)), 'Tuple(val UInt64)') AS x
SELECT (SELECT count() FROM t AS c WHERE x.val < c.val);

-- A nested scalar subquery that returns more than one row is an error of the query that uses the alias.
WITH CAST(tuple(exists((SELECT (SELECT 1 FROM t)))), 'Tuple(val UInt64)') AS x
SELECT (SELECT count() FROM t AS c WHERE x.val < c.val); -- { serverError INCORRECT_RESULT_OF_SCALAR_SUBQUERY }

-- The same with the qualifier of a matcher.
WITH CAST(tuple((SELECT (SELECT 7))), 'Tuple(val UInt64)') AS x
SELECT (SELECT x.* FROM t AS c ORDER BY val LIMIT 1)
SETTINGS analyzer_compatibility_prefer_alias_over_subcolumn = 1;

DROP TABLE t;
