-- An alias of an intermediate query whose expression is being resolved must not hide an alias of the same name
-- of an enclosing query from `analyzer_alias_hides_table_name`: the regular lookup skips only the alias in resolve process.

SET enable_analyzer = 1;
SET analyzer_alias_hides_table_name = 1;

DROP TABLE IF EXISTS t;
CREATE TABLE t (val UInt64) ENGINE = Memory;
INSERT INTO t VALUES (10), (20), (30);

-- `t.val` reads the outer `WITH ... AS t`, so the predicate is `c.val > 10`.
WITH CAST(tuple(10), 'Tuple(val UInt64)') AS t
SELECT (SELECT (SELECT count() FROM t AS c WHERE c.val > t.val) AS t);

WITH CAST(tuple(10), 'Tuple(val UInt64)') AS t
SELECT (SELECT (SELECT count() FROM t AS c WHERE c.val > t.val) AS z);

-- The same for the qualifier of a matcher.
WITH CAST(tuple(100), 'Tuple(val UInt64)') AS t
SELECT (SELECT (SELECT t.* FROM t AS c ORDER BY c.val LIMIT 1) AS t)
SETTINGS analyzer_compatibility_prefer_alias_over_subcolumn = 1;

WITH CAST(tuple(100), 'Tuple(val UInt64)') AS t
SELECT (SELECT (SELECT t.* FROM t AS c ORDER BY c.val LIMIT 1) AS z)
SETTINGS analyzer_compatibility_prefer_alias_over_subcolumn = 1;

DROP TABLE t;
