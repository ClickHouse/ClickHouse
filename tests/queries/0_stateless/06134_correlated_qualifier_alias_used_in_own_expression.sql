-- With `analyzer_alias_hides_table_name`, the type of an outer expression alias is probed by resolving the alias.
-- An identifier inside the expression of the alias itself must see the alias as being resolved: otherwise each probe
-- resolved it once more and started another probe, and the query never finished.

SET enable_analyzer = 1;
SET analyzer_alias_hides_table_name = 1;

DROP TABLE IF EXISTS t;
CREATE TABLE t (val UInt64) ENGINE = Memory;
INSERT INTO t VALUES (10), (20), (30);

WITH CAST(tuple((SELECT x.val)), 'Tuple(val UInt64)') AS x
SELECT (SELECT count() FROM t AS c WHERE x.val < c.val)
SETTINGS analyzer_compatibility_prefer_alias_over_subcolumn = 1; -- { serverError UNKNOWN_IDENTIFIER }

WITH CAST(tuple((SELECT x.val)), 'Tuple(val UInt64)') AS x
SELECT (SELECT count() FROM t AS c WHERE x.val < c.val)
SETTINGS analyzer_compatibility_prefer_alias_over_subcolumn = 0; -- { serverError UNKNOWN_IDENTIFIER }

WITH CAST(tuple((SELECT (SELECT 1 GROUP BY x.val < c.val, a, 1) WINDOW w AS ())), 'Tuple(val UInt64)') AS x
SELECT DISTINCT (SELECT count() FROM t AS c WHERE x.val < c.val)
SETTINGS analyzer_compatibility_prefer_alias_over_subcolumn = 1, execute_exists_as_scalar_subquery = 1; -- { serverError UNKNOWN_IDENTIFIER }

-- An alias that does not refer to itself still provides the qualifier.
WITH CAST(tuple(15), 'Tuple(val UInt64)') AS x
SELECT (SELECT count() FROM t AS c WHERE x.val < c.val)
SETTINGS analyzer_compatibility_prefer_alias_over_subcolumn = 1;

-- The sample value of `EXISTS` in the type-only probe must not decide the type of the alias.
WITH CAST(tuple(100), if(EXISTS(SELECT 1 WHERE 0), 'Tuple(other UInt64)', 'Tuple(val UInt64)')) AS t
SELECT (SELECT sum(t.val) FROM t AS a)
SETTINGS execute_exists_as_scalar_subquery = 1;

DROP TABLE t;
