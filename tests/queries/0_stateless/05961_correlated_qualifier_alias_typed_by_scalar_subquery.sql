-- Under `analyzer_alias_hides_table_name`, an expression alias of an enclosing query hides the name of an aliased
-- table expression when it provides the identifier. Its type is inferred without executing scalar subqueries, so an
-- alias whose type depends on the value of a scalar subquery cannot be resolved there. That is not a proof that the
-- alias provides nothing: it still hides the name, and the qualifier refers to the outer alias.

SET enable_analyzer = 1;
SET analyzer_alias_hides_table_name = 1;

DROP TABLE IF EXISTS t;
CREATE TABLE t (val UInt64) ENGINE = Memory;
INSERT INTO t VALUES (10), (20), (30);

SELECT 'qualified column';
WITH CAST(tuple(10), assumeNotNull((SELECT 'Tuple(val UInt64)'))) AS t
SELECT (SELECT count() FROM t AS c WHERE c.val > t.val);
-- The same query with the alias renamed.
WITH CAST(tuple(10), assumeNotNull((SELECT 'Tuple(val UInt64)'))) AS x
SELECT (SELECT count() FROM t AS c WHERE c.val > x.val);

SELECT 'matcher qualifier';
WITH CAST(tuple(100), assumeNotNull((SELECT 'Tuple(val UInt64)'))) AS t
SELECT (SELECT t.* FROM t AS c ORDER BY val LIMIT 1)
SETTINGS analyzer_compatibility_prefer_alias_over_subcolumn = 1;
WITH CAST(tuple(100), assumeNotNull((SELECT 'Tuple(val UInt64)'))) AS x
SELECT (SELECT x.* FROM t AS c ORDER BY val LIMIT 1)
SETTINGS analyzer_compatibility_prefer_alias_over_subcolumn = 1;

DROP TABLE t;
