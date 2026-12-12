-- Under `analyzer_alias_hides_table_name`, an expression alias of an enclosing query hides the name of an aliased
-- table expression only when it provides the rest of the identifier. When the type of the alias depends on the value
-- of a scalar subquery, the subquery is executed to learn the type: a scalar alias does not provide `val`, so the
-- qualifier keeps addressing the aliased table expression, as with the setting disabled.

SET enable_analyzer = 1;
SET analyzer_alias_hides_table_name = 1;

DROP TABLE IF EXISTS t;
CREATE TABLE t (val UInt64) ENGINE = Memory;
INSERT INTO t VALUES (10), (20), (30);

SELECT 'qualified column';
WITH CAST(10, assumeNotNull((SELECT 'UInt64'))) AS t
SELECT (SELECT count() FROM t AS c WHERE t.val > 15);
WITH CAST(10, assumeNotNull((SELECT 'UInt64'))) AS t
SELECT (SELECT count() FROM t AS c WHERE t.val > 15) SETTINGS analyzer_alias_hides_table_name = 0;

SELECT 'matcher qualifier';
WITH CAST(10, assumeNotNull((SELECT 'UInt64'))) AS t
SELECT (SELECT t.* FROM t AS c ORDER BY val LIMIT 1);

SELECT 'an alias that fails to resolve with the value of the subquery';
WITH CAST(10, assumeNotNull((SELECT 'UInt64'))) + unknown_identifier AS t
SELECT (SELECT count() FROM t AS c WHERE t.val > 15);
WITH CAST(10, assumeNotNull((SELECT throwIf(1)::String))) AS t
SELECT (SELECT count() FROM t AS c WHERE t.val > 15);

SELECT 'a tuple alias still hides the name';
WITH CAST(tuple(10), assumeNotNull((SELECT 'Tuple(val UInt64)'))) AS t
SELECT (SELECT count() FROM t AS c WHERE c.val > t.val);

DROP TABLE t;
