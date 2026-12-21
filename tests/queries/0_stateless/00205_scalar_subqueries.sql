SET send_logs_level = 'fatal';

SELECT (SELECT (SELECT (SELECT (SELECT (SELECT count() FROM (SELECT * FROM system.numbers LIMIT 10)))))) = (SELECT 10), ((SELECT 1, 'Hello', [1, 2]).3)[1];
SELECT toUInt64((SELECT 9)) IN (SELECT number FROM system.numbers LIMIT 10);
SELECT (SELECT toDate('2015-01-02')) = toDate('2015-01-02'), 'Hello' = (SELECT 'Hello');
SELECT (SELECT toDate('2015-01-02'), 'Hello');
SELECT (SELECT toDate('2015-01-02'), 'Hello') AS x, x, identity((SELECT 1)), identity((SELECT 1) AS y);
-- SELECT (SELECT uniqState(''));

 SELECT ( SELECT throwIf(1 + dummy) );  -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }

-- Scalar subquery with 0 rows must return Null
SELECT (SELECT 1 WHERE 0);
SELECT (SELECT 1, 2 WHERE 0);
-- But array can't be inside nullable
SELECT (SELECT [1] WHERE 0); -- { serverError INCORRECT_RESULT_OF_SCALAR_SUBQUERY }
-- Works for not-empty casle
SELECT (SELECT 1, 2);
SELECT (SELECT [1]);
-- Several rows
SELECT (SELECT number FROM numbers(2)); -- { serverError INCORRECT_RESULT_OF_SCALAR_SUBQUERY }

-- LowCardinality(T) is wrapped as LowCardinality(Nullable(T)), so an empty result is NULL
CREATE TABLE t_lc (s LowCardinality(String)) ENGINE = MergeTree ORDER BY tuple();
SELECT isNull((SELECT s FROM t_lc)), toTypeName((SELECT s FROM t_lc));
SELECT (SELECT toLowCardinality(toNullable('a')) WHERE 0) AS x, isNull(x), toTypeName(x);
SELECT (SELECT toLowCardinality('a')) AS x, isNull(x), toTypeName(x);
SELECT (SELECT toLowCardinality('a') WHERE 0) AS x, isNull(x), toTypeName(x) SETTINGS enable_scalar_subquery_optimization = 0;
SELECT isNull((SELECT toLowCardinality('a') WHERE 0)) FROM remote('127.0.0.{1,2}', system.one);
-- The analyze-only type of a view column must be the type of the executed empty result
CREATE VIEW v_lc AS SELECT (SELECT s FROM t_lc) AS x;
SELECT x, isNull(x), toTypeName(x) FROM v_lc;
SELECT (SELECT [toLowCardinality('a')] WHERE 0); -- { serverError INCORRECT_RESULT_OF_SCALAR_SUBQUERY }
-- Variant and Dynamic hold NULL themselves, so an empty result is NULL of the same type
SELECT (SELECT 1::Variant(UInt8, String) WHERE 0) AS x, isNull(x), toTypeName(x);
SELECT (SELECT 1::Dynamic WHERE 0) AS x, isNull(x), toTypeName(x);
SELECT toTypeName((SELECT 1::Variant(UInt8, String)));
DROP VIEW v_lc;
DROP TABLE t_lc;
