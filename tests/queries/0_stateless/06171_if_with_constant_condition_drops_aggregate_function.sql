-- `if` with a constant condition is replaced by the argument that the condition chooses also when the other argument
-- has an aggregate function, if the chosen argument has aggregate functions as well: the query still calculates
-- aggregate functions, but only the ones that it needs.

SET enable_analyzer = 1;

DROP TABLE IF EXISTS t_if_aggregate;
CREATE TABLE t_if_aggregate (k UInt32, x UInt16, y UInt16, a Array(UInt8)) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_if_aggregate SELECT number, number % 10, number % 7, [1, 2] FROM numbers(1000);

SELECT 'Only the chosen aggregate function is calculated';
SELECT if(toTypeName(x) = 'UInt16', sum(x), sum(y)), if(toTypeName(x) = 'String', sum(x), sum(y)) FROM t_if_aggregate;
SELECT countIf(explain LIKE '%function_name: if,%') AS functions_if, countIf(explain LIKE '%function_type: aggregate%') AS aggregate_functions
FROM (EXPLAIN QUERY TREE SELECT if(toTypeName(x) = 'UInt16', sum(x), sum(y)) FROM t_if_aggregate);

SELECT 'The aggregate function is chosen by the type of a column';
SELECT if(toTypeName(x) IN ('UInt8', 'UInt16'), toFloat64(sum(x)), sum(toFloat64(x))) AS s, toTypeName(s) FROM t_if_aggregate;
SELECT countIf(explain LIKE '%function_name: toFloat64,%') AS conversions, countIf(explain LIKE '%function_type: aggregate%') AS aggregate_functions
FROM (EXPLAIN QUERY TREE SELECT if(toTypeName(x) IN ('UInt8', 'UInt16'), toFloat64(sum(x)), sum(toFloat64(x))) FROM t_if_aggregate);

SELECT 'With keys, in HAVING and in ORDER BY';
SELECT x, if(1, sum(y), max(y)) FROM t_if_aggregate GROUP BY x ORDER BY x LIMIT 2;
SELECT x FROM t_if_aggregate GROUP BY x HAVING if(0, max(y), sum(y)) > 300 ORDER BY if(1, sum(k), min(k)) DESC LIMIT 2;
SELECT countIf(explain LIKE '%function_type: aggregate%') AS aggregate_functions
FROM (EXPLAIN QUERY TREE SELECT x FROM t_if_aggregate GROUP BY x HAVING if(0, max(y), sum(y)) > 300 ORDER BY if(1, sum(k), min(k)) DESC LIMIT 2);

SELECT 'On several shards';
SELECT if(1, sum(x), max(x)) FROM remote('127.0.0.{1,2}', currentDatabase(), t_if_aggregate);

-- The column `z` of the subquery is used only by the argument that is dropped. The subquery makes a set,
-- and the initiator and the shards must name the set the same way.
SELECT 'A column of a subquery that only the dropped argument used';
SELECT k % 2 AS g, countIf(k IN (SELECT if(1, toUInt64(sum(x)), sum(toUInt64(z))) FROM (SELECT x, x + 1 AS z FROM t_if_aggregate WHERE k < 3))) AS c
FROM remote('127.0.0.{1,2}', currentDatabase(), t_if_aggregate) GROUP BY g ORDER BY g;

SELECT 'The aggregate function remains if the chosen argument has no aggregate function: the query has one row';
SELECT if(1, 5, sum(x)), if(1, toUInt64(5), sum(x)) FROM t_if_aggregate;
SELECT if(1, count() OVER (), sum(x)) FROM t_if_aggregate;
SELECT if(1, (SELECT sum(number) FROM numbers(10)), sum(x)) FROM t_if_aggregate;
SELECT countIf(explain LIKE '%function_name: if,%') AS functions_if
FROM (EXPLAIN QUERY TREE SELECT if(1, x, sum(y)) FROM t_if_aggregate GROUP BY x);

SELECT 'arrayJoin remains';
SELECT count(), sum(c) FROM (SELECT if(1, x, arrayJoin(a)) AS c FROM t_if_aggregate);
SELECT if(1, sum(x), sum(arrayJoin(a))) FROM t_if_aggregate;

DROP TABLE t_if_aggregate;
