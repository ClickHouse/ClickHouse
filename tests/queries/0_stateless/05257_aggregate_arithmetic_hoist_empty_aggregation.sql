-- Without GROUP BY, an aggregation returns a row over no rows, and so does the grand total of WITH TOTALS. The setting
-- optimize_arithmetic_operations_in_aggregate_functions must not change it, so every query runs with the setting on and off.

SET empty_result_for_aggregation_by_empty_set = 0, empty_result_for_aggregation_by_constant_keys_on_empty_set = 1;
-- With 1, `min` becomes `minOrNull`, which the optimization does not rewrite.
SET aggregate_functions_null_for_empty = 0;
-- With 1, the key of the totals row is NULL.
SET group_by_use_nulls = 0;
SET allow_suspicious_low_cardinality_types = 1;

DROP TABLE IF EXISTS t_empty;
CREATE TABLE t_empty (k UInt8, k2 UInt8, i32 Int32, lc LowCardinality(UInt32), f64 Float64, n Nullable(Float64)) ENGINE = Memory;
DROP DICTIONARY IF EXISTS d_empty;
CREATE DICTIONARY d_empty (id UInt64, name String) PRIMARY KEY id SOURCE(NULL()) LAYOUT(FLAT()) LIFETIME(0);

SELECT 'integer plus and minus', min(i32 + 1), max(i32 - 1), min(1 - i32), max(1 + lc) FROM t_empty SETTINGS optimize_arithmetic_operations_in_aggregate_functions = 1;
SELECT 'integer plus and minus', min(i32 + 1), max(i32 - 1), min(1 - i32), max(1 + lc) FROM t_empty SETTINGS optimize_arithmetic_operations_in_aggregate_functions = 0;
SELECT 'zero constant', min(i32 + 0), max(i32 - 0), min(0 - i32), max(0 + lc), min((i32 + 1) + 0), min(-0. - f64) FROM t_empty SETTINGS optimize_arithmetic_operations_in_aggregate_functions = 1;
SELECT 'zero constant', min(i32 + 0), max(i32 - 0), min(0 - i32), max(0 + lc), min((i32 + 1) + 0), min(-0. - f64) FROM t_empty SETTINGS optimize_arithmetic_operations_in_aggregate_functions = 0;
SELECT 'float plus and minus', min(f64 + 1), max(f64 - 1.5), min(1 - f64), avg(f64 + 1) FROM t_empty SETTINGS optimize_arithmetic_operations_in_aggregate_functions = 1;
SELECT 'float plus and minus', min(f64 + 1), max(f64 - 1.5), min(1 - f64), avg(f64 + 1) FROM t_empty SETTINGS optimize_arithmetic_operations_in_aggregate_functions = 0;
SELECT 'negative zero', min(f64 * -3), max(-1.5 * f64), sum(f64 * -3), min(f64 / -3), min(i32 / -3), avg(f64 * -3) FROM t_empty SETTINGS optimize_arithmetic_operations_in_aggregate_functions = 1;
SELECT 'negative zero', min(f64 * -3), max(-1.5 * f64), sum(f64 * -3), min(f64 / -3), min(i32 / -3), avg(f64 * -3) FROM t_empty SETTINGS optimize_arithmetic_operations_in_aggregate_functions = 0;
SELECT 'chain', min(-1 + ((f64 + -3) + -5)), max(-1 * ((f64 * -3) * -5)), min(2 * (f64 + 1)) FROM t_empty SETTINGS optimize_arithmetic_operations_in_aggregate_functions = 1;
SELECT 'chain', min(-1 + ((f64 + -3) + -5)), max(-1 * ((f64 * -3) * -5)), min(2 * (f64 + 1)) FROM t_empty SETTINGS optimize_arithmetic_operations_in_aggregate_functions = 0;
SELECT 'nullable constant', min(i32 + toNullable(1)), sum(f64 * toNullable(3)), avg(f64 + toNullable(1)) FROM t_empty SETTINGS optimize_arithmetic_operations_in_aggregate_functions = 1;
SELECT 'nullable constant', min(i32 + toNullable(1)), sum(f64 * toNullable(3)), avg(f64 + toNullable(1)) FROM t_empty SETTINGS optimize_arithmetic_operations_in_aggregate_functions = 0;
SELECT 'nullable argument', min(n + 1), sum(n * -3), avg(n + 1) FROM t_empty SETTINGS optimize_arithmetic_operations_in_aggregate_functions = 1;
SELECT 'nullable argument', min(n + 1), sum(n * -3), avg(n + 1) FROM t_empty SETTINGS optimize_arithmetic_operations_in_aggregate_functions = 0;
SELECT 'sum and count', sum(f64 + 1), sum(-1.5 - f64), sum(-3 - f64), sum(f64 + inf), sum(nan - f64) FROM t_empty SETTINGS optimize_arithmetic_operations_in_aggregate_functions = 1;
SELECT 'sum and count', sum(f64 + 1), sum(-1.5 - f64), sum(-3 - f64), sum(f64 + inf), sum(nan - f64) FROM t_empty SETTINGS optimize_arithmetic_operations_in_aggregate_functions = 0;
SELECT 'filter', min(toInt32(number) + 1) FROM numbers(10) WHERE number > 100 SETTINGS optimize_arithmetic_operations_in_aggregate_functions = 1;
SELECT 'filter', min(toInt32(number) + 1) FROM numbers(10) WHERE number > 100 SETTINGS optimize_arithmetic_operations_in_aggregate_functions = 0;
SELECT 'having', min(i32 + 1) AS m FROM t_empty HAVING m > 0 SETTINGS optimize_arithmetic_operations_in_aggregate_functions = 1;
SELECT 'having', min(i32 + 1) AS m FROM t_empty HAVING m > 0 SETTINGS optimize_arithmetic_operations_in_aggregate_functions = 0;
SELECT 'subqueries', min(m + 1), 1 IN (SELECT min(i32 + 1) FROM t_empty) FROM (SELECT min(f64 + 1) AS m FROM t_empty GROUP BY k) SETTINGS optimize_arithmetic_operations_in_aggregate_functions = 1;
SELECT 'subqueries', min(m + 1), 1 IN (SELECT min(i32 + 1) FROM t_empty) FROM (SELECT min(f64 + 1) AS m FROM t_empty GROUP BY k) SETTINGS optimize_arithmetic_operations_in_aggregate_functions = 0;
SELECT 'subquery in the argument', min(toInt32(i32 IN (SELECT min(i32 + 1) FROM t_empty)) + 1) FROM (SELECT 0::Int32 AS i32) SETTINGS optimize_arithmetic_operations_in_aggregate_functions = 1;
SELECT 'subquery in the argument', min(toInt32(i32 IN (SELECT min(i32 + 1) FROM t_empty)) + 1) FROM (SELECT 0::Int32 AS i32) SETTINGS optimize_arithmetic_operations_in_aggregate_functions = 0;
SELECT 'totals', min(i32 + 1) FROM t_empty WITH TOTALS SETTINGS optimize_arithmetic_operations_in_aggregate_functions = 1;
SELECT 'totals', min(i32 + 1) FROM t_empty WITH TOTALS SETTINGS optimize_arithmetic_operations_in_aggregate_functions = 0;
SELECT 'totals next to groups', min(i32 + 1), max(f64 * -3) FROM t_empty GROUP BY k WITH TOTALS SETTINGS optimize_arithmetic_operations_in_aggregate_functions = 1;
SELECT 'totals next to groups', min(i32 + 1), max(f64 * -3) FROM t_empty GROUP BY k WITH TOTALS SETTINGS optimize_arithmetic_operations_in_aggregate_functions = 0;
SELECT 'totals next to groups', min(i32 + 1) FROM t_empty GROUP BY k WITH TOTALS SETTINGS optimize_arithmetic_operations_in_aggregate_functions = 1, empty_result_for_aggregation_by_empty_set = 1;
SELECT 'totals next to groups', min(i32 + 1) FROM t_empty GROUP BY k WITH TOTALS SETTINGS optimize_arithmetic_operations_in_aggregate_functions = 0, empty_result_for_aggregation_by_empty_set = 1;
SELECT 'constant key', min(i32 + 1) FROM t_empty GROUP BY 'x' SETTINGS optimize_arithmetic_operations_in_aggregate_functions = 1, empty_result_for_aggregation_by_constant_keys_on_empty_set = 0;
SELECT 'constant key', min(i32 + 1) FROM t_empty GROUP BY 'x' SETTINGS optimize_arithmetic_operations_in_aggregate_functions = 0, empty_result_for_aggregation_by_constant_keys_on_empty_set = 0;
-- The optimizer replaces the first key with 0, and the planner removes it.
SELECT 'key replaced with a constant', min(i32 + 1) FROM t_empty GROUP BY k = 1 AND k = 2 SETTINGS optimize_arithmetic_operations_in_aggregate_functions = 1, empty_result_for_aggregation_by_constant_keys_on_empty_set = 0;
SELECT 'key replaced with a constant', min(i32 + 1) FROM t_empty GROUP BY k = 1 AND k = 2 SETTINGS optimize_arithmetic_operations_in_aggregate_functions = 0, empty_result_for_aggregation_by_constant_keys_on_empty_set = 0;
SELECT 'key replaced with a constant', min(i32 + 1) FROM t_empty GROUP BY GROUPING SETS ((dictGet('d_empty', 'name', k) = 'a'), (k)) SETTINGS optimize_arithmetic_operations_in_aggregate_functions = 1, optimize_inverse_dictionary_lookup = 1;
SELECT 'key replaced with a constant', min(i32 + 1) FROM t_empty GROUP BY GROUPING SETS ((dictGet('d_empty', 'name', k) = 'a'), (k)) SETTINGS optimize_arithmetic_operations_in_aggregate_functions = 0, optimize_inverse_dictionary_lookup = 1;
SELECT 'empty grouping set', min(i32 + 1) FROM t_empty GROUP BY GROUPING SETS (()) SETTINGS optimize_arithmetic_operations_in_aggregate_functions = 1;
SELECT 'empty grouping set', min(i32 + 1) FROM t_empty GROUP BY GROUPING SETS (()) SETTINGS optimize_arithmetic_operations_in_aggregate_functions = 0;
SELECT 'empty grouping set next to groups', min(i32 + 1) FROM t_empty GROUP BY GROUPING SETS ((k), ()) SETTINGS optimize_arithmetic_operations_in_aggregate_functions = 1;
SELECT 'empty grouping set next to groups', min(i32 + 1) FROM t_empty GROUP BY GROUPING SETS ((k), ()) SETTINGS optimize_arithmetic_operations_in_aggregate_functions = 0;

SELECT 'not empty';
INSERT INTO t_empty VALUES (0, 0, -5, 5, -5, -5), (1, 0, 3, 3, 3, NULL), (0, 1, 7, 7, 7, 7);

SELECT 'values', min(i32 + 1), max(1 - i32), max(1 + lc), min(f64 * -3), max(-1 * ((f64 * -3) * -5)), sum(-3 - f64), avg(n + 1) FROM t_empty SETTINGS optimize_arithmetic_operations_in_aggregate_functions = 1;
SELECT 'values', min(i32 + 1), max(1 - i32), max(1 + lc), min(f64 * -3), max(-1 * ((f64 * -3) * -5)), sum(-3 - f64), avg(n + 1) FROM t_empty SETTINGS optimize_arithmetic_operations_in_aggregate_functions = 0;
SELECT 'nullable constant', min(i32 + toNullable(1)), sum(f64 * toNullable(3)) FROM t_empty SETTINGS optimize_arithmetic_operations_in_aggregate_functions = 1;
SELECT 'nullable constant', min(i32 + toNullable(1)), sum(f64 * toNullable(3)) FROM t_empty SETTINGS optimize_arithmetic_operations_in_aggregate_functions = 0;
SELECT 'totals next to groups', k, min(i32 + 1), max(f64 * -3) FROM t_empty GROUP BY k WITH TOTALS ORDER BY k SETTINGS optimize_arithmetic_operations_in_aggregate_functions = 1;
SELECT 'totals next to groups', k, min(i32 + 1), max(f64 * -3) FROM t_empty GROUP BY k WITH TOTALS ORDER BY k SETTINGS optimize_arithmetic_operations_in_aggregate_functions = 0;
SELECT 'empty grouping set next to groups', min(i32 + 1) AS m FROM t_empty GROUP BY GROUPING SETS ((k), ()) ORDER BY m SETTINGS optimize_arithmetic_operations_in_aggregate_functions = 1;
SELECT 'empty grouping set next to groups', min(i32 + 1) AS m FROM t_empty GROUP BY GROUPING SETS ((k), ()) ORDER BY m SETTINGS optimize_arithmetic_operations_in_aggregate_functions = 0;

SELECT 'plans';
SET optimize_arithmetic_operations_in_aggregate_functions = 1;
-- The result over no rows does not change.
SELECT 'moved', extract(explain, 'Aggregates: .*') FROM (EXPLAIN actions = 1 SELECT min(i32 * 3) FROM t_empty) WHERE explain LIKE '%Aggregates: %';
SELECT 'moved', extract(explain, 'Aggregates: .*') FROM (EXPLAIN actions = 1 SELECT min(i32 + 0), max(i32 - 0), min(0 - i32) FROM t_empty) WHERE explain LIKE '%Aggregates: %';
SELECT 'moved', extract(explain, 'Aggregates: .*') FROM (EXPLAIN actions = 1 SELECT min(i32 + 0) FROM t_empty GROUP BY k WITH TOTALS) WHERE explain LIKE '%Aggregates: %';
SELECT 'moved', extract(explain, 'Aggregates: .*') FROM (EXPLAIN actions = 1 SELECT avg(f64 + 1) FROM t_empty) WHERE explain LIKE '%Aggregates: %';
SELECT 'moved', extract(explain, 'Aggregates: .*') FROM (EXPLAIN actions = 1 SELECT min(n + 1) FROM t_empty) WHERE explain LIKE '%Aggregates: %';
-- No state without rows returns a row.
SELECT 'moved', extract(explain, 'Aggregates: .*') FROM (EXPLAIN actions = 1 SELECT min(i32 + 1) FROM t_empty GROUP BY k) WHERE explain LIKE '%Aggregates: %';
SELECT 'moved', extract(explain, 'Aggregates: .*') FROM (EXPLAIN actions = 1 SELECT min(i32 + 1) FROM t_empty GROUP BY ROLLUP('x')) WHERE explain LIKE '%Aggregates: %';
SELECT 'moved', extract(explain, 'Aggregates: .*') FROM (EXPLAIN actions = 1 SELECT min(i32 + 1) FROM t_empty GROUP BY CUBE(k)) WHERE explain LIKE '%Aggregates: %';
SELECT 'moved', extract(explain, 'Aggregates: .*') FROM (EXPLAIN actions = 1 SELECT min(i32 + 1) FROM t_empty GROUP BY GROUPING SETS ((k), (k2))) WHERE explain LIKE '%Aggregates: %';
SELECT 'moved', extract(explain, 'Aggregates: .*') FROM (EXPLAIN actions = 1 SELECT min(i32 + 1) FROM t_empty GROUP BY 'x') WHERE explain LIKE '%Aggregates: %';
SELECT 'moved', extract(explain, 'Aggregates: .*') FROM (EXPLAIN actions = 1 SELECT min(i32 + 1) FROM t_empty GROUP BY GROUPING SETS ((k), ()) SETTINGS empty_result_for_aggregation_by_empty_set = 1) WHERE explain LIKE '%Aggregates: %';
SELECT 'guarded', extract(explain, 'Aggregates: .*') FROM (EXPLAIN actions = 1 SELECT min(i32 + 1) FROM t_empty) WHERE explain LIKE '%Aggregates: %';
SELECT 'guarded', extract(explain, 'Aggregates: .*') FROM (EXPLAIN actions = 1 SELECT max(f64 * -3) FROM t_empty) WHERE explain LIKE '%Aggregates: %';
SELECT 'guarded', extract(explain, 'Aggregates: .*') FROM (EXPLAIN actions = 1 SELECT min(i32 + toNullable(1)) FROM t_empty) WHERE explain LIKE '%Aggregates: %';
SELECT 'guarded', extract(explain, 'Aggregates: .*') FROM (EXPLAIN actions = 1 SELECT min(i32 + 1) FROM t_empty GROUP BY 'x' SETTINGS empty_result_for_aggregation_by_constant_keys_on_empty_set = 0) WHERE explain LIKE '%Aggregates: %';
SELECT 'guarded', extract(explain, 'Aggregates: .*') FROM (EXPLAIN actions = 1 SELECT min(i32 + 1) FROM t_empty GROUP BY GROUPING SETS (())) WHERE explain LIKE '%Aggregates: %';
SELECT 'guarded once', explain FROM (EXPLAIN actions = 1 SELECT min(-1 + ((f64 + -3) + -5)) FROM t_empty) WHERE explain LIKE 'Output: %';
-- A guard would add `count()` to every group.
SELECT 'not moved', extract(explain, 'Aggregates: .*') FROM (EXPLAIN actions = 1 SELECT min(i32 + 1) FROM t_empty GROUP BY k WITH TOTALS) WHERE explain LIKE '%Aggregates: %';
SELECT 'not moved', extract(explain, 'Aggregates: .*') FROM (EXPLAIN actions = 1 SELECT min(i32 + 1) FROM t_empty GROUP BY GROUPING SETS ((k), ())) WHERE explain LIKE '%Aggregates: %';
SELECT 'not moved', extract(explain, 'Aggregates: .*') FROM (EXPLAIN actions = 1 SELECT min(i32 + 1) FROM t_empty GROUP BY k SETTINGS empty_result_for_aggregation_by_constant_keys_on_empty_set = 0) WHERE explain LIKE '%Aggregates: %';

DROP DICTIONARY d_empty;
DROP TABLE t_empty;
