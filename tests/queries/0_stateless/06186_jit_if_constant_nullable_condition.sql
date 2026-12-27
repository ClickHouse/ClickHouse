SET compile_expressions = 1, min_count_to_compile_expression = 0;

-- The selected branch of a constant Nullable condition is a constant: it must stay one when the filter is compiled.
SELECT if(CAST(1, 'Nullable(UInt8)'), 0, number / 2) AS r FROM numbers(3) WHERE r >= 0;
SELECT if(CAST(0, 'Nullable(UInt8)'), number / 2, 0) AS r FROM numbers(3) WHERE r >= 0;
SELECT if(CAST(NULL, 'Nullable(UInt8)'), number / 2, 0) AS r FROM numbers(3) WHERE r >= 0;
-- The selected branch is not a constant: computed per row.
SELECT if(CAST(1, 'Nullable(UInt8)'), number / 2, 0) AS r FROM numbers(3) WHERE r >= 0 ORDER BY r;
-- Scalar subqueries fold to Nullable constants.
SELECT if(number = 0 OR (SELECT CAST(0, 'Nullable(UInt64)')) = 0, 0, number / (SELECT CAST(2, 'Nullable(UInt64)'))) AS r FROM numbers(3) WHERE r >= 0;
-- Both branches are the same constant.
SELECT if(number > 1, 5, 5) AS r FROM numbers(3) WHERE r >= 0;
SELECT multiIf(number > 1, 5, 5) AS r FROM numbers(3) WHERE r >= 0;
-- multiIf with a branch selected by constant conditions.
SELECT multiIf(0, number / 3, 1, 5, number / 2) AS r FROM numbers(3) WHERE r >= 0;
SELECT multiIf(CAST(1, 'Nullable(UInt8)'), 0, number = 1, 1, number / 2) AS r FROM numbers(3) WHERE r >= 0;
-- The column is computed by the first filter of a split AND chain and passed through by the second one.
SELECT if(CAST(1, 'Nullable(UInt8)'), 0, number / 2) AS r FROM numbers(3) WHERE r >= 0 AND number < 5
SETTINGS query_plan_merge_filters = 1, short_circuit_function_evaluation_reorder_arguments = 0;
-- A column computed by the second filter from the column of the first one.
WITH if(CAST(1, 'Nullable(UInt8)'), 0, number / 2) AS r SELECT r + 1 AS s FROM numbers(3) WHERE r >= 0 AND s >= 1
SETTINGS query_plan_merge_filters = 1, short_circuit_function_evaluation_reorder_arguments = 0;
WITH if(CAST(1, 'Nullable(UInt8)'), 0, number / 2) AS r SELECT tuple(r, 1) AS s FROM numbers(3) WHERE r >= 0 AND s.2 = 1
SETTINGS query_plan_merge_filters = 1, short_circuit_function_evaluation_reorder_arguments = 0;
-- The column is computed by HAVING, for the rows and for the totals.
SELECT if(CAST(1, 'Nullable(UInt8)'), 0, number / 2) AS r, count() FROM numbers(3) GROUP BY number WITH TOTALS HAVING r >= 0;
SELECT if(number > 1, 5, 5) AS r, count() FROM numbers(3) GROUP BY number WITH TOTALS HAVING r >= 0;

-- A sorting or partition key with an if or multiIf that has a constant branch is not a constant key.
DROP TABLE IF EXISTS t_if_sorting_key;
DROP TABLE IF EXISTS t_if_partition_key;
CREATE TABLE t_if_sorting_key (x UInt64) ENGINE = MergeTree ORDER BY (x, multiIf(0, x + 1, 1, 5, x + 2));
CREATE TABLE t_if_partition_key (x UInt64) ENGINE = MergeTree ORDER BY x PARTITION BY if(CAST(1, 'Nullable(UInt8)'), 5, x);
INSERT INTO t_if_sorting_key SELECT number FROM numbers(3);
INSERT INTO t_if_partition_key SELECT number FROM numbers(3);
DETACH TABLE t_if_sorting_key;
DETACH TABLE t_if_partition_key;
ATTACH TABLE t_if_sorting_key;
ATTACH TABLE t_if_partition_key;
SELECT x FROM t_if_sorting_key ORDER BY x;
SELECT _partition_id, x FROM t_if_partition_key ORDER BY x;
DROP TABLE t_if_sorting_key;
DROP TABLE t_if_partition_key;
