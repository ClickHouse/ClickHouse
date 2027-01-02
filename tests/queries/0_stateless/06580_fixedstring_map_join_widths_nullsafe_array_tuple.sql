-- Maps with `FixedString` values of different widths are compared in their common type, with the padding kept,
-- so they are not join keys: the join agrees with the scalar comparison.
DROP TABLE IF EXISTS t_map_l;
DROP TABLE IF EXISTS t_map_r;
CREATE TABLE t_map_l (m Map(String, FixedString(2))) ENGINE = Memory;
CREATE TABLE t_map_r (m Map(String, FixedString(3))) ENGINE = Memory;
INSERT INTO t_map_l SELECT map('k', toFixedString('a', 2));
INSERT INTO t_map_r SELECT map('k', toFixedString('a', 3));
SELECT count() FROM t_map_l CROSS JOIN t_map_r WHERE t_map_l.m = t_map_r.m
SETTINGS cross_to_inner_join_rewrite = 0, query_plan_merge_filter_into_join_condition = 0, optimize_constant_columns_after_filter = 0;
SELECT count() FROM t_map_l CROSS JOIN t_map_r WHERE t_map_l.m = t_map_r.m
SETTINGS cross_to_inner_join_rewrite = 1, query_plan_merge_filter_into_join_condition = 0, optimize_constant_columns_after_filter = 0;
SELECT count() FROM t_map_l JOIN t_map_r ON t_map_l.m = t_map_r.m SETTINGS enable_join_runtime_filters = 0;
SELECT count() FROM t_map_l JOIN t_map_r ON t_map_l.m = t_map_r.m;
DROP TABLE t_map_l;
DROP TABLE t_map_r;

-- An array element of a tuple in `isNotDistinctFrom` is not filtered by the rows that the previous elements decided,
-- so its long strings are not copied.
DROP TABLE IF EXISTS t_arr;
CREATE TABLE t_arr
(
    l Nullable(Tuple(FixedString(1), Array(Tuple(FixedString(1), String)))),
    r Nullable(Tuple(String, Array(Tuple(String, String))))
) ENGINE = Memory;
INSERT INTO t_arr
SELECT
    tuple(toFixedString(if(number = 0, 'b', 'a'), 1), [tuple(toFixedString('a', 1), concat(toString(number), repeat('x', 1000000)))]),
    tuple('a', [tuple('b', '')])
FROM numbers(60)
SETTINGS max_memory_usage = 1000000000, max_block_size = 60;
SELECT countIf(isNotDistinctFrom(l, r)), countIf(isDistinctFrom(l, r)) FROM t_arr
SETTINGS max_memory_usage = 50000000, max_block_size = 60;
DROP TABLE t_arr;

SELECT isNotDistinctFrom(tuple(1, [tuple(toFixedString('a', 2), 'x')]), tuple(1, [tuple('a', 'x')])),
       isNotDistinctFrom(tuple(2, [tuple(toFixedString('a', 2), 'x')]), tuple(1, [tuple('a', 'x')])),
       isNotDistinctFrom(CAST(NULL, 'Nullable(Tuple(FixedString(1), Array(String)))'), tuple('a', ['x'])),
       isNotDistinctFrom(CAST(NULL, 'Nullable(Tuple(FixedString(1), Array(String)))'), CAST(NULL, 'Nullable(Tuple(String, Array(String)))'));
