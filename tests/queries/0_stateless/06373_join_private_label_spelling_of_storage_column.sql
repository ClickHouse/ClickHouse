-- The lowering of a join gives a private label to each column of a name that repeats in its inputs:
-- `__join_left_<position>` or `__join_right_<position>`. Here a column of the left table has the spelling of
-- the label of the right column `x`. The optimizations that follow a column to the sorting key of a table
-- must not take `x` for that column.

SET enable_analyzer = 1;
SET join_use_nulls = 0, join_algorithm = 'hash', query_plan_join_swap_table = 0, enable_join_runtime_filters = 0;
SET query_plan_optimize_join_order_limit = 0, query_plan_remove_unused_columns = 1;

DROP TABLE IF EXISTS t_label_left;
DROP TABLE IF EXISTS t_label_right;

CREATE TABLE t_label_left (__join_right_1 UInt64) ENGINE = MergeTree ORDER BY __join_right_1 SETTINGS index_granularity = 128;
CREATE TABLE t_label_right (id UInt64) ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 128;
INSERT INTO t_label_left SELECT number FROM numbers(20000);
INSERT INTO t_label_right SELECT number FROM numbers(20000);

SELECT 'read in order through the join';

SELECT b.x
FROM (SELECT __join_right_1 AS l FROM t_label_left WHERE __join_right_1 IN (1, 2)) AS a
LEFT ALL JOIN
(
    SELECT x, * FROM (SELECT toUInt64(30 - 10 * (number + 1)) AS x, number + 1 AS r FROM numbers(2))
    UNION ALL
    SELECT x, * FROM (SELECT toUInt64(30 - 10 * (number + 1)) AS x, number + 1 AS r FROM numbers(2))
) AS b ON a.l = b.r
ORDER BY b.x
SETTINGS optimize_read_in_order = 1, query_plan_read_in_order = 1, query_plan_read_in_order_through_join = 1, max_threads = 1;

SELECT 'join by the ranges of the primary key';

SELECT count(), sum(c.id)
FROM (SELECT __join_right_1 AS l FROM t_label_left) AS a
LEFT ALL JOIN
(
    SELECT x, * FROM (SELECT toUInt64(19999 - number) AS x, number AS r FROM numbers(10000))
    UNION ALL
    SELECT x, * FROM (SELECT toUInt64(19999 - number) AS x, number AS r FROM numbers(10000, 10000))
) AS b ON a.l = b.r
INNER ALL JOIN t_label_right AS c ON b.x = c.id
SETTINGS query_plan_join_shard_by_pk_ranges = 1, max_threads = 4, max_bytes_before_external_join = 0, max_bytes_ratio_before_external_join = 0,
    merge_tree_min_rows_for_concurrent_read = 0, merge_tree_min_bytes_for_concurrent_read = 0;

DROP TABLE t_label_left;
DROP TABLE t_label_right;
