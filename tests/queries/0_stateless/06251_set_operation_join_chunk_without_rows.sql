-- `INTERSECT DISTINCT` and `EXCEPT DISTINCT` that run as a join (`rewrite_intersect_except_distinct_to_join`) look at
-- the left side before they ask for the right side. A chunk without rows from the left side tells nothing about it:
-- the join asks for the next chunk. It used to wait in a state where nothing woke it up, and the query failed with
-- the logical error `Pipeline stuck`.
--
-- The settings make the left side give such a chunk to the join: the aggregation in order over an input without rows
-- ends with a chunk without rows, `min_joined_block_size_rows = 0` with `min_joined_block_size_bytes = 0` leave no
-- squashing transform in front of the join, and with one thread there is no `Resize` between them.
--
-- A chunk without rows from the left side of a `RIGHT` or `FULL` join, or of a swapped `EXCEPT DISTINCT`, was taken
-- as the end of the left side, and the unmatched right rows were lost.

DROP TABLE IF EXISTS t_empty_chunk;
CREATE TABLE t_empty_chunk (x UInt64) ENGINE = MergeTree ORDER BY x;
INSERT INTO t_empty_chunk SELECT number FROM numbers(40);

SELECT '-- a left side without rows';
SELECT count() FROM ((SELECT x FROM t_empty_chunk WHERE x > 100 GROUP BY x) EXCEPT DISTINCT SELECT number AS x FROM numbers(5))
SETTINGS rewrite_intersect_except_distinct_to_join = 1, min_joined_block_size_rows = 0, min_joined_block_size_bytes = 0, optimize_aggregation_in_order = 1, max_threads = 1;
SELECT count() FROM ((SELECT x FROM t_empty_chunk WHERE x > 100 GROUP BY x) INTERSECT DISTINCT SELECT number AS x FROM numbers(5))
SETTINGS rewrite_intersect_except_distinct_to_join = 1, min_joined_block_size_rows = 0, min_joined_block_size_bytes = 0, optimize_aggregation_in_order = 1, max_threads = 1;
SELECT count() FROM ((SELECT x FROM t_empty_chunk WHERE 0 GROUP BY x) EXCEPT DISTINCT SELECT number AS x FROM numbers(5))
SETTINGS rewrite_intersect_except_distinct_to_join = 1, min_joined_block_size_rows = 0, min_joined_block_size_bytes = 0, optimize_aggregation_in_order = 1, max_threads = 1;

SELECT '-- two arms on the left side, both without rows';
SELECT count() FROM ((SELECT x FROM t_empty_chunk WHERE 0 UNION ALL SELECT x FROM t_empty_chunk WHERE 0 GROUP BY ALL) EXCEPT DISTINCT SELECT number AS x FROM numbers(5))
SETTINGS rewrite_intersect_except_distinct_to_join = 1, query_plan_join_swap_table = 'false', min_joined_block_size_rows = 0, min_joined_block_size_bytes = 0, optimize_aggregation_in_order = 1, max_threads = 1;

SELECT '-- two arms on the left side, one of them without rows: count and sum of the result';
SELECT count(), sum(x) FROM ((SELECT x FROM t_empty_chunk WHERE x < 10 UNION ALL SELECT x FROM t_empty_chunk WHERE x > 100 GROUP BY ALL) EXCEPT DISTINCT SELECT number AS x FROM numbers(5))
SETTINGS rewrite_intersect_except_distinct_to_join = 1, query_plan_join_swap_table = 'false', min_joined_block_size_rows = 0, min_joined_block_size_bytes = 0, optimize_aggregation_in_order = 1, max_threads = 1;
SELECT count(), sum(x) FROM ((SELECT x FROM t_empty_chunk WHERE x < 10 UNION ALL SELECT x FROM t_empty_chunk WHERE x > 100 GROUP BY ALL) INTERSECT DISTINCT SELECT number AS x FROM numbers(5))
SETTINGS rewrite_intersect_except_distinct_to_join = 1, query_plan_join_swap_table = 'false', min_joined_block_size_rows = 0, min_joined_block_size_bytes = 0, optimize_aggregation_in_order = 1, max_threads = 1;

SELECT '-- a left side with rows after the aggregation in order';
SELECT count(), sum(x) FROM ((SELECT x FROM t_empty_chunk WHERE x < 10 GROUP BY x) EXCEPT DISTINCT SELECT number AS x FROM numbers(5))
SETTINGS rewrite_intersect_except_distinct_to_join = 1, min_joined_block_size_rows = 0, min_joined_block_size_bytes = 0, optimize_aggregation_in_order = 1, max_threads = 1;
SELECT count(), sum(x) FROM ((SELECT x FROM t_empty_chunk WHERE x < 10 GROUP BY x) INTERSECT DISTINCT SELECT number AS x FROM numbers(5))
SETTINGS rewrite_intersect_except_distinct_to_join = 1, min_joined_block_size_rows = 0, min_joined_block_size_bytes = 0, optimize_aggregation_in_order = 1, max_threads = 1;

SELECT '-- the same without the rewrite to a join';
SELECT count(), sum(x) FROM ((SELECT x FROM t_empty_chunk WHERE x < 10 UNION ALL SELECT x FROM t_empty_chunk WHERE x > 100 GROUP BY ALL) EXCEPT DISTINCT SELECT number AS x FROM numbers(5))
SETTINGS rewrite_intersect_except_distinct_to_join = 0, max_threads = 1;
SELECT count(), sum(x) FROM ((SELECT x FROM t_empty_chunk WHERE x < 10 UNION ALL SELECT x FROM t_empty_chunk WHERE x > 100 GROUP BY ALL) INTERSECT DISTINCT SELECT number AS x FROM numbers(5))
SETTINGS rewrite_intersect_except_distinct_to_join = 0, max_threads = 1;

SELECT '-- the non-joined rows of RIGHT and FULL joins after a chunk without rows from the left side';
SELECT count(), sum(l.x), sum(r.number) FROM (SELECT x FROM t_empty_chunk WHERE x > 100 GROUP BY x) AS l FULL JOIN numbers(5) AS r ON l.x = r.number
SETTINGS query_plan_join_swap_table = 'false', min_joined_block_size_rows = 0, min_joined_block_size_bytes = 0, optimize_aggregation_in_order = 1, max_threads = 1;
SELECT count(), sum(l.x), sum(r.number) FROM (SELECT x FROM t_empty_chunk WHERE x < 3 UNION ALL SELECT x FROM t_empty_chunk WHERE x > 100 GROUP BY ALL) AS l RIGHT JOIN numbers(5) AS r ON l.x = r.number
SETTINGS query_plan_join_swap_table = 'false', min_joined_block_size_rows = 0, min_joined_block_size_bytes = 0, optimize_aggregation_in_order = 1, max_threads = 1;

SELECT '-- the result of a swapped EXCEPT DISTINCT after a chunk without rows from the left side';
SELECT count(), sum(x) FROM (SELECT number AS x FROM numbers(5) EXCEPT DISTINCT SELECT x FROM t_empty_chunk WHERE x > 100 GROUP BY x)
SETTINGS rewrite_intersect_except_distinct_to_join = 1, query_plan_join_swap_table = 'true', min_joined_block_size_rows = 0, min_joined_block_size_bytes = 0, optimize_aggregation_in_order = 1, max_threads = 1;

DROP TABLE t_empty_chunk;
