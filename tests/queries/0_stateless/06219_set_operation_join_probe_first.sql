-- `INTERSECT DISTINCT` and `EXCEPT DISTINCT` run as a hash join when
-- `rewrite_intersect_except_distinct_to_join` is on. This test checks the documented result of both
-- operators on that path: `INTERSECT` returns the rows that both arms return, `EXCEPT` the rows of the
-- first arm that the second does not return, and `DISTINCT` drops the duplicates
-- (docs/reference/statements/select/intersect.mdx, docs/reference/statements/select/except.mdx).
-- The same values are asserted with the rewrite off, so the join path is compared against the
-- non-join path of the same operator.
-- The pinned settings fix the shape of the join: `query_plan_join_swap_table = 'false'` keeps the left
-- arm on the probe side, and `min_joined_block_size_rows = 0` with `min_joined_block_size_bytes = 0`
-- ("0 means unlimited") drop the squashing transform in front of the probe port, so the probe side is
-- handed to `JoiningTransform` as several chunks over several threads instead of one squashed block.
-- Rows that such a transform loses or duplicates change every asserted number below.

DROP TABLE IF EXISTS t_probe_first;
CREATE TABLE t_probe_first (x UInt64) ENGINE = MergeTree ORDER BY x SETTINGS index_granularity = 4;
SYSTEM STOP MERGES t_probe_first;
INSERT INTO t_probe_first SELECT number % 20 FROM numbers(40);
INSERT INTO t_probe_first SELECT number % 20 + 100 FROM numbers(40);

SELECT '-- 80 rows with 40 distinct keys on the first arm';
SELECT count(), uniqExact(x) FROM t_probe_first;

SELECT '-- INTERSECT DISTINCT: count, sum, min, max of the 5 keys of both arms';
SELECT count(), sum(x), min(x), max(x) FROM (SELECT x FROM t_probe_first INTERSECT DISTINCT SELECT number AS x FROM numbers(5))
SETTINGS rewrite_intersect_except_distinct_to_join = 1, query_plan_join_swap_table = 'false', min_joined_block_size_rows = 0, min_joined_block_size_bytes = 0, max_threads = 4;

SELECT '-- the same without the rewrite to a join';
SELECT count(), sum(x), min(x), max(x) FROM (SELECT x FROM t_probe_first INTERSECT DISTINCT SELECT number AS x FROM numbers(5))
SETTINGS rewrite_intersect_except_distinct_to_join = 0;

SELECT '-- EXCEPT DISTINCT: count, sum, min, max of the other 35 keys';
SELECT count(), sum(x), min(x), max(x) FROM (SELECT x FROM t_probe_first EXCEPT DISTINCT SELECT number AS x FROM numbers(5))
SETTINGS rewrite_intersect_except_distinct_to_join = 1, query_plan_join_swap_table = 'false', min_joined_block_size_rows = 0, min_joined_block_size_bytes = 0, max_threads = 4;

SELECT '-- the same without the rewrite to a join';
SELECT count(), sum(x), min(x), max(x) FROM (SELECT x FROM t_probe_first EXCEPT DISTINCT SELECT number AS x FROM numbers(5))
SETTINGS rewrite_intersect_except_distinct_to_join = 0;

SELECT '-- every key of the intersection, once each';
SELECT x FROM (SELECT x FROM t_probe_first INTERSECT DISTINCT SELECT number AS x FROM numbers(3)) ORDER BY x
SETTINGS rewrite_intersect_except_distinct_to_join = 1, query_plan_join_swap_table = 'false', min_joined_block_size_rows = 0, min_joined_block_size_bytes = 0, max_threads = 4;

SELECT '-- an empty first arm intersects to nothing, and excepts to nothing';
SELECT count() FROM (SELECT x FROM t_probe_first WHERE 0 INTERSECT DISTINCT SELECT number AS x FROM numbers(5))
SETTINGS rewrite_intersect_except_distinct_to_join = 1, query_plan_join_swap_table = 'false', min_joined_block_size_rows = 0, min_joined_block_size_bytes = 0, max_threads = 4;
SELECT count() FROM (SELECT x FROM t_probe_first WHERE 0 EXCEPT DISTINCT SELECT number AS x FROM numbers(5))
SETTINGS rewrite_intersect_except_distinct_to_join = 1, query_plan_join_swap_table = 'false', min_joined_block_size_rows = 0, min_joined_block_size_bytes = 0, max_threads = 4;

DROP TABLE t_probe_first;
