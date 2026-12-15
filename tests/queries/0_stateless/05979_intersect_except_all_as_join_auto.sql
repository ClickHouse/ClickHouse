-- With `rewrite_intersect_except_all_to_join = 'auto'`, the threads and the distinct rows of the right arm decide whether
-- `INTERSECT ALL` and `EXCEPT ALL` run as a join.

SET rewrite_intersect_except_all_to_join = 'auto';
SET max_threads_min_free_memory_per_thread = 0; -- The free memory must not lower `max_threads`.
SET enable_parallel_replicas = 0;
SET send_logs_level = 'error'; -- The statistics hints log a warning.

SELECT '-- Without statistics, 2 threads are enough.';
SET max_threads = 1;
SELECT multiIf(countIf(explain LIKE '%IntersectOrExcept%') > 0, 'set operation', countIf(explain LIKE '%Join%') > 0, 'join', 'neither') FROM (EXPLAIN SELECT number FROM numbers(10) INTERSECT ALL SELECT number FROM numbers(5));
SET max_threads = 2;
SELECT multiIf(countIf(explain LIKE '%IntersectOrExcept%') > 0, 'set operation', countIf(explain LIKE '%Join%') > 0, 'join', 'neither') FROM (EXPLAIN SELECT number FROM numbers(10) INTERSECT ALL SELECT number FROM numbers(5));

DROP TABLE IF EXISTS t_auto_left;
DROP TABLE IF EXISTS t_auto_right;
CREATE TABLE t_auto_left (a UInt64, b String) ENGINE = MergeTree ORDER BY a;
CREATE TABLE t_auto_right (a UInt64, b String) ENGINE = MergeTree ORDER BY a;
INSERT INTO t_auto_left SELECT number, toString(number % 3) FROM numbers(10);
INSERT INTO t_auto_right SELECT number, toString(number % 3) FROM numbers(5);
SET use_statistics = 0; -- The statistics hints are used only without statistics.

SELECT '-- With 4 threads, the join requires 400K distinct rows in the right arm.';
SET max_threads = 4;
SET param__internal_join_table_stat_hints = '{"t_auto_left": {"cardinality": 10000000, "distinct_keys": {"a": 10}}, "t_auto_right": {"cardinality": 10000000, "distinct_keys": {"a": 399999}}}';
SELECT multiIf(countIf(explain LIKE '%IntersectOrExcept%') > 0, 'set operation', countIf(explain LIKE '%Join%') > 0, 'join', 'neither') FROM (EXPLAIN SELECT a FROM t_auto_left INTERSECT ALL SELECT a FROM t_auto_right);
SET param__internal_join_table_stat_hints = '{"t_auto_left": {"cardinality": 10000000, "distinct_keys": {"a": 10}}, "t_auto_right": {"cardinality": 10000000, "distinct_keys": {"a": 400000}}}';
SELECT multiIf(countIf(explain LIKE '%IntersectOrExcept%') > 0, 'set operation', countIf(explain LIKE '%Join%') > 0, 'join', 'neither') FROM (EXPLAIN SELECT a FROM t_auto_left INTERSECT ALL SELECT a FROM t_auto_right);
SET param__internal_join_table_stat_hints = '{"t_auto_left": {"cardinality": 10000000, "distinct_keys": {"a": 2000000}}, "t_auto_right": {"cardinality": 10000000, "distinct_keys": {"a": 10}}}';
SELECT multiIf(countIf(explain LIKE '%IntersectOrExcept%') > 0, 'set operation', countIf(explain LIKE '%Join%') > 0, 'join', 'neither') FROM (EXPLAIN SELECT a FROM t_auto_left INTERSECT ALL SELECT a FROM t_auto_right);

SELECT '-- Statistics of the left arm alone do not count.';
SET param__internal_join_table_stat_hints = '{"t_auto_left": {"cardinality": 10000000, "distinct_keys": {"a": 10}}}';
SELECT multiIf(countIf(explain LIKE '%IntersectOrExcept%') > 0, 'set operation', countIf(explain LIKE '%Join%') > 0, 'join', 'neither') FROM (EXPLAIN SELECT a FROM t_auto_left INTERSECT ALL SELECT a FROM t_auto_right);

SELECT '-- With 2 threads, the join requires 600K distinct rows.';
SET max_threads = 2;
SET param__internal_join_table_stat_hints = '{"t_auto_right": {"cardinality": 10000000, "distinct_keys": {"a": 600000, "b": 3}}}';
SELECT multiIf(countIf(explain LIKE '%IntersectOrExcept%') > 0, 'set operation', countIf(explain LIKE '%Join%') > 0, 'join', 'neither') FROM (EXPLAIN SELECT a, b FROM t_auto_left INTERSECT ALL SELECT a, b FROM t_auto_right);

SELECT '-- With 6 threads, join has no lower bounds on distinct rows.';
SET max_threads = 6;
SET param__internal_join_table_stat_hints = '{"t_auto_right": {"cardinality": 10000000, "distinct_keys": {"b": 3}}}';
SELECT multiIf(countIf(explain LIKE '%IntersectOrExcept%') > 0, 'set operation', countIf(explain LIKE '%Join%') > 0, 'join', 'neither') FROM (EXPLAIN SELECT b FROM t_auto_left INTERSECT ALL SELECT b FROM t_auto_right);

SELECT '-- `true` and `false` override the decision.';
SET max_threads = 4;
SET param__internal_join_table_stat_hints = '{"t_auto_right": {"cardinality": 10000000, "distinct_keys": {"a": 10}}}';
SELECT multiIf(countIf(explain LIKE '%IntersectOrExcept%') > 0, 'set operation', countIf(explain LIKE '%Join%') > 0, 'join', 'neither') FROM (EXPLAIN SELECT a FROM t_auto_left INTERSECT ALL SELECT a FROM t_auto_right)
SETTINGS rewrite_intersect_except_all_to_join = 1;
SELECT multiIf(countIf(explain LIKE '%IntersectOrExcept%') > 0, 'set operation', countIf(explain LIKE '%Join%') > 0, 'join', 'neither') FROM (EXPLAIN SELECT number FROM numbers(10) INTERSECT ALL SELECT number FROM numbers(5))
SETTINGS rewrite_intersect_except_all_to_join = 0;

DROP TABLE t_auto_left;
DROP TABLE t_auto_right;
