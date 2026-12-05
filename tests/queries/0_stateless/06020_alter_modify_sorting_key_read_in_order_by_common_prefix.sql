-- Tags: no-shared-merge-tree
-- no-shared-merge-tree: the engine does not support ALTER TABLE ... MODIFY ORDER BY to arbitrary keys yet

-- A data part that was written before the sorting key was changed is sorted by a previous sorting key. It is still
-- sorted by the leading columns that the previous key and the current one have in common. A read in the order of
-- these columns (ORDER BY with LIMIT, DISTINCT, aggregation in order) does not have to sort such a part,
-- and a read in the order of more columns of the key is not done in order until merges rewrite the part.

SET allow_experimental_modify_sorting_key = 1;
SET optimize_read_in_order = 1, query_plan_read_in_order = 1, query_plan_enable_optimizations = 1, enable_parallel_replicas = 0;
SET optimize_aggregation_in_order = 1, optimize_distinct_in_order = 1;
-- The test is about the order of rows in the parts, not about the direction of the key.
SET force_primary_key_reverse_order = 0;

DROP TABLE IF EXISTS t_modify_key_common_prefix;

CREATE TABLE t_modify_key_common_prefix (a UInt64, b UInt64, c UInt64)
ENGINE = MergeTree ORDER BY (a, b)
SETTINGS index_granularity = 100, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, merge_parts_with_previous_sorting_key = 0;

SYSTEM STOP MERGES t_modify_key_common_prefix;
INSERT INTO t_modify_key_common_prefix SELECT number % 100, number, 10000 - number FROM numbers(10000);

SELECT '-- before the change';
SELECT countIf(explain LIKE '%Read type: InOrder%') FROM (EXPLAIN actions = 1 SELECT a FROM t_modify_key_common_prefix ORDER BY a LIMIT 3);

ALTER TABLE t_modify_key_common_prefix MODIFY ORDER BY (a, c);
INSERT INTO t_modify_key_common_prefix SELECT number % 100, number + 10000, number FROM numbers(10000);

SELECT '-- the parts';
SELECT sorting_key_version, count() FROM system.parts
WHERE database = currentDatabase() AND table = 't_modify_key_common_prefix' AND active GROUP BY ALL ORDER BY ALL;

SELECT '-- the order of the common prefix';
SELECT countIf(explain LIKE '%Read type: InOrder%') FROM (EXPLAIN actions = 1 SELECT a FROM t_modify_key_common_prefix ORDER BY a LIMIT 3);
SELECT a FROM t_modify_key_common_prefix ORDER BY a LIMIT 3;
SELECT a FROM t_modify_key_common_prefix ORDER BY a LIMIT 3 OFFSET 9999;
SELECT count(), sum(a), groupArray(a) = arraySort(groupArray(a)) FROM (SELECT a FROM t_modify_key_common_prefix ORDER BY a);
SELECT count(), sum(a) FROM (SELECT a FROM t_modify_key_common_prefix ORDER BY a SETTINGS optimize_read_in_order = 0);

SELECT '-- in reverse order';
SELECT countIf(explain LIKE '%Read type: InReverseOrder%') FROM (EXPLAIN actions = 1 SELECT a FROM t_modify_key_common_prefix ORDER BY a DESC LIMIT 3);
SELECT a FROM t_modify_key_common_prefix ORDER BY a DESC LIMIT 3;
SELECT count(), sum(a), groupArray(a) = arrayReverseSort(groupArray(a)) FROM (SELECT a FROM t_modify_key_common_prefix ORDER BY a DESC);

SELECT '-- DISTINCT and aggregation in the order of the common prefix';
SELECT countIf(explain LIKE '%Read type: InOrder%') FROM (EXPLAIN actions = 1 SELECT DISTINCT a FROM t_modify_key_common_prefix);
SELECT count(), sum(a) FROM (SELECT DISTINCT a FROM t_modify_key_common_prefix);
SELECT countIf(explain LIKE '%Read type: InOrder%') FROM (EXPLAIN actions = 1 SELECT a, count() FROM t_modify_key_common_prefix GROUP BY a);
SELECT count(), sum(a), sum(c) FROM (SELECT a, count() AS c FROM t_modify_key_common_prefix GROUP BY a);

SELECT '-- the order of more columns than the common prefix: the old part is not sorted by them';
SELECT countIf(explain LIKE '%Read type: InOrder%') FROM (EXPLAIN actions = 1 SELECT a, c FROM t_modify_key_common_prefix ORDER BY a, c LIMIT 3);
SELECT a, c FROM t_modify_key_common_prefix ORDER BY a, c LIMIT 3;
SELECT count(), sum(a), sum(c), groupArray((a, c)) = arraySort(groupArray((a, c))) FROM (SELECT a, c FROM t_modify_key_common_prefix ORDER BY a, c);

SELECT '-- when the order is not chosen by the plan (the old analyzer), the old part is sorted only if it has to be';
SELECT a FROM t_modify_key_common_prefix ORDER BY a LIMIT 3 SETTINGS enable_analyzer = 0, query_plan_read_in_order = 0;
SELECT count(), sum(a), groupArray(a) = arraySort(groupArray(a))
FROM (SELECT a FROM t_modify_key_common_prefix ORDER BY a) SETTINGS enable_analyzer = 0, query_plan_read_in_order = 0;
SELECT a, c FROM t_modify_key_common_prefix ORDER BY a, c LIMIT 3 SETTINGS enable_analyzer = 0, query_plan_read_in_order = 0;
SELECT count(), sum(a), sum(c), groupArray((a, c)) = arraySort(groupArray((a, c)))
FROM (SELECT a, c FROM t_modify_key_common_prefix ORDER BY a, c) SETTINGS enable_analyzer = 0, query_plan_read_in_order = 0;

SELECT '-- after the parts are rewritten';
SYSTEM START MERGES t_modify_key_common_prefix;
OPTIMIZE TABLE t_modify_key_common_prefix FINAL;
SELECT sorting_key_version, count() FROM system.parts
WHERE database = currentDatabase() AND table = 't_modify_key_common_prefix' AND active GROUP BY ALL ORDER BY ALL;
SELECT countIf(explain LIKE '%Read type: InOrder%') FROM (EXPLAIN actions = 1 SELECT a, c FROM t_modify_key_common_prefix ORDER BY a, c LIMIT 3);
SELECT a, c FROM t_modify_key_common_prefix ORDER BY a, c LIMIT 3;

DROP TABLE t_modify_key_common_prefix;

SELECT '-- FINAL sorts the old part by the whole sorting key anyway, so it gives the order of the common prefix as well';
DROP TABLE IF EXISTS t_modify_key_common_prefix_final;

CREATE TABLE t_modify_key_common_prefix_final (a UInt64, b UInt64, c UInt64, v UInt64)
ENGINE = ReplacingMergeTree(v) ORDER BY (a, b)
SETTINGS index_granularity = 100, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, merge_parts_with_previous_sorting_key = 0;

SYSTEM STOP MERGES t_modify_key_common_prefix_final;
INSERT INTO t_modify_key_common_prefix_final SELECT number % 100, number, number, 1 FROM numbers(10000);
ALTER TABLE t_modify_key_common_prefix_final MODIFY ORDER BY (a, c);
-- Half of these rows replace the rows of the first part.
INSERT INTO t_modify_key_common_prefix_final SELECT number % 100, number, number + 5000, 2 FROM numbers(10000);

SELECT countIf(explain LIKE '%Read type: InOrder%') FROM (EXPLAIN actions = 1 SELECT a FROM t_modify_key_common_prefix_final FINAL ORDER BY a LIMIT 3);
SELECT a FROM t_modify_key_common_prefix_final FINAL ORDER BY a LIMIT 3;
SELECT count(), sum(v), groupArray(a) = arraySort(groupArray(a)) FROM (SELECT a, v FROM t_modify_key_common_prefix_final FINAL ORDER BY a);
SELECT count(), sum(v) FROM (SELECT a, v FROM t_modify_key_common_prefix_final FINAL ORDER BY a SETTINGS optimize_read_in_order = 0);

DROP TABLE t_modify_key_common_prefix_final;
