-- Tags: no-shared-merge-tree
-- no-shared-merge-tree: the engine does not support ALTER TABLE ... MODIFY ORDER BY to arbitrary keys yet

-- A data part with a previous sorting key that the query does not read does not count for the read in order:
-- the plan asks for the order before the parts to read are chosen, and then they are chosen at once
-- if the table has parts that are not sorted well enough for it.

SET allow_experimental_modify_sorting_key = 1;
SET optimize_read_in_order = 1, query_plan_read_in_order = 1, query_plan_enable_optimizations = 1, enable_parallel_replicas = 0;
-- The test is about the order of rows in the parts, not about the direction of the key.
SET force_primary_key_reverse_order = 0;

DROP TABLE IF EXISTS t_modify_key_pruned_parts;

CREATE TABLE t_modify_key_pruned_parts (p UInt8, a UInt64, b UInt64)
ENGINE = MergeTree PARTITION BY p ORDER BY a
SETTINGS index_granularity = 100, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, merge_parts_with_previous_sorting_key = 0;

SYSTEM STOP MERGES t_modify_key_pruned_parts;
INSERT INTO t_modify_key_pruned_parts SELECT 0, number, 1000 - number FROM numbers(1000);
ALTER TABLE t_modify_key_pruned_parts MODIFY ORDER BY b;
INSERT INTO t_modify_key_pruned_parts SELECT 1, number, 1000 - number FROM numbers(1000);

SELECT '-- the parts';
SELECT partition, sorting_key_version, count() FROM system.parts
WHERE database = currentDatabase() AND table = 't_modify_key_pruned_parts' AND active GROUP BY ALL ORDER BY ALL;

SELECT '-- only the partition with the current sorting key is read';
SELECT countIf(explain LIKE '%Read type: InOrder%') FROM (EXPLAIN actions = 1 SELECT b FROM t_modify_key_pruned_parts WHERE p = 1 ORDER BY b LIMIT 2);
SELECT b FROM t_modify_key_pruned_parts WHERE p = 1 ORDER BY b LIMIT 2;
SELECT count(), sum(b), groupArray(b) = arraySort(groupArray(b)) FROM (SELECT b FROM t_modify_key_pruned_parts WHERE p = 1 ORDER BY b);

SELECT '-- the partition with the previous sorting key is read';
SELECT countIf(explain LIKE '%Read type: InOrder%') FROM (EXPLAIN actions = 1 SELECT b FROM t_modify_key_pruned_parts WHERE p = 0 ORDER BY b LIMIT 2);
SELECT b FROM t_modify_key_pruned_parts WHERE p = 0 ORDER BY b LIMIT 2;
SELECT count(), sum(b), groupArray(b) = arraySort(groupArray(b)) FROM (SELECT b FROM t_modify_key_pruned_parts WHERE p = 0 ORDER BY b);

SELECT '-- both partitions are read';
SELECT countIf(explain LIKE '%Read type: InOrder%') FROM (EXPLAIN actions = 1 SELECT b FROM t_modify_key_pruned_parts ORDER BY b LIMIT 2);
SELECT b FROM t_modify_key_pruned_parts ORDER BY b LIMIT 2;
SELECT count(), sum(b), groupArray(b) = arraySort(groupArray(b)) FROM (SELECT b FROM t_modify_key_pruned_parts ORDER BY b);

DROP TABLE t_modify_key_pruned_parts;
