-- Tags: no-shared-merge-tree
-- no-shared-merge-tree: the engine does not support ALTER TABLE ... MODIFY ORDER BY to arbitrary keys yet

-- Some optimizations of FINAL cannot work with data parts that have a previous sorting key: lazy FINAL and the exact
-- mode of skip indexes compare the parts by their primary index. A part with a previous sorting key that the query
-- does not read (it is in another partition) does not count for them.

SET allow_experimental_modify_sorting_key = 1;
SET enable_parallel_replicas = 0;
-- The test is about the primary index of the parts, not about the direction of the key.
SET force_primary_key_reverse_order = 0;

DROP TABLE IF EXISTS t_modify_key_final_pruned;

CREATE TABLE t_modify_key_final_pruned
(
    p UInt8,
    id UInt64,
    version UInt64,
    status String,
    value UInt64,
    INDEX value_idx value TYPE minmax GRANULARITY 1
)
ENGINE = ReplacingMergeTree(version)
PARTITION BY p
ORDER BY p
SETTINGS index_granularity = 1, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, merge_parts_with_previous_sorting_key = 0;

SYSTEM STOP MERGES t_modify_key_final_pruned;
INSERT INTO t_modify_key_final_pruned VALUES (0, 1, 1, 'inactive', 0), (0, 1, 2, 'active', 100);
ALTER TABLE t_modify_key_final_pruned MODIFY ORDER BY (p, id);
INSERT INTO t_modify_key_final_pruned VALUES (1, 1, 1, 'inactive', 0), (1, 1, 2, 'active', 100), (1, 2, 1, 'inactive', 1), (1, 2, 2, 'active', 101);

SELECT '-- the parts';
SELECT partition, sorting_key_version, count() FROM system.parts
WHERE database = currentDatabase() AND table = 't_modify_key_final_pruned' AND active GROUP BY ALL ORDER BY ALL;

SELECT '-- lazy FINAL: only the partition with the current sorting key is read';
SELECT count() > 0 FROM
(
    EXPLAIN actions = 0
    SELECT count(), sum(value) FROM t_modify_key_final_pruned FINAL WHERE p = 1 AND status = 'active'
    SETTINGS query_plan_optimize_lazy_final = 1, max_rows_for_lazy_final = 10000000, min_filtered_ratio_for_lazy_final = 0
)
WHERE explain LIKE '%InputSelector%';
SELECT count(), sum(value) FROM t_modify_key_final_pruned FINAL WHERE p = 1 AND status = 'active'
SETTINGS query_plan_optimize_lazy_final = 1, max_rows_for_lazy_final = 10000000, min_filtered_ratio_for_lazy_final = 0;

SELECT '-- lazy FINAL: the partition with the previous sorting key is read';
SELECT count() > 0 FROM
(
    EXPLAIN actions = 0
    SELECT count(), sum(value) FROM t_modify_key_final_pruned FINAL WHERE status = 'active'
    SETTINGS query_plan_optimize_lazy_final = 1, max_rows_for_lazy_final = 10000000, min_filtered_ratio_for_lazy_final = 0
)
WHERE explain LIKE '%InputSelector%';
SELECT count(), sum(value) FROM t_modify_key_final_pruned FINAL WHERE status = 'active'
SETTINGS query_plan_optimize_lazy_final = 1, max_rows_for_lazy_final = 10000000, min_filtered_ratio_for_lazy_final = 0;

SET use_skip_indexes = 1, use_skip_indexes_if_final = 1, use_skip_indexes_if_final_exact_mode = 1, query_plan_optimize_lazy_final = 0;

SELECT '-- skip indexes with FINAL in the exact mode: only the partition with the current sorting key is read';
SELECT count() > 0 FROM (EXPLAIN indexes = 1 SELECT id FROM t_modify_key_final_pruned FINAL WHERE p = 1 AND value = 1 ORDER BY id)
WHERE explain LIKE '%value_idx%';
SELECT id FROM t_modify_key_final_pruned FINAL WHERE p = 1 AND value = 1 ORDER BY id;
SELECT id FROM t_modify_key_final_pruned FINAL WHERE p = 1 AND value = 101 ORDER BY id;

SELECT '-- skip indexes with FINAL in the exact mode: the partition with the previous sorting key is read';
SELECT count() > 0 FROM (EXPLAIN indexes = 1 SELECT id FROM t_modify_key_final_pruned FINAL WHERE value = 100 ORDER BY id)
WHERE explain LIKE '%value_idx%';
SELECT p, id FROM t_modify_key_final_pruned FINAL WHERE value = 100 ORDER BY p, id;
SELECT p, id FROM t_modify_key_final_pruned FINAL WHERE value = 0 ORDER BY p, id;

DROP TABLE t_modify_key_final_pruned;
