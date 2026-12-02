-- Tags: no-shared-merge-tree
-- no-shared-merge-tree: the engine does not support ALTER TABLE ... MODIFY ORDER BY to arbitrary keys yet

-- After ALTER TABLE ... MODIFY ORDER BY to an arbitrary key, the data parts written before it are sorted by the previous key.
-- A read that has to be in the order of the sorting key anyway sorts the rows of such parts:
-- with parallel replicas (all the replicas have to choose the same coordination mode, whatever parts they have),
-- and when the order is set without asking the reading step (the old analyzer, the `Merge` table engine).

SET allow_experimental_modify_sorting_key = 1;

DROP TABLE IF EXISTS t_modify_key_reads;
DROP TABLE IF EXISTS t_modify_key_reads_merge;
DROP TABLE IF EXISTS t_modify_key_reads_final;

CREATE TABLE t_modify_key_reads (a UInt64, b UInt64, c String)
ENGINE = MergeTree PARTITION BY a % 2 ORDER BY a
SETTINGS index_granularity = 100, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, merge_parts_with_previous_sorting_key = 0;

SYSTEM STOP MERGES t_modify_key_reads;
INSERT INTO t_modify_key_reads SELECT number, (number * 7919) % 20000, toString(number) FROM numbers(10000);
INSERT INTO t_modify_key_reads SELECT number + 10000, (number * 7919 + 1) % 20000, toString(number) FROM numbers(10000);
ALTER TABLE t_modify_key_reads MODIFY ORDER BY (b, a);
INSERT INTO t_modify_key_reads SELECT number + 20000, (number * 7919 + 2) % 20000, toString(number) FROM numbers(10000);

SELECT '-- the parts';
SELECT partition, sorting_key_version, count() FROM system.parts
WHERE database = currentDatabase() AND table = 't_modify_key_reads' AND active GROUP BY ALL ORDER BY ALL;

SELECT '-- parallel replicas, in the order of the sorting key';
SET enable_parallel_replicas = 1, max_parallel_replicas = 3, cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost',
    parallel_replicas_for_non_replicated_merge_tree = 1, parallel_replicas_min_number_of_rows_per_replica = 0;

SELECT a, b FROM t_modify_key_reads ORDER BY b, a LIMIT 5;
SELECT a, b FROM t_modify_key_reads ORDER BY b DESC, a DESC LIMIT 5;
SELECT a, b FROM t_modify_key_reads WHERE c LIKE '%7' ORDER BY b, a LIMIT 5;
SELECT count(), sum(a), sum(b), groupArray(b) = arraySort(groupArray(b)) FROM (SELECT a, b FROM t_modify_key_reads ORDER BY b, a);
SELECT b, count(), sum(a) FROM t_modify_key_reads GROUP BY b ORDER BY b LIMIT 5 SETTINGS optimize_aggregation_in_order = 1;
SELECT DISTINCT b FROM t_modify_key_reads ORDER BY b LIMIT 5 SETTINGS optimize_distinct_in_order = 1;
SELECT a, b FROM t_modify_key_reads ORDER BY b, a LIMIT 5 SETTINGS parallel_replicas_local_plan = 0;

SET enable_parallel_replicas = 0;

SELECT '-- the order is set without asking the reading step';
SELECT a, b FROM t_modify_key_reads ORDER BY b, a LIMIT 5 SETTINGS enable_analyzer = 0, query_plan_read_in_order = 0, optimize_read_in_order = 1;
SELECT a, b FROM t_modify_key_reads ORDER BY b DESC, a DESC LIMIT 5 SETTINGS enable_analyzer = 0, query_plan_read_in_order = 0, optimize_read_in_order = 1;

CREATE TABLE t_modify_key_reads_merge AS t_modify_key_reads ENGINE = Merge(currentDatabase(), '^t_modify_key_reads$');
SELECT a, b FROM t_modify_key_reads_merge ORDER BY b, a LIMIT 5;
SELECT a, b FROM t_modify_key_reads_merge ORDER BY b DESC, a DESC LIMIT 5;
SELECT count(), sum(a), sum(b), groupArray(b) = arraySort(groupArray(b)) FROM (SELECT a, b FROM t_modify_key_reads_merge ORDER BY b, a);

SELECT '-- every partition is aggregated separately, with the ranges of its parts split';
SELECT a % 2 AS p, count(), sum(b) FROM t_modify_key_reads GROUP BY p ORDER BY p
SETTINGS allow_aggregate_partitions_independently = 1, force_aggregate_partitions_independently = 1, max_threads = 4,
    merge_tree_read_split_ranges_into_intersecting_and_non_intersecting_injection_probability = 1;
SELECT (SELECT count() FROM t_modify_key_reads WHERE a % 2 = 1 GROUP BY a % 2) AS odd, count() FROM t_modify_key_reads
SETTINGS allow_aggregate_partitions_independently = 1, force_aggregate_partitions_independently = 1, max_threads = 4,
    merge_tree_read_split_ranges_into_intersecting_and_non_intersecting_injection_probability = 1;

SELECT '-- FINAL with the index analysis on other replicas';
-- The two rows are in different granules of a part that is sorted by `a`, and they are one row by the new sorting key.
CREATE TABLE t_modify_key_reads_final (a UInt64, b UInt64, v UInt64)
ENGINE = ReplacingMergeTree(v) ORDER BY a
SETTINGS index_granularity = 1, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, merge_parts_with_previous_sorting_key = 0,
    distributed_index_analysis_min_parts_to_activate = 0, distributed_index_analysis_min_indexes_bytes_to_activate = 0;
SYSTEM STOP MERGES t_modify_key_reads_final;
INSERT INTO t_modify_key_reads_final VALUES (1, 10, 1), (2, 10, 2);
ALTER TABLE t_modify_key_reads_final MODIFY ORDER BY b;
SELECT * FROM t_modify_key_reads_final FINAL WHERE a = 1;
SELECT * FROM t_modify_key_reads_final FINAL WHERE a = 1
SETTINGS distributed_index_analysis = 1, distributed_index_analysis_for_non_shared_merge_tree = 1,
    cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost', send_logs_level = 'error';
SELECT * FROM t_modify_key_reads_final FINAL WHERE a = 2
SETTINGS distributed_index_analysis = 1, distributed_index_analysis_for_non_shared_merge_tree = 1,
    cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost', send_logs_level = 'error';

DROP TABLE t_modify_key_reads_merge;
DROP TABLE t_modify_key_reads;
DROP TABLE t_modify_key_reads_final;
