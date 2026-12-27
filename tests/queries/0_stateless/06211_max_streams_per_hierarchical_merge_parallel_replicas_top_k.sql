-- The full sort synthesized above the merge of parallel replicas for `GROUP BY ... LIMIT`
-- honours `max_streams_per_hierarchical_merge`.

DROP TABLE IF EXISTS t_hier_topk_pr;
CREATE TABLE t_hier_topk_pr (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY v;
INSERT INTO t_hier_topk_pr SELECT intHash64(number) % 10000, number FROM numbers(100000);

SET enable_parallel_replicas = 2, max_parallel_replicas = 2, automatic_parallel_replicas_mode = 0,
    cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost',
    parallel_replicas_for_non_replicated_merge_tree = 1, parallel_replicas_min_number_of_rows_per_replica = 0,
    parallel_replicas_plan_based = 0, parallel_replicas_local_plan = 0, serialize_query_plan = 0,
    enable_group_by_top_k_optimization = 1, optimize_trivial_group_by_limit_query = 0,
    max_rows_to_group_by = 0, exact_rows_before_limit = 0, query_plan_max_limit_for_top_k_optimization = 1000,
    max_threads_min_free_memory_per_thread = 0;

SELECT '-- 0 keeps a single merge node --';
SELECT count()
FROM (EXPLAIN PIPELINE SELECT k, count() FROM t_hier_topk_pr GROUP BY k LIMIT 3
    SETTINGS max_streams_per_hierarchical_merge = 0, max_threads = 32)
WHERE explain LIKE '%MergingSortedTransform%';

SELECT '-- 1 is rejected --';
SELECT k, count() FROM t_hier_topk_pr GROUP BY k LIMIT 3 SETTINGS max_streams_per_hierarchical_merge = 1 FORMAT Null; -- { serverError BAD_ARGUMENTS }

SELECT '-- 16 still executes --';
SELECT count() FROM (SELECT k, count() FROM t_hier_topk_pr GROUP BY k LIMIT 3 SETTINGS max_streams_per_hierarchical_merge = 16);

DROP TABLE t_hier_topk_pr;
