-- Tags: no-fasttest, no-msan
-- no-fasttest, no-msan: these builds have no embedded compiler, so nothing is JIT-compiled.
-- Statistics collected while the body of a lambda is interpreted must be found once JIT compiles it.

DROP TABLE IF EXISTS t_filter;
DROP TABLE IF EXISTS t_prewhere;
DROP TABLE IF EXISTS t_folded;
DROP TABLE IF EXISTS t_plan_based;
DROP TABLE IF EXISTS t_hash_left;
DROP TABLE IF EXISTS t_hash_right;
CREATE TABLE t_filter (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 128;
CREATE TABLE t_prewhere (k UInt64, v UInt64, w UInt64) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 128;
CREATE TABLE t_folded (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 128;
CREATE TABLE t_plan_based (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 128;
CREATE TABLE t_hash_left (k UInt64) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 128;
CREATE TABLE t_hash_right (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 128;
INSERT INTO t_filter SELECT number, number * 7 FROM numbers(100000);
INSERT INTO t_prewhere SELECT number, number * 7, number FROM numbers(100000);
INSERT INTO t_folded SELECT number, number * 7 FROM numbers(100000);
INSERT INTO t_plan_based SELECT number, number * 7 FROM numbers(100);
-- Above 500000 keys: below that, an aggregation in one stream gets no size hint from the statistics.
INSERT INTO t_hash_left SELECT number FROM numbers(600000);
INSERT INTO t_hash_right SELECT number, number * 7 FROM numbers(600000);

-- Query-based parallel replicas compile the lambda in both plans; the plan_based case covers the plan-based ones.
SET enable_parallel_replicas = 1, max_parallel_replicas = 3, parallel_replicas_plan_based = 0,
    cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost',
    parallel_replicas_for_non_replicated_merge_tree = 1, parallel_replicas_local_plan = 1,
    automatic_parallel_replicas_min_bytes_per_replica = 1, max_threads = 16, use_query_condition_cache = 0,
    automatic_parallel_replicas_undecided_retry_after_executions = 0;

SELECT k % 10 AS g, count() FROM t_filter WHERE arrayExists(x -> x > k AND (x * 3 + v) % 11 > 2, [k + 1]) GROUP BY g
FORMAT Null SETTINGS optimize_move_to_prewhere = 0, automatic_parallel_replicas_mode = 2, compile_expressions = 0, log_comment = '05999_key_filter_collect';
SELECT k % 10 AS g, count() FROM t_filter WHERE arrayExists(x -> x > k AND (x * 3 + v) % 11 > 2, [k + 1]) GROUP BY g
FORMAT Null SETTINGS optimize_move_to_prewhere = 0, automatic_parallel_replicas_mode = 1, compile_expressions = 1, min_count_to_compile_expression = 0, log_comment = '05999_key_filter_compiled';
SELECT k % 10 AS g, count() FROM t_filter WHERE arrayExists(x -> x > k AND (x * 3 + v) % 11 > 2, [k + 1]) GROUP BY g
FORMAT Null SETTINGS optimize_move_to_prewhere = 0, automatic_parallel_replicas_mode = 1, compile_expressions = 0, log_comment = '05999_key_filter_interpreted';

SELECT k % 10 AS g, sum(w) FROM t_prewhere WHERE arrayExists(x -> x > k AND (x * 3 + v) % 11 > 2, [k + 1]) GROUP BY g
FORMAT Null SETTINGS optimize_move_to_prewhere = 1, automatic_parallel_replicas_mode = 2, compile_expressions = 0, log_comment = '05999_key_prewhere_collect';
SELECT k % 10 AS g, sum(w) FROM t_prewhere WHERE arrayExists(x -> x > k AND (x * 3 + v) % 11 > 2, [k + 1]) GROUP BY g
FORMAT Null SETTINGS optimize_move_to_prewhere = 1, automatic_parallel_replicas_mode = 1, compile_expressions = 1, min_count_to_compile_expression = 0, log_comment = '05999_key_prewhere_compiled';
SELECT k % 10 AS g, sum(w) FROM t_prewhere WHERE arrayExists(x -> x > k AND (x * 3 + v) % 11 > 2, [k + 1]) GROUP BY g
FORMAT Null SETTINGS optimize_move_to_prewhere = 1, automatic_parallel_replicas_mode = 1, compile_expressions = 0, log_comment = '05999_key_prewhere_interpreted';

SELECT k % 10 AS g, count() FROM t_folded WHERE arrayExists(x -> (x * 3 + 5) % 11 > 2, [k, v]) GROUP BY g
FORMAT Null SETTINGS automatic_parallel_replicas_mode = 2, compile_expressions = 0, log_comment = '05999_key_folded_collect';
SELECT k % 10 AS g, count() FROM t_folded WHERE arrayExists(x -> (x * 3 + 5) % 11 > 2, [k, v]) GROUP BY g
FORMAT Null SETTINGS automatic_parallel_replicas_mode = 1, compile_expressions = 1, min_count_to_compile_expression = 0, log_comment = '05999_key_folded_compiled';
SELECT k % 10 AS g, count() FROM t_folded WHERE arrayExists(x -> (x * 3 + 5) % 11 > 2, [k, v]) GROUP BY g
FORMAT Null SETTINGS automatic_parallel_replicas_mode = 1, compile_expressions = 0, log_comment = '05999_key_folded_interpreted';

-- Plan-based parallel replicas keep the lambda uncompiled only in the plan with parallel replicas, so the two plans must match on the body as built.
-- Its read has fewer tasks than the replicas have streams, so once the plans match the single-node plan runs, with the compiled lambda.
SELECT k % 10 AS g, count() FROM t_plan_based WHERE arrayExists(x -> (x * 3 + 5) % 11 > 2, [k, v]) GROUP BY g
FORMAT Null SETTINGS parallel_replicas_plan_based = 1, automatic_parallel_replicas_remember_boundary = 0, automatic_parallel_replicas_ignore_thresholds = 0, automatic_parallel_replicas_mode = 2, compile_expressions = 0, log_comment = '05999_key_plan_based_collect';
SELECT k % 10 AS g, count() FROM t_plan_based WHERE arrayExists(x -> (x * 3 + 5) % 11 > 2, [k, v]) GROUP BY g
FORMAT Null SETTINGS parallel_replicas_plan_based = 1, automatic_parallel_replicas_remember_boundary = 0, automatic_parallel_replicas_ignore_thresholds = 0, automatic_parallel_replicas_mode = 1, compile_expressions = 1, min_count_to_compile_expression = 0, log_comment = '05999_key_plan_based_compiled';
SELECT k % 10 AS g, count() FROM t_plan_based WHERE arrayExists(x -> (x * 3 + 5) % 11 > 2, [k, v]) GROUP BY g
FORMAT Null SETTINGS parallel_replicas_plan_based = 1, automatic_parallel_replicas_remember_boundary = 0, automatic_parallel_replicas_ignore_thresholds = 0, automatic_parallel_replicas_mode = 1, compile_expressions = 0, log_comment = '05999_key_plan_based_interpreted';

-- The same keys size the hash tables of the aggregation and of the join build side. The pins keep both built on this node
-- from these statistics only: other values skip them, or preallocate in a run without statistics.
SELECT l.k, count() FROM t_hash_left AS l
INNER JOIN (SELECT k FROM t_hash_right WHERE arrayExists(x -> (x * 3 + 5) % 11 > 2, [k, v])) AS r ON l.k = r.k
GROUP BY l.k FORMAT Null SETTINGS enable_parallel_replicas = 0, enable_adaptive_aggregator = 0, optimize_aggregation_in_order = 0,
    max_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0, enable_parallel_single_level_merge = 0,
    query_plan_optimize_join_order_limit = 10, query_plan_optimize_join_order_randomize = 0, hash_join_layout = 'auto', compile_expressions = 0, log_comment = '05999_key_hash_tables_collect';
SELECT l.k, count() FROM t_hash_left AS l
INNER JOIN (SELECT k FROM t_hash_right WHERE arrayExists(x -> (x * 3 + 5) % 11 > 2, [k, v])) AS r ON l.k = r.k
GROUP BY l.k FORMAT Null SETTINGS enable_parallel_replicas = 0, enable_adaptive_aggregator = 0, optimize_aggregation_in_order = 0,
    max_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0, enable_parallel_single_level_merge = 0,
    query_plan_optimize_join_order_limit = 10, query_plan_optimize_join_order_randomize = 0, hash_join_layout = 'auto', compile_expressions = 1, min_count_to_compile_expression = 0, log_comment = '05999_key_hash_tables_compiled';

SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;
SYSTEM FLUSH LOGS query_log;
SELECT log_comment,
       ProfileEvents['AutoParallelReplicasNoStatistics'] AS no_statistics,
       ProfileEvents['AutoParallelReplicasCostModelEvaluated'] > 0 AS decided,
       ProfileEvents['CompiledFunctionExecute'] > 0 AS jit,
       ProfileEvents['AutoParallelReplicasPlansNotComparable'] AS not_comparable,
       ProfileEvents['AggregationPreallocatedElementsInHashTables'] > 0 AS aggregation_preallocated,
       ProfileEvents['HashJoinPreallocatedElementsInHashTables'] > 0 AS join_preallocated
FROM system.query_log
WHERE event_date >= yesterday() AND type = 'QueryFinish' AND current_database = currentDatabase() AND query_id = initial_query_id
  AND startsWith(log_comment, '05999_key_')
ORDER BY event_time_microseconds
FORMAT TSVWithNames;

DROP TABLE t_filter;
DROP TABLE t_prewhere;
DROP TABLE t_folded;
DROP TABLE t_plan_based;
DROP TABLE t_hash_left;
DROP TABLE t_hash_right;
