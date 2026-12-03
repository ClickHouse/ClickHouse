-- Tags: no-fasttest, no-msan
-- no-fasttest, no-msan: these builds have no embedded compiler, so nothing is JIT-compiled.
-- Statistics collected while the body of a lambda is interpreted must be found once JIT compiles it.

DROP TABLE IF EXISTS t_filter;
DROP TABLE IF EXISTS t_prewhere;
DROP TABLE IF EXISTS t_folded;
DROP TABLE IF EXISTS t_plan_based;
CREATE TABLE t_filter (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 128;
CREATE TABLE t_prewhere (k UInt64, v UInt64, w UInt64) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 128;
CREATE TABLE t_folded (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 128;
CREATE TABLE t_plan_based (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 128;
INSERT INTO t_filter SELECT number, number * 7 FROM numbers(1000000);
INSERT INTO t_prewhere SELECT number, number * 7, number FROM numbers(1000000);
INSERT INTO t_folded SELECT number, number * 7 FROM numbers(1000000);
INSERT INTO t_plan_based SELECT number, number * 7 FROM numbers(1000000);

-- Ignoring the thresholds would apply the plan with parallel replicas, whose lambda is not compiled with plan-based parallel replicas.
SET enable_parallel_replicas = 1, max_parallel_replicas = 3, automatic_parallel_replicas_ignore_thresholds = 0,
    cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost',
    parallel_replicas_for_non_replicated_merge_tree = 1, parallel_replicas_local_plan = 1,
    automatic_parallel_replicas_min_bytes_per_replica = 1, max_threads = 16, use_query_condition_cache = 0,
    automatic_parallel_replicas_undecided_retry_after_executions = 0;

SELECT k % 10 AS g, count() FROM t_filter WHERE arrayExists(x -> x > k AND (v * 3 + k * 5) % 11 > 2, [k + 1]) GROUP BY g
FORMAT Null SETTINGS optimize_move_to_prewhere = 0, automatic_parallel_replicas_mode = 2, compile_expressions = 0, log_comment = '05999_key_filter_collect';
SELECT k % 10 AS g, count() FROM t_filter WHERE arrayExists(x -> x > k AND (v * 3 + k * 5) % 11 > 2, [k + 1]) GROUP BY g
FORMAT Null SETTINGS optimize_move_to_prewhere = 0, automatic_parallel_replicas_mode = 1, compile_expressions = 1, min_count_to_compile_expression = 0, log_comment = '05999_key_filter_compiled';
SELECT k % 10 AS g, count() FROM t_filter WHERE arrayExists(x -> x > k AND (v * 3 + k * 5) % 11 > 2, [k + 1]) GROUP BY g
FORMAT Null SETTINGS optimize_move_to_prewhere = 0, automatic_parallel_replicas_mode = 1, compile_expressions = 0, log_comment = '05999_key_filter_interpreted';

SELECT k % 10 AS g, sum(w) FROM t_prewhere WHERE arrayExists(x -> x > k AND (v * 3 + k * 5) % 11 > 2, [k + 1]) GROUP BY g
FORMAT Null SETTINGS optimize_move_to_prewhere = 1, automatic_parallel_replicas_mode = 2, compile_expressions = 0, log_comment = '05999_key_prewhere_collect';
SELECT k % 10 AS g, sum(w) FROM t_prewhere WHERE arrayExists(x -> x > k AND (v * 3 + k * 5) % 11 > 2, [k + 1]) GROUP BY g
FORMAT Null SETTINGS optimize_move_to_prewhere = 1, automatic_parallel_replicas_mode = 1, compile_expressions = 1, min_count_to_compile_expression = 0, log_comment = '05999_key_prewhere_compiled';
SELECT k % 10 AS g, sum(w) FROM t_prewhere WHERE arrayExists(x -> x > k AND (v * 3 + k * 5) % 11 > 2, [k + 1]) GROUP BY g
FORMAT Null SETTINGS optimize_move_to_prewhere = 1, automatic_parallel_replicas_mode = 1, compile_expressions = 0, log_comment = '05999_key_prewhere_interpreted';

SELECT k % 10 AS g, count() FROM t_folded WHERE arrayExists(x -> (x * 3 + 5) % 11 > 2, [k, v]) GROUP BY g
FORMAT Null SETTINGS automatic_parallel_replicas_mode = 2, compile_expressions = 0, log_comment = '05999_key_folded_collect';
SELECT k % 10 AS g, count() FROM t_folded WHERE arrayExists(x -> (x * 3 + 5) % 11 > 2, [k, v]) GROUP BY g
FORMAT Null SETTINGS automatic_parallel_replicas_mode = 1, compile_expressions = 1, min_count_to_compile_expression = 0, log_comment = '05999_key_folded_compiled';
SELECT k % 10 AS g, count() FROM t_folded WHERE arrayExists(x -> (x * 3 + 5) % 11 > 2, [k, v]) GROUP BY g
FORMAT Null SETTINGS automatic_parallel_replicas_mode = 1, compile_expressions = 0, log_comment = '05999_key_folded_interpreted';

-- Plan-based parallel replicas keep the lambda uncompiled only in the plan with parallel replicas, so the two plans must match on the body as built.
SELECT k % 10 AS g, count() FROM t_plan_based WHERE arrayExists(x -> (x * 3 + 5) % 11 > 2, [k, v]) GROUP BY g
FORMAT Null SETTINGS parallel_replicas_plan_based = 1, automatic_parallel_replicas_remember_boundary = 0, automatic_parallel_replicas_mode = 2, compile_expressions = 0, log_comment = '05999_key_plan_based_collect';
SELECT k % 10 AS g, count() FROM t_plan_based WHERE arrayExists(x -> (x * 3 + 5) % 11 > 2, [k, v]) GROUP BY g
FORMAT Null SETTINGS parallel_replicas_plan_based = 1, automatic_parallel_replicas_remember_boundary = 0, automatic_parallel_replicas_mode = 1, compile_expressions = 1, min_count_to_compile_expression = 0, log_comment = '05999_key_plan_based_compiled';
SELECT k % 10 AS g, count() FROM t_plan_based WHERE arrayExists(x -> (x * 3 + 5) % 11 > 2, [k, v]) GROUP BY g
FORMAT Null SETTINGS parallel_replicas_plan_based = 1, automatic_parallel_replicas_remember_boundary = 0, automatic_parallel_replicas_mode = 1, compile_expressions = 0, log_comment = '05999_key_plan_based_interpreted';

SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;
SYSTEM FLUSH LOGS query_log;
SELECT log_comment,
       ProfileEvents['AutoParallelReplicasNoStatistics'] AS no_statistics,
       ProfileEvents['AutoParallelReplicasCostModelEvaluated'] > 0 AS decided,
       ProfileEvents['CompiledFunctionExecute'] > 0 AS jit,
       ProfileEvents['AutoParallelReplicasPlansNotComparable'] AS not_comparable
FROM system.query_log
WHERE event_date >= yesterday() AND type = 'QueryFinish' AND current_database = currentDatabase()
  AND startsWith(log_comment, '05999_key_')
ORDER BY event_time_microseconds
FORMAT TSVWithNames;

DROP TABLE t_filter;
DROP TABLE t_prewhere;
DROP TABLE t_folded;
DROP TABLE t_plan_based;
