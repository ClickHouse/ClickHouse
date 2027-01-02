-- Tags: no-parallel, no-random-detach
-- Tag no-parallel: the query condition cache is server-wide, and an ATTACH TABLE of any MergeTree table in a concurrent test clears it
-- Tag no-random-detach: the test counts the entries of the query condition cache, and the ATTACH TABLE before a query clears it

-- With plan-based parallel replicas, the replicas get a plan fragment that has the join runtime filters already. The query condition
-- cache must be used for the static WHERE conditions of the probe side as without parallel replicas.
-- Each case uses its own conditions, so it has its own cache entries.

SET enable_analyzer = 1;
SET enable_parallel_replicas = 1, automatic_parallel_replicas_mode = 0, parallel_replicas_plan_based = 1, max_parallel_replicas = 3;
SET cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost', parallel_replicas_for_non_replicated_merge_tree = 1;
SET parallel_replicas_min_number_of_rows_per_replica = 0, parallel_replicas_local_plan = 1;
SET use_query_condition_cache = 1;
SET enable_join_runtime_filters = 1, join_runtime_filter_min_probe_rows = 0;
SET optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1, enable_multiple_prewhere_read_steps = 1;
SET join_algorithm = 'hash', query_plan_join_swap_table = 0, query_plan_optimize_join_order_randomize = 0;
SET max_bytes_before_external_join = 0, max_bytes_ratio_before_external_join = 0;

-- The columns of the conditions are not in the sorting key, so only the query condition cache can skip granules of `probe`.
CREATE TABLE probe (k UInt64, pad String) ENGINE = MergeTree ORDER BY tuple()
SETTINGS index_granularity = 128, add_minmax_index_for_numeric_columns = 0;
INSERT INTO probe SELECT number, repeat('x', 16) FROM numbers(100000);
CREATE TABLE build (k UInt64) ENGINE = MergeTree ORDER BY k;
INSERT INTO build VALUES (7), (100), (5000), (12345), (70000), (101), (5001), (70001), (102), (5002), (70002);

SELECT 'with the local plan';
SELECT count(), sum(length(p.pad)) FROM probe AS p INNER JOIN build AS b ON p.k = b.k WHERE p.k IN (100, 5000, 70000)
SETTINGS log_comment = 'qcc_pb_local_plan_1';
SELECT count(), sum(length(p.pad)) FROM probe AS p INNER JOIN build AS b ON p.k = b.k WHERE p.k IN (100, 5000, 70000)
SETTINGS log_comment = 'qcc_pb_local_plan_2';

SELECT 'only remote replicas';
SELECT count(), sum(length(p.pad)) FROM probe AS p INNER JOIN build AS b ON p.k = b.k WHERE p.k IN (101, 5001, 70001)
SETTINGS parallel_replicas_local_plan = 0, log_comment = 'qcc_pb_remote_1';
SELECT count(), sum(length(p.pad)) FROM probe AS p INNER JOIN build AS b ON p.k = b.k WHERE p.k IN (101, 5001, 70001)
SETTINGS parallel_replicas_local_plan = 0, log_comment = 'qcc_pb_remote_2';

SELECT 'the runtime filter of an ANTI join';
SELECT count(), sum(length(p.pad)) FROM probe AS p LEFT ANTI JOIN build AS b ON p.k = b.k WHERE p.k IN (102, 5003, 70003)
SETTINGS log_comment = 'qcc_pb_anti_1';
SELECT count(), sum(length(p.pad)) FROM probe AS p LEFT ANTI JOIN build AS b ON p.k = b.k WHERE p.k IN (102, 5003, 70003)
SETTINGS log_comment = 'qcc_pb_anti_2';

SELECT 'no condition but the runtime filter';
SELECT count(), sum(length(p.pad)) FROM probe AS p INNER JOIN build AS b ON p.k = b.k;
SELECT count(), sum(length(p.pad)) FROM probe AS p LEFT ANTI JOIN build AS b ON p.k = b.k;

SELECT 'granules emptied by the runtime filter alone are not recorded';
-- 5004 and 70004 are not on the build side. The plain read consults the entry of the join.
SELECT count(), sum(length(p.pad)) FROM probe AS p INNER JOIN build AS b ON p.k = b.k WHERE p.k IN (7, 5004, 70004)
SETTINGS max_block_size = 128, join_runtime_filter_pass_ratio_threshold_for_disabling = 1;
SELECT count() FROM probe WHERE k IN (7, 5004, 70004) SETTINGS enable_parallel_replicas = 0;

SELECT 'ORDER BY ... LIMIT with another build side';
-- The threshold of the first query depends on the rows of `top_build`, so its entries must not be used by the second one.
CREATE TABLE top_build (k UInt64) ENGINE = MergeTree ORDER BY k;
INSERT INTO top_build SELECT number FROM numbers(10);
SELECT p.k FROM probe AS p LEFT SEMI JOIN top_build AS b ON p.k = b.k WHERE p.pad != 'y' ORDER BY p.k LIMIT 3
SETTINGS query_plan_max_limit_for_top_k_optimization = 1000, use_top_k_dynamic_filtering = 1, use_query_condition_cache_for_top_k = 1;
TRUNCATE TABLE top_build;
INSERT INTO top_build SELECT 90000 + number FROM numbers(10);
SELECT p.k FROM probe AS p LEFT SEMI JOIN top_build AS b ON p.k = b.k WHERE p.pad != 'y' ORDER BY p.k LIMIT 3
SETTINGS query_plan_max_limit_for_top_k_optimization = 1000, use_top_k_dynamic_filtering = 1, use_query_condition_cache_for_top_k = 1;

SELECT 'pruned reads';
SYSTEM FLUSH LOGS query_log;
-- `read_rows` of the initial query includes the rows that the replicas read.
SELECT log_comment, read_rows < 10000 AS pruned
FROM system.query_log
WHERE event_date >= yesterday() AND event_time >= now() - 600 AND type = 'QueryFinish' AND is_initial_query
    AND current_database = currentDatabase() AND log_comment LIKE 'qcc\_pb\_%'
ORDER BY log_comment
SETTINGS enable_parallel_replicas = 0;

DROP TABLE probe;
DROP TABLE build;
DROP TABLE top_build;
