-- Under parallel replicas a read task evaluates the skip indexes over its own ranges also with top-K pruning by a
-- `minmax` index and with JOIN runtime filters, so every mark is evaluated once over all replicas.

SET use_skip_indexes = 1, use_skip_indexes_on_data_read = 1, use_query_condition_cache = 0, use_query_cache = 0;
-- With `read_overflow_mode = 'throw'`, a limit on rows to read disables applying skip indexes at data read time.
SET max_rows_to_read = 0;
SET use_skip_indexes_for_top_k = 1, use_top_k_dynamic_filtering = 1;
-- A runtime filter needs a hash join; randomized join statistics can make the planner choose a sorting merge join.
SET enable_join_runtime_filters = 1, enable_join_runtime_filters_index_analysis = 1, query_plan_join_swap_table = 0,
    join_algorithm = 'hash', query_plan_optimize_join_order_randomize = 0;

DROP TABLE IF EXISTS t_per_task_top_k_rf;
DROP TABLE IF EXISTS t_per_task_top_k_rf_keys;

CREATE TABLE t_per_task_top_k_rf
(
    id UInt64,
    v UInt64,
    msg String,
    INDEX msg_idx msg TYPE tokenbf_v1(512, 3, 0) GRANULARITY 1,
    INDEX v_idx v TYPE minmax GRANULARITY 1
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 64, index_granularity_bytes = 0, min_bytes_for_wide_part = 0;

SYSTEM STOP MERGES t_per_task_top_k_rf;
-- Three parts of 200 marks; the token is in a few marks of each, `v` does not follow `id`.
INSERT INTO t_per_task_top_k_rf SELECT number, number * 7919 % 10007, if(number % 1000 = 7, 'error needle', 'info plain') FROM numbers(0, 12800);
INSERT INTO t_per_task_top_k_rf SELECT number, number * 7919 % 10007, if(number % 1000 = 7, 'error needle', 'info plain') FROM numbers(12800, 12800);
INSERT INTO t_per_task_top_k_rf SELECT number, number * 7919 % 10007, if(number % 1000 = 7, 'error needle', 'info plain') FROM numbers(25600, 12800);

-- The build side of the join: a runtime filter on the primary key.
CREATE TABLE t_per_task_top_k_rf_keys (id UInt64) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_per_task_top_k_rf_keys SELECT number * 1000 + 7 FROM numbers(0, 38, 2);

SET enable_parallel_replicas = 0;
SELECT arrayStringConcat(groupArray(toString(id)), ',')
FROM (SELECT id FROM t_per_task_top_k_rf WHERE hasToken(msg, 'needle') ORDER BY v DESC LIMIT 5);
SELECT count(), sum(l.id)
FROM (SELECT id FROM t_per_task_top_k_rf WHERE hasToken(msg, 'needle')) AS l
INNER JOIN t_per_task_top_k_rf_keys AS r ON l.id = r.id;

-- Automatic parallel replicas would run the query in other ways as well, and count their marks too.
SET enable_parallel_replicas = 1, automatic_parallel_replicas_mode = 0, max_parallel_replicas = 3,
    parallel_replicas_for_non_replicated_merge_tree = 1, cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost';
-- Small segments without the local plan: every replica reads pieces of every part.
SET parallel_replicas_local_plan = 0, parallel_replicas_mark_segment_size = 16, use_indexes_refiner_in_read_pools = 0;

SELECT arrayStringConcat(groupArray(toString(id)), ',')
FROM (SELECT id FROM t_per_task_top_k_rf WHERE hasToken(msg, 'needle') ORDER BY v DESC LIMIT 5)
SETTINGS log_comment = '06139_top_k';
SELECT count(), sum(l.id)
FROM (SELECT id FROM t_per_task_top_k_rf WHERE hasToken(msg, 'needle')) AS l
INNER JOIN t_per_task_top_k_rf_keys AS r ON l.id = r.id
SETTINGS log_comment = '06139_runtime_filter';

SET enable_parallel_replicas = 0;
SYSTEM FLUSH LOGS query_log;

-- Every mark is evaluated once, by the task that reads it, and the runtime filter is applied while reading. The
-- replicas log their own queries. With the top-K, the initiator cancels a replica that has not finished once it has the
-- rows of the limit, which a replica sends only after all its reads.
SELECT
    i.log_comment,
    sum(q.ProfileEvents['SkipIndexesOnDataReadEvaluatedMarks'])
        = (SELECT sum(marks) FROM system.parts WHERE database = currentDatabase() AND table = 't_per_task_top_k_rf' AND active),
    i.log_comment = '06139_top_k' OR sum(q.ProfileEvents['RuntimeFilterIndexAnalysisReads']) > 0
FROM system.query_log AS q
INNER JOIN
(
    SELECT query_id, log_comment
    FROM system.query_log
    WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND is_initial_query
        AND log_comment IN ('06139_top_k', '06139_runtime_filter')
) AS i ON q.initial_query_id = i.query_id
WHERE q.event_date >= yesterday() AND q.type IN ('QueryFinish', 'ExceptionWhileProcessing')
GROUP BY i.log_comment
ORDER BY i.log_comment;

DROP TABLE t_per_task_top_k_rf;
DROP TABLE t_per_task_top_k_rf_keys;
