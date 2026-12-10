-- Tags: no-old-analyzer
-- no-old-analyzer: make_distributed_plan requires the analyzer.

-- With a `minmax` index on the sort column and no `WHERE`, the coordinator narrows a distributed top-K read before bucketing.
-- `use_skip_indexes_on_data_read = 0` keeps the workers from skipping granules by their own threshold, so the rows the
-- workers read show the narrowing of the coordinator alone.

DROP TABLE IF EXISTS t_top_k_dist;
CREATE TABLE t_top_k_dist (id UInt64, v UInt64, s String, INDEX v_idx v TYPE minmax GRANULARITY 1)
ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 128, index_granularity_bytes = '10Mi', min_bytes_for_wide_part = 0;
-- `v` is unique and unrelated to the sorting key.
INSERT INTO t_top_k_dist SELECT number, cityHash64(number), toString(number) FROM numbers(200000);

SET make_distributed_plan = 1, enable_parallel_replicas = 0, distributed_plan_execute_locally = 1,
    distributed_plan_max_rows_to_broadcast = 0, distributed_plan_default_reader_bucket_count = 2,
    max_threads = 2, max_block_size = 1024, use_skip_indexes = 1, use_skip_indexes_on_data_read = 0,
    use_query_condition_cache = 0, use_top_k_dynamic_filtering = 0, query_plan_optimize_lazy_materialization = 0,
    query_plan_max_limit_for_top_k_optimization = 1000;

SELECT 'no WHERE';
SELECT id, v FROM t_top_k_dist ORDER BY v LIMIT 3 SETTINGS use_skip_indexes_for_top_k = 1, log_comment = '05978_narrowed';
SELECT id, v FROM t_top_k_dist ORDER BY v LIMIT 3 SETTINGS use_skip_indexes_for_top_k = 0, log_comment = '05978_plain';
-- With the default `distributed_plan_max_rows_to_broadcast`, the narrowed read is below it, and must still reach the
-- workers with its narrowed marks.
SELECT id, v FROM t_top_k_dist ORDER BY v LIMIT 3
SETTINGS use_skip_indexes_for_top_k = 1, distributed_plan_max_rows_to_broadcast = 20000, log_comment = '05978_narrowed_small';

-- With a `WHERE` nothing is narrowed up front. The filter drops two of the three rows the query returns without it, so
-- narrowing to the granules of the unfiltered result would return the wrong rows.
SELECT 'WHERE';
SELECT id, v FROM t_top_k_dist WHERE id NOT IN (119078, 116345) ORDER BY v DESC LIMIT 3
SETTINGS use_skip_indexes_for_top_k = 1, log_comment = '05978_where';
SELECT id, v FROM t_top_k_dist WHERE id NOT IN (119078, 116345) ORDER BY v DESC LIMIT 3 SETTINGS use_skip_indexes_for_top_k = 0;

SET make_distributed_plan = 0;
SYSTEM FLUSH LOGS query_log;

-- The rows the worker tasks read, found by the initiator's query id.
SELECT initiator.log_comment, sum(tasks.read_rows) < 50000 AS reads_few_rows
FROM system.query_log AS tasks
INNER JOIN
(
    SELECT query_id, log_comment FROM system.query_log
    WHERE event_date >= yesterday() AND event_time >= now() - INTERVAL 15 MINUTE
        AND current_database = currentDatabase() AND log_comment IN ('05978_narrowed', '05978_narrowed_small', '05978_plain', '05978_where') AND type = 'QueryFinish' AND is_initial_query
) AS initiator ON tasks.initial_query_id = initiator.query_id
WHERE tasks.event_date >= yesterday() AND tasks.event_time >= now() - INTERVAL 15 MINUTE
    AND tasks.type = 'QueryFinish' AND NOT tasks.is_initial_query
GROUP BY initiator.log_comment
ORDER BY initiator.log_comment;

DROP TABLE t_top_k_dist;
