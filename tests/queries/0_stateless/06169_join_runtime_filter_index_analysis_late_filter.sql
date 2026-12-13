-- A part whose index read result was built before the JOIN runtime filter arrived is pruned by the tasks of
-- the part that start after it does: the result is built again for them.
--
-- In a distributed plan executed locally, the probe side is read without waiting for the build side. The build
-- side is slowed down, so the probe builds the index read result of its part without the filter. The probe is
-- slowed down too, so that it is still reading, task by task, when the filter arrives. Without the rebuild the
-- part keeps the result it started with, and nothing is pruned.

DROP TABLE IF EXISTS rf_late_fact;
DROP TABLE IF EXISTS rf_late_dim;

CREATE TABLE rf_late_fact (id UInt64, v UInt64) ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 16, index_granularity_bytes = '10Mi', min_bytes_for_wide_part = 0;
CREATE TABLE rf_late_dim (id UInt64) ENGINE = MergeTree ORDER BY id;

SYSTEM STOP MERGES rf_late_fact;
INSERT INTO rf_late_fact SELECT number, number * 2 FROM numbers(8192);
INSERT INTO rf_late_dim SELECT number * 256 FROM numbers(16);

SET enable_join_runtime_filters = 1;
SET enable_join_runtime_filters_index_analysis = 1;
SET use_skip_indexes_on_data_read = 1;
SET join_runtime_filter_min_probe_rows = 0;
SET query_plan_optimize_join_order_randomize = 0;
SET query_plan_join_swap_table = 'false';
SET use_query_condition_cache = 0;
SET enable_parallel_replicas = 0;
SET make_distributed_plan = 0;
-- Many small tasks over the one part.
SET max_threads = 2;
SET max_block_size = 64;
SET merge_tree_min_rows_for_concurrent_read = 64;
SET merge_tree_min_bytes_for_concurrent_read = 1;
SET allow_prefetched_read_pool_for_local_filesystem = 0;
SET allow_prefetched_read_pool_for_remote_filesystem = 0;
SET merge_tree_read_split_ranges_into_intersecting_and_non_intersecting_injection_probability = 0;

SELECT 'reference', count(), sum(f.v)
FROM rf_late_fact AS f INNER JOIN rf_late_dim AS d ON f.id = d.id
SETTINGS enable_join_runtime_filters = 0;

-- A local read: the probe side is not read before the build side is done, so the filter is there from the start.
SELECT 'local', count(), sum(f.v)
FROM rf_late_fact AS f INNER JOIN rf_late_dim AS d ON f.id = d.id
SETTINGS log_comment = '06169_local', enable_join_seal_gated_reading = 0;

SELECT 'distributed_plan', count(), sum(f.v)
FROM (SELECT id, v FROM rf_late_fact WHERE sleepEachRow(0.001) = 0) AS f
INNER JOIN (SELECT id FROM rf_late_dim WHERE sleepEachRow(0.05) = 0) AS d ON f.id = d.id
SETTINGS log_comment = '06169_distributed_plan', make_distributed_plan = 1, distributed_plan_execute_locally = 1,
    distributed_plan_join_runtime_filters = 1, distributed_plan_max_rows_to_broadcast = 0,
    distributed_plan_default_reader_bucket_count = 2, distributed_plan_default_shuffle_join_bucket_count = 2,
    max_rows_to_group_by = 0;

SYSTEM FLUSH LOGS query_log;

-- The tasks of a distributed plan have query log entries of their own, under the initial query id.
SELECT
    q.log_comment,
    sum(t.ProfileEvents['RuntimeFilterGranulesDropped']) > 0 AS granules_dropped
FROM system.query_log AS q
INNER JOIN system.query_log AS t ON t.initial_query_id = q.query_id
WHERE q.current_database = currentDatabase() AND q.is_initial_query AND q.type = 'QueryFinish' AND t.type = 'QueryFinish'
    AND q.event_date >= yesterday() AND t.event_date >= yesterday()
    AND q.log_comment IN ('06169_local', '06169_distributed_plan')
GROUP BY q.log_comment
ORDER BY q.log_comment;

DROP TABLE rf_late_fact;
DROP TABLE rf_late_dim;
