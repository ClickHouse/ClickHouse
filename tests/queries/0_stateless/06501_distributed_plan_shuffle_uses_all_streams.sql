-- After a shuffle, a task scatters its rows into streams by the hash of the same keys. The scatter must use other bits of
-- the hash than the shuffle, otherwise all rows of a task go to one stream.

DROP TABLE IF EXISTS t_shuffle_streams;
CREATE TABLE t_shuffle_streams (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY tuple()
SETTINGS auto_statistics_types = 'basic, uniq_v2';
SET materialize_statistics_on_insert = 1;
INSERT INTO t_shuffle_streams SELECT number % 10000, number FROM numbers(100000);

-- The local tasks of a stage share `max_threads`, so each of the 8 tasks gets 4 streams.
-- Without `max_threads_min_free_memory_per_thread = 0` a server with little free memory would lower `max_threads`.
SET make_distributed_plan = 1, enable_parallel_replicas = 0, distributed_plan_execute_locally = 1,
    distributed_plan_fallback_to_local_execution = 0, distributed_plan_default_shuffle_join_bucket_count = 8,
    distributed_plan_default_reader_bucket_count = 8, distributed_plan_optimize_exchanges = 1,
    max_threads = 32, max_threads_min_free_memory_per_thread = 0, max_rows_to_group_by = 0, max_rows_in_distinct = 0, max_bytes_in_distinct = 0,
    allow_parallel_distinct = 1, optimize_distinct_in_order = 0, optimize_read_in_order = 0;

SELECT sum(r), max(r) FROM (SELECT row_number() OVER (PARTITION BY k ORDER BY v) AS r FROM t_shuffle_streams)
SETTINGS log_processors_profiles = 1, log_comment = 'shuffle_streams_window';

-- Cascades runs the final `DISTINCT` in every task when its input is shuffled by the key of a join. The cost config makes
-- an exchange cheap, so that this plan is the cheapest one on a small table. With a limit for the spill to disk, the final
-- `DISTINCT` runs `ExternalDistinctTransform`, so the check below does not count the preliminary `DISTINCT`.
SET enable_cascades_optimizer = 1, param__internal_cascades_cluster_node_count = 8, use_statistics = 1,
    enable_join_runtime_filters = 0, query_plan_optimize_join_order_randomize = 0, query_plan_join_swap_table = 'false',
    max_bytes_before_external_distinct = 10000000000;
SET param__internal_cascades_cost_config = '{"sequential_weight":32,"network_weight":1,"exchange_fixed_overhead":1000,"work_weight":1,"row_cost":1,"hash_table_build_factor":2,"filter_column_read_weight":0,"task_start_overhead":0}';

SELECT count(), sum(k) FROM
(
    SELECT DISTINCT l.k AS k FROM t_shuffle_streams AS l INNER JOIN t_shuffle_streams AS r ON l.k = r.k WHERE l.v != r.v
)
SETTINGS log_processors_profiles = 1, log_comment = 'shuffle_streams_distinct';

SET make_distributed_plan = 0, enable_cascades_optimizer = 0;
SYSTEM FLUSH LOGS query_log, processors_profile_log;

-- One row for each query: the number of tasks after the shuffle, and whether every task used all its streams.
SELECT log_comment, count() AS tasks, min(streams) > 1 AS has_several_streams, min(busy_streams = streams) AS all_streams_are_busy
FROM
(
    SELECT
        q.log_comment AS log_comment,
        countIf(p.name IN ('WindowTransform', 'ExternalDistinctTransform')) AS streams,
        countIf(p.name IN ('WindowTransform', 'ExternalDistinctTransform') AND p.input_rows > 0) AS busy_streams
    FROM system.processors_profile_log AS p
    INNER JOIN
    (
        SELECT query_id, log_comment FROM system.query_log
        WHERE event_date >= yesterday() AND event_time >= now() - INTERVAL 10 MINUTE AND current_database = currentDatabase()
            AND log_comment LIKE 'shuffle_streams_%' AND type = 'QueryFinish' AND is_initial_query
    ) AS q ON p.initial_query_id = q.query_id
    WHERE p.event_date >= yesterday() AND p.event_time >= now() - INTERVAL 10 MINUTE
    GROUP BY q.log_comment, p.query_id
    HAVING streams > 0 AND countIf(p.name = 'ScatterByPartitionTransform') > 0 AND countIf(p.name LIKE 'MergeTree%') = 0
)
GROUP BY log_comment
ORDER BY log_comment;

DROP TABLE t_shuffle_streams;
