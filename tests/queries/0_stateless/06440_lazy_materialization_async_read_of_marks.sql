-- Tags: no-parallel-replicas, no-darwin
-- no-parallel-replicas: the readers of the lazy read are counted on the initiator.
-- no-darwin: the asynchronous read of MergeTree is Linux-only.

-- With `lazy_materialization_async_read_of_marks`, a lazy read of at most `max_threads` marks that has more readers
-- than the pipeline has threads reads in the IO pool (threads named `MergeTreeRead`). The main read of 782 marks
-- runs in one stream unless the minimums for a concurrent read are lowered.

SET max_threads = 4, max_threads_min_free_memory_per_thread = 0, use_query_condition_cache = 0,
    allow_asynchronous_read_from_io_pool_for_merge_tree = 0, query_plan_optimize_lazy_materialization = 1,
    query_plan_max_limit_for_lazy_materialization = 10000, log_query_threads = 1, log_processors_profiles = 1,
    merge_tree_min_rows_for_concurrent_read = 163840, merge_tree_min_bytes_for_concurrent_read = 251658240,
    merge_tree_min_rows_for_concurrent_read_for_remote_filesystem = 163840,
    merge_tree_min_bytes_for_concurrent_read_for_remote_filesystem = 251658240;

DROP TABLE IF EXISTS t_lazy_async_marks;
CREATE TABLE t_lazy_async_marks (k UInt64, s String) ENGINE = MergeTree ORDER BY k
SETTINGS index_granularity = 128, index_granularity_bytes = 0, min_bytes_for_wide_part = 0;
INSERT INTO t_lazy_async_marks SELECT number, toString(number) FROM numbers(100000) SETTINGS max_insert_threads = 1;

-- 3 marks, 3 readers, one pipeline thread: asynchronous.
SELECT groupBitXor(cityHash64(k, s)), count() FROM (SELECT k, s FROM t_lazy_async_marks ORDER BY cityHash64(k) LIMIT 3)
SETTINGS lazy_materialization_async_read_of_marks = 1, log_comment = '06440_on_3';
-- The same with the setting off.
SELECT groupBitXor(cityHash64(k, s)), count() FROM (SELECT k, s FROM t_lazy_async_marks ORDER BY cityHash64(k) LIMIT 3)
SETTINGS lazy_materialization_async_read_of_marks = 0, log_comment = '06440_off_3';
-- One reader.
SELECT groupBitXor(cityHash64(k, s)), count() FROM (SELECT k, s FROM t_lazy_async_marks ORDER BY cityHash64(k) LIMIT 1)
SETTINGS lazy_materialization_async_read_of_marks = 1, log_comment = '06440_on_point';
-- The main read runs in 4 streams, so the pipeline has a thread for each of the 3 readers.
SELECT groupBitXor(cityHash64(k, s)), count() FROM (SELECT k, s FROM t_lazy_async_marks ORDER BY cityHash64(k) LIMIT 3)
SETTINGS lazy_materialization_async_read_of_marks = 1, merge_tree_min_rows_for_concurrent_read = 1,
    merge_tree_min_bytes_for_concurrent_read = 1, merge_tree_min_rows_for_concurrent_read_for_remote_filesystem = 1,
    merge_tree_min_bytes_for_concurrent_read_for_remote_filesystem = 1, log_comment = '06440_on_multi_main';
-- 10 marks are more than `max_threads`.
SELECT groupBitXor(cityHash64(k, s)), count() FROM (SELECT k, s FROM t_lazy_async_marks ORDER BY cityHash64(k) LIMIT 10)
SETTINGS lazy_materialization_async_read_of_marks = 1, log_comment = '06440_on_10';

SYSTEM FLUSH LOGS query_log, query_thread_log, processors_profile_log;

SELECT q.log_comment, countIf(p.plan_step_name = 'LazilyReadFromMergeTree' AND startsWith(p.name, 'MergeTreeSelect')) AS readers
FROM system.query_log AS q
INNER JOIN system.processors_profile_log AS p ON p.query_id = q.query_id
WHERE q.event_date >= yesterday() AND q.event_time >= now() - INTERVAL 10 MINUTE
    AND p.event_date >= yesterday() AND p.event_time >= now() - INTERVAL 10 MINUTE
    AND q.current_database = currentDatabase() AND q.type = 'QueryFinish'
    AND q.log_comment IN ('06440_on_3', '06440_off_3', '06440_on_point', '06440_on_multi_main', '06440_on_10')
GROUP BY q.log_comment
ORDER BY q.log_comment;

SELECT q.log_comment, countIf(t.thread_name = 'MergeTreeRead') > 0 AS async
FROM system.query_log AS q
INNER JOIN system.query_thread_log AS t ON t.query_id = q.query_id
WHERE q.event_date >= yesterday() AND q.event_time >= now() - INTERVAL 10 MINUTE
    AND t.event_date >= yesterday() AND t.event_time >= now() - INTERVAL 10 MINUTE
    AND q.current_database = currentDatabase() AND q.type = 'QueryFinish'
    AND q.log_comment IN ('06440_on_3', '06440_off_3', '06440_on_point', '06440_on_multi_main', '06440_on_10')
GROUP BY q.log_comment
ORDER BY q.log_comment;

DROP TABLE t_lazy_async_marks;
