-- Tags: long, no-tsan
-- no-tsan: the queries run in a single thread, so TSan has nothing to check, and they are too slow under it
-- The buckets of a `parallel_hash` join switch to the Robin Hood mode when their keys are dense, see `enable_robin_hood_hash_for_dense_join_keys`.

-- 9 million keys is about 35 thousand keys per bucket, above the 32768 that a bucket of 65536 cells holds in the ordinary mode.
-- Odd numbers land in distinct cells. `hash_join_layout = 'parallel'` keeps the two-level map.
SET join_algorithm = 'parallel_hash', hash_join_layout = 'parallel', query_plan_join_swap_table = 0, max_threads = 1,
    max_bytes_before_external_join = 0, max_bytes_ratio_before_external_join = 0, enable_robin_hood_hash_for_joins = 0,
    enable_robin_hood_hash_under_memory_pressure = 0, max_rows_to_read = 0;

SELECT 'Dense keys';
SELECT count(), sum(r) FROM numbers(1000000) AS l
INNER JOIN (SELECT number * 2 + 1 AS k, number AS r FROM numbers(9000000)) AS rt ON l.number = rt.k
SETTINGS collect_hash_table_stats_during_joins = 0, log_comment = '06017_dense';

SELECT 'Random keys';
SELECT count(), sum(r) FROM (SELECT intHash64(number) AS k FROM numbers(1000000)) AS l
INNER JOIN (SELECT intHash64(number * 2 + 1) AS k, number AS r FROM numbers(9000000)) AS rt ON l.k = rt.k
SETTINGS collect_hash_table_stats_during_joins = 0, log_comment = '06017_random';

SELECT 'Dense keys without the setting';
SELECT count(), sum(r) FROM numbers(1000000) AS l
INNER JOIN (SELECT number * 2 + 1 AS k, number AS r FROM numbers(9000000)) AS rt ON l.number = rt.k
SETTINGS collect_hash_table_stats_during_joins = 0, enable_robin_hood_hash_for_dense_join_keys = 0, log_comment = '06017_dense_off';

SYSTEM FLUSH LOGS query_log;
SELECT log_comment, ProfileEvents['JoinRobinHoodBucketsForDenseKeys']
FROM system.query_log
WHERE event_date >= yesterday() AND current_database = currentDatabase() AND type = 'QueryFinish'
    AND log_comment IN ('06017_dense', '06017_random', '06017_dense_off')
ORDER BY log_comment;
