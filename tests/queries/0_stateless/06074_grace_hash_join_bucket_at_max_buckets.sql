-- A bucket that another split would take past `grace_hash_join_max_buckets` keeps its rows in memory over the spill
-- threshold.

SET join_algorithm = 'grace_hash', hash_join_layout = 'serial', grace_hash_join_initial_buckets = 1, max_threads = 1;
SET max_block_size = 8192, max_bytes_ratio_before_external_join = 0, max_bytes_before_external_join = 3000000;
SET max_memory_usage = 134217728;
SET query_plan_join_swap_table = 0, enable_join_runtime_filters = 0, collect_hash_table_stats_during_joins = 0;

SELECT count(), sum(r.v)
FROM numbers(1) AS l INNER JOIN (SELECT number, number AS v FROM numbers(600000)) AS r USING (number)
SETTINGS grace_hash_join_max_buckets = 1;

-- One split, then the bucket in memory stays.
SELECT count(), sum(r.v)
FROM numbers(1000) AS l INNER JOIN (SELECT number, number AS v FROM numbers(600000)) AS r USING (number)
SETTINGS grace_hash_join_max_buckets = 2, log_comment = '06074_one_split';

-- The results above are also right without a split, so check that the split wrote the half it moved out to disk.
SYSTEM FLUSH LOGS query_log;

SELECT 'one split wrote to disk', ProfileEvents['ExternalJoinUncompressedBytes'] > 0
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = '06074_one_split';
