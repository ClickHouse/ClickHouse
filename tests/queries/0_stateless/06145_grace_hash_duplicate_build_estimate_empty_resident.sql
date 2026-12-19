-- No key goes to the resident bucket, so it gives no sample of how many duplicate bytes the first-match hash table keeps.
-- The spilled bucket must not split on its logical bytes alone.
SELECT count(), sum(rv)
FROM (SELECT 64 * number AS k FROM numbers(16)) AS l
ANY LEFT JOIN (SELECT 64 * (number % 16) AS k, number AS rv FROM numbers(4000000)) AS r USING (k)
SETTINGS join_algorithm = 'grace_hash', grace_hash_join_initial_buckets = 2, grace_hash_join_max_buckets = 1024,
    max_bytes_before_external_join = '2Mi', max_bytes_ratio_before_external_join = 0, max_memory_usage = '64Mi',
    temporary_files_buffer_size = 1048576, max_threads = 1, max_block_size = 65536, query_plan_join_swap_table = 0,
    join_any_take_last_row = 0, collect_hash_table_stats_during_joins = 0, enable_adaptive_memory_spill_scheduler = 0,
    legacy_join_size_limits_trigger_spilling = 0;
