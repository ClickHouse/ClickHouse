-- Keep the default bucket counts and per-file buffer size for this memory regression.
SET grace_hash_join_initial_buckets = 1, grace_hash_join_max_buckets = 1024, temporary_files_buffer_size = 1048576;
SET max_bytes_before_external_join = 131072, max_bytes_ratio_before_external_join = 0;
SET max_threads = 1, max_block_size = 201000, max_memory_usage = '160Mi';
SET collect_hash_table_stats_during_joins = 0, query_plan_join_swap_table = 0;

SELECT count(), sum(rv)
FROM (SELECT arrayJoin([toUInt64(0), toUInt64(2), toUInt64(3)]) AS k) AS l
ALL INNER JOIN
(
    SELECT if(number < 200000, toUInt64(0), 2 + number % 2) AS k, number AS rv
    FROM numbers(201000)
) AS r USING (k)
SETTINGS join_algorithm = 'grace_hash';

SELECT count(), sum(rv)
FROM (SELECT arrayJoin([toUInt64(0), toUInt64(2), toUInt64(3)]) AS k) AS l
ALL INNER JOIN
(
    SELECT if(number < 200000, toUInt64(0), 2 + number % 2) AS k, number AS rv
    FROM numbers(201000)
) AS r USING (k)
SETTINGS join_algorithm = 'hash';
