-- A hash join skips the Bloom filter whose build would take more than `max_bytes_in_join`, and returns the same result.

SET enable_join_runtime_filters = 1, join_runtime_filter_min_probe_rows = 0;
SET join_runtime_filter_exact_values_limit = 1000;
SET join_runtime_filter_size_from_hash_table_stats = 0;
-- With `forced` the join builds at the first probe batch whatever the match rate, so only the memory limit declines.
SET join_runtime_bloom_filter_bytes = 4096, join_runtime_bloom_filter_built_by_join = 'forced';
SET query_plan_join_swap_table = 0, query_plan_optimize_join_order_randomize = 0;
SET join_algorithm = 'hash', hash_join_layout = 'serial', enable_join_key_only_hash_tables = 1;
-- Without a spill threshold, `max_bytes_in_join` is the limit of the build.
SET max_bytes_before_external_join = 0, max_bytes_ratio_before_external_join = 0;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;
-- The bound on the build counts a scratch array for each of up to 8 threads.
SET max_threads = 8;

DROP TABLE IF EXISTS join_bloom_memory_probe;
DROP TABLE IF EXISTS join_bloom_memory_build;

-- 1% of the 200,000 probe keys match.
CREATE TABLE join_bloom_memory_probe (m UInt64, k UInt64) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO join_bloom_memory_probe SELECT m, m * 1013 FROM (SELECT (number * 7919) % 200000 AS m FROM numbers(200000));

-- 8,000 keys overflow the exact set. A `LEFT SEMI` join that selects no right column keeps only the keys, in a hash table of
-- 128 KiB, while the bound on building their 16 KiB filter, with a 32 KiB scratch array for each of 8 threads, is over 256 KiB.
-- Multiplying by 1013 keeps the keys sparse: the join builds no filter for a direct-addressed hash table.
CREATE TABLE join_bloom_memory_build (k UInt64) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO join_bloom_memory_build SELECT (198000 + number) * 1013 FROM numbers(8000);

SELECT 'over the limit', count(), sum(p.m) FROM join_bloom_memory_probe AS p LEFT SEMI JOIN join_bloom_memory_build AS b ON p.k = b.k
SETTINGS max_bytes_in_join = '256Ki', log_comment = 'join_bloom_memory_over_limit';
SELECT 'within the limit', count(), sum(p.m) FROM join_bloom_memory_probe AS p LEFT SEMI JOIN join_bloom_memory_build AS b ON p.k = b.k
SETTINGS max_bytes_in_join = '64Mi', log_comment = 'join_bloom_memory_within_limit';

SYSTEM FLUSH LOGS query_log;

SELECT '-- profile events: left to the join, built, declined by cost, declined by memory, not built for the table';
SELECT log_comment, ProfileEvents['RuntimeFiltersLeftToJoinBloomFilter'] > 0,
    ProfileEvents['RuntimeFilterJoinBloomFiltersBuilt'],
    ProfileEvents['RuntimeFilterJoinBloomFiltersDeclinedByCost'],
    ProfileEvents['RuntimeFilterJoinBloomFiltersDeclinedByMemory'],
    ProfileEvents['RuntimeFilterJoinBloomFiltersNotBuiltForTable']
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND event_date >= yesterday()
    AND log_comment LIKE 'join_bloom_memory_%'
ORDER BY log_comment;

DROP TABLE join_bloom_memory_probe;
DROP TABLE join_bloom_memory_build;
