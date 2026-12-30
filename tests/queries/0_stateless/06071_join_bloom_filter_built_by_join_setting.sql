-- `join_runtime_bloom_filter_built_by_join` decides whether the join builds the runtime Bloom filter itself, and never changes the result.

-- The default is `auto`. `compatibility` with a version before 27.1 turns it `off`.
SELECT getSetting('join_runtime_bloom_filter_built_by_join');
SELECT getSetting('join_runtime_bloom_filter_built_by_join') SETTINGS compatibility = '26.12';
SELECT getSetting('join_runtime_bloom_filter_built_by_join') SETTINGS compatibility = '27.1';

SET enable_join_runtime_filters = 1, join_runtime_filter_min_probe_rows = 0;
-- Pin (randomized in CI):
-- With a limit of 1.0 the stream filter always fits, so the join never takes it over.
-- A 1 KiB stream filter no longer fits the keys, so the join takes it over.
SET join_runtime_bloom_filter_max_ratio_of_set_bits = 0.7, join_runtime_bloom_filter_bytes = 524288;
SET join_runtime_filter_exact_values_limit = 1000;
SET join_runtime_filter_size_from_hash_table_stats = 0;
SET query_plan_join_swap_table = 0, query_plan_optimize_join_order_randomize = 0;
-- Join order optimization estimates the build rows, so `auto` can keep a stream filter that holds them.
SET query_plan_optimize_join_order_limit = 10;
SET join_algorithm = 'hash';
SET enable_parallel_replicas = 0;
SET max_threads = 4, max_block_size = 8192;

DROP TABLE IF EXISTS join_bloom_setting_probe;
DROP TABLE IF EXISTS join_bloom_setting_build;

-- Every probe row matches.
CREATE TABLE join_bloom_setting_probe (k UInt64) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO join_bloom_setting_probe SELECT (198000 + (number * 7919) % 20000) * 1013 FROM numbers(200000);

-- 20,000 keys overflow the exact set, and fit the default 512 KiB filter but not a 4 KiB one.
-- Multiplying by 1013 prevents conversion to a direct-addressed table, for which the join builds no Bloom filter.
CREATE TABLE join_bloom_setting_build (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO join_bloom_setting_build SELECT (198000 + number) * 1013, number FROM numbers(20000);

-- `auto` leaves the filter to the join, which declines it after checking the first probe rows.
SELECT '-- small stream filter';
SELECT 'auto', count(), sum(b.v) FROM join_bloom_setting_probe AS p INNER JOIN join_bloom_setting_build AS b ON p.k = b.k
SETTINGS join_runtime_bloom_filter_bytes = 4096, join_runtime_bloom_filter_built_by_join = 'auto', log_comment = 'join_bloom_setting_small_auto';
SELECT 'forced', count(), sum(b.v) FROM join_bloom_setting_probe AS p INNER JOIN join_bloom_setting_build AS b ON p.k = b.k
SETTINGS join_runtime_bloom_filter_bytes = 4096, join_runtime_bloom_filter_built_by_join = 'forced', log_comment = 'join_bloom_setting_small_forced';
SELECT 'off', count(), sum(b.v) FROM join_bloom_setting_probe AS p INNER JOIN join_bloom_setting_build AS b ON p.k = b.k
SETTINGS join_runtime_bloom_filter_bytes = 4096, join_runtime_bloom_filter_built_by_join = 'off', log_comment = 'join_bloom_setting_small_off';

-- `auto` keeps the stream filter, because the estimated build keys fit it.
SELECT '-- default stream filter';
SELECT 'auto', count(), sum(b.v) FROM join_bloom_setting_probe AS p INNER JOIN join_bloom_setting_build AS b ON p.k = b.k
SETTINGS join_runtime_bloom_filter_built_by_join = 'auto', log_comment = 'join_bloom_setting_default_auto';
SELECT 'forced', count(), sum(b.v) FROM join_bloom_setting_probe AS p INNER JOIN join_bloom_setting_build AS b ON p.k = b.k
SETTINGS join_runtime_bloom_filter_built_by_join = 'forced', log_comment = 'join_bloom_setting_default_forced';
SELECT 'off', count(), sum(b.v) FROM join_bloom_setting_probe AS p INNER JOIN join_bloom_setting_build AS b ON p.k = b.k
SETTINGS join_runtime_bloom_filter_built_by_join = 'off', log_comment = 'join_bloom_setting_default_off';

SELECT '-- filters left to the join, built, declined';
SYSTEM FLUSH LOGS query_log;
SELECT log_comment, ProfileEvents['RuntimeFiltersLeftToJoinBloomFilter'] > 0, ProfileEvents['RuntimeFilterJoinBloomFiltersBuilt'],
    ProfileEvents['RuntimeFilterJoinBloomFiltersDeclinedByCost'] > 0
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND event_date >= yesterday() AND log_comment LIKE 'join_bloom_setting_%'
ORDER BY log_comment;

DROP TABLE join_bloom_setting_probe;
DROP TABLE join_bloom_setting_build;
