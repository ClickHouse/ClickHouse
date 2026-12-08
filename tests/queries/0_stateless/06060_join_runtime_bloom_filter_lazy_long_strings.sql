-- Matching `String` values must pass the filter on both sides of the 16-byte packing boundary.

SET enable_analyzer = 1;
SET enable_join_runtime_filters = 1, join_runtime_filter_min_probe_rows = 0;
SET join_runtime_filter_exact_values_limit = 10000;
-- The 4 KiB stream filter is too small for the build keys.
SET join_runtime_bloom_filter_bytes = 4096;
SET join_runtime_filter_size_from_hash_table_stats = 0;
SET query_plan_join_swap_table = 0, query_plan_optimize_join_order_randomize = 0;
SET query_plan_optimize_join_order_limit = 10;
SET join_algorithm = 'hash', join_use_nulls = 0;
SET enable_packed_string_keys_in_hash_join = 1, min_rows_for_packed_string_keys_in_hash_join = 0;
SET enable_parallel_replicas = 0;
SET max_threads = 4;
-- Small blocks, and granules no larger than them, let the join decide after a few probe rows, so most rows are left to filter.
SET max_block_size = 8192;

DROP TABLE IF EXISTS lazy_long_probe;
DROP TABLE IF EXISTS lazy_long_build;

CREATE TABLE lazy_long_probe (m UInt64, s String, lcs LowCardinality(String)) ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 8192;

INSERT INTO lazy_long_probe
SELECT m, s, s
FROM (SELECT (number * 7919) % 200000 AS m, concat(toString(m * 1013), repeat('x', [0, 8, 16, 40][m % 4 + 1])) AS s FROM numbers(200000));

CREATE TABLE lazy_long_build (m UInt64, s String, lcs LowCardinality(String), v UInt64) ENGINE = MergeTree ORDER BY tuple();

INSERT INTO lazy_long_build
SELECT m, s, s, number
FROM (SELECT 198000 + number AS m, concat(toString(m * 1013), repeat('x', [0, 8, 16, 40][m % 4 + 1])) AS s, number FROM numbers(20000));

SELECT 'INNER s', 0, count(), sum(cityHash64(p.m, b.v)) FROM lazy_long_probe AS p INNER JOIN lazy_long_build AS b ON p.s = b.s SETTINGS join_runtime_bloom_filter_lazy = 0, log_comment = 'lazy_long_inner_s_0';
SELECT 'INNER s', 1, count(), sum(cityHash64(p.m, b.v)) FROM lazy_long_probe AS p INNER JOIN lazy_long_build AS b ON p.s = b.s SETTINGS join_runtime_bloom_filter_lazy = 1, log_comment = 'lazy_long_inner_s_1';
SELECT 'LEFT SEMI s', 0, count(), sum(cityHash64(p.m)) FROM lazy_long_probe AS p LEFT SEMI JOIN lazy_long_build AS b ON p.s = b.s SETTINGS join_runtime_bloom_filter_lazy = 0, log_comment = 'lazy_long_left_semi_s_0';
SELECT 'LEFT SEMI s', 1, count(), sum(cityHash64(p.m)) FROM lazy_long_probe AS p LEFT SEMI JOIN lazy_long_build AS b ON p.s = b.s SETTINGS join_runtime_bloom_filter_lazy = 1, log_comment = 'lazy_long_left_semi_s_1';
SELECT 'RIGHT ANTI s', 0, count(), sum(cityHash64(b.m, b.v)) FROM lazy_long_probe AS p RIGHT ANTI JOIN lazy_long_build AS b ON p.s = b.s SETTINGS join_runtime_bloom_filter_lazy = 0, log_comment = 'lazy_long_right_anti_s_0';
SELECT 'RIGHT ANTI s', 1, count(), sum(cityHash64(b.m, b.v)) FROM lazy_long_probe AS p RIGHT ANTI JOIN lazy_long_build AS b ON p.s = b.s SETTINGS join_runtime_bloom_filter_lazy = 1, log_comment = 'lazy_long_right_anti_s_1';
SELECT 'INNER lcs', 0, count(), sum(cityHash64(p.m, b.v)) FROM lazy_long_probe AS p INNER JOIN lazy_long_build AS b ON p.lcs = b.lcs SETTINGS join_runtime_bloom_filter_lazy = 0, log_comment = 'lazy_long_inner_lcs_0';
SELECT 'INNER lcs', 1, count(), sum(cityHash64(p.m, b.v)) FROM lazy_long_probe AS p INNER JOIN lazy_long_build AS b ON p.lcs = b.lcs SETTINGS join_runtime_bloom_filter_lazy = 1, log_comment = 'lazy_long_inner_lcs_1';
SELECT 'parallel layout INNER s', 0, count(), sum(cityHash64(p.m, b.v)) FROM lazy_long_probe AS p INNER JOIN lazy_long_build AS b ON p.s = b.s SETTINGS join_runtime_bloom_filter_lazy = 0, hash_join_layout = 'parallel', log_comment = 'lazy_long_parallel_layout_inner_s_0';
SELECT 'parallel layout INNER s', 1, count(), sum(cityHash64(p.m, b.v)) FROM lazy_long_probe AS p INNER JOIN lazy_long_build AS b ON p.s = b.s SETTINGS join_runtime_bloom_filter_lazy = 1, hash_join_layout = 'parallel', log_comment = 'lazy_long_parallel_layout_inner_s_1';
SELECT 'parallel_hash INNER s', 0, count(), sum(cityHash64(p.m, b.v)) FROM lazy_long_probe AS p INNER JOIN lazy_long_build AS b ON p.s = b.s SETTINGS join_runtime_bloom_filter_lazy = 0, join_algorithm = 'parallel_hash', log_comment = 'lazy_long_parallel_hash_inner_s_0';
SELECT 'parallel_hash INNER s', 1, count(), sum(cityHash64(p.m, b.v)) FROM lazy_long_probe AS p INNER JOIN lazy_long_build AS b ON p.s = b.s SETTINGS join_runtime_bloom_filter_lazy = 1, join_algorithm = 'parallel_hash', log_comment = 'lazy_long_parallel_hash_inner_s_1';
SELECT 'grace_hash INNER s', 0, count(), sum(cityHash64(p.m, b.v)) FROM lazy_long_probe AS p INNER JOIN lazy_long_build AS b ON p.s = b.s SETTINGS join_runtime_bloom_filter_lazy = 0, join_algorithm = 'grace_hash', grace_hash_join_initial_buckets = 2, log_comment = 'lazy_long_grace_hash_inner_s_0';
SELECT 'grace_hash INNER s', 1, count(), sum(cityHash64(p.m, b.v)) FROM lazy_long_probe AS p INNER JOIN lazy_long_build AS b ON p.s = b.s SETTINGS join_runtime_bloom_filter_lazy = 1, join_algorithm = 'grace_hash', grace_hash_join_initial_buckets = 2, log_comment = 'lazy_long_grace_hash_inner_s_1';

SELECT '-- profile events: queries, deferred, built, not built';
SYSTEM FLUSH LOGS query_log;
SELECT log_comment, count(), countIf(ProfileEvents['RuntimeFilterBloomFiltersDeferredToHashTable'] > 0),
    sum(ProfileEvents['RuntimeFilterHashTableBloomFiltersBuilt']),
    sum(ProfileEvents['RuntimeFilterHashTableBloomFiltersNotBuilt'])
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND event_date >= yesterday() AND log_comment LIKE 'lazy_long%'
GROUP BY log_comment
ORDER BY log_comment;

DROP TABLE lazy_long_probe;
DROP TABLE lazy_long_build;
