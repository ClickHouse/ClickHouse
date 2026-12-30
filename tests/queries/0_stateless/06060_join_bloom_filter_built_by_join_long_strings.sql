-- Matching `String` values must pass the filter on both sides of the 16-byte packing boundary.

SET enable_join_runtime_filters = 1, join_runtime_filter_min_probe_rows = 0;
-- Pin (randomized in CI):
-- With a limit of 1.0 the stream filter always fits, so the join never takes it over.
SET join_runtime_bloom_filter_max_ratio_of_set_bits = 0.7;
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
-- Small blocks and granules leave most of the probe input to read after the filter is built.
SET max_block_size = 8192;

DROP TABLE IF EXISTS join_bloom_long_probe;
DROP TABLE IF EXISTS join_bloom_long_build;

-- 0.1% of the 2,000,000 probe keys match. With far fewer probe rows, the filter would not pay for its build.
CREATE TABLE join_bloom_long_probe (m UInt64, s String, lcs LowCardinality(String)) ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 8192;

INSERT INTO join_bloom_long_probe
SELECT m, s, s
FROM (SELECT (number * 7919) % 2000000 AS m, concat(toString(m * 1013), repeat('x', [0, 5, 6, 40][m % 4 + 1])) AS s FROM numbers(2000000));

CREATE TABLE join_bloom_long_build (m UInt64, s String, lcs LowCardinality(String), v UInt64) ENGINE = MergeTree ORDER BY tuple();

INSERT INTO join_bloom_long_build
SELECT m, s, s, number
FROM (SELECT 1998000 + number AS m, concat(toString(m * 1013), repeat('x', [0, 5, 6, 40][m % 4 + 1])) AS s, number FROM numbers(20000));

SELECT 'INNER s', count(), sum(cityHash64(p.m, b.v)) FROM join_bloom_long_probe AS p INNER JOIN join_bloom_long_build AS b ON p.s = b.s SETTINGS log_comment = 'join_bloom_long_inner_s';
SELECT 'LEFT SEMI s', count(), sum(cityHash64(p.m)) FROM join_bloom_long_probe AS p LEFT SEMI JOIN join_bloom_long_build AS b ON p.s = b.s SETTINGS log_comment = 'join_bloom_long_left_semi_s';
SELECT 'RIGHT ANTI s', count(), sum(cityHash64(b.m, b.v)) FROM join_bloom_long_probe AS p RIGHT ANTI JOIN join_bloom_long_build AS b ON p.s = b.s SETTINGS log_comment = 'join_bloom_long_right_anti_s';
SELECT 'INNER lcs', count(), sum(cityHash64(p.m, b.v)) FROM join_bloom_long_probe AS p INNER JOIN join_bloom_long_build AS b ON p.lcs = b.lcs SETTINGS log_comment = 'join_bloom_long_inner_lcs';
SELECT 'parallel layout INNER s', count(), sum(cityHash64(p.m, b.v)) FROM join_bloom_long_probe AS p INNER JOIN join_bloom_long_build AS b ON p.s = b.s SETTINGS join_algorithm = 'parallel_hash', hash_join_layout = 'parallel', log_comment = 'join_bloom_long_parallel_layout_inner_s';
SELECT 'grace_hash INNER s', count(), sum(cityHash64(p.m, b.v)) FROM join_bloom_long_probe AS p INNER JOIN join_bloom_long_build AS b ON p.s = b.s SETTINGS join_algorithm = 'grace_hash', grace_hash_join_initial_buckets = 2, log_comment = 'join_bloom_long_grace_hash_inner_s';

SELECT '-- profile events: queries, left to the join, built, not built';
SYSTEM FLUSH LOGS query_log;
SELECT log_comment, count(), countIf(ProfileEvents['RuntimeFiltersLeftToJoinBloomFilter'] > 0),
    sum(ProfileEvents['RuntimeFilterJoinBloomFiltersBuilt']),
    sum(ProfileEvents['RuntimeFilterJoinBloomFiltersDeclinedByCost'] + ProfileEvents['RuntimeFilterJoinBloomFiltersDeclinedByFillLimit'])
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND event_date >= yesterday() AND log_comment LIKE 'join_bloom_long%'
GROUP BY log_comment
ORDER BY log_comment;

DROP TABLE join_bloom_long_probe;
DROP TABLE join_bloom_long_build;
