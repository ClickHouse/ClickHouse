-- `INNER ANY` and `RIGHT SEMI` join one probe row per key, but every probe row finds its key in the hash table. `auto`
-- must see that match rate and decline the Bloom filter, with the ordinary lookup and with AMAC.

SET enable_join_runtime_filters = 1, join_runtime_filter_min_probe_rows = 0;
-- Pin (randomized in CI):
-- With a limit of 1.0 the stream filter always fits, so the join never takes it over.
SET join_runtime_bloom_filter_max_ratio_of_set_bits = 0.7;
SET join_runtime_filter_exact_values_limit = 1000;
SET join_runtime_filter_size_from_hash_table_stats = 0;
SET join_runtime_bloom_filter_bytes = 4096, join_runtime_bloom_filter_built_by_join = 'auto';
SET query_plan_join_swap_table = 0, query_plan_optimize_join_order_randomize = 0;
-- Row estimates leave most of the probe to filter at the first decision, so only the match rate declines the filter.
SET query_plan_optimize_join_order_limit = 10;
SET join_algorithm = 'hash';
SET enable_parallel_replicas = 0;
SET max_threads = 4;

DROP TABLE IF EXISTS join_bloom_any_semi_probe;
DROP TABLE IF EXISTS join_bloom_any_semi_build;

-- Each key fills 10 consecutive probe rows.
CREATE TABLE join_bloom_any_semi_probe (k UInt64) ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 8192;
INSERT INTO join_bloom_any_semi_probe SELECT (198000 + intDiv(number, 10)) * 1013 FROM numbers(200000);

-- 20,000 keys overflow the exact set and the 4 KiB stream filter, so the stream leaves the filter to the join.
-- Multiplying by 1013 prevents conversion to a direct-addressed table, for which the join builds no Bloom filter.
CREATE TABLE join_bloom_any_semi_build (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO join_bloom_any_semi_build SELECT (198000 + number) * 1013, number FROM numbers(20000);

SELECT 'INNER ANY', count(), sum(b.v) FROM join_bloom_any_semi_probe AS p INNER ANY JOIN join_bloom_any_semi_build AS b ON p.k = b.k
SETTINGS enable_amac_in_hash_join = 'off', log_comment = 'join_bloom_any_semi_inner_any';
SELECT 'INNER ANY, AMAC', count(), sum(b.v) FROM join_bloom_any_semi_probe AS p INNER ANY JOIN join_bloom_any_semi_build AS b ON p.k = b.k
SETTINGS enable_amac_in_hash_join = 'on', log_comment = 'join_bloom_any_semi_inner_any_amac';
SELECT 'RIGHT SEMI', count(), sum(b.v) FROM join_bloom_any_semi_probe AS p RIGHT SEMI JOIN join_bloom_any_semi_build AS b ON p.k = b.k
SETTINGS enable_amac_in_hash_join = 'off', log_comment = 'join_bloom_any_semi_right_semi';
SELECT 'RIGHT SEMI, AMAC', count(), sum(b.v) FROM join_bloom_any_semi_probe AS p RIGHT SEMI JOIN join_bloom_any_semi_build AS b ON p.k = b.k
SETTINGS enable_amac_in_hash_join = 'on', log_comment = 'join_bloom_any_semi_right_semi_amac';

SELECT '-- profile events: AMAC used, left to the join, built, declined';
SYSTEM FLUSH LOGS query_log;
SELECT log_comment, ProfileEvents['JoinProbeAmacRows'] > 0, ProfileEvents['RuntimeFiltersLeftToJoinBloomFilter'] > 0,
    ProfileEvents['RuntimeFilterJoinBloomFiltersBuilt'], ProfileEvents['RuntimeFilterJoinBloomFiltersDeclinedByCost'] > 0
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND event_date >= yesterday() AND log_comment LIKE 'join_bloom_any_semi_%'
ORDER BY log_comment;

DROP TABLE join_bloom_any_semi_probe;
DROP TABLE join_bloom_any_semi_build;
