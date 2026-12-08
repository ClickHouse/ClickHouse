-- With `join_runtime_bloom_filter_lazy`, a join on two keys builds the Bloom filters of its key columns only if the probe
-- side has at least 6 rows per build key. A join on one key has no such limit. The probe side has 2M rows, so 200000
-- build keys give 10 rows per key and 400000 build keys give 5.

SET enable_analyzer = 1;
SET enable_join_runtime_filters = 1, join_runtime_filter_min_probe_rows = 0;
SET join_runtime_filter_exact_values_limit = 10000;
SET join_runtime_bloom_filter_bytes = 4096;
SET join_runtime_filter_size_from_hash_table_stats = 0;
SET query_plan_join_swap_table = 0, query_plan_optimize_join_order_randomize = 0;
-- The join order optimization gives the join its estimate of the probe rows.
SET query_plan_optimize_join_order_limit = 10;
SET join_algorithm = 'hash', join_use_nulls = 0;
SET enable_parallel_replicas = 0;
SET max_threads = 4;
-- The first decision comes after the first probed block, and the rows probed until then do not count as left to filter.
SET max_block_size = 8192;
-- Without statistics the estimates come from the hint.
SET use_statistics = 0, use_hash_table_stats_for_join_reordering = 0, collect_hash_table_stats_during_joins = 0;
SET param__internal_join_table_stat_hints = '{"lazy_rows_probe": {"cardinality": 2000000}, "lazy_rows_build_200k": {"cardinality": 200000}, "lazy_rows_build_400k": {"cardinality": 400000}}';

DROP TABLE IF EXISTS lazy_rows_probe;
DROP TABLE IF EXISTS lazy_rows_build_200k;
DROP TABLE IF EXISTS lazy_rows_build_400k;

-- Distinct keys in a shuffled order, so that each probe block has 1 % of rows that match.
CREATE TABLE lazy_rows_probe (m UInt64, k UInt64, k2 UInt64) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO lazy_rows_probe SELECT m, m * 1013, m * 7 + 3 FROM (SELECT (number * 7919) % 2000000 AS m FROM numbers(2000000));

CREATE TABLE lazy_rows_build_200k (m UInt64, k UInt64, k2 UInt64) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO lazy_rows_build_200k SELECT m, m * 1013, m * 7 + 3 FROM (SELECT 1980000 + number AS m FROM numbers(200000));

CREATE TABLE lazy_rows_build_400k (m UInt64, k UInt64, k2 UInt64) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO lazy_rows_build_400k SELECT m, m * 1013, m * 7 + 3 FROM (SELECT 1980000 + number AS m FROM numbers(400000));

SELECT 'two keys, 10 rows per key', 0, count(), sum(cityHash64(p.m, b.m)) FROM lazy_rows_probe AS p INNER JOIN lazy_rows_build_200k AS b ON p.k = b.k AND p.k2 = b.k2 SETTINGS join_runtime_bloom_filter_lazy = 0, log_comment = 'lazy_rows_two_keys_10_0';
SELECT 'two keys, 10 rows per key', 1, count(), sum(cityHash64(p.m, b.m)) FROM lazy_rows_probe AS p INNER JOIN lazy_rows_build_200k AS b ON p.k = b.k AND p.k2 = b.k2 SETTINGS join_runtime_bloom_filter_lazy = 1, log_comment = 'lazy_rows_two_keys_10_1';
SELECT 'two keys, 5 rows per key', 0, count(), sum(cityHash64(p.m, b.m)) FROM lazy_rows_probe AS p INNER JOIN lazy_rows_build_400k AS b ON p.k = b.k AND p.k2 = b.k2 SETTINGS join_runtime_bloom_filter_lazy = 0, log_comment = 'lazy_rows_two_keys_5_0';
SELECT 'two keys, 5 rows per key', 1, count(), sum(cityHash64(p.m, b.m)) FROM lazy_rows_probe AS p INNER JOIN lazy_rows_build_400k AS b ON p.k = b.k AND p.k2 = b.k2 SETTINGS join_runtime_bloom_filter_lazy = 1, log_comment = 'lazy_rows_two_keys_5_1';
SELECT 'one key, 5 rows per key', 0, count(), sum(cityHash64(p.m, b.m)) FROM lazy_rows_probe AS p INNER JOIN lazy_rows_build_400k AS b ON p.k = b.k SETTINGS join_runtime_bloom_filter_lazy = 0, log_comment = 'lazy_rows_one_key_5_0';
SELECT 'one key, 5 rows per key', 1, count(), sum(cityHash64(p.m, b.m)) FROM lazy_rows_probe AS p INNER JOIN lazy_rows_build_400k AS b ON p.k = b.k SETTINGS join_runtime_bloom_filter_lazy = 1, log_comment = 'lazy_rows_one_key_5_1';

SELECT '-- profile events: queries, deferred, built, not built';
SYSTEM FLUSH LOGS query_log;
SELECT log_comment, count(), countIf(ProfileEvents['RuntimeFilterBloomFiltersDeferredToHashTable'] > 0),
    sum(ProfileEvents['RuntimeFilterHashTableBloomFiltersBuilt']),
    sum(ProfileEvents['RuntimeFilterHashTableBloomFiltersNotBuilt'])
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND event_date >= yesterday() AND log_comment LIKE 'lazy_rows_%'
GROUP BY log_comment
ORDER BY log_comment;

DROP TABLE lazy_rows_probe;
DROP TABLE lazy_rows_build_200k;
DROP TABLE lazy_rows_build_400k;
