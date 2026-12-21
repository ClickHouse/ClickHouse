-- The build has 20,000 keys. Its billion-row estimate would allocate more than 1 GiB without a cap.

SET enable_join_runtime_filters = 1, join_runtime_filter_min_probe_rows = 0;
-- Pin (randomized in CI):
-- With a limit of 1.0 the stream filter always fits, so the join never takes it over.
SET join_runtime_bloom_filter_max_ratio_of_set_bits = 0.7;
SET join_runtime_filter_exact_values_limit = 10000;
SET join_runtime_bloom_filter_bytes = 4096;
SET join_runtime_filter_size_from_hash_table_stats = 0;
SET query_plan_join_swap_table = 0, query_plan_optimize_join_order_randomize = 0;
-- Join order optimization supplies the build-row estimate.
SET query_plan_optimize_join_order_limit = 10;
SET join_algorithm = 'grace_hash', grace_hash_join_initial_buckets = 2, join_use_nulls = 0;
SET enable_parallel_replicas = 0;
SET max_threads = 4;
SET max_bytes_ratio_before_external_join = 0;
SET use_statistics = 0;
SET param__internal_join_table_stat_hints = '{"join_bloom_grace_mem_build": {"cardinality": 1000000000}}';

DROP TABLE IF EXISTS join_bloom_grace_mem_probe;
DROP TABLE IF EXISTS join_bloom_grace_mem_build;

CREATE TABLE join_bloom_grace_mem_probe (k UInt64) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO join_bloom_grace_mem_probe SELECT number * 1013 FROM numbers(1000000);

CREATE TABLE join_bloom_grace_mem_build (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO join_bloom_grace_mem_build SELECT number * 800, number FROM numbers(20000);

-- Allocating the 32 MiB filter during `EXPLAIN PIPELINE` would exceed the 16 MiB allowance.
SELECT 'EXPLAIN PIPELINE', 0, count() > 0 FROM (EXPLAIN PIPELINE SELECT count() FROM join_bloom_grace_mem_probe AS p INNER JOIN join_bloom_grace_mem_build AS b ON p.k = b.k) SETTINGS enable_join_runtime_filters = 0, max_bytes_before_external_join = '64Mi', log_comment = '06062_explain_0';
SELECT 'EXPLAIN PIPELINE', 1, count() > 0 FROM (EXPLAIN PIPELINE SELECT count() FROM join_bloom_grace_mem_probe AS p INNER JOIN join_bloom_grace_mem_build AS b ON p.k = b.k) SETTINGS max_bytes_before_external_join = '64Mi', log_comment = '06062_explain_1';

-- A 1 MiB filter still holds the 20,000 keys.
SELECT 'INNER k', 0, count(), sum(cityHash64(p.k, b.v)) FROM join_bloom_grace_mem_probe AS p INNER JOIN join_bloom_grace_mem_build AS b ON p.k = b.k SETTINGS enable_join_runtime_filters = 0, max_bytes_before_external_join = '2Mi', log_comment = '06062_join_0';
SELECT 'INNER k', 1, count(), sum(cityHash64(p.k, b.v)) FROM join_bloom_grace_mem_probe AS p INNER JOIN join_bloom_grace_mem_build AS b ON p.k = b.k SETTINGS max_bytes_before_external_join = '2Mi', log_comment = '06062_join_1';

SYSTEM FLUSH LOGS query_log;

SELECT '-- profile events of the joins: queries, left to the join, built, not built';
SELECT log_comment, count(), countIf(ProfileEvents['RuntimeFiltersLeftToJoinBloomFilter'] > 0),
    sum(ProfileEvents['RuntimeFilterJoinBloomFiltersBuilt']),
    sum(ProfileEvents['RuntimeFilterJoinBloomFiltersDeclinedByFillLimit'])
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND event_date >= yesterday() AND log_comment = '06062_join_1'
GROUP BY log_comment;

SELECT '-- the filters add less than 16 MiB of peak memory';
SELECT extract(log_comment, '^06062_([a-z]+)_') AS kind,
    countIf(endsWith(log_comment, '_0')) = 1
        AND countIf(endsWith(log_comment, '_1')) = 1
        AND maxIf(toInt64(memory_usage), endsWith(log_comment, '_1'))
            - maxIf(toInt64(memory_usage), endsWith(log_comment, '_0')) < 16 * 1024 * 1024
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND event_date >= yesterday()
    AND log_comment IN ('06062_explain_0', '06062_explain_1', '06062_join_0', '06062_join_1')
GROUP BY kind
ORDER BY kind;

DROP TABLE join_bloom_grace_mem_probe;
DROP TABLE join_bloom_grace_mem_build;
