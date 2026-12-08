-- With `join_runtime_bloom_filter_lazy`, a `grace_hash` join allocates the Bloom filters of its key columns at its first
-- build block, not when the pipeline is built. The filters take at most as much memory as the hash table holds before it
-- spills: half of `max_bytes_before_external_join`. The planner estimates 10^9 build rows, so a filter sized for the
-- estimate would take 954 MiB, but the build side has 20000 keys.

SET enable_analyzer = 1;
SET enable_join_runtime_filters = 1, join_runtime_filter_min_probe_rows = 0;
SET join_runtime_filter_exact_values_limit = 10000;
SET join_runtime_bloom_filter_bytes = 4096;
SET join_runtime_filter_size_from_hash_table_stats = 0;
SET query_plan_join_swap_table = 0, query_plan_optimize_join_order_randomize = 0;
-- The join order optimization gives the join its estimate of the build rows.
SET query_plan_optimize_join_order_limit = 10;
SET join_algorithm = 'grace_hash', grace_hash_join_initial_buckets = 2, join_use_nulls = 0;
SET enable_parallel_replicas = 0;
SET max_threads = 4;
SET max_bytes_ratio_before_external_join = 0;
-- Without statistics the estimate comes from the hint.
SET use_statistics = 0;
SET param__internal_join_table_stat_hints = '{"lazy_grace_mem_build": {"cardinality": 1000000000}}';

DROP TABLE IF EXISTS lazy_grace_mem_probe;
DROP TABLE IF EXISTS lazy_grace_mem_build;

CREATE TABLE lazy_grace_mem_probe (k UInt64) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO lazy_grace_mem_probe SELECT number * 1013 FROM numbers(1000000);

CREATE TABLE lazy_grace_mem_build (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO lazy_grace_mem_build SELECT number * 800, number FROM numbers(20000);

-- Half of 64 MiB would let the filter take 32 MiB.
SELECT 'EXPLAIN PIPELINE', 0, count() > 0 FROM (EXPLAIN PIPELINE SELECT count() FROM lazy_grace_mem_probe AS p INNER JOIN lazy_grace_mem_build AS b ON p.k = b.k) SETTINGS join_runtime_bloom_filter_lazy = 0, max_bytes_before_external_join = '64Mi', log_comment = 'lazy_grace_mem_explain_0';
SELECT 'EXPLAIN PIPELINE', 1, count() > 0 FROM (EXPLAIN PIPELINE SELECT count() FROM lazy_grace_mem_probe AS p INNER JOIN lazy_grace_mem_build AS b ON p.k = b.k) SETTINGS join_runtime_bloom_filter_lazy = 1, max_bytes_before_external_join = '64Mi', log_comment = 'lazy_grace_mem_explain_1';

-- Half of 2 MiB lets the filter take 1 MiB, enough for the 20000 keys.
SELECT 'INNER k', 0, count(), sum(cityHash64(p.k, b.v)) FROM lazy_grace_mem_probe AS p INNER JOIN lazy_grace_mem_build AS b ON p.k = b.k SETTINGS join_runtime_bloom_filter_lazy = 0, max_bytes_before_external_join = '2Mi', log_comment = 'lazy_grace_mem_join_0';
SELECT 'INNER k', 1, count(), sum(cityHash64(p.k, b.v)) FROM lazy_grace_mem_probe AS p INNER JOIN lazy_grace_mem_build AS b ON p.k = b.k SETTINGS join_runtime_bloom_filter_lazy = 1, max_bytes_before_external_join = '2Mi', log_comment = 'lazy_grace_mem_join_1';

SYSTEM FLUSH LOGS query_log;

SELECT '-- profile events of the joins: queries, deferred, built, not built';
SELECT log_comment, count(), countIf(ProfileEvents['RuntimeFilterBloomFiltersDeferredToHashTable'] > 0),
    sum(ProfileEvents['RuntimeFilterHashTableBloomFiltersBuilt']),
    sum(ProfileEvents['RuntimeFilterHashTableBloomFiltersNotBuilt'])
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND event_date >= yesterday() AND log_comment LIKE 'lazy_grace_mem_join%'
GROUP BY log_comment
ORDER BY log_comment;

SELECT '-- the setting adds less than 16 MiB of peak memory';
SELECT kind,
    maxIf(toInt64(memory_usage), log_comment LIKE '%_1') - maxIf(toInt64(memory_usage), log_comment LIKE '%_0') < 16 * 1024 * 1024
FROM
(
    SELECT extract(log_comment, '^lazy_grace_mem_([a-z]+)_') AS kind, log_comment, memory_usage
    FROM system.query_log
    WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND event_date >= yesterday() AND log_comment LIKE 'lazy_grace_mem%'
)
GROUP BY kind
ORDER BY kind;

DROP TABLE lazy_grace_mem_probe;
DROP TABLE lazy_grace_mem_build;
