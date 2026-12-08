-- With `join_runtime_bloom_filter_lazy`, a join on two keys whose hash table packs the keys into one fixed-size key
-- builds the Bloom filter of each key column from the packed keys. Each query runs with the setting off and on, and both
-- must return the same rows.

SET enable_analyzer = 1;
SET enable_join_runtime_filters = 1, join_runtime_filter_min_probe_rows = 0;
SET join_runtime_filter_exact_values_limit = 10000;
-- The 20000 rows of the build side do not fit a filter of 4 KiB, so the build streams leave the filter to the join.
SET join_runtime_bloom_filter_bytes = 4096;
SET join_runtime_filter_size_from_hash_table_stats = 0;
SET query_plan_join_swap_table = 0, query_plan_optimize_join_order_randomize = 0;
SET query_plan_optimize_join_order_limit = 10;
SET join_algorithm = 'hash', join_use_nulls = 0;
SET enable_parallel_replicas = 0;
SET max_threads = 4;

DROP TABLE IF EXISTS lazy_bloom2_probe;
DROP TABLE IF EXISTS lazy_bloom2_build;

-- 1M probe rows of distinct keys in a shuffled order. 10000 of the 20000 build keys match 1 % of the probe rows.
CREATE TABLE lazy_bloom2_probe
(
    m UInt64, k UInt64, k2 UInt64, k32 UInt32, fs3 FixedString(3), fs16 FixedString(16), s String,
    lcs LowCardinality(String), nk Nullable(UInt64)
)
ENGINE = MergeTree ORDER BY tuple();

INSERT INTO lazy_bloom2_probe
SELECT m, k, k * 7 + 3, toUInt32(k), toFixedString(substring(reinterpretAsString(k), 1, 3), 3), toFixedString(toString(k), 16),
    toString(k), toString(k), if(m % 10 = 0, NULL, k)
FROM (SELECT (number * 7919) % 1000000 AS m, m * 1013 AS k FROM numbers(1000000));

CREATE TABLE lazy_bloom2_build
(
    m UInt64, k UInt64, k2 UInt64, k32 UInt32, fs3 FixedString(3), fs16 FixedString(16), s String,
    lcs LowCardinality(String), nk Nullable(UInt64), v UInt64
)
ENGINE = MergeTree ORDER BY tuple();

INSERT INTO lazy_bloom2_build
SELECT m, k, k * 7 + 3, toUInt32(k), toFixedString(substring(reinterpretAsString(k), 1, 3), 3), toFixedString(toString(k), 16),
    toString(k), toString(k), if(m % 10 = 0, NULL, k), number
FROM (SELECT 990000 + number AS m, m * 1013 AS k, number FROM numbers(20000));

-- Build rows whose two keys each match a probe row, but never the same one: no probe row joins them.
INSERT INTO lazy_bloom2_build (m, k, k2, v)
SELECT 3000000 + number, number * 1013, (number + 1) * 1013 * 7 + 3, 30000 + number FROM numbers(100);


SELECT '-- join kinds, UInt64 and UInt64 keys';
SELECT 'INNER k k2', 0, count(), sum(cityHash64(p.m, b.v)) FROM lazy_bloom2_probe AS p INNER JOIN lazy_bloom2_build AS b ON p.k = b.k AND p.k2 = b.k2 SETTINGS join_runtime_bloom_filter_lazy = 0, log_comment = 'lazy_bloom2_0';
SELECT 'INNER k k2', 1, count(), sum(cityHash64(p.m, b.v)) FROM lazy_bloom2_probe AS p INNER JOIN lazy_bloom2_build AS b ON p.k = b.k AND p.k2 = b.k2 SETTINGS join_runtime_bloom_filter_lazy = 1, log_comment = 'lazy_bloom2_1';
SELECT 'INNER ANY k k2', 0, count(), sum(cityHash64(p.m, b.v)) FROM lazy_bloom2_probe AS p INNER ANY JOIN lazy_bloom2_build AS b ON p.k = b.k AND p.k2 = b.k2 SETTINGS join_runtime_bloom_filter_lazy = 0, log_comment = 'lazy_bloom2_0';
SELECT 'INNER ANY k k2', 1, count(), sum(cityHash64(p.m, b.v)) FROM lazy_bloom2_probe AS p INNER ANY JOIN lazy_bloom2_build AS b ON p.k = b.k AND p.k2 = b.k2 SETTINGS join_runtime_bloom_filter_lazy = 1, log_comment = 'lazy_bloom2_1';
SELECT 'LEFT SEMI k k2', 0, count(), sum(cityHash64(p.m)) FROM lazy_bloom2_probe AS p LEFT SEMI JOIN lazy_bloom2_build AS b ON p.k = b.k AND p.k2 = b.k2 SETTINGS join_runtime_bloom_filter_lazy = 0, log_comment = 'lazy_bloom2_0';
SELECT 'LEFT SEMI k k2', 1, count(), sum(cityHash64(p.m)) FROM lazy_bloom2_probe AS p LEFT SEMI JOIN lazy_bloom2_build AS b ON p.k = b.k AND p.k2 = b.k2 SETTINGS join_runtime_bloom_filter_lazy = 1, log_comment = 'lazy_bloom2_1';
SELECT 'RIGHT ANTI k k2', 0, count(), sum(cityHash64(b.m, b.v)) FROM lazy_bloom2_probe AS p RIGHT ANTI JOIN lazy_bloom2_build AS b ON p.k = b.k AND p.k2 = b.k2 SETTINGS join_runtime_bloom_filter_lazy = 0, log_comment = 'lazy_bloom2_0';
SELECT 'RIGHT ANTI k k2', 1, count(), sum(cityHash64(b.m, b.v)) FROM lazy_bloom2_probe AS p RIGHT ANTI JOIN lazy_bloom2_build AS b ON p.k = b.k AND p.k2 = b.k2 SETTINGS join_runtime_bloom_filter_lazy = 1, log_comment = 'lazy_bloom2_1';
-- `LEFT ANTI` on several keys has one filter on the tuple of the keys, which stays with the build streams.
SELECT 'LEFT ANTI k k2', 0, count(), sum(cityHash64(p.m)) FROM lazy_bloom2_probe AS p LEFT ANTI JOIN lazy_bloom2_build AS b ON p.k = b.k AND p.k2 = b.k2 SETTINGS join_runtime_bloom_filter_lazy = 0, log_comment = 'lazy_bloom2_anti_0';
SELECT 'LEFT ANTI k k2', 1, count(), sum(cityHash64(p.m)) FROM lazy_bloom2_probe AS p LEFT ANTI JOIN lazy_bloom2_build AS b ON p.k = b.k AND p.k2 = b.k2 SETTINGS join_runtime_bloom_filter_lazy = 1, log_comment = 'lazy_bloom2_anti_1';
-- An `ASOF` join leaves the filter of its equality key with the build streams.
SELECT 'ASOF k k2', 0, count(), sum(cityHash64(p.m, b.v)) FROM lazy_bloom2_probe AS p ASOF JOIN lazy_bloom2_build AS b ON p.k = b.k AND p.k2 >= b.k2 SETTINGS join_runtime_bloom_filter_lazy = 0, log_comment = 'lazy_bloom2_asof_0';
SELECT 'ASOF k k2', 1, count(), sum(cityHash64(p.m, b.v)) FROM lazy_bloom2_probe AS p ASOF JOIN lazy_bloom2_build AS b ON p.k = b.k AND p.k2 >= b.k2 SETTINGS join_runtime_bloom_filter_lazy = 1, log_comment = 'lazy_bloom2_asof_1';

SELECT '-- key types and their places in the packed key';
SELECT 'INNER k32 k', 0, count(), sum(cityHash64(p.m, b.v)) FROM lazy_bloom2_probe AS p INNER JOIN lazy_bloom2_build AS b ON p.k32 = b.k32 AND p.k = b.k SETTINGS join_runtime_bloom_filter_lazy = 0, log_comment = 'lazy_bloom2_0';
SELECT 'INNER k32 k', 1, count(), sum(cityHash64(p.m, b.v)) FROM lazy_bloom2_probe AS p INNER JOIN lazy_bloom2_build AS b ON p.k32 = b.k32 AND p.k = b.k SETTINGS join_runtime_bloom_filter_lazy = 1, log_comment = 'lazy_bloom2_1';
SELECT 'INNER k k32', 0, count(), sum(cityHash64(p.m, b.v)) FROM lazy_bloom2_probe AS p INNER JOIN lazy_bloom2_build AS b ON p.k = b.k AND p.k32 = b.k32 SETTINGS join_runtime_bloom_filter_lazy = 0, log_comment = 'lazy_bloom2_0';
SELECT 'INNER k k32', 1, count(), sum(cityHash64(p.m, b.v)) FROM lazy_bloom2_probe AS p INNER JOIN lazy_bloom2_build AS b ON p.k = b.k AND p.k32 = b.k32 SETTINGS join_runtime_bloom_filter_lazy = 1, log_comment = 'lazy_bloom2_1';
SELECT 'INNER fs3 k32', 0, count(), sum(cityHash64(p.m, b.v)) FROM lazy_bloom2_probe AS p INNER JOIN lazy_bloom2_build AS b ON p.fs3 = b.fs3 AND p.k32 = b.k32 SETTINGS join_runtime_bloom_filter_lazy = 0, log_comment = 'lazy_bloom2_0';
SELECT 'INNER fs3 k32', 1, count(), sum(cityHash64(p.m, b.v)) FROM lazy_bloom2_probe AS p INNER JOIN lazy_bloom2_build AS b ON p.fs3 = b.fs3 AND p.k32 = b.k32 SETTINGS join_runtime_bloom_filter_lazy = 1, log_comment = 'lazy_bloom2_1';
SELECT 'INNER fs16 k', 0, count(), sum(cityHash64(p.m, b.v)) FROM lazy_bloom2_probe AS p INNER JOIN lazy_bloom2_build AS b ON p.fs16 = b.fs16 AND p.k = b.k SETTINGS join_runtime_bloom_filter_lazy = 0, log_comment = 'lazy_bloom2_0';
SELECT 'INNER fs16 k', 1, count(), sum(cityHash64(p.m, b.v)) FROM lazy_bloom2_probe AS p INNER JOIN lazy_bloom2_build AS b ON p.fs16 = b.fs16 AND p.k = b.k SETTINGS join_runtime_bloom_filter_lazy = 1, log_comment = 'lazy_bloom2_1';
-- A `Nullable` key keeps its exact set, the other key gets its Bloom filter from the table.
SELECT 'INNER nk k', 0, count(), sum(cityHash64(p.m, b.v)) FROM lazy_bloom2_probe AS p INNER JOIN lazy_bloom2_build AS b ON p.nk = b.nk AND p.k = b.k SETTINGS join_runtime_bloom_filter_lazy = 0, log_comment = 'lazy_bloom2_nullable_0';
SELECT 'INNER nk k', 1, count(), sum(cityHash64(p.m, b.v)) FROM lazy_bloom2_probe AS p INNER JOIN lazy_bloom2_build AS b ON p.nk = b.nk AND p.k = b.k SETTINGS join_runtime_bloom_filter_lazy = 1, log_comment = 'lazy_bloom2_nullable_1';
-- A key that is not of fixed size makes the table keep only the hash of the keys: the filters stay with the build streams.
SELECT 'INNER s k', 0, count(), sum(cityHash64(p.m, b.v)) FROM lazy_bloom2_probe AS p INNER JOIN lazy_bloom2_build AS b ON p.s = b.s AND p.k = b.k SETTINGS join_runtime_bloom_filter_lazy = 0, log_comment = 'lazy_bloom2_hashed_0';
SELECT 'INNER s k', 1, count(), sum(cityHash64(p.m, b.v)) FROM lazy_bloom2_probe AS p INNER JOIN lazy_bloom2_build AS b ON p.s = b.s AND p.k = b.k SETTINGS join_runtime_bloom_filter_lazy = 1, log_comment = 'lazy_bloom2_hashed_1';
SELECT 'INNER lcs k', 0, count(), sum(cityHash64(p.m, b.v)) FROM lazy_bloom2_probe AS p INNER JOIN lazy_bloom2_build AS b ON p.lcs = b.lcs AND p.k = b.k SETTINGS join_runtime_bloom_filter_lazy = 0, log_comment = 'lazy_bloom2_hashed_0';
SELECT 'INNER lcs k', 1, count(), sum(cityHash64(p.m, b.v)) FROM lazy_bloom2_probe AS p INNER JOIN lazy_bloom2_build AS b ON p.lcs = b.lcs AND p.k = b.k SETTINGS join_runtime_bloom_filter_lazy = 1, log_comment = 'lazy_bloom2_hashed_1';
-- A join on three keys keeps the filters of the build streams.
SELECT 'INNER k k2 k32', 0, count(), sum(cityHash64(p.m, b.v)) FROM lazy_bloom2_probe AS p INNER JOIN lazy_bloom2_build AS b ON p.k = b.k AND p.k2 = b.k2 AND p.k32 = b.k32 SETTINGS join_runtime_bloom_filter_lazy = 0, log_comment = 'lazy_bloom2_three_keys_0';
SELECT 'INNER k k2 k32', 1, count(), sum(cityHash64(p.m, b.v)) FROM lazy_bloom2_probe AS p INNER JOIN lazy_bloom2_build AS b ON p.k = b.k AND p.k2 = b.k2 AND p.k32 = b.k32 SETTINGS join_runtime_bloom_filter_lazy = 1, log_comment = 'lazy_bloom2_three_keys_1';

SELECT '-- a hash table split into parts';
SELECT 'parallel INNER k k2', 0, count(), sum(cityHash64(p.m, b.v)) FROM lazy_bloom2_probe AS p INNER JOIN lazy_bloom2_build AS b ON p.k = b.k AND p.k2 = b.k2 SETTINGS join_runtime_bloom_filter_lazy = 0, hash_join_layout = 'parallel', log_comment = 'lazy_bloom2_0';
SELECT 'parallel INNER k k2', 1, count(), sum(cityHash64(p.m, b.v)) FROM lazy_bloom2_probe AS p INNER JOIN lazy_bloom2_build AS b ON p.k = b.k AND p.k2 = b.k2 SETTINGS join_runtime_bloom_filter_lazy = 1, hash_join_layout = 'parallel', log_comment = 'lazy_bloom2_1';

SELECT '-- statistics that size the filters below the fill limit keep the filters of the build streams';
SET join_runtime_filter_size_from_hash_table_stats = 1, collect_hash_table_stats_during_joins = 1;
-- The first run collects the statistics.
SELECT 'stats fit', 1, count(), sum(cityHash64(p.m, b.v)) FROM lazy_bloom2_probe AS p INNER JOIN lazy_bloom2_build AS b ON p.k = b.k AND p.k2 = b.k2 SETTINGS join_runtime_bloom_filter_lazy = 1, log_comment = 'stats_warmup' FORMAT Null;
SELECT 'stats fit', 0, count(), sum(cityHash64(p.m, b.v)) FROM lazy_bloom2_probe AS p INNER JOIN lazy_bloom2_build AS b ON p.k = b.k AND p.k2 = b.k2 SETTINGS join_runtime_bloom_filter_lazy = 0, log_comment = 'lazy_bloom2_stats_fit_0';
SELECT 'stats fit', 1, count(), sum(cityHash64(p.m, b.v)) FROM lazy_bloom2_probe AS p INNER JOIN lazy_bloom2_build AS b ON p.k = b.k AND p.k2 = b.k2 SETTINGS join_runtime_bloom_filter_lazy = 1, log_comment = 'lazy_bloom2_stats_fit_1';
SET join_runtime_filter_size_from_hash_table_stats = 0;

-- A join may decline the filters at first and build them at a later decision, so the last column counts the joins that
-- never built them.
SELECT '-- profile events: queries, deferred, built, never built';
SYSTEM FLUSH LOGS query_log;
SELECT log_comment, count(), countIf(ProfileEvents['RuntimeFilterBloomFiltersDeferredToHashTable'] > 0),
    sum(ProfileEvents['RuntimeFilterHashTableBloomFiltersBuilt']),
    countIf(ProfileEvents['RuntimeFilterHashTableBloomFiltersNotBuilt'] > 0 AND ProfileEvents['RuntimeFilterHashTableBloomFiltersBuilt'] = 0)
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND event_date >= yesterday() AND log_comment LIKE 'lazy_bloom2%'
GROUP BY log_comment
ORDER BY log_comment;

DROP TABLE lazy_bloom2_probe;
DROP TABLE lazy_bloom2_build;
