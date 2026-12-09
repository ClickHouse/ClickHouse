-- A single-key join must preserve every match when the build keys outgrow the stream filter.

SET enable_analyzer = 1;
SET enable_join_runtime_filters = 1, join_runtime_filter_min_probe_rows = 0;
SET join_runtime_filter_exact_values_limit = 10000;
-- A 4 KiB stream filter is too small for the 20,000 build keys.
SET join_runtime_bloom_filter_bytes = 4096;
SET join_runtime_filter_size_from_hash_table_stats = 0;
SET query_plan_join_swap_table = 0, query_plan_optimize_join_order_randomize = 0;
-- Row estimates allow the fixed-table and `LowCardinality` cases to use a single hash table.
SET query_plan_optimize_join_order_limit = 10;
SET join_algorithm = 'hash', join_use_nulls = 0;
SET enable_parallel_replicas = 0;
SET max_threads = 4;
-- Small blocks and granules leave most of the probe input to read after the filter is built.
SET max_block_size = 8192;

DROP TABLE IF EXISTS lazy_bloom_probe;
DROP TABLE IF EXISTS lazy_bloom_build;
DROP TABLE IF EXISTS lazy_bloom_dense;

-- 0.1% of the 2,000,000 shuffled probe keys match. Multiplying by 1013 keeps the build keys sparse. With fewer probe rows, the
-- filter would not pay for its build.
-- The queries do not depend on column statistics, and computing them for the probe rows makes the insert slow.
CREATE TABLE lazy_bloom_probe
(
    m UInt64, k UInt64, k32 UInt32, f Float64, fs FixedString(16), fs3 FixedString(3), fs40 FixedString(40),
    lcs LowCardinality(String), nk Nullable(UInt64)
)
ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 8192, auto_statistics_types = '';

INSERT INTO lazy_bloom_probe
SELECT m, k, toUInt32(k), toFloat64(k), toFixedString(toString(k), 16),
    toFixedString(substring(reinterpretAsString(k), 1, 3), 3), toFixedString(toString(k), 40), toString(k),
    if(m % 10 = 0, NULL, k)
FROM (SELECT (number * 7919) % 2000000 AS m, m * 1013 AS k FROM numbers(2000000));

CREATE TABLE lazy_bloom_build
(
    m UInt64, k UInt64, k32 UInt32, f Float64, fs FixedString(16), fs3 FixedString(3), fs40 FixedString(40),
    lcs LowCardinality(String), nk Nullable(UInt64), v UInt64
)
ENGINE = MergeTree ORDER BY tuple();

INSERT INTO lazy_bloom_build
SELECT m, k, toUInt32(k), toFloat64(k), toFixedString(toString(k), 16),
    toFixedString(substring(reinterpretAsString(k), 1, 3), 3), toFixedString(toString(k), 40), toString(k),
    if(m % 10 = 0, NULL, k), number
FROM (SELECT 1998000 + number AS m, m * 1013 AS k, number FROM numbers(20000));

-- The build key `-0.` must match the probe key `0.`. The defaults for `k`, `k32` and `fs3` also match the row with `m = 0`.
INSERT INTO lazy_bloom_build (m, f, v) VALUES (3000000, -0., 20000);

-- The row count of a table lets the join build one hash table, which it converts to a direct-addressed one.
CREATE TABLE lazy_bloom_dense (key UInt64, v UInt64) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO lazy_bloom_dense SELECT 1998000 + number, number FROM numbers(20000);

SELECT '-- join kinds, UInt64 key';
SELECT 'INNER k', count(), sum(cityHash64(p.m, b.v)) FROM lazy_bloom_probe AS p INNER JOIN lazy_bloom_build AS b ON p.k = b.k SETTINGS log_comment = 'lazy_bloom';
SELECT 'INNER ANY k', count(), sum(cityHash64(p.m, b.v)) FROM lazy_bloom_probe AS p INNER ANY JOIN lazy_bloom_build AS b ON p.k = b.k SETTINGS log_comment = 'lazy_bloom';
SELECT 'RIGHT ANTI k', count(), sum(cityHash64(p.m, b.v)) FROM lazy_bloom_probe AS p RIGHT ANTI JOIN lazy_bloom_build AS b ON p.k = b.k SETTINGS log_comment = 'lazy_bloom';

SELECT '-- key types';
SELECT 'INNER k32', count(), sum(cityHash64(p.m, b.v)) FROM lazy_bloom_probe AS p INNER JOIN lazy_bloom_build AS b ON p.k32 = b.k32 SETTINGS log_comment = 'lazy_bloom';
SELECT 'INNER f', count(), sum(cityHash64(p.m, b.v)) FROM lazy_bloom_probe AS p INNER JOIN lazy_bloom_build AS b ON p.f = b.f SETTINGS log_comment = 'lazy_bloom';
SELECT 'INNER fs', count(), sum(cityHash64(p.m, b.v)) FROM lazy_bloom_probe AS p INNER JOIN lazy_bloom_build AS b ON p.fs = b.fs SETTINGS log_comment = 'lazy_bloom';
SELECT 'INNER fs3', count(), sum(cityHash64(p.m, b.v)) FROM lazy_bloom_probe AS p INNER JOIN lazy_bloom_build AS b ON p.fs3 = b.fs3 SETTINGS log_comment = 'lazy_bloom';
SELECT 'INNER fs40', count(), sum(cityHash64(p.m, b.v)) FROM lazy_bloom_probe AS p INNER JOIN lazy_bloom_build AS b ON p.fs40 = b.fs40 SETTINGS log_comment = 'lazy_bloom';
SELECT 'INNER lcs', count(), sum(cityHash64(p.m, b.v)) FROM lazy_bloom_probe AS p INNER JOIN lazy_bloom_build AS b ON p.lcs = b.lcs SETTINGS log_comment = 'lazy_bloom';
-- The build streams keep the filter of a `Nullable` key.
SELECT 'INNER nk', count(), sum(cityHash64(p.m, b.v)) FROM lazy_bloom_probe AS p INNER JOIN lazy_bloom_build AS b ON p.nk = b.nk SETTINGS log_comment = 'lazy_bloom_nullable';

SELECT '-- a hash table split into parts';
SELECT 'parallel INNER k', count(), sum(cityHash64(p.m, b.v)) FROM lazy_bloom_probe AS p INNER JOIN lazy_bloom_build AS b ON p.k = b.k SETTINGS hash_join_layout = 'parallel', log_comment = 'lazy_bloom';

SELECT '-- every probe row matches: no filter pays off';
SELECT 'all match', count(), sum(cityHash64(p.m, b.m)) FROM lazy_bloom_probe AS p INNER JOIN lazy_bloom_probe AS b ON p.k = b.k SETTINGS log_comment = 'lazy_bloom_all_match';

-- A direct-addressed table finds a key at its offset without hashing it, so the join declines the Bloom filter.
SELECT '-- dense keys: a direct-addressed table, with and without the filter from the fixed hash table';
SELECT 'dense m fixed 0', count(), sum(cityHash64(p.m, d.v)) FROM lazy_bloom_probe AS p INNER JOIN lazy_bloom_dense AS d ON p.m = d.key SETTINGS join_runtime_filter_from_fixed_hash_table = 0, log_comment = 'lazy_bloom_dense_fixed_0';
SELECT 'dense m fixed 0, keys only', count(), sum(cityHash64(p.m)) FROM lazy_bloom_probe AS p LEFT SEMI JOIN lazy_bloom_dense AS d ON p.m = d.key SETTINGS join_runtime_filter_from_fixed_hash_table = 0, log_comment = 'lazy_bloom_dense_fixed_0';
SELECT 'dense m fixed 1', count(), sum(cityHash64(p.m, d.v)) FROM lazy_bloom_probe AS p INNER JOIN lazy_bloom_dense AS d ON p.m = d.key SETTINGS join_runtime_filter_from_fixed_hash_table = 1, log_comment = 'lazy_bloom_dense_fixed_1';

SELECT '-- statistics that size the filter below the fill limit keep the filter of the build streams';
SET join_runtime_filter_size_from_hash_table_stats = 1, collect_hash_table_stats_during_joins = 1;
SELECT 'stats fit', count(), sum(cityHash64(p.m, b.v)) FROM lazy_bloom_probe AS p INNER JOIN lazy_bloom_build AS b ON p.k = b.k SETTINGS log_comment = 'stats_warmup' FORMAT Null;
SELECT 'stats fit', count(), sum(cityHash64(p.m, b.v)) FROM lazy_bloom_probe AS p INNER JOIN lazy_bloom_build AS b ON p.k = b.k SETTINGS log_comment = 'lazy_bloom_stats_fit';
SET join_runtime_filter_size_from_hash_table_stats = 0;

SELECT '-- a build side whose rows fit the filter of the build streams keeps that filter';
SELECT 'rows fit', count(), sum(cityHash64(p.m, b.v)) FROM lazy_bloom_probe AS p INNER JOIN lazy_bloom_build AS b ON p.k = b.k SETTINGS join_runtime_bloom_filter_bytes = 524288, log_comment = 'lazy_bloom_rows_fit';

SELECT '-- a fill limit that needs more than 16 bits per key keeps the filter of the build streams';
SELECT 'max ratio', count(), sum(cityHash64(p.m, b.v)) FROM lazy_bloom_probe AS p INNER JOIN lazy_bloom_build AS b ON p.k = b.k SETTINGS join_runtime_bloom_filter_max_ratio_of_set_bits = 0.05, log_comment = 'lazy_bloom_max_ratio';

SELECT '-- the filter in EXPLAIN ANALYZE';
SELECT count() > 0 FROM (
    EXPLAIN ANALYZE SELECT count() FROM lazy_bloom_probe AS p INNER JOIN lazy_bloom_build AS b ON p.k = b.k)
WHERE explain LIKE '%bloom filter from hash table%';

-- A join can build a filter after declining it. The last column counts joins that never built one.
SELECT '-- profile events: queries, deferred, built, never built';
SYSTEM FLUSH LOGS query_log;
SELECT log_comment, count(), countIf(ProfileEvents['RuntimeFilterBloomFiltersDeferredToHashTable'] > 0),
    sum(ProfileEvents['RuntimeFilterHashTableBloomFiltersBuilt']),
    countIf(ProfileEvents['RuntimeFilterHashTableBloomFiltersNotBuilt'] > 0 AND ProfileEvents['RuntimeFilterHashTableBloomFiltersBuilt'] = 0)
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND event_date >= yesterday() AND log_comment LIKE 'lazy_bloom%'
GROUP BY log_comment
ORDER BY log_comment;

DROP TABLE lazy_bloom_probe;
DROP TABLE lazy_bloom_build;
DROP TABLE lazy_bloom_dense;
