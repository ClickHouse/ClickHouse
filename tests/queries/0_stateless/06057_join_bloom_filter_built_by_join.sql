-- A single-key join must preserve every match when the build keys outgrow the stream filter.

SET enable_join_runtime_filters = 1, join_runtime_filter_min_probe_rows = 0;
-- Pin (randomized in CI):
-- With a limit of 1.0 the stream filter always fits, so the join never takes it over.
-- The hash function count changes the bits-per-key limit that decides whether the join takes the filter over.
-- The parallel layout builds no direct-addressed table and moves the decision to the join.
SET join_runtime_bloom_filter_max_ratio_of_set_bits = 0.7, join_runtime_bloom_filter_hash_functions = 3, hash_join_layout = 'auto';
-- Pin (randomized in CI): without the conversion to a fixed hash table, the dense keys have no fixed table to use as the filter.
SET enable_join_fixed_hash_table_conversion = 1;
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

DROP TABLE IF EXISTS join_bloom_probe;
DROP TABLE IF EXISTS join_bloom_build;
DROP TABLE IF EXISTS join_bloom_dense;
DROP TABLE IF EXISTS join_bloom_dates;

-- 1% of the 200,000 shuffled probe keys match. Multiplying by 1013 keeps the build keys sparse. With far fewer probe rows,
-- the filter would not pay for its build.
-- Disable automatic probe statistics because these queries do not use them.
CREATE TABLE join_bloom_probe
(
    m UInt64, k UInt64, k32 UInt32, f Float64, fs FixedString(16), fs3 FixedString(3), fs40 FixedString(40),
    lcs LowCardinality(String), nk Nullable(UInt64), dt Date
)
ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 8192, auto_statistics_types = '';

INSERT INTO join_bloom_probe
SELECT m, k, toUInt32(k), if(m % 1000 = 0, 0., toFloat64(k)), toFixedString(toString(k), 16),
    toFixedString(substring(reinterpretAsString(k), 1, 3), 3), toFixedString(toString(k), 40), toString(k),
    if(m % 10 = 0, NULL, k), toDate('2000-01-01') + m % 50000
FROM (SELECT (number * 7919) % 200000 AS m, m * 1013 AS k FROM numbers(200000));

CREATE TABLE join_bloom_build
(
    m UInt64, k UInt64, k32 UInt32, f Float64, fs FixedString(16), fs3 FixedString(3), fs40 FixedString(40),
    lcs LowCardinality(String), nk Nullable(UInt64), v UInt64
)
ENGINE = MergeTree ORDER BY tuple();

INSERT INTO join_bloom_build
SELECT m, k, toUInt32(k), toFloat64(k), toFixedString(toString(k), 16),
    toFixedString(substring(reinterpretAsString(k), 1, 3), 3), toFixedString(toString(k), 40), toString(k),
    if(m % 10 = 0, NULL, k), number
FROM (SELECT 198000 + number AS m, m * 1013 AS k, number FROM numbers(20000));

-- Spread the `0.` probe keys across blocks so some reach the filter built from `-0.`.
-- The defaults for `k`, `k32` and `fs3` also match the row with `m = 0`.
INSERT INTO join_bloom_build (m, f, v) VALUES (3000000, -0., 20000);

CREATE TABLE join_bloom_dense (key UInt64, v UInt64) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO join_bloom_dense SELECT 198000 + number, number FROM numbers(20000);

CREATE TABLE join_bloom_dates (dt Date, v UInt64) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO join_bloom_dates SELECT toDate('2000-01-01') + number, number FROM numbers(20000);

SELECT '-- join kinds, UInt64 key';
SELECT 'INNER k', count(), sum(cityHash64(p.m, b.v)) FROM join_bloom_probe AS p INNER JOIN join_bloom_build AS b ON p.k = b.k SETTINGS log_comment = 'join_bloom';
SELECT 'INNER ANY k', count(), sum(cityHash64(p.m, b.v)) FROM join_bloom_probe AS p INNER ANY JOIN join_bloom_build AS b ON p.k = b.k SETTINGS log_comment = 'join_bloom';
SELECT 'RIGHT ANTI k', count(), sum(cityHash64(p.m, b.v)) FROM join_bloom_probe AS p RIGHT ANTI JOIN join_bloom_build AS b ON p.k = b.k SETTINGS log_comment = 'join_bloom';

SELECT '-- key types';
SELECT 'INNER k32', count(), sum(cityHash64(p.m, b.v)) FROM join_bloom_probe AS p INNER JOIN join_bloom_build AS b ON p.k32 = b.k32 SETTINGS log_comment = 'join_bloom';
SELECT 'INNER f', count(), sum(cityHash64(p.m, b.v)) FROM join_bloom_probe AS p INNER JOIN join_bloom_build AS b ON p.f = b.f SETTINGS log_comment = 'join_bloom';
SELECT 'INNER fs', count(), sum(cityHash64(p.m, b.v)) FROM join_bloom_probe AS p INNER JOIN join_bloom_build AS b ON p.fs = b.fs SETTINGS log_comment = 'join_bloom';
SELECT 'INNER fs3', count(), sum(cityHash64(p.m, b.v)) FROM join_bloom_probe AS p INNER JOIN join_bloom_build AS b ON p.fs3 = b.fs3 SETTINGS log_comment = 'join_bloom';
SELECT 'INNER fs40', count(), sum(cityHash64(p.m, b.v)) FROM join_bloom_probe AS p INNER JOIN join_bloom_build AS b ON p.fs40 = b.fs40 SETTINGS log_comment = 'join_bloom';
SELECT 'INNER lcs', count(), sum(cityHash64(p.m, b.v)) FROM join_bloom_probe AS p INNER JOIN join_bloom_build AS b ON p.lcs = b.lcs SETTINGS log_comment = 'join_bloom';
-- A nullable key gets the Bloom filter of its nested values.
SELECT 'INNER nk', count(), sum(cityHash64(p.m, b.v)) FROM join_bloom_probe AS p INNER JOIN join_bloom_build AS b ON p.nk = b.nk SETTINGS log_comment = 'join_bloom_nullable';

SELECT 'parallel INNER k', count(), sum(cityHash64(p.m, b.v)) FROM join_bloom_probe AS p INNER JOIN join_bloom_build AS b ON p.k = b.k SETTINGS hash_join_layout = 'parallel', log_comment = 'join_bloom';

SELECT '-- every probe row matches: no filter pays off';
SELECT 'all match', count(), sum(cityHash64(p.m, b.m)) FROM join_bloom_probe AS p INNER JOIN join_bloom_probe AS b ON p.k = b.k SETTINGS log_comment = 'join_bloom_all_match';

-- A direct-addressed table finds a key at its offset without hashing it, so the join declines the Bloom filter.
SELECT '-- dense keys with and without the fixed hash table as the filter';
SELECT 'dense m fixed 0', count(), sum(cityHash64(p.m, d.v)) FROM join_bloom_probe AS p INNER JOIN join_bloom_dense AS d ON p.m = d.key SETTINGS join_runtime_filter_from_fixed_hash_table = 0, log_comment = 'join_bloom_dense_fixed_0';
SELECT 'dense m fixed 0, keys only', count(), sum(cityHash64(p.m)) FROM join_bloom_probe AS p LEFT SEMI JOIN join_bloom_dense AS d ON p.m = d.key SETTINGS join_runtime_filter_from_fixed_hash_table = 0, log_comment = 'join_bloom_dense_fixed_0';
SELECT 'dense m fixed 1', count(), sum(cityHash64(p.m, d.v)) FROM join_bloom_probe AS p INNER JOIN join_bloom_dense AS d ON p.m = d.key SETTINGS join_runtime_filter_from_fixed_hash_table = 1, log_comment = 'join_bloom_dense_fixed_1';
-- A `Date` key makes the table direct-addressed from the start, so the join takes over no filter. With `forced`, the planner
-- offers the filter to the join anyway, and the stream filter of 64 KiB holds the 20,000 dates.
SELECT 'date fixed 0', count(), sum(d.v) FROM join_bloom_probe AS p INNER JOIN join_bloom_dates AS d ON p.dt = d.dt SETTINGS join_runtime_filter_from_fixed_hash_table = 0, join_runtime_bloom_filter_built_by_join = 'forced', join_runtime_bloom_filter_bytes = 65536, log_comment = 'join_bloom_date_fixed_0';

SELECT '-- cached key count fits the stream filter';
SET join_runtime_filter_size_from_hash_table_stats = 1, collect_hash_table_stats_during_joins = 1;
SELECT 'stats fit', count(), sum(cityHash64(p.m, b.v)) FROM join_bloom_probe AS p INNER JOIN join_bloom_build AS b ON p.k = b.k SETTINGS log_comment = 'stats_warmup' FORMAT Null;
SELECT 'stats fit', count(), sum(cityHash64(p.m, b.v)) FROM join_bloom_probe AS p INNER JOIN join_bloom_build AS b ON p.k = b.k SETTINGS log_comment = 'join_bloom_stats_fit';
SET join_runtime_filter_size_from_hash_table_stats = 0;

SELECT '-- estimated build rows fit the stream filter';
SELECT 'rows fit', count(), sum(cityHash64(p.m, b.v)) FROM join_bloom_probe AS p INNER JOIN join_bloom_build AS b ON p.k = b.k SETTINGS join_runtime_bloom_filter_bytes = 524288, log_comment = 'join_bloom_rows_fit';

SELECT '-- fill limit requires more than 16 bits per key';
SELECT 'max ratio', count(), sum(cityHash64(p.m, b.v)) FROM join_bloom_probe AS p INNER JOIN join_bloom_build AS b ON p.k = b.k SETTINGS join_runtime_bloom_filter_max_ratio_of_set_bits = 0.05, log_comment = 'join_bloom_max_ratio';

SELECT '-- the filter in EXPLAIN ANALYZE';
SELECT count() > 0 FROM (
    EXPLAIN ANALYZE SELECT count() FROM join_bloom_probe AS p INNER JOIN join_bloom_build AS b ON p.k = b.k)
WHERE explain LIKE '%bloom filter built by join%';

-- A join can build a filter after declining it. The last column counts joins that never built one.
SELECT '-- profile events: queries, left to the join, built, never built';
SYSTEM FLUSH LOGS query_log;
SELECT log_comment, count(), countIf(ProfileEvents['RuntimeFiltersLeftToJoinBloomFilter'] > 0),
    sum(ProfileEvents['RuntimeFilterJoinBloomFiltersBuilt']),
    countIf(ProfileEvents['RuntimeFilterJoinBloomFiltersNotBuiltForTable'] + ProfileEvents['RuntimeFilterJoinBloomFiltersDeclinedByCost'] > 0
        AND ProfileEvents['RuntimeFilterJoinBloomFiltersBuilt'] = 0)
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND event_date >= yesterday() AND log_comment LIKE 'join_bloom%'
GROUP BY log_comment
ORDER BY log_comment;

-- The stream filter of the `Date` key drops the probe rows whose dates the build side lacks, 60% of them.
SELECT log_comment, ProfileEvents['RuntimeFilterRowsPassed'] < ProfileEvents['RuntimeFilterRowsChecked'] / 2
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND event_date >= yesterday() AND log_comment = 'join_bloom_date_fixed_0';

DROP TABLE join_bloom_probe;
DROP TABLE join_bloom_build;
DROP TABLE join_bloom_dense;
DROP TABLE join_bloom_dates;
