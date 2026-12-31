-- A join on several keys builds a Bloom filter for one key column when the hash table stores the packed key values.

SET enable_join_runtime_filters = 1, join_runtime_filter_min_probe_rows = 0;
-- Pin (randomized in CI):
-- With a limit of 1.0 the stream filter always fits, so the join never takes it over.
SET join_runtime_bloom_filter_max_ratio_of_set_bits = 0.7;
SET join_runtime_filter_exact_values_limit = 10000;
-- The 20,000 build keys exceed the capacity of the 4 KiB stream filter.
SET join_runtime_bloom_filter_bytes = 4096;
SET join_runtime_filter_size_from_hash_table_stats = 0;
SET query_plan_join_swap_table = 0, query_plan_optimize_join_order_randomize = 0;
SET query_plan_optimize_join_order_limit = 10;
SET join_algorithm = 'hash', join_use_nulls = 0;
SET enable_parallel_replicas = 0;
-- The test runner may add column statistics to the tables, which would change the key column of the filter.
SET use_statistics = 0;
SET max_threads = 4;
-- Small blocks and granules leave most of the probe input to read after the filter is built.
SET max_block_size = 8192;

DROP TABLE IF EXISTS join_bloom2_probe;
DROP TABLE IF EXISTS join_bloom2_build;

-- 1% of the 200,000 probe keys match. With far fewer probe rows, the filter would not pay for its build.
-- Disable automatic probe statistics because these queries do not use them.
CREATE TABLE join_bloom2_probe
(
    m UInt64, k UInt64, k2 UInt64, k32 UInt32, fs3 FixedString(3), fs16 FixedString(16), s String,
    nk Nullable(UInt64)
)
ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 8192, auto_statistics_types = '';

INSERT INTO join_bloom2_probe
SELECT m, k, k * 7 + 3, toUInt32(k), toFixedString(substring(reinterpretAsString(k), 1, 3), 3), toFixedString(toString(k), 16),
    toString(k), if(m % 10 = 0, NULL, k)
FROM (SELECT (number * 7919) % 200000 AS m, m * 1013 AS k FROM numbers(200000));

CREATE TABLE join_bloom2_build
(
    m UInt64, k UInt64, k2 UInt64, k32 UInt32, fs3 FixedString(3), fs16 FixedString(16), s String,
    nk Nullable(UInt64), v UInt64
)
ENGINE = MergeTree ORDER BY tuple();

INSERT INTO join_bloom2_build
SELECT m, k, k * 7 + 3, toUInt32(k), toFixedString(substring(reinterpretAsString(k), 1, 3), 3), toFixedString(toString(k), 16),
    toString(k), if(m % 10 = 0, NULL, k), number
FROM (SELECT 198000 + number AS m, m * 1013 AS k, number FROM numbers(20000));

-- Each value occurs on the probe side, but the pair never matches.
INSERT INTO join_bloom2_build (m, k, k2, v)
SELECT 3000000 + number, number * 1013, (number + 1) * 1013 * 7 + 3, 30000 + number FROM numbers(100);

SELECT '-- join kinds, UInt64 and UInt64 keys';
SELECT 'INNER k k2', count(), sum(cityHash64(p.m, b.v)) FROM join_bloom2_probe AS p INNER JOIN join_bloom2_build AS b ON p.k = b.k AND p.k2 = b.k2 SETTINGS log_comment = 'join_bloom2';
SELECT 'INNER ANY k k2', count(), sum(cityHash64(p.m, b.v)) FROM join_bloom2_probe AS p INNER ANY JOIN join_bloom2_build AS b ON p.k = b.k AND p.k2 = b.k2 SETTINGS log_comment = 'join_bloom2';
SELECT 'LEFT SEMI k k2', count(), sum(cityHash64(p.m)) FROM join_bloom2_probe AS p LEFT SEMI JOIN join_bloom2_build AS b ON p.k = b.k AND p.k2 = b.k2 SETTINGS log_comment = 'join_bloom2';
SELECT 'RIGHT ANTI k k2', count(), sum(cityHash64(b.m, b.v)) FROM join_bloom2_probe AS p RIGHT ANTI JOIN join_bloom2_build AS b ON p.k = b.k AND p.k2 = b.k2 SETTINGS log_comment = 'join_bloom2';
-- A `LEFT ANTI` join uses an exact tuple filter and never leaves it to the join.
SELECT 'LEFT ANTI k k2', count(), sum(cityHash64(p.m)) FROM join_bloom2_probe AS p LEFT ANTI JOIN join_bloom2_build AS b ON p.k = b.k AND p.k2 = b.k2 SETTINGS log_comment = 'join_bloom2_anti';
-- An `ASOF` join leaves the filter of its equality key with the build streams.
SELECT 'ASOF k k2', count(), sum(cityHash64(p.m, b.v)) FROM join_bloom2_probe AS p ASOF JOIN join_bloom2_build AS b ON p.k = b.k AND p.k2 >= b.k2 SETTINGS log_comment = 'join_bloom2_asof';

SELECT '-- key types and their places in the packed key';
SELECT 'INNER k32 k', count(), sum(cityHash64(p.m, b.v)) FROM join_bloom2_probe AS p INNER JOIN join_bloom2_build AS b ON p.k32 = b.k32 AND p.k = b.k SETTINGS log_comment = 'join_bloom2';
SELECT 'INNER fs3 k32', count(), sum(cityHash64(p.m, b.v)) FROM join_bloom2_probe AS p INNER JOIN join_bloom2_build AS b ON p.fs3 = b.fs3 AND p.k32 = b.k32 SETTINGS log_comment = 'join_bloom2';
SELECT 'INNER fs16 k', count(), sum(cityHash64(p.m, b.v)) FROM join_bloom2_probe AS p INNER JOIN join_bloom2_build AS b ON p.fs16 = b.fs16 AND p.k = b.k SETTINGS log_comment = 'join_bloom2';
-- The join builds the filter of the first key, also when it is nullable.
SELECT 'INNER nk k', count(), sum(cityHash64(p.m, b.v)) FROM join_bloom2_probe AS p INNER JOIN join_bloom2_build AS b ON p.nk = b.nk AND p.k = b.k SETTINGS log_comment = 'join_bloom2_nullable';
-- The table stores only hashes for this pair, so the streams keep their filters.
SELECT 'INNER s k', count(), sum(cityHash64(p.m, b.v)) FROM join_bloom2_probe AS p INNER JOIN join_bloom2_build AS b ON p.s = b.s AND p.k = b.k SETTINGS log_comment = 'join_bloom2_hashed';
SELECT 'INNER k k2 k32', count(), sum(cityHash64(p.m, b.v)) FROM join_bloom2_probe AS p INNER JOIN join_bloom2_build AS b ON p.k = b.k AND p.k2 = b.k2 AND p.k32 = b.k32 SETTINGS log_comment = 'join_bloom2_three_keys';

SELECT 'parallel INNER k k2', count(), sum(cityHash64(p.m, b.v)) FROM join_bloom2_probe AS p INNER JOIN join_bloom2_build AS b ON p.k = b.k AND p.k2 = b.k2 SETTINGS hash_join_layout = 'parallel', log_comment = 'join_bloom2';

SELECT '-- cached key count fits the stream filter';
SET join_runtime_filter_size_from_hash_table_stats = 1, collect_hash_table_stats_during_joins = 1;
SELECT 'stats fit', count(), sum(cityHash64(p.m, b.v)) FROM join_bloom2_probe AS p INNER JOIN join_bloom2_build AS b ON p.k = b.k AND p.k2 = b.k2 SETTINGS log_comment = 'stats_warmup' FORMAT Null;
SELECT 'stats fit', count(), sum(cityHash64(p.m, b.v)) FROM join_bloom2_probe AS p INNER JOIN join_bloom2_build AS b ON p.k = b.k AND p.k2 = b.k2 SETTINGS log_comment = 'join_bloom2_stats_fit';

-- A filter declined at an earlier decision may still be built.
SELECT '-- profile events: queries, left to the join, built one filter, never built';
SYSTEM FLUSH LOGS query_log;
SELECT log_comment, count(), countIf(ProfileEvents['RuntimeFiltersLeftToJoinBloomFilter'] > 0),
    countIf(ProfileEvents['RuntimeFilterJoinBloomFiltersBuilt'] = 1),
    countIf(ProfileEvents['RuntimeFilterJoinBloomFiltersDeclinedByCost'] > 0 AND ProfileEvents['RuntimeFilterJoinBloomFiltersBuilt'] = 0)
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND event_date >= yesterday() AND log_comment LIKE 'join_bloom2%'
GROUP BY log_comment
ORDER BY log_comment;

DROP TABLE join_bloom2_probe;
DROP TABLE join_bloom2_build;
