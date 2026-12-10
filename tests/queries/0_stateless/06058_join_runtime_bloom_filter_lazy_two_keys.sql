-- A join on several keys builds a Bloom filter for one key column when the hash table stores the packed key values.

SET enable_analyzer = 1;
SET enable_join_runtime_filters = 1, join_runtime_filter_min_probe_rows = 0;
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

DROP TABLE IF EXISTS lazy_bloom2_probe;
DROP TABLE IF EXISTS lazy_bloom2_build;

-- 1% of the 200,000 probe keys match. With far fewer probe rows, the filter would not pay for its build.
-- Disable automatic probe statistics because these queries do not use them.
CREATE TABLE lazy_bloom2_probe
(
    m UInt64, k UInt64, k2 UInt64, k32 UInt32, fs3 FixedString(3), fs16 FixedString(16), s String,
    lcs LowCardinality(String), nk Nullable(UInt64)
)
ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 8192, auto_statistics_types = '';

INSERT INTO lazy_bloom2_probe
SELECT m, k, k * 7 + 3, toUInt32(k), toFixedString(substring(reinterpretAsString(k), 1, 3), 3), toFixedString(toString(k), 16),
    toString(k), toString(k), if(m % 10 = 0, NULL, k)
FROM (SELECT (number * 7919) % 200000 AS m, m * 1013 AS k FROM numbers(200000));

CREATE TABLE lazy_bloom2_build
(
    m UInt64, k UInt64, k2 UInt64, k32 UInt32, fs3 FixedString(3), fs16 FixedString(16), s String,
    lcs LowCardinality(String), nk Nullable(UInt64), v UInt64
)
ENGINE = MergeTree ORDER BY tuple();

INSERT INTO lazy_bloom2_build
SELECT m, k, k * 7 + 3, toUInt32(k), toFixedString(substring(reinterpretAsString(k), 1, 3), 3), toFixedString(toString(k), 16),
    toString(k), toString(k), if(m % 10 = 0, NULL, k), number
FROM (SELECT 198000 + number AS m, m * 1013 AS k, number FROM numbers(20000));

-- Each value occurs on the probe side, but the pair never matches.
INSERT INTO lazy_bloom2_build (m, k, k2, v)
SELECT 3000000 + number, number * 1013, (number + 1) * 1013 * 7 + 3, 30000 + number FROM numbers(100);

SELECT '-- join kinds, UInt64 and UInt64 keys';
SELECT 'INNER k k2', count(), sum(cityHash64(p.m, b.v)) FROM lazy_bloom2_probe AS p INNER JOIN lazy_bloom2_build AS b ON p.k = b.k AND p.k2 = b.k2 SETTINGS log_comment = 'lazy_bloom2';
SELECT 'INNER ANY k k2', count(), sum(cityHash64(p.m, b.v)) FROM lazy_bloom2_probe AS p INNER ANY JOIN lazy_bloom2_build AS b ON p.k = b.k AND p.k2 = b.k2 SETTINGS log_comment = 'lazy_bloom2';
SELECT 'LEFT SEMI k k2', count(), sum(cityHash64(p.m)) FROM lazy_bloom2_probe AS p LEFT SEMI JOIN lazy_bloom2_build AS b ON p.k = b.k AND p.k2 = b.k2 SETTINGS log_comment = 'lazy_bloom2';
SELECT 'RIGHT ANTI k k2', count(), sum(cityHash64(b.m, b.v)) FROM lazy_bloom2_probe AS p RIGHT ANTI JOIN lazy_bloom2_build AS b ON p.k = b.k AND p.k2 = b.k2 SETTINGS log_comment = 'lazy_bloom2';
-- A `LEFT ANTI` join uses an exact tuple filter and never defers it.
SELECT 'LEFT ANTI k k2', count(), sum(cityHash64(p.m)) FROM lazy_bloom2_probe AS p LEFT ANTI JOIN lazy_bloom2_build AS b ON p.k = b.k AND p.k2 = b.k2 SETTINGS log_comment = 'lazy_bloom2_anti';
-- An `ASOF` join leaves the filter of its equality key with the build streams.
SELECT 'ASOF k k2', count(), sum(cityHash64(p.m, b.v)) FROM lazy_bloom2_probe AS p ASOF JOIN lazy_bloom2_build AS b ON p.k = b.k AND p.k2 >= b.k2 SETTINGS log_comment = 'lazy_bloom2_asof';

SELECT '-- key types and their places in the packed key';
SELECT 'INNER k32 k', count(), sum(cityHash64(p.m, b.v)) FROM lazy_bloom2_probe AS p INNER JOIN lazy_bloom2_build AS b ON p.k32 = b.k32 AND p.k = b.k SETTINGS log_comment = 'lazy_bloom2';
SELECT 'INNER fs3 k32', count(), sum(cityHash64(p.m, b.v)) FROM lazy_bloom2_probe AS p INNER JOIN lazy_bloom2_build AS b ON p.fs3 = b.fs3 AND p.k32 = b.k32 SETTINGS log_comment = 'lazy_bloom2';
SELECT 'INNER fs16 k', count(), sum(cityHash64(p.m, b.v)) FROM lazy_bloom2_probe AS p INNER JOIN lazy_bloom2_build AS b ON p.fs16 = b.fs16 AND p.k = b.k SETTINGS log_comment = 'lazy_bloom2';
-- The join builds a filter only for the non-nullable key.
SELECT 'INNER nk k', count(), sum(cityHash64(p.m, b.v)) FROM lazy_bloom2_probe AS p INNER JOIN lazy_bloom2_build AS b ON p.nk = b.nk AND p.k = b.k SETTINGS log_comment = 'lazy_bloom2_nullable';
-- The table stores only hashes for this pair, so the streams keep their filters.
SELECT 'INNER s k', count(), sum(cityHash64(p.m, b.v)) FROM lazy_bloom2_probe AS p INNER JOIN lazy_bloom2_build AS b ON p.s = b.s AND p.k = b.k SETTINGS log_comment = 'lazy_bloom2_hashed';
SELECT 'INNER k k2 k32', count(), sum(cityHash64(p.m, b.v)) FROM lazy_bloom2_probe AS p INNER JOIN lazy_bloom2_build AS b ON p.k = b.k AND p.k2 = b.k2 AND p.k32 = b.k32 SETTINGS log_comment = 'lazy_bloom2_three_keys';

SELECT '-- a hash table split into parts';
SELECT 'parallel INNER k k2', count(), sum(cityHash64(p.m, b.v)) FROM lazy_bloom2_probe AS p INNER JOIN lazy_bloom2_build AS b ON p.k = b.k AND p.k2 = b.k2 SETTINGS hash_join_layout = 'parallel', log_comment = 'lazy_bloom2';

SELECT '-- statistics that size the filters below the fill limit keep the filters of the build streams';
SET join_runtime_filter_size_from_hash_table_stats = 1, collect_hash_table_stats_during_joins = 1;
SELECT 'stats fit', count(), sum(cityHash64(p.m, b.v)) FROM lazy_bloom2_probe AS p INNER JOIN lazy_bloom2_build AS b ON p.k = b.k AND p.k2 = b.k2 SETTINGS log_comment = 'stats_warmup' FORMAT Null;
SELECT 'stats fit', count(), sum(cityHash64(p.m, b.v)) FROM lazy_bloom2_probe AS p INNER JOIN lazy_bloom2_build AS b ON p.k = b.k AND p.k2 = b.k2 SETTINGS log_comment = 'lazy_bloom2_stats_fit';

-- A filter declined at an earlier decision may still be built.
SELECT '-- profile events: queries, deferred, built one filter, never built';
SYSTEM FLUSH LOGS query_log;
SELECT log_comment, count(), countIf(ProfileEvents['RuntimeFilterBloomFiltersDeferredToHashTable'] > 0),
    countIf(ProfileEvents['RuntimeFilterHashTableBloomFiltersBuilt'] = 1),
    countIf(ProfileEvents['RuntimeFilterHashTableBloomFiltersNotBuilt'] > 0 AND ProfileEvents['RuntimeFilterHashTableBloomFiltersBuilt'] = 0)
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND event_date >= yesterday() AND log_comment LIKE 'lazy_bloom2%'
GROUP BY log_comment
ORDER BY log_comment;

-- The Bloom filter of a `grace_hash` join must include keys from every build bucket.
SET join_algorithm = 'grace_hash', grace_hash_join_initial_buckets = 2;
SET join_runtime_filter_size_from_hash_table_stats = 0;

SELECT '-- grace hash join kinds, UInt64 key';
SELECT 'INNER k', count(), sum(cityHash64(p.m, b.v)) FROM lazy_bloom2_probe AS p INNER JOIN lazy_bloom2_build AS b ON p.k = b.k SETTINGS log_comment = 'lazy_grace_inner_k';
SELECT 'INNER ANY k', count(), sum(cityHash64(p.m, b.v)) FROM lazy_bloom2_probe AS p INNER ANY JOIN lazy_bloom2_build AS b ON p.k = b.k SETTINGS log_comment = 'lazy_grace_inner_any_k';
SELECT 'RIGHT k', count(), sum(cityHash64(b.m, b.v)) FROM lazy_bloom2_probe AS p RIGHT JOIN lazy_bloom2_build AS b ON p.k = b.k SETTINGS log_comment = 'lazy_grace_right_k';
SELECT 'LEFT SEMI k', count(), sum(cityHash64(p.m)) FROM lazy_bloom2_probe AS p LEFT SEMI JOIN lazy_bloom2_build AS b ON p.k = b.k SETTINGS log_comment = 'lazy_grace_left_semi_k';
SELECT 'RIGHT SEMI k', count(), sum(cityHash64(b.m, b.v)) FROM lazy_bloom2_probe AS p RIGHT SEMI JOIN lazy_bloom2_build AS b ON p.k = b.k SETTINGS log_comment = 'lazy_grace_right_semi_k';
SELECT 'RIGHT ANTI k', count(), sum(cityHash64(b.m, b.v)) FROM lazy_bloom2_probe AS p RIGHT ANTI JOIN lazy_bloom2_build AS b ON p.k = b.k SETTINGS log_comment = 'lazy_grace_right_anti_k';
-- The build streams keep the inverted filter for `LEFT ANTI`.
SELECT 'LEFT ANTI k', count(), sum(cityHash64(p.m)) FROM lazy_bloom2_probe AS p LEFT ANTI JOIN lazy_bloom2_build AS b ON p.k = b.k SETTINGS log_comment = 'lazy_grace_anti';

SELECT '-- key types';
SELECT 'INNER k32', count(), sum(cityHash64(p.m, b.v)) FROM lazy_bloom2_probe AS p INNER JOIN lazy_bloom2_build AS b ON p.k32 = b.k32 SETTINGS log_comment = 'lazy_grace_inner_k32';
SELECT 'INNER fs16', count(), sum(cityHash64(p.m, b.v)) FROM lazy_bloom2_probe AS p INNER JOIN lazy_bloom2_build AS b ON p.fs16 = b.fs16 SETTINGS log_comment = 'lazy_grace_inner_fs16';
SELECT 'INNER lcs', count(), sum(cityHash64(p.m, b.v)) FROM lazy_bloom2_probe AS p INNER JOIN lazy_bloom2_build AS b ON p.lcs = b.lcs SETTINGS log_comment = 'lazy_grace_inner_lcs';
-- A nullable join key uses an exact runtime filter.
SELECT 'INNER k nk', count(), sum(cityHash64(p.m, b.v)) FROM lazy_bloom2_probe AS p INNER JOIN lazy_bloom2_build AS b ON p.k = b.nk SETTINGS log_comment = 'lazy_grace_inner_k_nk';
SELECT 'INNER nk', count(), sum(cityHash64(p.m, b.v)) FROM lazy_bloom2_probe AS p INNER JOIN lazy_bloom2_build AS b ON p.nk = b.nk SETTINGS log_comment = 'lazy_grace_nullable';

SELECT '-- several keys';
SELECT 'INNER k k2', count(), sum(cityHash64(p.m, b.v)) FROM lazy_bloom2_probe AS p INNER JOIN lazy_bloom2_build AS b ON p.k = b.k AND p.k2 = b.k2 SETTINGS log_comment = 'lazy_grace_inner_k_k2';
SELECT 'INNER s k', count(), sum(cityHash64(p.m, b.v)) FROM lazy_bloom2_probe AS p INNER JOIN lazy_bloom2_build AS b ON p.s = b.s AND p.k = b.k SETTINGS log_comment = 'lazy_grace_inner_s_k';
SELECT 'LEFT SEMI lcs k32', count(), sum(cityHash64(p.m)) FROM lazy_bloom2_probe AS p LEFT SEMI JOIN lazy_bloom2_build AS b ON p.lcs = b.lcs AND p.k32 = b.k32 SETTINGS log_comment = 'lazy_grace_left_semi_lcs_k32';
SELECT 'INNER k k2 k32', count(), sum(cityHash64(p.m, b.v)) FROM lazy_bloom2_probe AS p INNER JOIN lazy_bloom2_build AS b ON p.k = b.k AND p.k2 = b.k2 AND p.k32 = b.k32 SETTINGS log_comment = 'lazy_grace_inner_three_keys';

SELECT '-- grace hash repartitions during the build';
SELECT 'INNER k, rehash', count(), sum(cityHash64(p.m, b.v)) FROM lazy_bloom2_probe AS p INNER JOIN lazy_bloom2_build AS b ON p.k = b.k SETTINGS max_bytes_before_external_join = 100000, log_comment = 'lazy_grace_rehash';

SELECT '-- a hash join that spills hands its filters to the grace hash join';
SELECT 'spill INNER k', count(), sum(cityHash64(p.m, b.v)) FROM lazy_bloom2_probe AS p INNER JOIN lazy_bloom2_build AS b ON p.k = b.k SETTINGS join_algorithm = 'hash', max_bytes_before_external_join = 100000, log_comment = 'lazy_grace_spill_k';
SELECT 'spill INNER k k2', count(), sum(cityHash64(p.m, b.v)) FROM lazy_bloom2_probe AS p INNER JOIN lazy_bloom2_build AS b ON p.k = b.k AND p.k2 = b.k2 SETTINGS join_algorithm = 'hash', max_bytes_before_external_join = 100000, log_comment = 'lazy_grace_spill_k_k2';

SELECT '-- a fill limit that the filter exceeds before any halving: no filter';
SELECT 'max ratio', count(), sum(cityHash64(p.m, b.v)) FROM lazy_bloom2_probe AS p INNER JOIN lazy_bloom2_build AS b ON p.k = b.k SETTINGS join_runtime_bloom_filter_max_ratio_of_set_bits = 0.1, log_comment = 'lazy_grace_max_ratio';

SELECT '-- profile events: queries, deferred, built, not built';
SYSTEM FLUSH LOGS query_log;
SELECT log_comment, count(), countIf(ProfileEvents['RuntimeFilterBloomFiltersDeferredToHashTable'] > 0),
    sum(ProfileEvents['RuntimeFilterHashTableBloomFiltersBuilt']),
    sum(ProfileEvents['RuntimeFilterHashTableBloomFiltersNotBuilt'])
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND event_date >= yesterday() AND log_comment LIKE 'lazy_grace%'
GROUP BY log_comment
ORDER BY log_comment;

SELECT '-- the spilling joins switched to the grace hash join';
SELECT log_comment, countIf(ProfileEvents['JoinSpillingHashJoinSwitchedToGraceJoin'] > 0)
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND event_date >= yesterday() AND log_comment LIKE 'lazy_grace_spill%'
GROUP BY log_comment
ORDER BY log_comment;

DROP TABLE lazy_bloom2_probe;
DROP TABLE lazy_bloom2_build;
