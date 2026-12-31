-- The Bloom filter of a `grace_hash` join must include keys from every build bucket.

SET enable_join_runtime_filters = 1, join_runtime_filter_min_probe_rows = 0;
-- Pin (randomized in CI):
-- With a limit of 1.0 the stream filter always fits, so the join never takes it over.
-- The hash function count changes the bits-per-key limit that decides whether the join takes the filter over.
-- The parallel layout builds no direct-addressed table and moves the decision to the join.
SET join_runtime_bloom_filter_max_ratio_of_set_bits = 0.7, join_runtime_bloom_filter_hash_functions = 3, hash_join_layout = 'auto';
SET join_runtime_filter_exact_values_limit = 10000;
-- The 20,000 build keys exceed the capacity of the 4 KiB stream filter.
SET join_runtime_bloom_filter_bytes = 4096;
SET join_runtime_filter_size_from_hash_table_stats = 0;
SET query_plan_join_swap_table = 0, query_plan_optimize_join_order_randomize = 0;
SET query_plan_optimize_join_order_limit = 10;
SET join_algorithm = 'grace_hash', grace_hash_join_initial_buckets = 2, join_use_nulls = 0;
SET enable_parallel_replicas = 0;
-- The test runner may add column statistics to the tables, which would change the key column of the filter.
SET use_statistics = 0;
SET max_threads = 4;

DROP TABLE IF EXISTS join_bloom_grace_probe;
DROP TABLE IF EXISTS join_bloom_grace_build;

-- Disable automatic probe statistics because these queries do not use them.
CREATE TABLE join_bloom_grace_probe
(
    m UInt64, k UInt64, k2 UInt64, k32 UInt32, fs16 FixedString(16), s String, lcs LowCardinality(String), nk Nullable(UInt64)
)
ENGINE = MergeTree ORDER BY tuple() SETTINGS auto_statistics_types = '';

INSERT INTO join_bloom_grace_probe
SELECT m, k, k * 7 + 3, toUInt32(k), toFixedString(toString(k), 16), toString(k), toString(k), if(m % 10 = 0, NULL, k)
FROM (SELECT (number * 7919) % 200000 AS m, m * 1013 AS k FROM numbers(200000));

CREATE TABLE join_bloom_grace_build
(
    m UInt64, k UInt64, k2 UInt64, k32 UInt32, fs16 FixedString(16), s String, lcs LowCardinality(String), nk Nullable(UInt64),
    v UInt64
)
ENGINE = MergeTree ORDER BY tuple();

INSERT INTO join_bloom_grace_build
SELECT m, k, k * 7 + 3, toUInt32(k), toFixedString(toString(k), 16), toString(k), toString(k), if(m % 10 = 0, NULL, k), number
FROM (SELECT 198000 + number AS m, m * 1013 AS k, number FROM numbers(20000));

-- Each value occurs on the probe side, but the pair never matches.
INSERT INTO join_bloom_grace_build (m, k, k2, v)
SELECT 3000000 + number, number * 1013, (number + 1) * 1013 * 7 + 3, 30000 + number FROM numbers(100);

SELECT '-- join kinds, UInt64 key';
SELECT 'INNER k', count(), sum(cityHash64(p.m, b.v)) FROM join_bloom_grace_probe AS p INNER JOIN join_bloom_grace_build AS b ON p.k = b.k SETTINGS log_comment = 'join_bloom_grace_inner_k';
SELECT 'INNER ANY k', count(), sum(cityHash64(p.m, b.v)) FROM join_bloom_grace_probe AS p INNER ANY JOIN join_bloom_grace_build AS b ON p.k = b.k SETTINGS log_comment = 'join_bloom_grace_inner_any_k';
SELECT 'RIGHT k', count(), sum(cityHash64(p.m, b.m, b.v)) FROM join_bloom_grace_probe AS p RIGHT JOIN join_bloom_grace_build AS b ON p.k = b.k SETTINGS log_comment = 'join_bloom_grace_right_k';
SELECT 'LEFT SEMI k', count(), sum(cityHash64(p.m)) FROM join_bloom_grace_probe AS p LEFT SEMI JOIN join_bloom_grace_build AS b ON p.k = b.k SETTINGS log_comment = 'join_bloom_grace_left_semi_k';
SELECT 'RIGHT SEMI k', count(), sum(cityHash64(b.m, b.v)) FROM join_bloom_grace_probe AS p RIGHT SEMI JOIN join_bloom_grace_build AS b ON p.k = b.k SETTINGS log_comment = 'join_bloom_grace_right_semi_k';
SELECT 'RIGHT ANTI k', count(), sum(cityHash64(b.m, b.v)) FROM join_bloom_grace_probe AS p RIGHT ANTI JOIN join_bloom_grace_build AS b ON p.k = b.k SETTINGS log_comment = 'join_bloom_grace_right_anti_k';
-- The build streams keep the inverted filter for `LEFT ANTI`.
SELECT 'LEFT ANTI k', count(), sum(cityHash64(p.m)) FROM join_bloom_grace_probe AS p LEFT ANTI JOIN join_bloom_grace_build AS b ON p.k = b.k SETTINGS log_comment = 'join_bloom_grace_anti';

SELECT '-- key types';
SELECT 'INNER k32', count(), sum(cityHash64(p.m, b.v)) FROM join_bloom_grace_probe AS p INNER JOIN join_bloom_grace_build AS b ON p.k32 = b.k32 SETTINGS log_comment = 'join_bloom_grace_inner_k32';
SELECT 'INNER fs16', count(), sum(cityHash64(p.m, b.v)) FROM join_bloom_grace_probe AS p INNER JOIN join_bloom_grace_build AS b ON p.fs16 = b.fs16 SETTINGS log_comment = 'join_bloom_grace_inner_fs16';
SELECT 'INNER lcs', count(), sum(cityHash64(p.m, b.v)) FROM join_bloom_grace_probe AS p INNER JOIN join_bloom_grace_build AS b ON p.lcs = b.lcs SETTINGS log_comment = 'join_bloom_grace_inner_lcs';
-- A nullable join key gets the Bloom filter of its nested values.
SELECT 'INNER k nk', count(), sum(cityHash64(p.m, b.v)) FROM join_bloom_grace_probe AS p INNER JOIN join_bloom_grace_build AS b ON p.k = b.nk SETTINGS log_comment = 'join_bloom_grace_inner_k_nk';
SELECT 'INNER nk', count(), sum(cityHash64(p.m, b.v)) FROM join_bloom_grace_probe AS p INNER JOIN join_bloom_grace_build AS b ON p.nk = b.nk SETTINGS log_comment = 'join_bloom_grace_nullable';

SELECT '-- several keys';
SELECT 'INNER k k2', count(), sum(cityHash64(p.m, b.v)) FROM join_bloom_grace_probe AS p INNER JOIN join_bloom_grace_build AS b ON p.k = b.k AND p.k2 = b.k2 SETTINGS log_comment = 'join_bloom_grace_inner_k_k2';
SELECT 'INNER s k', count(), sum(cityHash64(p.m, b.v)) FROM join_bloom_grace_probe AS p INNER JOIN join_bloom_grace_build AS b ON p.s = b.s AND p.k = b.k SETTINGS log_comment = 'join_bloom_grace_inner_s_k';
SELECT 'LEFT SEMI lcs k32', count(), sum(cityHash64(p.m)) FROM join_bloom_grace_probe AS p LEFT SEMI JOIN join_bloom_grace_build AS b ON p.lcs = b.lcs AND p.k32 = b.k32 SETTINGS log_comment = 'join_bloom_grace_left_semi_lcs_k32';
SELECT 'INNER k k2 k32', count(), sum(cityHash64(p.m, b.v)) FROM join_bloom_grace_probe AS p INNER JOIN join_bloom_grace_build AS b ON p.k = b.k AND p.k2 = b.k2 AND p.k32 = b.k32 SETTINGS log_comment = 'join_bloom_grace_inner_three_keys';

-- The join builds the filter of `k`, the first key of the `ON` clause, and takes over only that column, so `k2` keeps a
-- working stream Bloom filter: a disabled one would print `disabled`. Without `forced`, the planner keeps both stream filters,
-- because 64 KiB hold the 20,100 build keys of either column.
SELECT '-- the key column that the join does not build keeps its stream filter';
SELECT extract(explain, 'Runtime filter \\(([^,:]+)') AS kind
FROM
(
    EXPLAIN ANALYZE
    SELECT count(), sum(cityHash64(p.m, b.v))
    FROM join_bloom_grace_probe AS p
    INNER JOIN join_bloom_grace_build AS b ON p.k = b.k AND p.k2 = b.k2
    SETTINGS join_runtime_bloom_filter_built_by_join = 'forced', join_runtime_bloom_filter_bytes = 65536
)
WHERE explain LIKE '%Runtime filter (%'
ORDER BY kind;

-- Force a bucket split without creating many small temporary files.
SELECT '-- grace hash repartitions during the build';
SELECT 'INNER k, rehash', count(), sum(cityHash64(p.m, b.v)) FROM join_bloom_grace_probe AS p INNER JOIN join_bloom_grace_build AS b ON p.k = b.k SETTINGS max_bytes_before_external_join = 1000000, log_comment = 'join_bloom_grace_rehash';
SELECT toFloat64(extract(explain, 'rehashes ([0-9.]+)')) > 0
FROM
(
    EXPLAIN ANALYZE
    SELECT count(), sum(cityHash64(p.m, b.v))
    FROM join_bloom_grace_probe AS p
    INNER JOIN join_bloom_grace_build AS b ON p.k = b.k
    SETTINGS max_bytes_before_external_join = 1000000
)
WHERE explain LIKE '%rehashes%';

SELECT '-- a hash join that spills hands its filters to the grace hash join';
SELECT 'spill INNER k', count(), sum(cityHash64(p.m, b.v)) FROM join_bloom_grace_probe AS p INNER JOIN join_bloom_grace_build AS b ON p.k = b.k SETTINGS join_algorithm = 'hash', max_bytes_before_external_join = 1000000, log_comment = 'join_bloom_grace_spill_k';
SELECT 'spill INNER k k2', count(), sum(cityHash64(p.m, b.v)) FROM join_bloom_grace_probe AS p INNER JOIN join_bloom_grace_build AS b ON p.k = b.k AND p.k2 = b.k2 SETTINGS join_algorithm = 'hash', max_bytes_before_external_join = 1000000, log_comment = 'join_bloom_grace_spill_k_k2';

SELECT '-- discard the overfilled filter before halving it';
SELECT 'max ratio', count(), sum(cityHash64(p.m, b.v)) FROM join_bloom_grace_probe AS p INNER JOIN join_bloom_grace_build AS b ON p.k = b.k SETTINGS join_runtime_bloom_filter_max_ratio_of_set_bits = 0.1, log_comment = 'join_bloom_grace_max_ratio';

SELECT '-- profile events: queries, left to the join, built, not built';
SYSTEM FLUSH LOGS query_log;
SELECT log_comment, count(), countIf(ProfileEvents['RuntimeFiltersLeftToJoinBloomFilter'] > 0),
    sum(ProfileEvents['RuntimeFilterJoinBloomFiltersBuilt']),
    sum(ProfileEvents['RuntimeFilterJoinBloomFiltersDeclinedByFillLimit'])
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND event_date >= yesterday() AND log_comment LIKE 'join_bloom_grace%'
GROUP BY log_comment
ORDER BY log_comment;

SELECT '-- the spilling joins switched to the grace hash join';
SELECT log_comment, countIf(ProfileEvents['JoinSpillingHashJoinSwitchedToGraceJoin'] > 0)
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND event_date >= yesterday() AND log_comment LIKE 'join_bloom_grace_spill%'
GROUP BY log_comment
ORDER BY log_comment;

DROP TABLE join_bloom_grace_probe;
DROP TABLE join_bloom_grace_build;
