-- With `join_runtime_bloom_filter_lazy`, a `grace_hash` join builds the Bloom filters of its key columns from the right
-- blocks before it splits them into buckets, and publishes them when the build ends. Each query runs with the setting off
-- and on, and both must return the same rows.

SET enable_analyzer = 1;
SET enable_join_runtime_filters = 1, join_runtime_filter_min_probe_rows = 0;
SET join_runtime_filter_exact_values_limit = 10000;
-- The 20000 rows of the build side do not fit a filter of 4 KiB, so the build streams leave the filter to the join.
SET join_runtime_bloom_filter_bytes = 4096;
SET join_runtime_filter_size_from_hash_table_stats = 0;
SET query_plan_join_swap_table = 0, query_plan_optimize_join_order_randomize = 0;
SET query_plan_optimize_join_order_limit = 10;
SET join_algorithm = 'grace_hash', grace_hash_join_initial_buckets = 2, join_use_nulls = 0;
SET enable_parallel_replicas = 0;
SET max_threads = 4;

DROP TABLE IF EXISTS lazy_grace_probe;
DROP TABLE IF EXISTS lazy_grace_build;

-- 1M probe rows of distinct keys in a shuffled order. 10000 of the 20000 build keys match 1 % of the probe rows.
CREATE TABLE lazy_grace_probe
(
    m UInt64, k UInt64, k2 UInt64, k32 UInt32, fs16 FixedString(16), s String, lcs LowCardinality(String), nk Nullable(UInt64)
)
ENGINE = MergeTree ORDER BY tuple();

INSERT INTO lazy_grace_probe
SELECT m, k, k * 7 + 3, toUInt32(k), toFixedString(toString(k), 16), toString(k), toString(k), if(m % 10 = 0, NULL, k)
FROM (SELECT (number * 7919) % 1000000 AS m, m * 1013 AS k FROM numbers(1000000));

CREATE TABLE lazy_grace_build
(
    m UInt64, k UInt64, k2 UInt64, k32 UInt32, fs16 FixedString(16), s String, lcs LowCardinality(String), nk Nullable(UInt64),
    v UInt64
)
ENGINE = MergeTree ORDER BY tuple();

INSERT INTO lazy_grace_build
SELECT m, k, k * 7 + 3, toUInt32(k), toFixedString(toString(k), 16), toString(k), toString(k), if(m % 10 = 0, NULL, k), number
FROM (SELECT 990000 + number AS m, m * 1013 AS k, number FROM numbers(20000));

-- Build rows whose two keys each match a probe row, but never the same one: no probe row joins them.
INSERT INTO lazy_grace_build (m, k, k2, v)
SELECT 3000000 + number, number * 1013, (number + 1) * 1013 * 7 + 3, 30000 + number FROM numbers(100);


SELECT '-- join kinds, UInt64 key';
SELECT 'INNER k', 0, count(), sum(cityHash64(p.m, b.v)) FROM lazy_grace_probe AS p INNER JOIN lazy_grace_build AS b ON p.k = b.k SETTINGS join_runtime_bloom_filter_lazy = 0, log_comment = 'lazy_grace_inner_k_0';
SELECT 'INNER k', 1, count(), sum(cityHash64(p.m, b.v)) FROM lazy_grace_probe AS p INNER JOIN lazy_grace_build AS b ON p.k = b.k SETTINGS join_runtime_bloom_filter_lazy = 1, log_comment = 'lazy_grace_inner_k_1';
SELECT 'INNER ANY k', 0, count(), sum(cityHash64(p.m, b.v)) FROM lazy_grace_probe AS p INNER ANY JOIN lazy_grace_build AS b ON p.k = b.k SETTINGS join_runtime_bloom_filter_lazy = 0, log_comment = 'lazy_grace_inner_any_k_0';
SELECT 'INNER ANY k', 1, count(), sum(cityHash64(p.m, b.v)) FROM lazy_grace_probe AS p INNER ANY JOIN lazy_grace_build AS b ON p.k = b.k SETTINGS join_runtime_bloom_filter_lazy = 1, log_comment = 'lazy_grace_inner_any_k_1';
SELECT 'RIGHT k', 0, count(), sum(cityHash64(b.m, b.v)) FROM lazy_grace_probe AS p RIGHT JOIN lazy_grace_build AS b ON p.k = b.k SETTINGS join_runtime_bloom_filter_lazy = 0, log_comment = 'lazy_grace_right_k_0';
SELECT 'RIGHT k', 1, count(), sum(cityHash64(b.m, b.v)) FROM lazy_grace_probe AS p RIGHT JOIN lazy_grace_build AS b ON p.k = b.k SETTINGS join_runtime_bloom_filter_lazy = 1, log_comment = 'lazy_grace_right_k_1';
SELECT 'LEFT SEMI k', 0, count(), sum(cityHash64(p.m)) FROM lazy_grace_probe AS p LEFT SEMI JOIN lazy_grace_build AS b ON p.k = b.k SETTINGS join_runtime_bloom_filter_lazy = 0, log_comment = 'lazy_grace_left_semi_k_0';
SELECT 'LEFT SEMI k', 1, count(), sum(cityHash64(p.m)) FROM lazy_grace_probe AS p LEFT SEMI JOIN lazy_grace_build AS b ON p.k = b.k SETTINGS join_runtime_bloom_filter_lazy = 1, log_comment = 'lazy_grace_left_semi_k_1';
SELECT 'RIGHT SEMI k', 0, count(), sum(cityHash64(b.m, b.v)) FROM lazy_grace_probe AS p RIGHT SEMI JOIN lazy_grace_build AS b ON p.k = b.k SETTINGS join_runtime_bloom_filter_lazy = 0, log_comment = 'lazy_grace_right_semi_k_0';
SELECT 'RIGHT SEMI k', 1, count(), sum(cityHash64(b.m, b.v)) FROM lazy_grace_probe AS p RIGHT SEMI JOIN lazy_grace_build AS b ON p.k = b.k SETTINGS join_runtime_bloom_filter_lazy = 1, log_comment = 'lazy_grace_right_semi_k_1';
SELECT 'RIGHT ANTI k', 0, count(), sum(cityHash64(b.m, b.v)) FROM lazy_grace_probe AS p RIGHT ANTI JOIN lazy_grace_build AS b ON p.k = b.k SETTINGS join_runtime_bloom_filter_lazy = 0, log_comment = 'lazy_grace_right_anti_k_0';
SELECT 'RIGHT ANTI k', 1, count(), sum(cityHash64(b.m, b.v)) FROM lazy_grace_probe AS p RIGHT ANTI JOIN lazy_grace_build AS b ON p.k = b.k SETTINGS join_runtime_bloom_filter_lazy = 1, log_comment = 'lazy_grace_right_anti_k_1';
-- The filter of `LEFT ANTI` passes the rows whose key is not in the set: it stays with the build streams.
SELECT 'LEFT ANTI k', 0, count(), sum(cityHash64(p.m)) FROM lazy_grace_probe AS p LEFT ANTI JOIN lazy_grace_build AS b ON p.k = b.k SETTINGS join_runtime_bloom_filter_lazy = 0, log_comment = 'lazy_grace_anti_0';
SELECT 'LEFT ANTI k', 1, count(), sum(cityHash64(p.m)) FROM lazy_grace_probe AS p LEFT ANTI JOIN lazy_grace_build AS b ON p.k = b.k SETTINGS join_runtime_bloom_filter_lazy = 1, log_comment = 'lazy_grace_anti_1';

SELECT '-- key types';
SELECT 'INNER k32', 0, count(), sum(cityHash64(p.m, b.v)) FROM lazy_grace_probe AS p INNER JOIN lazy_grace_build AS b ON p.k32 = b.k32 SETTINGS join_runtime_bloom_filter_lazy = 0, log_comment = 'lazy_grace_inner_k32_0';
SELECT 'INNER k32', 1, count(), sum(cityHash64(p.m, b.v)) FROM lazy_grace_probe AS p INNER JOIN lazy_grace_build AS b ON p.k32 = b.k32 SETTINGS join_runtime_bloom_filter_lazy = 1, log_comment = 'lazy_grace_inner_k32_1';
SELECT 'INNER s', 0, count(), sum(cityHash64(p.m, b.v)) FROM lazy_grace_probe AS p INNER JOIN lazy_grace_build AS b ON p.s = b.s SETTINGS join_runtime_bloom_filter_lazy = 0, log_comment = 'lazy_grace_inner_s_0';
SELECT 'INNER s', 1, count(), sum(cityHash64(p.m, b.v)) FROM lazy_grace_probe AS p INNER JOIN lazy_grace_build AS b ON p.s = b.s SETTINGS join_runtime_bloom_filter_lazy = 1, log_comment = 'lazy_grace_inner_s_1';
SELECT 'INNER fs16', 0, count(), sum(cityHash64(p.m, b.v)) FROM lazy_grace_probe AS p INNER JOIN lazy_grace_build AS b ON p.fs16 = b.fs16 SETTINGS join_runtime_bloom_filter_lazy = 0, log_comment = 'lazy_grace_inner_fs16_0';
SELECT 'INNER fs16', 1, count(), sum(cityHash64(p.m, b.v)) FROM lazy_grace_probe AS p INNER JOIN lazy_grace_build AS b ON p.fs16 = b.fs16 SETTINGS join_runtime_bloom_filter_lazy = 1, log_comment = 'lazy_grace_inner_fs16_1';
SELECT 'INNER lcs', 0, count(), sum(cityHash64(p.m, b.v)) FROM lazy_grace_probe AS p INNER JOIN lazy_grace_build AS b ON p.lcs = b.lcs SETTINGS join_runtime_bloom_filter_lazy = 0, log_comment = 'lazy_grace_inner_lcs_0';
SELECT 'INNER lcs', 1, count(), sum(cityHash64(p.m, b.v)) FROM lazy_grace_probe AS p INNER JOIN lazy_grace_build AS b ON p.lcs = b.lcs SETTINGS join_runtime_bloom_filter_lazy = 1, log_comment = 'lazy_grace_inner_lcs_1';
-- A `Nullable` key on either side gives a `Nullable` filter, which keeps its exact set.
SELECT 'INNER k nk', 0, count(), sum(cityHash64(p.m, b.v)) FROM lazy_grace_probe AS p INNER JOIN lazy_grace_build AS b ON p.k = b.nk SETTINGS join_runtime_bloom_filter_lazy = 0, log_comment = 'lazy_grace_inner_k_nk_0';
SELECT 'INNER k nk', 1, count(), sum(cityHash64(p.m, b.v)) FROM lazy_grace_probe AS p INNER JOIN lazy_grace_build AS b ON p.k = b.nk SETTINGS join_runtime_bloom_filter_lazy = 1, log_comment = 'lazy_grace_inner_k_nk_1';
SELECT 'INNER nk', 0, count(), sum(cityHash64(p.m, b.v)) FROM lazy_grace_probe AS p INNER JOIN lazy_grace_build AS b ON p.nk = b.nk SETTINGS join_runtime_bloom_filter_lazy = 0, log_comment = 'lazy_grace_nullable_0';
SELECT 'INNER nk', 1, count(), sum(cityHash64(p.m, b.v)) FROM lazy_grace_probe AS p INNER JOIN lazy_grace_build AS b ON p.nk = b.nk SETTINGS join_runtime_bloom_filter_lazy = 1, log_comment = 'lazy_grace_nullable_1';

SELECT '-- two keys';
SELECT 'INNER k k2', 0, count(), sum(cityHash64(p.m, b.v)) FROM lazy_grace_probe AS p INNER JOIN lazy_grace_build AS b ON p.k = b.k AND p.k2 = b.k2 SETTINGS join_runtime_bloom_filter_lazy = 0, log_comment = 'lazy_grace_inner_k_k2_0';
SELECT 'INNER k k2', 1, count(), sum(cityHash64(p.m, b.v)) FROM lazy_grace_probe AS p INNER JOIN lazy_grace_build AS b ON p.k = b.k AND p.k2 = b.k2 SETTINGS join_runtime_bloom_filter_lazy = 1, log_comment = 'lazy_grace_inner_k_k2_1';
SELECT 'INNER s k', 0, count(), sum(cityHash64(p.m, b.v)) FROM lazy_grace_probe AS p INNER JOIN lazy_grace_build AS b ON p.s = b.s AND p.k = b.k SETTINGS join_runtime_bloom_filter_lazy = 0, log_comment = 'lazy_grace_inner_s_k_0';
SELECT 'INNER s k', 1, count(), sum(cityHash64(p.m, b.v)) FROM lazy_grace_probe AS p INNER JOIN lazy_grace_build AS b ON p.s = b.s AND p.k = b.k SETTINGS join_runtime_bloom_filter_lazy = 1, log_comment = 'lazy_grace_inner_s_k_1';
SELECT 'LEFT SEMI lcs k32', 0, count(), sum(cityHash64(p.m)) FROM lazy_grace_probe AS p LEFT SEMI JOIN lazy_grace_build AS b ON p.lcs = b.lcs AND p.k32 = b.k32 SETTINGS join_runtime_bloom_filter_lazy = 0, log_comment = 'lazy_grace_left_semi_lcs_k32_0';
SELECT 'LEFT SEMI lcs k32', 1, count(), sum(cityHash64(p.m)) FROM lazy_grace_probe AS p LEFT SEMI JOIN lazy_grace_build AS b ON p.lcs = b.lcs AND p.k32 = b.k32 SETTINGS join_runtime_bloom_filter_lazy = 1, log_comment = 'lazy_grace_left_semi_lcs_k32_1';
-- A join on three keys keeps the filters of the build streams.
SELECT 'INNER k k2 k32', 0, count(), sum(cityHash64(p.m, b.v)) FROM lazy_grace_probe AS p INNER JOIN lazy_grace_build AS b ON p.k = b.k AND p.k2 = b.k2 AND p.k32 = b.k32 SETTINGS join_runtime_bloom_filter_lazy = 0, log_comment = 'lazy_grace_inner_three_keys_0';
SELECT 'INNER k k2 k32', 1, count(), sum(cityHash64(p.m, b.v)) FROM lazy_grace_probe AS p INNER JOIN lazy_grace_build AS b ON p.k = b.k AND p.k2 = b.k2 AND p.k32 = b.k32 SETTINGS join_runtime_bloom_filter_lazy = 1, log_comment = 'lazy_grace_inner_three_keys_1';

SELECT '-- 4 buckets, and buckets that split while the build runs';
SELECT 'INNER k, 4 buckets', 0, count(), sum(cityHash64(p.m, b.v)) FROM lazy_grace_probe AS p INNER JOIN lazy_grace_build AS b ON p.k = b.k SETTINGS join_runtime_bloom_filter_lazy = 0, grace_hash_join_initial_buckets = 4, log_comment = 'lazy_grace_inner_k_4_buckets_0';
SELECT 'INNER k, 4 buckets', 1, count(), sum(cityHash64(p.m, b.v)) FROM lazy_grace_probe AS p INNER JOIN lazy_grace_build AS b ON p.k = b.k SETTINGS join_runtime_bloom_filter_lazy = 1, grace_hash_join_initial_buckets = 4, log_comment = 'lazy_grace_inner_k_4_buckets_1';
SELECT 'INNER k k2, 4 buckets', 0, count(), sum(cityHash64(p.m, b.v)) FROM lazy_grace_probe AS p INNER JOIN lazy_grace_build AS b ON p.k = b.k AND p.k2 = b.k2 SETTINGS join_runtime_bloom_filter_lazy = 0, grace_hash_join_initial_buckets = 4, log_comment = 'lazy_grace_inner_k_k2_4_buckets_0';
SELECT 'INNER k k2, 4 buckets', 1, count(), sum(cityHash64(p.m, b.v)) FROM lazy_grace_probe AS p INNER JOIN lazy_grace_build AS b ON p.k = b.k AND p.k2 = b.k2 SETTINGS join_runtime_bloom_filter_lazy = 1, grace_hash_join_initial_buckets = 4, log_comment = 'lazy_grace_inner_k_k2_4_buckets_1';
SELECT 'INNER k, rehash', 0, count(), sum(cityHash64(p.m, b.v)) FROM lazy_grace_probe AS p INNER JOIN lazy_grace_build AS b ON p.k = b.k SETTINGS join_runtime_bloom_filter_lazy = 0, max_bytes_before_external_join = 100000, log_comment = 'lazy_grace_rehash_0';
SELECT 'INNER k, rehash', 1, count(), sum(cityHash64(p.m, b.v)) FROM lazy_grace_probe AS p INNER JOIN lazy_grace_build AS b ON p.k = b.k SETTINGS join_runtime_bloom_filter_lazy = 1, max_bytes_before_external_join = 100000, log_comment = 'lazy_grace_rehash_1';

SELECT '-- a hash join that spills hands its filters to the grace hash join';
SELECT 'spill INNER k', 0, count(), sum(cityHash64(p.m, b.v)) FROM lazy_grace_probe AS p INNER JOIN lazy_grace_build AS b ON p.k = b.k SETTINGS join_runtime_bloom_filter_lazy = 0, join_algorithm = 'hash', max_bytes_before_external_join = 100000, log_comment = 'lazy_grace_spill_k_0';
SELECT 'spill INNER k', 1, count(), sum(cityHash64(p.m, b.v)) FROM lazy_grace_probe AS p INNER JOIN lazy_grace_build AS b ON p.k = b.k SETTINGS join_runtime_bloom_filter_lazy = 1, join_algorithm = 'hash', max_bytes_before_external_join = 100000, log_comment = 'lazy_grace_spill_k_1';
SELECT 'spill INNER k k2', 0, count(), sum(cityHash64(p.m, b.v)) FROM lazy_grace_probe AS p INNER JOIN lazy_grace_build AS b ON p.k = b.k AND p.k2 = b.k2 SETTINGS join_runtime_bloom_filter_lazy = 0, join_algorithm = 'hash', max_bytes_before_external_join = 100000, log_comment = 'lazy_grace_spill_k_k2_0';
SELECT 'spill INNER k k2', 1, count(), sum(cityHash64(p.m, b.v)) FROM lazy_grace_probe AS p INNER JOIN lazy_grace_build AS b ON p.k = b.k AND p.k2 = b.k2 SETTINGS join_runtime_bloom_filter_lazy = 1, join_algorithm = 'hash', max_bytes_before_external_join = 100000, log_comment = 'lazy_grace_spill_k_k2_1';

SELECT '-- a fill limit that the filter exceeds before any halving: no filter';
SELECT 'max ratio', 0, count(), sum(cityHash64(p.m, b.v)) FROM lazy_grace_probe AS p INNER JOIN lazy_grace_build AS b ON p.k = b.k SETTINGS join_runtime_bloom_filter_lazy = 0, join_runtime_bloom_filter_max_ratio_of_set_bits = 0.00001, log_comment = 'lazy_grace_max_ratio_0';
SELECT 'max ratio', 1, count(), sum(cityHash64(p.m, b.v)) FROM lazy_grace_probe AS p INNER JOIN lazy_grace_build AS b ON p.k = b.k SETTINGS join_runtime_bloom_filter_lazy = 1, join_runtime_bloom_filter_max_ratio_of_set_bits = 0.00001, log_comment = 'lazy_grace_max_ratio_1';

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

DROP TABLE lazy_grace_probe;
DROP TABLE lazy_grace_build;
