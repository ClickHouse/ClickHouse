-- With `join_runtime_bloom_filter_lazy`, the build streams of a join leave the Bloom filter of the key to the hash table of
-- the join, which builds it once the build is complete if the share of matching probe rows says that it pays off.
-- Each query runs with the setting off and on, and both must return the same rows.

SET enable_analyzer = 1;
SET enable_join_runtime_filters = 1, join_runtime_filter_min_probe_rows = 0;
SET join_runtime_filter_exact_values_limit = 10000;
-- The 20000 rows of the build side do not fit a filter of 4 KiB, so the build streams leave the filter to the join. See
-- the case where they fit below.
SET join_runtime_bloom_filter_bytes = 4096;
-- A filter that the statistics of an earlier run size below the fill limit stays with the build streams: see the case with
-- statistics below.
SET join_runtime_filter_size_from_hash_table_stats = 0;
SET query_plan_join_swap_table = 0, query_plan_optimize_join_order_randomize = 0;
-- With the join order optimization, the planner estimates the build rows of each join and looks up the statistics of an
-- earlier run. With the estimate, the join builds one hash table instead of one split into parts, and only one hash table
-- converts into a fixed hash table or uses the dictionary of a `LowCardinality` key.
SET query_plan_optimize_join_order_limit = 10;
SET join_algorithm = 'hash', join_use_nulls = 0;
SET enable_parallel_replicas = 0;
SET max_threads = 4;

DROP TABLE IF EXISTS lazy_bloom_probe;
DROP TABLE IF EXISTS lazy_bloom_build;

-- 1M probe rows of distinct keys in a shuffled order. 10000 of the 20000 build keys match 1 % of the probe rows.
-- `m` numbers the probe rows, and the build keys are `m * 1013`, so that the hash table of the keys is not direct-addressed.
CREATE TABLE lazy_bloom_probe
(
    m UInt64, k UInt64, k32 UInt32, f Float64, s String, fs FixedString(16), fs3 FixedString(3), fs40 FixedString(40),
    lcs LowCardinality(String), nk Nullable(UInt64)
)
ENGINE = MergeTree ORDER BY tuple();

INSERT INTO lazy_bloom_probe
SELECT m, k, toUInt32(k), toFloat64(k), toString(k), toFixedString(toString(k), 16),
    toFixedString(substring(reinterpretAsString(k), 1, 3), 3), toFixedString(toString(k), 40), toString(k),
    if(m % 10 = 0, NULL, k)
FROM (SELECT (number * 7919) % 1000000 AS m, m * 1013 AS k FROM numbers(1000000));

CREATE TABLE lazy_bloom_build
(
    m UInt64, k UInt64, k32 UInt32, f Float64, s String, fs FixedString(16), fs3 FixedString(3), fs40 FixedString(40),
    lcs LowCardinality(String), nk Nullable(UInt64), v UInt64
)
ENGINE = MergeTree ORDER BY tuple();

INSERT INTO lazy_bloom_build
SELECT m, k, toUInt32(k), toFloat64(k), toString(k), toFixedString(toString(k), 16),
    toFixedString(substring(reinterpretAsString(k), 1, 3), 3), toFixedString(toString(k), 40), toString(k),
    if(m % 10 = 0, NULL, k), number
FROM (SELECT 990000 + number AS m, m * 1013 AS k, number FROM numbers(20000));

-- `-0.` of the build side must pass the `0.` of the probe side. The other keys of the row keep their defaults, so the probe
-- row with `m = 0` also matches it on `k`, `k32` and `fs3`.
INSERT INTO lazy_bloom_build (m, f, v) VALUES (2000000, -0., 20000);


SELECT '-- join kinds, UInt64 key';
-- `INNER ANY` keeps one build row per key in the hash table, `INNER` all of them. `RIGHT ANTI` returns the build rows that
-- no probe row matched, so a key missing from the filter would add rows.
SELECT 'INNER k', 0, count(), sum(cityHash64(p.m, b.v)) FROM lazy_bloom_probe AS p INNER JOIN lazy_bloom_build AS b ON p.k = b.k SETTINGS join_runtime_bloom_filter_lazy = 0, log_comment = 'lazy_bloom_0';
SELECT 'INNER k', 1, count(), sum(cityHash64(p.m, b.v)) FROM lazy_bloom_probe AS p INNER JOIN lazy_bloom_build AS b ON p.k = b.k SETTINGS join_runtime_bloom_filter_lazy = 1, log_comment = 'lazy_bloom_1';
SELECT 'INNER ANY k', 0, count(), sum(cityHash64(p.m, b.v)) FROM lazy_bloom_probe AS p INNER ANY JOIN lazy_bloom_build AS b ON p.k = b.k SETTINGS join_runtime_bloom_filter_lazy = 0, log_comment = 'lazy_bloom_0';
SELECT 'INNER ANY k', 1, count(), sum(cityHash64(p.m, b.v)) FROM lazy_bloom_probe AS p INNER ANY JOIN lazy_bloom_build AS b ON p.k = b.k SETTINGS join_runtime_bloom_filter_lazy = 1, log_comment = 'lazy_bloom_1';
SELECT 'RIGHT ANTI k', 0, count(), sum(cityHash64(p.m, b.v)) FROM lazy_bloom_probe AS p RIGHT ANTI JOIN lazy_bloom_build AS b ON p.k = b.k SETTINGS join_runtime_bloom_filter_lazy = 0, log_comment = 'lazy_bloom_0';
SELECT 'RIGHT ANTI k', 1, count(), sum(cityHash64(p.m, b.v)) FROM lazy_bloom_probe AS p RIGHT ANTI JOIN lazy_bloom_build AS b ON p.k = b.k SETTINGS join_runtime_bloom_filter_lazy = 1, log_comment = 'lazy_bloom_1';

SELECT '-- key types';
SELECT 'INNER k32', 0, count(), sum(cityHash64(p.m, b.v)) FROM lazy_bloom_probe AS p INNER JOIN lazy_bloom_build AS b ON p.k32 = b.k32 SETTINGS join_runtime_bloom_filter_lazy = 0, log_comment = 'lazy_bloom_0';
SELECT 'INNER k32', 1, count(), sum(cityHash64(p.m, b.v)) FROM lazy_bloom_probe AS p INNER JOIN lazy_bloom_build AS b ON p.k32 = b.k32 SETTINGS join_runtime_bloom_filter_lazy = 1, log_comment = 'lazy_bloom_1';
SELECT 'INNER f', 0, count(), sum(cityHash64(p.m, b.v)) FROM lazy_bloom_probe AS p INNER JOIN lazy_bloom_build AS b ON p.f = b.f SETTINGS join_runtime_bloom_filter_lazy = 0, log_comment = 'lazy_bloom_0';
SELECT 'INNER f', 1, count(), sum(cityHash64(p.m, b.v)) FROM lazy_bloom_probe AS p INNER JOIN lazy_bloom_build AS b ON p.f = b.f SETTINGS join_runtime_bloom_filter_lazy = 1, log_comment = 'lazy_bloom_1';
-- A join keeps exact `String` keys in a hash table that fits the L2 cache, unless `min_rows_for_packed_string_keys_in_hash_join` is 0.
SELECT 'INNER s, packed', 0, count(), sum(cityHash64(p.m, b.v)) FROM lazy_bloom_probe AS p INNER JOIN lazy_bloom_build AS b ON p.s = b.s SETTINGS join_runtime_bloom_filter_lazy = 0, min_rows_for_packed_string_keys_in_hash_join = 0, log_comment = 'lazy_bloom_0';
SELECT 'INNER s, packed', 1, count(), sum(cityHash64(p.m, b.v)) FROM lazy_bloom_probe AS p INNER JOIN lazy_bloom_build AS b ON p.s = b.s SETTINGS join_runtime_bloom_filter_lazy = 1, min_rows_for_packed_string_keys_in_hash_join = 0, log_comment = 'lazy_bloom_1';
SELECT 'INNER fs', 0, count(), sum(cityHash64(p.m, b.v)) FROM lazy_bloom_probe AS p INNER JOIN lazy_bloom_build AS b ON p.fs = b.fs SETTINGS join_runtime_bloom_filter_lazy = 0, log_comment = 'lazy_bloom_0';
SELECT 'INNER fs', 1, count(), sum(cityHash64(p.m, b.v)) FROM lazy_bloom_probe AS p INNER JOIN lazy_bloom_build AS b ON p.fs = b.fs SETTINGS join_runtime_bloom_filter_lazy = 1, log_comment = 'lazy_bloom_1';
SELECT 'INNER fs3', 0, count(), sum(cityHash64(p.m, b.v)) FROM lazy_bloom_probe AS p INNER JOIN lazy_bloom_build AS b ON p.fs3 = b.fs3 SETTINGS join_runtime_bloom_filter_lazy = 0, log_comment = 'lazy_bloom_0';
SELECT 'INNER fs3', 1, count(), sum(cityHash64(p.m, b.v)) FROM lazy_bloom_probe AS p INNER JOIN lazy_bloom_build AS b ON p.fs3 = b.fs3 SETTINGS join_runtime_bloom_filter_lazy = 1, log_comment = 'lazy_bloom_1';
SELECT 'INNER fs40', 0, count(), sum(cityHash64(p.m, b.v)) FROM lazy_bloom_probe AS p INNER JOIN lazy_bloom_build AS b ON p.fs40 = b.fs40 SETTINGS join_runtime_bloom_filter_lazy = 0, log_comment = 'lazy_bloom_0';
SELECT 'INNER fs40', 1, count(), sum(cityHash64(p.m, b.v)) FROM lazy_bloom_probe AS p INNER JOIN lazy_bloom_build AS b ON p.fs40 = b.fs40 SETTINGS join_runtime_bloom_filter_lazy = 1, log_comment = 'lazy_bloom_1';
SELECT 'INNER lcs', 0, count(), sum(cityHash64(p.m, b.v)) FROM lazy_bloom_probe AS p INNER JOIN lazy_bloom_build AS b ON p.lcs = b.lcs SETTINGS join_runtime_bloom_filter_lazy = 0, log_comment = 'lazy_bloom_0';
SELECT 'INNER lcs', 1, count(), sum(cityHash64(p.m, b.v)) FROM lazy_bloom_probe AS p INNER JOIN lazy_bloom_build AS b ON p.lcs = b.lcs SETTINGS join_runtime_bloom_filter_lazy = 1, log_comment = 'lazy_bloom_1';
-- A `Nullable` key gets an exact set and no Bloom filter, with the setting or without.
SELECT 'INNER nk', 0, count(), sum(cityHash64(p.m, b.v)) FROM lazy_bloom_probe AS p INNER JOIN lazy_bloom_build AS b ON p.nk = b.nk SETTINGS join_runtime_bloom_filter_lazy = 0, log_comment = 'lazy_bloom_nullable_0';
SELECT 'INNER nk', 1, count(), sum(cityHash64(p.m, b.v)) FROM lazy_bloom_probe AS p INNER JOIN lazy_bloom_build AS b ON p.nk = b.nk SETTINGS join_runtime_bloom_filter_lazy = 1, log_comment = 'lazy_bloom_nullable_1';

SELECT '-- a hash table split into parts';
SELECT 'parallel INNER k', 0, count(), sum(cityHash64(p.m, b.v)) FROM lazy_bloom_probe AS p INNER JOIN lazy_bloom_build AS b ON p.k = b.k SETTINGS join_runtime_bloom_filter_lazy = 0, hash_join_layout = 'parallel', log_comment = 'lazy_bloom_0';
SELECT 'parallel INNER k', 1, count(), sum(cityHash64(p.m, b.v)) FROM lazy_bloom_probe AS p INNER JOIN lazy_bloom_build AS b ON p.k = b.k SETTINGS join_runtime_bloom_filter_lazy = 1, hash_join_layout = 'parallel', log_comment = 'lazy_bloom_1';
SELECT 'parallel INNER s, packed', 0, count(), sum(cityHash64(p.m, b.v)) FROM lazy_bloom_probe AS p INNER JOIN lazy_bloom_build AS b ON p.s = b.s SETTINGS join_runtime_bloom_filter_lazy = 0, hash_join_layout = 'parallel', min_rows_for_packed_string_keys_in_hash_join = 0, log_comment = 'lazy_bloom_0';
SELECT 'parallel INNER s, packed', 1, count(), sum(cityHash64(p.m, b.v)) FROM lazy_bloom_probe AS p INNER JOIN lazy_bloom_build AS b ON p.s = b.s SETTINGS join_runtime_bloom_filter_lazy = 1, hash_join_layout = 'parallel', min_rows_for_packed_string_keys_in_hash_join = 0, log_comment = 'lazy_bloom_1';

SELECT '-- every probe row matches: no filter pays off';
SELECT 'all match', 0, count(), sum(cityHash64(p.m, b.m)) FROM lazy_bloom_probe AS p INNER JOIN lazy_bloom_probe AS b ON p.k = b.k SETTINGS join_runtime_bloom_filter_lazy = 0, log_comment = 'lazy_bloom_all_match_0';
SELECT 'all match', 1, count(), sum(cityHash64(p.m, b.m)) FROM lazy_bloom_probe AS p INNER JOIN lazy_bloom_probe AS b ON p.k = b.k SETTINGS join_runtime_bloom_filter_lazy = 1, log_comment = 'lazy_bloom_all_match_1';

SELECT '-- dense keys: a direct-addressed table, with and without the filter from the fixed hash table';
SELECT 'dense m fixed 0', 0, count(), sum(cityHash64(p.m, d.v)) FROM lazy_bloom_probe AS p INNER JOIN (SELECT 990000 + number AS key, number AS v FROM numbers(20000)) AS d ON p.m = d.key SETTINGS join_runtime_filter_from_fixed_hash_table = 0, join_runtime_bloom_filter_lazy = 0, log_comment = 'lazy_bloom_dense_fixed_0_0';
SELECT 'dense m fixed 0', 1, count(), sum(cityHash64(p.m, d.v)) FROM lazy_bloom_probe AS p INNER JOIN (SELECT 990000 + number AS key, number AS v FROM numbers(20000)) AS d ON p.m = d.key SETTINGS join_runtime_filter_from_fixed_hash_table = 0, join_runtime_bloom_filter_lazy = 1, log_comment = 'lazy_bloom_dense_fixed_0_1';
-- A join that reads no column of the build side keeps the keys alone.
SELECT 'dense m fixed 0, keys only', 0, count(), sum(cityHash64(p.m)) FROM lazy_bloom_probe AS p LEFT SEMI JOIN (SELECT 990000 + number AS key FROM numbers(20000)) AS d ON p.m = d.key SETTINGS join_runtime_filter_from_fixed_hash_table = 0, join_runtime_bloom_filter_lazy = 0, log_comment = 'lazy_bloom_dense_fixed_0_0';
SELECT 'dense m fixed 0, keys only', 1, count(), sum(cityHash64(p.m)) FROM lazy_bloom_probe AS p LEFT SEMI JOIN (SELECT 990000 + number AS key FROM numbers(20000)) AS d ON p.m = d.key SETTINGS join_runtime_filter_from_fixed_hash_table = 0, join_runtime_bloom_filter_lazy = 1, log_comment = 'lazy_bloom_dense_fixed_0_1';
SELECT 'dense m fixed 1', 0, count(), sum(cityHash64(p.m, d.v)) FROM lazy_bloom_probe AS p INNER JOIN (SELECT 990000 + number AS key, number AS v FROM numbers(20000)) AS d ON p.m = d.key SETTINGS join_runtime_filter_from_fixed_hash_table = 1, join_runtime_bloom_filter_lazy = 0, log_comment = 'lazy_bloom_dense_fixed_1_0';
SELECT 'dense m fixed 1', 1, count(), sum(cityHash64(p.m, d.v)) FROM lazy_bloom_probe AS p INNER JOIN (SELECT 990000 + number AS key, number AS v FROM numbers(20000)) AS d ON p.m = d.key SETTINGS join_runtime_filter_from_fixed_hash_table = 1, join_runtime_bloom_filter_lazy = 1, log_comment = 'lazy_bloom_dense_fixed_1_1';

SELECT '-- statistics that size the filter below the fill limit keep the filter of the build streams';
SET join_runtime_filter_size_from_hash_table_stats = 1, collect_hash_table_stats_during_joins = 1;
-- The first run collects the statistics.
SELECT 'stats fit', 1, count(), sum(cityHash64(p.m, b.v)) FROM lazy_bloom_probe AS p INNER JOIN lazy_bloom_build AS b ON p.k = b.k SETTINGS join_runtime_bloom_filter_lazy = 1, log_comment = 'stats_warmup' FORMAT Null;
SELECT 'stats fit', 0, count(), sum(cityHash64(p.m, b.v)) FROM lazy_bloom_probe AS p INNER JOIN lazy_bloom_build AS b ON p.k = b.k SETTINGS join_runtime_bloom_filter_lazy = 0, log_comment = 'lazy_bloom_stats_fit_0';
SELECT 'stats fit', 1, count(), sum(cityHash64(p.m, b.v)) FROM lazy_bloom_probe AS p INNER JOIN lazy_bloom_build AS b ON p.k = b.k SETTINGS join_runtime_bloom_filter_lazy = 1, log_comment = 'lazy_bloom_stats_fit_1';
SET join_runtime_filter_size_from_hash_table_stats = 0;

SELECT '-- a build side whose rows fit the filter of the build streams keeps that filter';
SELECT 'rows fit', 0, count(), sum(cityHash64(p.m, b.v)) FROM lazy_bloom_probe AS p INNER JOIN lazy_bloom_build AS b ON p.k = b.k SETTINGS join_runtime_bloom_filter_lazy = 0, join_runtime_bloom_filter_bytes = 524288, log_comment = 'lazy_bloom_rows_fit_0';
SELECT 'rows fit', 1, count(), sum(cityHash64(p.m, b.v)) FROM lazy_bloom_probe AS p INNER JOIN lazy_bloom_build AS b ON p.k = b.k SETTINGS join_runtime_bloom_filter_lazy = 1, join_runtime_bloom_filter_bytes = 524288, log_comment = 'lazy_bloom_rows_fit_1';

SELECT '-- a join that spills to disk hands the filter to the grace hash join, which builds it from every key';
SELECT 'spill INNER', 0, count(), sum(cityHash64(p.m, b.v)) FROM lazy_bloom_probe AS p INNER JOIN lazy_bloom_build AS b ON p.k = b.k SETTINGS join_runtime_bloom_filter_lazy = 0, max_bytes_before_external_join = 100000, log_comment = 'lazy_bloom_spill_0';
SELECT 'spill INNER', 1, count(), sum(cityHash64(p.m, b.v)) FROM lazy_bloom_probe AS p INNER JOIN lazy_bloom_build AS b ON p.k = b.k SETTINGS join_runtime_bloom_filter_lazy = 1, max_bytes_before_external_join = 100000, log_comment = 'lazy_bloom_spill_1';

SELECT '-- a fill limit that every filter size from 8 to 16 bits per key exceeds: no filter';
SELECT 'max ratio', 0, count(), sum(cityHash64(p.m, b.v)) FROM lazy_bloom_probe AS p INNER JOIN lazy_bloom_build AS b ON p.k = b.k SETTINGS join_runtime_bloom_filter_lazy = 0, join_runtime_bloom_filter_max_ratio_of_set_bits = 0.05, log_comment = 'lazy_bloom_max_ratio_0';
SELECT 'max ratio', 1, count(), sum(cityHash64(p.m, b.v)) FROM lazy_bloom_probe AS p INNER JOIN lazy_bloom_build AS b ON p.k = b.k SETTINGS join_runtime_bloom_filter_lazy = 1, join_runtime_bloom_filter_max_ratio_of_set_bits = 0.05, log_comment = 'lazy_bloom_max_ratio_1';

SELECT '-- the filter in EXPLAIN ANALYZE';
SELECT count() > 0 FROM (
    EXPLAIN ANALYZE SELECT count() FROM lazy_bloom_probe AS p INNER JOIN lazy_bloom_build AS b ON p.k = b.k
    SETTINGS join_runtime_bloom_filter_lazy = 1)
WHERE explain LIKE '%bloom filter from hash table%';

-- A join may decline the filter at first and build it at a later decision, so the last column counts the joins that never built it.
SELECT '-- profile events: queries, deferred, built, never built';
SYSTEM FLUSH LOGS query_log;
SELECT log_comment, count(), countIf(ProfileEvents['RuntimeFilterBloomFiltersDeferredToHashTable'] > 0),
    sum(ProfileEvents['RuntimeFilterHashTableBloomFiltersBuilt']),
    countIf(ProfileEvents['RuntimeFilterHashTableBloomFiltersNotBuilt'] > 0 AND ProfileEvents['RuntimeFilterHashTableBloomFiltersBuilt'] = 0)
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND event_date >= yesterday() AND log_comment LIKE 'lazy_bloom%'
GROUP BY log_comment
ORDER BY log_comment;

SELECT '-- the spilling joins switched to the grace hash join';
SELECT log_comment, countIf(ProfileEvents['JoinSpillingHashJoinSwitchedToGraceJoin'] > 0)
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND event_date >= yesterday() AND log_comment LIKE 'lazy_bloom_spill%'
GROUP BY log_comment
ORDER BY log_comment;

DROP TABLE lazy_bloom_probe;
DROP TABLE lazy_bloom_build;
