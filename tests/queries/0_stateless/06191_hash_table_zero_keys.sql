-- The hash tables of `GROUP BY` and of hash joins keep the zero key in their buffer like any other key,
-- because a zero mapped value marks their empty cells. Every key below includes 0 (or '').

SET join_use_nulls = 0;
SET query_plan_join_swap_table = 'false';
SET enable_join_runtime_filters = 0;
SET max_bytes_ratio_before_external_join = 0;

SET group_by_two_level_threshold = 0, group_by_two_level_threshold_bytes = 0, max_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0, enable_adaptive_aggregator = 0;
SELECT '-- GROUP BY, single-level';
SELECT 'UInt32', count(), sum(c), sumIf(c, k = 0), sumIf(s, k = 0)
FROM (SELECT toUInt32(number % 20000) AS k, count() AS c, sum(number) AS s FROM numbers_mt(200000) GROUP BY k);
SELECT 'UInt32 count()', count(), sum(c), sumIf(c, k = 0)
FROM (SELECT toUInt32(number % 20000) AS k, count() AS c FROM numbers_mt(200000) GROUP BY k);
SELECT 'UInt64', count(), sum(c), sumIf(c, k = 0), sumIf(s, k = 0)
FROM (SELECT toUInt64(number % 20000) AS k, count() AS c, sum(number) AS s FROM numbers_mt(200000) GROUP BY k);
SELECT 'UInt64 count()', count(), sum(c), sumIf(c, k = 0)
FROM (SELECT toUInt64(number % 20000) AS k, count() AS c FROM numbers_mt(200000) GROUP BY k);
SELECT 'keys128', count(), sum(c), sumIf(c, k1 = 0 AND k2 = 0), sumIf(s, k1 = 0 AND k2 = 0)
FROM (SELECT toUInt64(number % 1000) AS k1, toUInt64(intDiv(number, 1000) % 20) AS k2, count() AS c, sum(number) AS s FROM numbers_mt(200000) GROUP BY k1, k2);
SELECT 'keys128 count()', count(), sum(c), sumIf(c, k1 = 0 AND k2 = 0)
FROM (SELECT toUInt64(number % 1000) AS k1, toUInt64(intDiv(number, 1000) % 20) AS k2, count() AS c FROM numbers_mt(200000) GROUP BY k1, k2);
SELECT 'keys256', count(), sum(c), sumIf(c, k1 = 0 AND k2 = 0 AND k3 = 0), sumIf(s, k1 = 0 AND k2 = 0 AND k3 = 0)
FROM (SELECT toUInt64(number % 100) AS k1, toUInt64(intDiv(number, 100) % 10) AS k2, toUInt64(intDiv(number, 1000) % 20) AS k3, count() AS c, sum(number) AS s FROM numbers_mt(200000) GROUP BY k1, k2, k3);
SELECT 'keys256 count()', count(), sum(c), sumIf(c, k1 = 0 AND k2 = 0 AND k3 = 0)
FROM (SELECT toUInt64(number % 100) AS k1, toUInt64(intDiv(number, 100) % 10) AS k2, toUInt64(intDiv(number, 1000) % 20) AS k3, count() AS c FROM numbers_mt(200000) GROUP BY k1, k2, k3);
SELECT 'String', count(), sum(c), sumIf(c, k = ''), sumIf(s, k = '')
FROM (SELECT if(number % 20000 = 0, '', toString(number % 20000)) AS k, count() AS c, sum(number) AS s FROM numbers_mt(200000) GROUP BY k);
SELECT 'String count()', count(), sum(c), sumIf(c, k = '')
FROM (SELECT if(number % 20000 = 0, '', toString(number % 20000)) AS k, count() AS c FROM numbers_mt(200000) GROUP BY k);
SELECT 'two Strings', count(), sum(c), sumIf(c, k1 = '' AND k2 = '0'), sumIf(s, k1 = '' AND k2 = '0')
FROM (SELECT if(number % 20000 = 0, '', toString(number % 20000)) AS k1, toString(intDiv(number % 20000, 1000)) AS k2, count() AS c, sum(number) AS s FROM numbers_mt(200000) GROUP BY k1, k2);
SELECT 'two Strings count()', count(), sum(c), sumIf(c, k1 = '' AND k2 = '0')
FROM (SELECT if(number % 20000 = 0, '', toString(number % 20000)) AS k1, toString(intDiv(number % 20000, 1000)) AS k2, count() AS c FROM numbers_mt(200000) GROUP BY k1, k2);
SELECT 'Nullable', count(), sum(c), sumIf(c, k = 0), sumIf(s, k = 0)
FROM (SELECT if(number % 20000 = 1, NULL, toUInt64(number % 20000)) AS k, count() AS c, sum(number) AS s FROM numbers_mt(200000) GROUP BY k);
SELECT 'Nullable count()', count(), sum(c), sumIf(c, k = 0)
FROM (SELECT if(number % 20000 = 1, NULL, toUInt64(number % 20000)) AS k, count() AS c FROM numbers_mt(200000) GROUP BY k);
SELECT 'LowCardinality', count(), sum(c), sumIf(c, k = ''), sumIf(s, k = '')
FROM (SELECT toLowCardinality(if(number % 20000 = 0, '', toString(number % 20000))) AS k, count() AS c, sum(number) AS s FROM numbers_mt(200000) GROUP BY k);
SELECT 'LowCardinality count()', count(), sum(c), sumIf(c, k = '')
FROM (SELECT toLowCardinality(if(number % 20000 = 0, '', toString(number % 20000))) AS k, count() AS c FROM numbers_mt(200000) GROUP BY k);

SET group_by_two_level_threshold = 1, group_by_two_level_threshold_bytes = 1, max_threads = 4, max_block_size = 1000, max_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0;
SET enable_adaptive_aggregator = 0;

SELECT '-- GROUP BY, two-level';
SELECT 'UInt32', count(), sum(c), sumIf(c, k = 0), sumIf(s, k = 0)
FROM (SELECT toUInt32(number % 20000) AS k, count() AS c, sum(number) AS s FROM numbers_mt(200000) GROUP BY k);
SELECT 'UInt32 count()', count(), sum(c), sumIf(c, k = 0)
FROM (SELECT toUInt32(number % 20000) AS k, count() AS c FROM numbers_mt(200000) GROUP BY k);
SELECT 'UInt64', count(), sum(c), sumIf(c, k = 0), sumIf(s, k = 0)
FROM (SELECT toUInt64(number % 20000) AS k, count() AS c, sum(number) AS s FROM numbers_mt(200000) GROUP BY k);
SELECT 'UInt64 count()', count(), sum(c), sumIf(c, k = 0)
FROM (SELECT toUInt64(number % 20000) AS k, count() AS c FROM numbers_mt(200000) GROUP BY k);
SELECT 'keys128', count(), sum(c), sumIf(c, k1 = 0 AND k2 = 0), sumIf(s, k1 = 0 AND k2 = 0)
FROM (SELECT toUInt64(number % 1000) AS k1, toUInt64(intDiv(number, 1000) % 20) AS k2, count() AS c, sum(number) AS s FROM numbers_mt(200000) GROUP BY k1, k2);
SELECT 'keys128 count()', count(), sum(c), sumIf(c, k1 = 0 AND k2 = 0)
FROM (SELECT toUInt64(number % 1000) AS k1, toUInt64(intDiv(number, 1000) % 20) AS k2, count() AS c FROM numbers_mt(200000) GROUP BY k1, k2);
SELECT 'keys256', count(), sum(c), sumIf(c, k1 = 0 AND k2 = 0 AND k3 = 0), sumIf(s, k1 = 0 AND k2 = 0 AND k3 = 0)
FROM (SELECT toUInt64(number % 100) AS k1, toUInt64(intDiv(number, 100) % 10) AS k2, toUInt64(intDiv(number, 1000) % 20) AS k3, count() AS c, sum(number) AS s FROM numbers_mt(200000) GROUP BY k1, k2, k3);
SELECT 'keys256 count()', count(), sum(c), sumIf(c, k1 = 0 AND k2 = 0 AND k3 = 0)
FROM (SELECT toUInt64(number % 100) AS k1, toUInt64(intDiv(number, 100) % 10) AS k2, toUInt64(intDiv(number, 1000) % 20) AS k3, count() AS c FROM numbers_mt(200000) GROUP BY k1, k2, k3);
SELECT 'String', count(), sum(c), sumIf(c, k = ''), sumIf(s, k = '')
FROM (SELECT if(number % 20000 = 0, '', toString(number % 20000)) AS k, count() AS c, sum(number) AS s FROM numbers_mt(200000) GROUP BY k);
SELECT 'String count()', count(), sum(c), sumIf(c, k = '')
FROM (SELECT if(number % 20000 = 0, '', toString(number % 20000)) AS k, count() AS c FROM numbers_mt(200000) GROUP BY k);
SELECT 'two Strings', count(), sum(c), sumIf(c, k1 = '' AND k2 = '0'), sumIf(s, k1 = '' AND k2 = '0')
FROM (SELECT if(number % 20000 = 0, '', toString(number % 20000)) AS k1, toString(intDiv(number % 20000, 1000)) AS k2, count() AS c, sum(number) AS s FROM numbers_mt(200000) GROUP BY k1, k2);
SELECT 'two Strings count()', count(), sum(c), sumIf(c, k1 = '' AND k2 = '0')
FROM (SELECT if(number % 20000 = 0, '', toString(number % 20000)) AS k1, toString(intDiv(number % 20000, 1000)) AS k2, count() AS c FROM numbers_mt(200000) GROUP BY k1, k2);
SELECT 'Nullable', count(), sum(c), sumIf(c, k = 0), sumIf(s, k = 0)
FROM (SELECT if(number % 20000 = 1, NULL, toUInt64(number % 20000)) AS k, count() AS c, sum(number) AS s FROM numbers_mt(200000) GROUP BY k);
SELECT 'Nullable count()', count(), sum(c), sumIf(c, k = 0)
FROM (SELECT if(number % 20000 = 1, NULL, toUInt64(number % 20000)) AS k, count() AS c FROM numbers_mt(200000) GROUP BY k);
SELECT 'LowCardinality', count(), sum(c), sumIf(c, k = ''), sumIf(s, k = '')
FROM (SELECT toLowCardinality(if(number % 20000 = 0, '', toString(number % 20000))) AS k, count() AS c, sum(number) AS s FROM numbers_mt(200000) GROUP BY k);
SELECT 'LowCardinality count()', count(), sum(c), sumIf(c, k = '')
FROM (SELECT toLowCardinality(if(number % 20000 = 0, '', toString(number % 20000))) AS k, count() AS c FROM numbers_mt(200000) GROUP BY k);

SET max_bytes_before_external_group_by = 1, max_bytes_ratio_before_external_group_by = 0, max_block_size = 10000;

SELECT '-- GROUP BY, external';
SELECT 'UInt32', count(), sum(c), sumIf(c, k = 0), sumIf(s, k = 0)
FROM (SELECT toUInt32(number % 20000) AS k, count() AS c, sum(number) AS s FROM numbers_mt(200000) GROUP BY k);
SELECT 'UInt32 count()', count(), sum(c), sumIf(c, k = 0)
FROM (SELECT toUInt32(number % 20000) AS k, count() AS c FROM numbers_mt(200000) GROUP BY k);
SELECT 'UInt64', count(), sum(c), sumIf(c, k = 0), sumIf(s, k = 0)
FROM (SELECT toUInt64(number % 20000) AS k, count() AS c, sum(number) AS s FROM numbers_mt(200000) GROUP BY k);
SELECT 'UInt64 count()', count(), sum(c), sumIf(c, k = 0)
FROM (SELECT toUInt64(number % 20000) AS k, count() AS c FROM numbers_mt(200000) GROUP BY k);
SELECT 'keys128', count(), sum(c), sumIf(c, k1 = 0 AND k2 = 0), sumIf(s, k1 = 0 AND k2 = 0)
FROM (SELECT toUInt64(number % 1000) AS k1, toUInt64(intDiv(number, 1000) % 20) AS k2, count() AS c, sum(number) AS s FROM numbers_mt(200000) GROUP BY k1, k2);
SELECT 'keys128 count()', count(), sum(c), sumIf(c, k1 = 0 AND k2 = 0)
FROM (SELECT toUInt64(number % 1000) AS k1, toUInt64(intDiv(number, 1000) % 20) AS k2, count() AS c FROM numbers_mt(200000) GROUP BY k1, k2);
SELECT 'keys256', count(), sum(c), sumIf(c, k1 = 0 AND k2 = 0 AND k3 = 0), sumIf(s, k1 = 0 AND k2 = 0 AND k3 = 0)
FROM (SELECT toUInt64(number % 100) AS k1, toUInt64(intDiv(number, 100) % 10) AS k2, toUInt64(intDiv(number, 1000) % 20) AS k3, count() AS c, sum(number) AS s FROM numbers_mt(200000) GROUP BY k1, k2, k3);
SELECT 'keys256 count()', count(), sum(c), sumIf(c, k1 = 0 AND k2 = 0 AND k3 = 0)
FROM (SELECT toUInt64(number % 100) AS k1, toUInt64(intDiv(number, 100) % 10) AS k2, toUInt64(intDiv(number, 1000) % 20) AS k3, count() AS c FROM numbers_mt(200000) GROUP BY k1, k2, k3);
SELECT 'String', count(), sum(c), sumIf(c, k = ''), sumIf(s, k = '')
FROM (SELECT if(number % 20000 = 0, '', toString(number % 20000)) AS k, count() AS c, sum(number) AS s FROM numbers_mt(200000) GROUP BY k);
SELECT 'String count()', count(), sum(c), sumIf(c, k = '')
FROM (SELECT if(number % 20000 = 0, '', toString(number % 20000)) AS k, count() AS c FROM numbers_mt(200000) GROUP BY k);
SELECT 'two Strings', count(), sum(c), sumIf(c, k1 = '' AND k2 = '0'), sumIf(s, k1 = '' AND k2 = '0')
FROM (SELECT if(number % 20000 = 0, '', toString(number % 20000)) AS k1, toString(intDiv(number % 20000, 1000)) AS k2, count() AS c, sum(number) AS s FROM numbers_mt(200000) GROUP BY k1, k2);
SELECT 'two Strings count()', count(), sum(c), sumIf(c, k1 = '' AND k2 = '0')
FROM (SELECT if(number % 20000 = 0, '', toString(number % 20000)) AS k1, toString(intDiv(number % 20000, 1000)) AS k2, count() AS c FROM numbers_mt(200000) GROUP BY k1, k2);
SELECT 'Nullable', count(), sum(c), sumIf(c, k = 0), sumIf(s, k = 0)
FROM (SELECT if(number % 20000 = 1, NULL, toUInt64(number % 20000)) AS k, count() AS c, sum(number) AS s FROM numbers_mt(200000) GROUP BY k);
SELECT 'Nullable count()', count(), sum(c), sumIf(c, k = 0)
FROM (SELECT if(number % 20000 = 1, NULL, toUInt64(number % 20000)) AS k, count() AS c FROM numbers_mt(200000) GROUP BY k);
SELECT 'LowCardinality', count(), sum(c), sumIf(c, k = ''), sumIf(s, k = '')
FROM (SELECT toLowCardinality(if(number % 20000 = 0, '', toString(number % 20000))) AS k, count() AS c, sum(number) AS s FROM numbers_mt(200000) GROUP BY k);
SELECT 'LowCardinality count()', count(), sum(c), sumIf(c, k = '')
FROM (SELECT toLowCardinality(if(number % 20000 = 0, '', toString(number % 20000))) AS k, count() AS c FROM numbers_mt(200000) GROUP BY k);

SET max_bytes_before_external_group_by = 0;
SET group_by_two_level_threshold = DEFAULT, group_by_two_level_threshold_bytes = DEFAULT, max_threads = DEFAULT, max_block_size = DEFAULT;
SET enable_adaptive_aggregator = DEFAULT;

-- Several workers walk the same tables at once, each keeping the cells of its own partitions (the setup of 05497).
SELECT '-- GROUP BY, parallel merge of single-level tables source by source';
SELECT
    (SELECT sum(cityHash64(k, u)) FROM (SELECT toUInt64(number % 1000) AS k, uniqExact(intHash64(number) % 300) AS u FROM numbers_mt(400000) GROUP BY k) SETTINGS enable_parallel_single_level_merge = 0)
  = (SELECT sum(cityHash64(k, u)) FROM (SELECT toUInt64(number % 1000) AS k, uniqExact(intHash64(number) % 300) AS u FROM numbers_mt(400000) GROUP BY k) SETTINGS enable_parallel_single_level_merge = 1)
SETTINGS enable_adaptive_aggregator = 0, max_threads = 4, max_threads_min_free_memory_per_thread = 0,
    group_by_two_level_threshold = 100000, group_by_two_level_threshold_bytes = 50000000,
    max_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0,
    collect_hash_table_stats_during_aggregation = 0;
-- count() states are cheap, so the merge takes several partitions only from 1024 keys on.
SELECT
    (SELECT sum(cityHash64(k, c)) FROM (SELECT toUInt64(number % 5000) AS k, count() AS c FROM numbers_mt(400000) GROUP BY k) SETTINGS enable_parallel_single_level_merge = 0)
  = (SELECT sum(cityHash64(k, c)) FROM (SELECT toUInt64(number % 5000) AS k, count() AS c FROM numbers_mt(400000) GROUP BY k) SETTINGS enable_parallel_single_level_merge = 1)
SETTINGS enable_adaptive_aggregator = 0, max_threads = 4, max_threads_min_free_memory_per_thread = 0,
    group_by_two_level_threshold = 100000, group_by_two_level_threshold_bytes = 50000000,
    max_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0,
    collect_hash_table_stats_during_aggregation = 0;
SELECT
    (SELECT sum(cityHash64(s, a, u)) FROM (SELECT if(number % 1000 = 0, '', toString(number % 1000)) AS s, [number % 2] AS a, uniqExact(intHash64(number) % 300) AS u FROM numbers_mt(400000) GROUP BY s, a) SETTINGS enable_parallel_single_level_merge = 0)
  = (SELECT sum(cityHash64(s, a, u)) FROM (SELECT if(number % 1000 = 0, '', toString(number % 1000)) AS s, [number % 2] AS a, uniqExact(intHash64(number) % 300) AS u FROM numbers_mt(400000) GROUP BY s, a) SETTINGS enable_parallel_single_level_merge = 1)
SETTINGS enable_adaptive_aggregator = 0, max_threads = 4, max_threads_min_free_memory_per_thread = 0,
    group_by_two_level_threshold = 100000, group_by_two_level_threshold_bytes = 50000000,
    max_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0,
    collect_hash_table_stats_during_aggregation = 0;

DROP TABLE IF EXISTS t_zero_keys;
CREATE TABLE t_zero_keys (number UInt64) ENGINE = Memory;
INSERT INTO t_zero_keys SELECT number FROM numbers(200000);

SELECT '-- GROUP BY, distributed';
SELECT 'UInt64', count(), sum(c), sumIf(c, k = 0), sumIf(s, k = 0)
FROM (SELECT toUInt64(number % 20000) AS k, count() AS c, sum(number) AS s FROM remote('127.0.0.{1,2}', currentDatabase(), t_zero_keys) GROUP BY k)
SETTINGS prefer_localhost_replica = 0;
SELECT 'UInt64 count()', count(), sum(c), sumIf(c, k = 0)
FROM (SELECT toUInt64(number % 20000) AS k, count() AS c FROM remote('127.0.0.{1,2}', currentDatabase(), t_zero_keys) GROUP BY k)
SETTINGS prefer_localhost_replica = 0;
SELECT 'keys128', count(), sum(c), sumIf(c, k1 = 0 AND k2 = 0), sumIf(s, k1 = 0 AND k2 = 0)
FROM (SELECT toUInt64(number % 1000) AS k1, toUInt64(intDiv(number, 1000) % 20) AS k2, count() AS c, sum(number) AS s FROM remote('127.0.0.{1,2}', currentDatabase(), t_zero_keys) GROUP BY k1, k2)
SETTINGS prefer_localhost_replica = 0;
SELECT 'keys128 count()', count(), sum(c), sumIf(c, k1 = 0 AND k2 = 0)
FROM (SELECT toUInt64(number % 1000) AS k1, toUInt64(intDiv(number, 1000) % 20) AS k2, count() AS c FROM remote('127.0.0.{1,2}', currentDatabase(), t_zero_keys) GROUP BY k1, k2)
SETTINGS prefer_localhost_replica = 0;
SELECT 'String', count(), sum(c), sumIf(c, k = ''), sumIf(s, k = '')
FROM (SELECT if(number % 20000 = 0, '', toString(number % 20000)) AS k, count() AS c, sum(number) AS s FROM remote('127.0.0.{1,2}', currentDatabase(), t_zero_keys) GROUP BY k)
SETTINGS prefer_localhost_replica = 0;
SELECT 'String count()', count(), sum(c), sumIf(c, k = '')
FROM (SELECT if(number % 20000 = 0, '', toString(number % 20000)) AS k, count() AS c FROM remote('127.0.0.{1,2}', currentDatabase(), t_zero_keys) GROUP BY k)
SETTINGS prefer_localhost_replica = 0;
SELECT '-- GROUP BY, count() by runs of equal keys';
SELECT count(), sum(c), sumIf(c, k = 0) FROM (SELECT toUInt64(intDiv(number, 10)) AS k, count() AS c FROM numbers(200000) GROUP BY k)
SETTINGS max_threads = 1;
SELECT '-- GROUP BY, top-K';
SELECT toUInt64(if(number % 10 = 0, 0, number % 20000)) AS k, count() AS c FROM numbers(200000) GROUP BY k ORDER BY c DESC, k LIMIT 3;
-- The top-K threshold merge looks groups up in tables whose earlier groups it has consumed. Hashed keys make
-- collision resolution chains, and the result must not depend on the optimization.
SELECT '-- GROUP BY, top-K threshold merge';
SELECT count(), uniqExact(k), cityHash64(groupArraySorted(10000)((k, m, c)))
FROM (SELECT k, max(v) AS m, min(v) AS c FROM (SELECT intHash64(number % 2000000) AS k, intHash64(number) AS v FROM numbers_mt(4000000)) GROUP BY k ORDER BY m DESC LIMIT 4000)
SETTINGS enable_adaptive_aggregator = 0, max_threads = 4, group_by_two_level_threshold = 1, group_by_two_level_threshold_bytes = 1,
    max_block_size = 1000, max_bytes_before_external_group_by = 10737418240, max_bytes_ratio_before_external_group_by = 0,
    enable_parallel_replicas = 0, serialize_query_plan = 0, query_plan_push_down_limit = 1, query_plan_aggregation_bucket_top_k = 1;
SELECT count(), uniqExact(k), cityHash64(groupArraySorted(10000)((k, m, c)))
FROM (SELECT k, max(v) AS m, min(v) AS c FROM (SELECT intHash64(number % 2000000) AS k, intHash64(number) AS v FROM numbers_mt(4000000)) GROUP BY k ORDER BY m DESC LIMIT 4000)
SETTINGS enable_adaptive_aggregator = 0, max_threads = 4, group_by_two_level_threshold = 1, group_by_two_level_threshold_bytes = 1,
    max_block_size = 1000, max_bytes_before_external_group_by = 10737418240, max_bytes_ratio_before_external_group_by = 0,
    enable_parallel_replicas = 0, serialize_query_plan = 0, query_plan_push_down_limit = 1, query_plan_aggregation_bucket_top_k = 0;
SELECT '-- GROUP BY LIMIT keeps the exact counts of the kept keys';
SELECT count(), min(c), max(c) FROM (SELECT toUInt64(number % 1000) AS k, count() AS c FROM numbers_mt(1000000) GROUP BY k LIMIT 10)
SETTINGS max_threads = 4, max_block_size = 1000, optimize_trivial_group_by_limit_query = 1, enable_group_by_top_k_optimization = 0;
SELECT if(number < 2, toUInt64(0), toUInt64(number - 1)) AS k, count() FROM numbers(20) GROUP BY k ORDER BY k
SETTINGS max_threads = 1, max_block_size = 2, max_rows_to_group_by = 1, group_by_overflow_mode = 'any',
    group_by_two_level_threshold = 1, group_by_two_level_threshold_bytes = 0, max_bytes_before_external_group_by = 0,
    max_bytes_ratio_before_external_group_by = 0, max_untracked_memory = 0, enable_adaptive_aggregator = 0;
SELECT if(number < 2, toUInt64(0), toUInt64(number - 1)) AS k, count() FROM numbers(20) GROUP BY k ORDER BY k
SETTINGS max_threads = 1, max_block_size = 2, max_rows_to_group_by = 1, group_by_overflow_mode = 'any',
    group_by_two_level_threshold = 1, group_by_two_level_threshold_bytes = 0, max_bytes_before_external_group_by = 1,
    max_bytes_ratio_before_external_group_by = 0, max_untracked_memory = 0, enable_adaptive_aggregator = 0;

DROP TABLE t_zero_keys;

DROP TABLE IF EXISTS l_zero_keys;
DROP TABLE IF EXISTS r_all_zero_keys;
DROP TABLE IF EXISTS r_one_zero_keys;
-- The right keys span more than 2^18, so the joins keep their hash tables instead of an array indexed by the key.
CREATE TABLE r_all_zero_keys (k UInt64, v UInt64) ENGINE = Memory;
INSERT INTO r_all_zero_keys SELECT number * 1000, number FROM numbers(1000);
INSERT INTO r_all_zero_keys VALUES (0, 1000), (0, 2000);
CREATE TABLE r_one_zero_keys (k UInt64, v UInt64) ENGINE = Memory;
INSERT INTO r_one_zero_keys SELECT number * 1000, number FROM numbers(1000);
CREATE TABLE l_zero_keys (k UInt64) ENGINE = Memory;
INSERT INTO l_zero_keys SELECT if(number % 4 = 0, 0, number * 1000) FROM numbers(2000);

SELECT '-- JOIN, UInt64';
SELECT 'INNER ALL', 'serial', count(), sum(intDiv(l.k, 1000)), sum(r.v)
FROM l_zero_keys AS l INNER ALL JOIN r_all_zero_keys AS r ON l.k = r.k
SETTINGS join_algorithm = 'hash', hash_join_layout = 'serial';
SELECT 'INNER ALL', 'parallel', count(), sum(intDiv(l.k, 1000)), sum(r.v)
FROM l_zero_keys AS l INNER ALL JOIN r_all_zero_keys AS r ON l.k = r.k
SETTINGS join_algorithm = 'hash', hash_join_layout = 'parallel', max_threads = 4;
SELECT 'INNER ALL', 'full_sorting_merge', count(), sum(intDiv(l.k, 1000)), sum(r.v)
FROM l_zero_keys AS l INNER ALL JOIN r_all_zero_keys AS r ON l.k = r.k
SETTINGS join_algorithm = 'full_sorting_merge';
SELECT 'LEFT ALL', 'serial', count(), sum(intDiv(l.k, 1000)), sum(r.v)
FROM l_zero_keys AS l LEFT ALL JOIN r_all_zero_keys AS r ON l.k = r.k
SETTINGS join_algorithm = 'hash', hash_join_layout = 'serial';
SELECT 'LEFT ALL', 'parallel', count(), sum(intDiv(l.k, 1000)), sum(r.v)
FROM l_zero_keys AS l LEFT ALL JOIN r_all_zero_keys AS r ON l.k = r.k
SETTINGS join_algorithm = 'hash', hash_join_layout = 'parallel', max_threads = 4;
SELECT 'LEFT ALL', 'full_sorting_merge', count(), sum(intDiv(l.k, 1000)), sum(r.v)
FROM l_zero_keys AS l LEFT ALL JOIN r_all_zero_keys AS r ON l.k = r.k
SETTINGS join_algorithm = 'full_sorting_merge';
SELECT 'RIGHT ALL', 'serial', count(), sum(intDiv(l.k, 1000)), sum(r.v)
FROM l_zero_keys AS l RIGHT ALL JOIN r_all_zero_keys AS r ON l.k = r.k
SETTINGS join_algorithm = 'hash', hash_join_layout = 'serial';
SELECT 'RIGHT ALL', 'parallel', count(), sum(intDiv(l.k, 1000)), sum(r.v)
FROM l_zero_keys AS l RIGHT ALL JOIN r_all_zero_keys AS r ON l.k = r.k
SETTINGS join_algorithm = 'hash', hash_join_layout = 'parallel', max_threads = 4;
SELECT 'RIGHT ALL', 'full_sorting_merge', count(), sum(intDiv(l.k, 1000)), sum(r.v)
FROM l_zero_keys AS l RIGHT ALL JOIN r_all_zero_keys AS r ON l.k = r.k
SETTINGS join_algorithm = 'full_sorting_merge';
SELECT 'FULL ALL', 'serial', count(), sum(intDiv(l.k, 1000)), sum(r.v)
FROM l_zero_keys AS l FULL ALL JOIN r_all_zero_keys AS r ON l.k = r.k
SETTINGS join_algorithm = 'hash', hash_join_layout = 'serial';
SELECT 'FULL ALL', 'parallel', count(), sum(intDiv(l.k, 1000)), sum(r.v)
FROM l_zero_keys AS l FULL ALL JOIN r_all_zero_keys AS r ON l.k = r.k
SETTINGS join_algorithm = 'hash', hash_join_layout = 'parallel', max_threads = 4;
SELECT 'FULL ALL', 'full_sorting_merge', count(), sum(intDiv(l.k, 1000)), sum(r.v)
FROM l_zero_keys AS l FULL ALL JOIN r_all_zero_keys AS r ON l.k = r.k
SETTINGS join_algorithm = 'full_sorting_merge';
SELECT 'LEFT ANY', 'serial', count(), sum(intDiv(l.k, 1000)), sum(r.v)
FROM l_zero_keys AS l LEFT ANY JOIN r_one_zero_keys AS r ON l.k = r.k
SETTINGS join_algorithm = 'hash', hash_join_layout = 'serial';
SELECT 'LEFT ANY', 'parallel', count(), sum(intDiv(l.k, 1000)), sum(r.v)
FROM l_zero_keys AS l LEFT ANY JOIN r_one_zero_keys AS r ON l.k = r.k
SETTINGS join_algorithm = 'hash', hash_join_layout = 'parallel', max_threads = 4;
SELECT 'LEFT ANY', 'full_sorting_merge', count(), sum(intDiv(l.k, 1000)), sum(r.v)
FROM l_zero_keys AS l LEFT ANY JOIN r_one_zero_keys AS r ON l.k = r.k
SETTINGS join_algorithm = 'full_sorting_merge';
SELECT 'INNER ANY', 'serial', count(), sum(intDiv(l.k, 1000)), sum(r.v)
FROM l_zero_keys AS l INNER ANY JOIN r_one_zero_keys AS r ON l.k = r.k
SETTINGS join_algorithm = 'hash', hash_join_layout = 'serial';
SELECT 'INNER ANY', 'parallel', count(), sum(intDiv(l.k, 1000)), sum(r.v)
FROM l_zero_keys AS l INNER ANY JOIN r_one_zero_keys AS r ON l.k = r.k
SETTINGS join_algorithm = 'hash', hash_join_layout = 'parallel', max_threads = 4;
SELECT 'RIGHT ANY', 'serial', count(), sum(intDiv(l.k, 1000)), sum(r.v)
FROM l_zero_keys AS l RIGHT ANY JOIN r_one_zero_keys AS r ON l.k = r.k
SETTINGS join_algorithm = 'hash', hash_join_layout = 'serial';
SELECT 'RIGHT ANY', 'parallel', count(), sum(intDiv(l.k, 1000)), sum(r.v)
FROM l_zero_keys AS l RIGHT ANY JOIN r_one_zero_keys AS r ON l.k = r.k
SETTINGS join_algorithm = 'hash', hash_join_layout = 'parallel', max_threads = 4;
SELECT 'LEFT SEMI', 'serial', count(), sum(intDiv(l.k, 1000)), sum(r.v)
FROM l_zero_keys AS l LEFT SEMI JOIN r_one_zero_keys AS r ON l.k = r.k
SETTINGS join_algorithm = 'hash', hash_join_layout = 'serial';
SELECT 'LEFT SEMI', 'parallel', count(), sum(intDiv(l.k, 1000)), sum(r.v)
FROM l_zero_keys AS l LEFT SEMI JOIN r_one_zero_keys AS r ON l.k = r.k
SETTINGS join_algorithm = 'hash', hash_join_layout = 'parallel', max_threads = 4;
SELECT 'LEFT ANTI', 'serial', count(), sum(intDiv(l.k, 1000)), sum(r.v)
FROM l_zero_keys AS l LEFT ANTI JOIN r_one_zero_keys AS r ON l.k = r.k
SETTINGS join_algorithm = 'hash', hash_join_layout = 'serial';
SELECT 'LEFT ANTI', 'parallel', count(), sum(intDiv(l.k, 1000)), sum(r.v)
FROM l_zero_keys AS l LEFT ANTI JOIN r_one_zero_keys AS r ON l.k = r.k
SETTINGS join_algorithm = 'hash', hash_join_layout = 'parallel', max_threads = 4;
SELECT 'RIGHT SEMI', 'serial', count(), sum(intDiv(l.k, 1000)), sum(r.v)
FROM l_zero_keys AS l RIGHT SEMI JOIN r_one_zero_keys AS r ON l.k = r.k
SETTINGS join_algorithm = 'hash', hash_join_layout = 'serial';
SELECT 'RIGHT SEMI', 'parallel', count(), sum(intDiv(l.k, 1000)), sum(r.v)
FROM l_zero_keys AS l RIGHT SEMI JOIN r_one_zero_keys AS r ON l.k = r.k
SETTINGS join_algorithm = 'hash', hash_join_layout = 'parallel', max_threads = 4;
SELECT 'RIGHT ANTI', 'serial', count(), sum(intDiv(l.k, 1000)), sum(r.v)
FROM l_zero_keys AS l RIGHT ANTI JOIN r_one_zero_keys AS r ON l.k = r.k
SETTINGS join_algorithm = 'hash', hash_join_layout = 'serial';
SELECT 'RIGHT ANTI', 'parallel', count(), sum(intDiv(l.k, 1000)), sum(r.v)
FROM l_zero_keys AS l RIGHT ANTI JOIN r_one_zero_keys AS r ON l.k = r.k
SETTINGS join_algorithm = 'hash', hash_join_layout = 'parallel', max_threads = 4;
SELECT '-- JOIN, UInt32';
SELECT 'INNER ALL', 'serial', count(), sum(intDiv(l.k, 1000)), sum(r.v)
FROM l_zero_keys AS l INNER ALL JOIN r_all_zero_keys AS r ON toUInt32(l.k) = toUInt32(r.k)
SETTINGS join_algorithm = 'hash', hash_join_layout = 'serial';
SELECT 'INNER ALL', 'parallel', count(), sum(intDiv(l.k, 1000)), sum(r.v)
FROM l_zero_keys AS l INNER ALL JOIN r_all_zero_keys AS r ON toUInt32(l.k) = toUInt32(r.k)
SETTINGS join_algorithm = 'hash', hash_join_layout = 'parallel', max_threads = 4;
SELECT 'LEFT ALL', 'serial', count(), sum(intDiv(l.k, 1000)), sum(r.v)
FROM l_zero_keys AS l LEFT ALL JOIN r_all_zero_keys AS r ON toUInt32(l.k) = toUInt32(r.k)
SETTINGS join_algorithm = 'hash', hash_join_layout = 'serial';
SELECT 'LEFT ALL', 'parallel', count(), sum(intDiv(l.k, 1000)), sum(r.v)
FROM l_zero_keys AS l LEFT ALL JOIN r_all_zero_keys AS r ON toUInt32(l.k) = toUInt32(r.k)
SETTINGS join_algorithm = 'hash', hash_join_layout = 'parallel', max_threads = 4;
SELECT 'FULL ALL', 'serial', count(), sum(intDiv(l.k, 1000)), sum(r.v)
FROM l_zero_keys AS l FULL ALL JOIN r_all_zero_keys AS r ON toUInt32(l.k) = toUInt32(r.k)
SETTINGS join_algorithm = 'hash', hash_join_layout = 'serial';
SELECT 'FULL ALL', 'parallel', count(), sum(intDiv(l.k, 1000)), sum(r.v)
FROM l_zero_keys AS l FULL ALL JOIN r_all_zero_keys AS r ON toUInt32(l.k) = toUInt32(r.k)
SETTINGS join_algorithm = 'hash', hash_join_layout = 'parallel', max_threads = 4;
SELECT '-- JOIN, keys128';
SELECT 'INNER ALL', 'serial', count(), sum(intDiv(l.k, 1000)), sum(r.v)
FROM l_zero_keys AS l INNER ALL JOIN r_all_zero_keys AS r ON l.k = r.k AND l.k + 1 = r.k + 1
SETTINGS join_algorithm = 'hash', hash_join_layout = 'serial';
SELECT 'INNER ALL', 'parallel', count(), sum(intDiv(l.k, 1000)), sum(r.v)
FROM l_zero_keys AS l INNER ALL JOIN r_all_zero_keys AS r ON l.k = r.k AND l.k + 1 = r.k + 1
SETTINGS join_algorithm = 'hash', hash_join_layout = 'parallel', max_threads = 4;
SELECT 'LEFT ALL', 'serial', count(), sum(intDiv(l.k, 1000)), sum(r.v)
FROM l_zero_keys AS l LEFT ALL JOIN r_all_zero_keys AS r ON l.k = r.k AND l.k + 1 = r.k + 1
SETTINGS join_algorithm = 'hash', hash_join_layout = 'serial';
SELECT 'LEFT ALL', 'parallel', count(), sum(intDiv(l.k, 1000)), sum(r.v)
FROM l_zero_keys AS l LEFT ALL JOIN r_all_zero_keys AS r ON l.k = r.k AND l.k + 1 = r.k + 1
SETTINGS join_algorithm = 'hash', hash_join_layout = 'parallel', max_threads = 4;
SELECT 'FULL ALL', 'serial', count(), sum(intDiv(l.k, 1000)), sum(r.v)
FROM l_zero_keys AS l FULL ALL JOIN r_all_zero_keys AS r ON l.k = r.k AND l.k + 1 = r.k + 1
SETTINGS join_algorithm = 'hash', hash_join_layout = 'serial';
SELECT 'FULL ALL', 'parallel', count(), sum(intDiv(l.k, 1000)), sum(r.v)
FROM l_zero_keys AS l FULL ALL JOIN r_all_zero_keys AS r ON l.k = r.k AND l.k + 1 = r.k + 1
SETTINGS join_algorithm = 'hash', hash_join_layout = 'parallel', max_threads = 4;
SELECT '-- JOIN, String';
SELECT 'INNER ALL', 'serial', count(), sum(intDiv(l.k, 1000)), sum(r.v)
FROM l_zero_keys AS l INNER ALL JOIN r_all_zero_keys AS r ON if(l.k = 0, '', toString(l.k)) = if(r.k = 0, '', toString(r.k))
SETTINGS join_algorithm = 'hash', hash_join_layout = 'serial';
SELECT 'INNER ALL', 'parallel', count(), sum(intDiv(l.k, 1000)), sum(r.v)
FROM l_zero_keys AS l INNER ALL JOIN r_all_zero_keys AS r ON if(l.k = 0, '', toString(l.k)) = if(r.k = 0, '', toString(r.k))
SETTINGS join_algorithm = 'hash', hash_join_layout = 'parallel', max_threads = 4;
SELECT 'LEFT ALL', 'serial', count(), sum(intDiv(l.k, 1000)), sum(r.v)
FROM l_zero_keys AS l LEFT ALL JOIN r_all_zero_keys AS r ON if(l.k = 0, '', toString(l.k)) = if(r.k = 0, '', toString(r.k))
SETTINGS join_algorithm = 'hash', hash_join_layout = 'serial';
SELECT 'LEFT ALL', 'parallel', count(), sum(intDiv(l.k, 1000)), sum(r.v)
FROM l_zero_keys AS l LEFT ALL JOIN r_all_zero_keys AS r ON if(l.k = 0, '', toString(l.k)) = if(r.k = 0, '', toString(r.k))
SETTINGS join_algorithm = 'hash', hash_join_layout = 'parallel', max_threads = 4;
SELECT 'FULL ALL', 'serial', count(), sum(intDiv(l.k, 1000)), sum(r.v)
FROM l_zero_keys AS l FULL ALL JOIN r_all_zero_keys AS r ON if(l.k = 0, '', toString(l.k)) = if(r.k = 0, '', toString(r.k))
SETTINGS join_algorithm = 'hash', hash_join_layout = 'serial';
SELECT 'FULL ALL', 'parallel', count(), sum(intDiv(l.k, 1000)), sum(r.v)
FROM l_zero_keys AS l FULL ALL JOIN r_all_zero_keys AS r ON if(l.k = 0, '', toString(l.k)) = if(r.k = 0, '', toString(r.k))
SETTINGS join_algorithm = 'hash', hash_join_layout = 'parallel', max_threads = 4;

DROP TABLE IF EXISTS ra_zero_keys;
DROP TABLE IF EXISTS la_zero_keys;
CREATE TABLE ra_zero_keys (k UInt64, t UInt64, v UInt64) ENGINE = Memory;
INSERT INTO ra_zero_keys SELECT intDiv(number, 3) * 1000, (number % 3) * 10, number FROM numbers(3000);
CREATE TABLE la_zero_keys (k UInt64, t UInt64) ENGINE = Memory;
INSERT INTO la_zero_keys SELECT if(number % 4 = 0, 0, number * 1000), 15 FROM numbers(2000);

SELECT '-- JOIN, ASOF';
SELECT 'ASOF', 'serial', count(), sum(intDiv(l.k, 1000)), sum(r.v)
FROM la_zero_keys AS l ASOF JOIN ra_zero_keys AS r ON l.k = r.k AND l.t >= r.t
SETTINGS join_algorithm = 'hash';
SELECT 'ASOF', 'full_sorting_merge', count(), sum(intDiv(l.k, 1000)), sum(r.v)
FROM la_zero_keys AS l ASOF JOIN ra_zero_keys AS r ON l.k = r.k AND l.t >= r.t
SETTINGS join_algorithm = 'full_sorting_merge';
SELECT 'LEFT ASOF', 'serial', count(), sum(intDiv(l.k, 1000)), sum(r.v)
FROM la_zero_keys AS l LEFT ASOF JOIN ra_zero_keys AS r ON l.k = r.k AND l.t >= r.t
SETTINGS join_algorithm = 'hash';
SELECT 'LEFT ASOF', 'full_sorting_merge', count(), sum(intDiv(l.k, 1000)), sum(r.v)
FROM la_zero_keys AS l LEFT ASOF JOIN ra_zero_keys AS r ON l.k = r.k AND l.t >= r.t
SETTINGS join_algorithm = 'full_sorting_merge';

DROP TABLE l_zero_keys;
DROP TABLE r_all_zero_keys;
DROP TABLE r_one_zero_keys;
DROP TABLE la_zero_keys;
DROP TABLE ra_zero_keys;
