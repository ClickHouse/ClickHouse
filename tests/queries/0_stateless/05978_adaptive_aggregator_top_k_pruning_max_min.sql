-- An aggregation that feeds `ORDER BY max(v) DESC LIMIT n`, or `min(v) ASC`, ranks its groups by an order-preserving
-- key of the value. The adaptive aggregator raises a bin of the key's hash to the largest key of the rows and groups it
-- holds, so the bin bounds the `max` of every group in it, and the merge skips the bins bounded below the n-th best key.
-- A head of keys with large values sits in a tail of unique keys with small ones. Each cell compares the top with the
-- one of the same query with the feature off, as a multiset that ties cannot reorder, and checks every returned row
-- against the full aggregation. The logs then say whether the merge skipped units and records, and whether a bucket
-- was converted by the bucket top-K selection or merged by the threshold merge. Without the adaptive aggregator, a
-- bucket with fewer than 64 groups per row above a limit of 50 converts without the selection, as in 05909.

SET max_threads = 4, max_threads_min_free_memory_per_thread = 0, max_block_size = 8192,
    compile_aggregate_expressions = 0, optimize_aggregation_in_order = 0,
    collect_hash_table_stats_during_aggregation = 0,
    group_by_two_level_threshold = 1000, group_by_two_level_threshold_bytes = 0,
    max_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0, max_rows_to_group_by = 0,
    query_plan_enable_optimizations = 1, query_plan_push_down_limit = 1, query_plan_aggregation_bucket_top_k = 1,
    enable_adaptive_aggregator = 1, adaptive_aggregator_combine_rows = 1,
    adaptive_aggregator_freeze_threshold = 1024, adaptive_aggregator_freeze_threshold_bytes = 0,
    enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0, serialize_query_plan = 0,
    exact_rows_before_limit = 0;

CREATE TABLE t_sparse (number UInt64, k UInt64, v UInt32) ENGINE = MergeTree ORDER BY number
SETTINGS ratio_of_defaults_for_sparse_serialization = 0.5, index_granularity = 8192, min_bytes_for_wide_part = 0;
INSERT INTO t_sparse SELECT number, if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000), if(number % 40 = 0, 4000000000 - number, 0) FROM numbers(100000);
SELECT column, serialization_kind FROM system.parts_columns
WHERE database = currentDatabase() AND table = 't_sparse' AND column = 'v' AND active;

SELECT 'max, table-held',
    arraySort(groupArray(m)) = (SELECT arraySort(groupArray(m)) FROM (SELECT k, max(v) AS m FROM (SELECT if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000) AS k, if(number % 4 = 0, toUInt64(1000000000000 - number), number % 1000) AS v, number FROM numbers_mt(40000)) GROUP BY k ORDER BY m DESC, k LIMIT 10 SETTINGS enable_adaptive_aggregator = 0, max_threads = 1)),
    countIf((k, m) NOT IN (SELECT k, max(v) AS m FROM (SELECT if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000) AS k, if(number % 4 = 0, toUInt64(1000000000000 - number), number % 1000) AS v, number FROM numbers_mt(40000)) GROUP BY k SETTINGS query_plan_aggregation_bucket_top_k = 0, max_threads = 1)) = 0
FROM (SELECT k, max(v) AS m FROM (SELECT if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000) AS k, if(number % 4 = 0, toUInt64(1000000000000 - number), number % 1000) AS v, number FROM numbers_mt(40000)) GROUP BY k ORDER BY m DESC LIMIT 10)
SETTINGS log_comment = '05978/max, table-held';

SELECT 'max, staged, replaced',
    arraySort(groupArray(m)) = (SELECT arraySort(groupArray(m)) FROM (SELECT k, max(v) AS m FROM (SELECT toUInt64(if(number < 1024, number + 1000000, 100 + number % 32)) AS k, if(number >= 1024, toUInt64(1000000000 + number), number % 1000) AS v, number FROM numbers(20000)) GROUP BY k ORDER BY m DESC, k LIMIT 10 SETTINGS enable_adaptive_aggregator = 0, max_threads = 1)),
    countIf((k, m) NOT IN (SELECT k, max(v) AS m FROM (SELECT toUInt64(if(number < 1024, number + 1000000, 100 + number % 32)) AS k, if(number >= 1024, toUInt64(1000000000 + number), number % 1000) AS v, number FROM numbers(20000)) GROUP BY k SETTINGS query_plan_aggregation_bucket_top_k = 0, max_threads = 1)) = 0
FROM (SELECT k, max(v) AS m FROM (SELECT toUInt64(if(number < 1024, number + 1000000, 100 + number % 32)) AS k, if(number >= 1024, toUInt64(1000000000 + number), number % 1000) AS v, number FROM numbers(20000)) GROUP BY k ORDER BY m DESC LIMIT 10)
SETTINGS log_comment = '05978/max, staged, replaced', max_threads = 1, max_block_size = 1024, adaptive_aggregator_freeze_threshold = 512, adaptive_aggregator_disable_thaw = 1;

SELECT 'max and count, staged, decreasing',
    arraySort(groupArray((m, c))) = (SELECT arraySort(groupArray((m, c))) FROM (SELECT k, max(v) AS m, count() AS c FROM (SELECT toUInt64(if(number < 1024, number + 1000000, 100 + number % 32)) AS k, if(number >= 1024, toUInt64(1000000000 + 10000000 * (k - 100) + 100000 - number), number % 1000) AS v, number FROM numbers(20000)) GROUP BY k ORDER BY m DESC, k LIMIT 10 SETTINGS enable_adaptive_aggregator = 0, max_threads = 1)),
    countIf((k, m, c) NOT IN (SELECT k, max(v) AS m, count() AS c FROM (SELECT toUInt64(if(number < 1024, number + 1000000, 100 + number % 32)) AS k, if(number >= 1024, toUInt64(1000000000 + 10000000 * (k - 100) + 100000 - number), number % 1000) AS v, number FROM numbers(20000)) GROUP BY k SETTINGS query_plan_aggregation_bucket_top_k = 0, max_threads = 1)) = 0
FROM (SELECT k, max(v) AS m, count() AS c FROM (SELECT toUInt64(if(number < 1024, number + 1000000, 100 + number % 32)) AS k, if(number >= 1024, toUInt64(1000000000 + 10000000 * (k - 100) + 100000 - number), number % 1000) AS v, number FROM numbers(20000)) GROUP BY k ORDER BY m DESC LIMIT 10)
SETTINGS log_comment = '05978/max and count, staged, decreasing', max_threads = 1, max_block_size = 1024, adaptive_aggregator_freeze_threshold = 512, adaptive_aggregator_disable_thaw = 1;

SELECT 'max in the second ordering group',
    arraySort(groupArray((a, m))) = (SELECT arraySort(groupArray((a, m))) FROM (SELECT k, argMin(v, number) AS a, max(v) AS m FROM (SELECT toUInt64(if(number < 1024, number + 1000000, 100 + intDiv(number, 2) % 32)) AS k, toUInt64(multiIf(number < 1024, number % 1000, k < 105, if(number % 2 = 1 AND number < 1088, 3000000000, 5), 2000000000 + k)) AS v, number FROM numbers(20000)) GROUP BY k ORDER BY m DESC, k LIMIT 10 SETTINGS enable_adaptive_aggregator = 0, max_threads = 1)),
    countIf((k, a, m) NOT IN (SELECT k, argMin(v, number) AS a, max(v) AS m FROM (SELECT toUInt64(if(number < 1024, number + 1000000, 100 + intDiv(number, 2) % 32)) AS k, toUInt64(multiIf(number < 1024, number % 1000, k < 105, if(number % 2 = 1 AND number < 1088, 3000000000, 5), 2000000000 + k)) AS v, number FROM numbers(20000)) GROUP BY k SETTINGS query_plan_aggregation_bucket_top_k = 0, max_threads = 1)) = 0
FROM (SELECT k, argMin(v, number) AS a, max(v) AS m FROM (SELECT toUInt64(if(number < 1024, number + 1000000, 100 + intDiv(number, 2) % 32)) AS k, toUInt64(multiIf(number < 1024, number % 1000, k < 105, if(number % 2 = 1 AND number < 1088, 3000000000, 5), 2000000000 + k)) AS v, number FROM numbers(20000)) GROUP BY k ORDER BY m DESC LIMIT 10)
SETTINGS log_comment = '05978/max in the second ordering group', max_threads = 1, max_block_size = 1024, adaptive_aggregator_freeze_threshold = 512, adaptive_aggregator_disable_thaw = 1;

SELECT 'max, staged, no combining',
    arraySort(groupArray(m)) = (SELECT arraySort(groupArray(m)) FROM (SELECT k, max(v) AS m FROM (SELECT toUInt64(if(number < 1024, number + 1000000, 100 + number % 32)) AS k, if(number >= 1024, toUInt64(1000000000 + number), number % 1000) AS v, number FROM numbers(20000)) GROUP BY k ORDER BY m DESC, k LIMIT 10 SETTINGS enable_adaptive_aggregator = 0, max_threads = 1)),
    countIf((k, m) NOT IN (SELECT k, max(v) AS m FROM (SELECT toUInt64(if(number < 1024, number + 1000000, 100 + number % 32)) AS k, if(number >= 1024, toUInt64(1000000000 + number), number % 1000) AS v, number FROM numbers(20000)) GROUP BY k SETTINGS query_plan_aggregation_bucket_top_k = 0, max_threads = 1)) = 0
FROM (SELECT k, max(v) AS m FROM (SELECT toUInt64(if(number < 1024, number + 1000000, 100 + number % 32)) AS k, if(number >= 1024, toUInt64(1000000000 + number), number % 1000) AS v, number FROM numbers(20000)) GROUP BY k ORDER BY m DESC LIMIT 10)
SETTINGS log_comment = '05978/max, staged, no combining', max_threads = 1, max_block_size = 1024, adaptive_aggregator_freeze_threshold = 512, adaptive_aggregator_disable_thaw = 1, adaptive_aggregator_combine_rows = 0;

SELECT 'max, staged on four threads',
    arraySort(groupArray(m)) = (SELECT arraySort(groupArray(m)) FROM (SELECT k, max(v) AS m FROM (SELECT toUInt64(if(number < 32768, number + 1000000, 100 + intDiv(number - 32768, 8192))) AS k, if(number >= 32768, toUInt64(1000000000 + number), number % 1000) AS v, number FROM numbers_mt(131072)) GROUP BY k ORDER BY m DESC, k LIMIT 10 SETTINGS enable_adaptive_aggregator = 0, max_threads = 1)),
    countIf((k, m) NOT IN (SELECT k, max(v) AS m FROM (SELECT toUInt64(if(number < 32768, number + 1000000, 100 + intDiv(number - 32768, 8192))) AS k, if(number >= 32768, toUInt64(1000000000 + number), number % 1000) AS v, number FROM numbers_mt(131072)) GROUP BY k SETTINGS query_plan_aggregation_bucket_top_k = 0, max_threads = 1)) = 0
FROM (SELECT k, max(v) AS m FROM (SELECT toUInt64(if(number < 32768, number + 1000000, 100 + intDiv(number - 32768, 8192))) AS k, if(number >= 32768, toUInt64(1000000000 + number), number % 1000) AS v, number FROM numbers_mt(131072)) GROUP BY k ORDER BY m DESC LIMIT 10)
SETTINGS log_comment = '05978/max, staged on four threads', max_block_size = 1024, adaptive_aggregator_freeze_threshold = 512;

SELECT 'min, Int64',
    arraySort(groupArray(m)) = (SELECT arraySort(groupArray(m)) FROM (SELECT k, min(v) AS m FROM (SELECT if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000) AS k, if(number % 4 = 0, toInt64(number) - 1000000000000, toInt64(number % 1000)) AS v, number FROM numbers_mt(40000)) GROUP BY k ORDER BY m ASC, k LIMIT 10 SETTINGS enable_adaptive_aggregator = 0, max_threads = 1)),
    countIf((k, m) NOT IN (SELECT k, min(v) AS m FROM (SELECT if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000) AS k, if(number % 4 = 0, toInt64(number) - 1000000000000, toInt64(number % 1000)) AS v, number FROM numbers_mt(40000)) GROUP BY k SETTINGS query_plan_aggregation_bucket_top_k = 0, max_threads = 1)) = 0
FROM (SELECT k, min(v) AS m FROM (SELECT if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000) AS k, if(number % 4 = 0, toInt64(number) - 1000000000000, toInt64(number % 1000)) AS v, number FROM numbers_mt(40000)) GROUP BY k ORDER BY m ASC LIMIT 10)
SETTINGS log_comment = '05978/min, Int64';

SELECT 'max, Int32',
    arraySort(groupArray(m)) = (SELECT arraySort(groupArray(m)) FROM (SELECT k, max(v) AS m FROM (SELECT if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000) AS k, if(number % 4 = 0, toInt32(1000000000 - number), toInt32(-1 - number)) AS v, number FROM numbers_mt(40000)) GROUP BY k ORDER BY m DESC, k LIMIT 10 SETTINGS enable_adaptive_aggregator = 0, max_threads = 1)),
    countIf((k, m) NOT IN (SELECT k, max(v) AS m FROM (SELECT if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000) AS k, if(number % 4 = 0, toInt32(1000000000 - number), toInt32(-1 - number)) AS v, number FROM numbers_mt(40000)) GROUP BY k SETTINGS query_plan_aggregation_bucket_top_k = 0, max_threads = 1)) = 0
FROM (SELECT k, max(v) AS m FROM (SELECT if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000) AS k, if(number % 4 = 0, toInt32(1000000000 - number), toInt32(-1 - number)) AS v, number FROM numbers_mt(40000)) GROUP BY k ORDER BY m DESC LIMIT 10)
SETTINGS log_comment = '05978/max, Int32';

SELECT 'max, UInt64 near 2^64',
    arraySort(groupArray(m)) = (SELECT arraySort(groupArray(m)) FROM (SELECT k, max(v) AS m FROM (SELECT if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000) AS k, if(number % 4 = 0, 18446744073709551615 - number, number % 1000) AS v, number FROM numbers_mt(40000)) GROUP BY k ORDER BY m DESC, k LIMIT 10 SETTINGS enable_adaptive_aggregator = 0, max_threads = 1)),
    countIf((k, m) NOT IN (SELECT k, max(v) AS m FROM (SELECT if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000) AS k, if(number % 4 = 0, 18446744073709551615 - number, number % 1000) AS v, number FROM numbers_mt(40000)) GROUP BY k SETTINGS query_plan_aggregation_bucket_top_k = 0, max_threads = 1)) = 0
FROM (SELECT k, max(v) AS m FROM (SELECT if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000) AS k, if(number % 4 = 0, 18446744073709551615 - number, number % 1000) AS v, number FROM numbers_mt(40000)) GROUP BY k ORDER BY m DESC LIMIT 10)
SETTINGS log_comment = '05978/max, UInt64 near 2^64';

SELECT 'max, Date32',
    arraySort(groupArray(m)) = (SELECT arraySort(groupArray(m)) FROM (SELECT k, max(v) AS m FROM (SELECT if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000) AS k, if(number % 4 = 0, toDate32('2000-01-01') - intDiv(number, 400), toDate32('1900-01-01') + number % 1000) AS v, number FROM numbers_mt(40000)) GROUP BY k ORDER BY m DESC, k LIMIT 10 SETTINGS enable_adaptive_aggregator = 0, max_threads = 1)),
    countIf((k, m) NOT IN (SELECT k, max(v) AS m FROM (SELECT if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000) AS k, if(number % 4 = 0, toDate32('2000-01-01') - intDiv(number, 400), toDate32('1900-01-01') + number % 1000) AS v, number FROM numbers_mt(40000)) GROUP BY k SETTINGS query_plan_aggregation_bucket_top_k = 0, max_threads = 1)) = 0
FROM (SELECT k, max(v) AS m FROM (SELECT if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000) AS k, if(number % 4 = 0, toDate32('2000-01-01') - intDiv(number, 400), toDate32('1900-01-01') + number % 1000) AS v, number FROM numbers_mt(40000)) GROUP BY k ORDER BY m DESC LIMIT 10)
SETTINGS log_comment = '05978/max, Date32';

SELECT 'max, Date',
    arraySort(groupArray(m)) = (SELECT arraySort(groupArray(m)) FROM (SELECT k, max(v) AS m FROM (SELECT if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000) AS k, if(number % 4 = 0, toDate('2100-01-01') - intDiv(number, 400), toDate('1970-01-02') + number % 1000) AS v, number FROM numbers_mt(40000)) GROUP BY k ORDER BY m DESC, k LIMIT 10 SETTINGS enable_adaptive_aggregator = 0, max_threads = 1)),
    countIf((k, m) NOT IN (SELECT k, max(v) AS m FROM (SELECT if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000) AS k, if(number % 4 = 0, toDate('2100-01-01') - intDiv(number, 400), toDate('1970-01-02') + number % 1000) AS v, number FROM numbers_mt(40000)) GROUP BY k SETTINGS query_plan_aggregation_bucket_top_k = 0, max_threads = 1)) = 0
FROM (SELECT k, max(v) AS m FROM (SELECT if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000) AS k, if(number % 4 = 0, toDate('2100-01-01') - intDiv(number, 400), toDate('1970-01-02') + number % 1000) AS v, number FROM numbers_mt(40000)) GROUP BY k ORDER BY m DESC LIMIT 10)
SETTINGS log_comment = '05978/max, Date';

SELECT 'max, DateTime',
    arraySort(groupArray(m)) = (SELECT arraySort(groupArray(m)) FROM (SELECT k, max(v) AS m FROM (SELECT if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000) AS k, if(number % 4 = 0, toDateTime('2100-01-01 00:00:00', 'UTC') - number, toDateTime('1971-01-01 00:00:00', 'UTC') + number % 1000) AS v, number FROM numbers_mt(40000)) GROUP BY k ORDER BY m DESC, k LIMIT 10 SETTINGS enable_adaptive_aggregator = 0, max_threads = 1)),
    countIf((k, m) NOT IN (SELECT k, max(v) AS m FROM (SELECT if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000) AS k, if(number % 4 = 0, toDateTime('2100-01-01 00:00:00', 'UTC') - number, toDateTime('1971-01-01 00:00:00', 'UTC') + number % 1000) AS v, number FROM numbers_mt(40000)) GROUP BY k SETTINGS query_plan_aggregation_bucket_top_k = 0, max_threads = 1)) = 0
FROM (SELECT k, max(v) AS m FROM (SELECT if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000) AS k, if(number % 4 = 0, toDateTime('2100-01-01 00:00:00', 'UTC') - number, toDateTime('1971-01-01 00:00:00', 'UTC') + number % 1000) AS v, number FROM numbers_mt(40000)) GROUP BY k ORDER BY m DESC LIMIT 10)
SETTINGS log_comment = '05978/max, DateTime';

SELECT 'max, DateTime64',
    arraySort(groupArray(m)) = (SELECT arraySort(groupArray(m)) FROM (SELECT k, max(v) AS m FROM (SELECT if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000) AS k, if(number % 4 = 0, toDateTime64('2030-01-01 00:00:00', 3, 'UTC') - toIntervalMillisecond(number), toDateTime64('1950-01-01 00:00:00', 3, 'UTC') + toIntervalMillisecond(number % 1000)) AS v, number FROM numbers_mt(40000)) GROUP BY k ORDER BY m DESC, k LIMIT 10 SETTINGS enable_adaptive_aggregator = 0, max_threads = 1)),
    countIf((k, m) NOT IN (SELECT k, max(v) AS m FROM (SELECT if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000) AS k, if(number % 4 = 0, toDateTime64('2030-01-01 00:00:00', 3, 'UTC') - toIntervalMillisecond(number), toDateTime64('1950-01-01 00:00:00', 3, 'UTC') + toIntervalMillisecond(number % 1000)) AS v, number FROM numbers_mt(40000)) GROUP BY k SETTINGS query_plan_aggregation_bucket_top_k = 0, max_threads = 1)) = 0
FROM (SELECT k, max(v) AS m FROM (SELECT if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000) AS k, if(number % 4 = 0, toDateTime64('2030-01-01 00:00:00', 3, 'UTC') - toIntervalMillisecond(number), toDateTime64('1950-01-01 00:00:00', 3, 'UTC') + toIntervalMillisecond(number % 1000)) AS v, number FROM numbers_mt(40000)) GROUP BY k ORDER BY m DESC LIMIT 10)
SETTINGS log_comment = '05978/max, DateTime64';

SELECT 'min, Decimal64',
    arraySort(groupArray(m)) = (SELECT arraySort(groupArray(m)) FROM (SELECT k, min(v) AS m FROM (SELECT if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000) AS k, if(number % 4 = 0, toDecimal64(number, 4) - toDecimal64(1000000, 4), toDecimal64(number % 1000, 4)) AS v, number FROM numbers_mt(40000)) GROUP BY k ORDER BY m ASC, k LIMIT 10 SETTINGS enable_adaptive_aggregator = 0, max_threads = 1)),
    countIf((k, m) NOT IN (SELECT k, min(v) AS m FROM (SELECT if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000) AS k, if(number % 4 = 0, toDecimal64(number, 4) - toDecimal64(1000000, 4), toDecimal64(number % 1000, 4)) AS v, number FROM numbers_mt(40000)) GROUP BY k SETTINGS query_plan_aggregation_bucket_top_k = 0, max_threads = 1)) = 0
FROM (SELECT k, min(v) AS m FROM (SELECT if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000) AS k, if(number % 4 = 0, toDecimal64(number, 4) - toDecimal64(1000000, 4), toDecimal64(number % 1000, 4)) AS v, number FROM numbers_mt(40000)) GROUP BY k ORDER BY m ASC LIMIT 10)
SETTINGS log_comment = '05978/min, Decimal64';

SELECT 'max, Decimal32',
    arraySort(groupArray(m)) = (SELECT arraySort(groupArray(m)) FROM (SELECT k, max(v) AS m FROM (SELECT if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000) AS k, if(number % 4 = 0, toDecimal32(9000000, 2) - toDecimal32(intDiv(number, 4), 2), toDecimal32(number % 1000, 2) - toDecimal32(5000, 2)) AS v, number FROM numbers_mt(40000)) GROUP BY k ORDER BY m DESC, k LIMIT 10 SETTINGS enable_adaptive_aggregator = 0, max_threads = 1)),
    countIf((k, m) NOT IN (SELECT k, max(v) AS m FROM (SELECT if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000) AS k, if(number % 4 = 0, toDecimal32(9000000, 2) - toDecimal32(intDiv(number, 4), 2), toDecimal32(number % 1000, 2) - toDecimal32(5000, 2)) AS v, number FROM numbers_mt(40000)) GROUP BY k SETTINGS query_plan_aggregation_bucket_top_k = 0, max_threads = 1)) = 0
FROM (SELECT k, max(v) AS m FROM (SELECT if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000) AS k, if(number % 4 = 0, toDecimal32(9000000, 2) - toDecimal32(intDiv(number, 4), 2), toDecimal32(number % 1000, 2) - toDecimal32(5000, 2)) AS v, number FROM numbers_mt(40000)) GROUP BY k ORDER BY m DESC LIMIT 10)
SETTINGS log_comment = '05978/max, Decimal32';

SELECT 'max, Enum8',
    arraySort(groupArray(m)) = (SELECT arraySort(groupArray(m)) FROM (SELECT k, max(v) AS m FROM (SELECT if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000) AS k, if(number % 4 = 0, CAST(if(k % 2 = 0, 'e', 'd') AS Enum8('a' = -100, 'b' = -50, 'c' = 0, 'd' = 50, 'e' = 100)), CAST(if(number % 3 = 0, 'a', 'b') AS Enum8('a' = -100, 'b' = -50, 'c' = 0, 'd' = 50, 'e' = 100))) AS v, number FROM numbers_mt(40000)) GROUP BY k ORDER BY m DESC, k LIMIT 10 SETTINGS enable_adaptive_aggregator = 0, max_threads = 1)),
    countIf((k, m) NOT IN (SELECT k, max(v) AS m FROM (SELECT if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000) AS k, if(number % 4 = 0, CAST(if(k % 2 = 0, 'e', 'd') AS Enum8('a' = -100, 'b' = -50, 'c' = 0, 'd' = 50, 'e' = 100)), CAST(if(number % 3 = 0, 'a', 'b') AS Enum8('a' = -100, 'b' = -50, 'c' = 0, 'd' = 50, 'e' = 100))) AS v, number FROM numbers_mt(40000)) GROUP BY k SETTINGS query_plan_aggregation_bucket_top_k = 0, max_threads = 1)) = 0
FROM (SELECT k, max(v) AS m FROM (SELECT if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000) AS k, if(number % 4 = 0, CAST(if(k % 2 = 0, 'e', 'd') AS Enum8('a' = -100, 'b' = -50, 'c' = 0, 'd' = 50, 'e' = 100)), CAST(if(number % 3 = 0, 'a', 'b') AS Enum8('a' = -100, 'b' = -50, 'c' = 0, 'd' = 50, 'e' = 100))) AS v, number FROM numbers_mt(40000)) GROUP BY k ORDER BY m DESC LIMIT 10)
SETTINGS log_comment = '05978/max, Enum8';

SELECT 'max, IPv4',
    arraySort(groupArray(m)) = (SELECT arraySort(groupArray(m)) FROM (SELECT k, max(v) AS m FROM (SELECT if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000) AS k, if(number % 4 = 0, toIPv4(toUInt32(4000000000 - number)), toIPv4(toUInt32(number % 1000))) AS v, number FROM numbers_mt(40000)) GROUP BY k ORDER BY m DESC, k LIMIT 10 SETTINGS enable_adaptive_aggregator = 0, max_threads = 1)),
    countIf((k, m) NOT IN (SELECT k, max(v) AS m FROM (SELECT if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000) AS k, if(number % 4 = 0, toIPv4(toUInt32(4000000000 - number)), toIPv4(toUInt32(number % 1000))) AS v, number FROM numbers_mt(40000)) GROUP BY k SETTINGS query_plan_aggregation_bucket_top_k = 0, max_threads = 1)) = 0
FROM (SELECT k, max(v) AS m FROM (SELECT if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000) AS k, if(number % 4 = 0, toIPv4(toUInt32(4000000000 - number)), toIPv4(toUInt32(number % 1000))) AS v, number FROM numbers_mt(40000)) GROUP BY k ORDER BY m DESC LIMIT 10)
SETTINGS log_comment = '05978/max, IPv4';

SELECT 'max, Nullable key',
    arraySort(groupArray(m)) = (SELECT arraySort(groupArray(m)) FROM (SELECT k, max(v) AS m FROM (SELECT if(number % 4 = 1, NULL, toNullable(toUInt64(if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000)))) AS k, toUInt64(multiIf(number % 4 = 1, 2000000000000 - number, number % 4 = 0, 1000000000000 - number, number % 1000)) AS v, number FROM numbers_mt(40000)) GROUP BY k ORDER BY m DESC, k LIMIT 10 SETTINGS enable_adaptive_aggregator = 0, max_threads = 1)),
    countIf((k, m) NOT IN (SELECT k, max(v) AS m FROM (SELECT if(number % 4 = 1, NULL, toNullable(toUInt64(if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000)))) AS k, toUInt64(multiIf(number % 4 = 1, 2000000000000 - number, number % 4 = 0, 1000000000000 - number, number % 1000)) AS v, number FROM numbers_mt(40000)) GROUP BY k SETTINGS query_plan_aggregation_bucket_top_k = 0, max_threads = 1)) = 0
FROM (SELECT k, max(v) AS m FROM (SELECT if(number % 4 = 1, NULL, toNullable(toUInt64(if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000)))) AS k, toUInt64(multiIf(number % 4 = 1, 2000000000000 - number, number % 4 = 0, 1000000000000 - number, number % 1000)) AS v, number FROM numbers_mt(40000)) GROUP BY k ORDER BY m DESC LIMIT 10)
SETTINGS log_comment = '05978/max, Nullable key', transform_null_in = 1;

SELECT 'max, NULL key below the top',
    arraySort(groupArray(m)) = (SELECT arraySort(groupArray(m)) FROM (SELECT k, max(v) AS m FROM (SELECT if(number % 4 = 1, NULL, toNullable(toUInt64(if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000)))) AS k, toUInt64(multiIf(number % 4 = 1, 1000000000000 - number, number % 4 = 0, 1500000000000 - number, number % 1000)) AS v, number FROM numbers_mt(40000)) GROUP BY k ORDER BY m DESC, k LIMIT 1 SETTINGS enable_adaptive_aggregator = 0, max_threads = 1)),
    countIf((k, m) NOT IN (SELECT k, max(v) AS m FROM (SELECT if(number % 4 = 1, NULL, toNullable(toUInt64(if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000)))) AS k, toUInt64(multiIf(number % 4 = 1, 1000000000000 - number, number % 4 = 0, 1500000000000 - number, number % 1000)) AS v, number FROM numbers_mt(40000)) GROUP BY k SETTINGS query_plan_aggregation_bucket_top_k = 0, max_threads = 1)) = 0
FROM (SELECT k, max(v) AS m FROM (SELECT if(number % 4 = 1, NULL, toNullable(toUInt64(if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000)))) AS k, toUInt64(multiIf(number % 4 = 1, 1000000000000 - number, number % 4 = 0, 1500000000000 - number, number % 1000)) AS v, number FROM numbers_mt(40000)) GROUP BY k ORDER BY m DESC LIMIT 1)
SETTINGS log_comment = '05978/max, NULL key below the top', transform_null_in = 1;

SELECT 'max, LowCardinality(Nullable) key',
    arraySort(groupArray(m)) = (SELECT arraySort(groupArray(m)) FROM (SELECT k, max(v) AS m FROM (SELECT toLowCardinality(if(number % 4 = 1, NULL, toNullable(toString(if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000))))) AS k, toUInt64(multiIf(number % 4 = 1, 2000000000000 - number, number % 4 = 0, 1000000000000 - number, number % 1000)) AS v, number FROM numbers_mt(40000)) GROUP BY k ORDER BY m DESC, k LIMIT 10 SETTINGS enable_adaptive_aggregator = 0, max_threads = 1)),
    countIf((k, m) NOT IN (SELECT k, max(v) AS m FROM (SELECT toLowCardinality(if(number % 4 = 1, NULL, toNullable(toString(if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000))))) AS k, toUInt64(multiIf(number % 4 = 1, 2000000000000 - number, number % 4 = 0, 1000000000000 - number, number % 1000)) AS v, number FROM numbers_mt(40000)) GROUP BY k SETTINGS query_plan_aggregation_bucket_top_k = 0, max_threads = 1)) = 0
FROM (SELECT k, max(v) AS m FROM (SELECT toLowCardinality(if(number % 4 = 1, NULL, toNullable(toString(if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000))))) AS k, toUInt64(multiIf(number % 4 = 1, 2000000000000 - number, number % 4 = 0, 1000000000000 - number, number % 1000)) AS v, number FROM numbers_mt(40000)) GROUP BY k ORDER BY m DESC LIMIT 10)
SETTINGS log_comment = '05978/max, LowCardinality(Nullable) key', transform_null_in = 1;

SELECT 'max DateTime, Nullable key, classic',
    arraySort(groupArray(m)) = (SELECT arraySort(groupArray(m)) FROM (SELECT k, max(v) AS m FROM (SELECT if(number % 4 = 1, NULL, toNullable(toUInt64(if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000)))) AS k, multiIf(number % 4 = 1, toDateTime('2100-01-01 00:00:00', 'UTC') - number, number % 4 = 0, toDateTime('2050-01-01 00:00:00', 'UTC') - number, toDateTime('1971-01-01 00:00:00', 'UTC') + number % 1000) AS v, number FROM numbers_mt(40000)) GROUP BY k ORDER BY m DESC, k LIMIT 10 SETTINGS enable_adaptive_aggregator = 0, max_threads = 1)),
    countIf((k, m) NOT IN (SELECT k, max(v) AS m FROM (SELECT if(number % 4 = 1, NULL, toNullable(toUInt64(if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000)))) AS k, multiIf(number % 4 = 1, toDateTime('2100-01-01 00:00:00', 'UTC') - number, number % 4 = 0, toDateTime('2050-01-01 00:00:00', 'UTC') - number, toDateTime('1971-01-01 00:00:00', 'UTC') + number % 1000) AS v, number FROM numbers_mt(40000)) GROUP BY k SETTINGS query_plan_aggregation_bucket_top_k = 0, max_threads = 1)) = 0
FROM (SELECT k, max(v) AS m FROM (SELECT if(number % 4 = 1, NULL, toNullable(toUInt64(if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000)))) AS k, multiIf(number % 4 = 1, toDateTime('2100-01-01 00:00:00', 'UTC') - number, number % 4 = 0, toDateTime('2050-01-01 00:00:00', 'UTC') - number, toDateTime('1971-01-01 00:00:00', 'UTC') + number % 1000) AS v, number FROM numbers_mt(40000)) GROUP BY k ORDER BY m DESC LIMIT 10)
SETTINGS log_comment = '05978/max DateTime, Nullable key, classic', enable_adaptive_aggregator = 0, transform_null_in = 1;

SELECT 'max DateTime, LowCardinality(Nullable) key, classic',
    arraySort(groupArray(m)) = (SELECT arraySort(groupArray(m)) FROM (SELECT k, max(v) AS m FROM (SELECT toLowCardinality(if(number % 4 = 1, NULL, toNullable(toString(if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000))))) AS k, multiIf(number % 4 = 1, toDateTime('2100-01-01 00:00:00', 'UTC') - number, number % 4 = 0, toDateTime('2050-01-01 00:00:00', 'UTC') - number, toDateTime('1971-01-01 00:00:00', 'UTC') + number % 1000) AS v, number FROM numbers_mt(40000)) GROUP BY k ORDER BY m DESC, k LIMIT 10 SETTINGS enable_adaptive_aggregator = 0, max_threads = 1)),
    countIf((k, m) NOT IN (SELECT k, max(v) AS m FROM (SELECT toLowCardinality(if(number % 4 = 1, NULL, toNullable(toString(if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000))))) AS k, multiIf(number % 4 = 1, toDateTime('2100-01-01 00:00:00', 'UTC') - number, number % 4 = 0, toDateTime('2050-01-01 00:00:00', 'UTC') - number, toDateTime('1971-01-01 00:00:00', 'UTC') + number % 1000) AS v, number FROM numbers_mt(40000)) GROUP BY k SETTINGS query_plan_aggregation_bucket_top_k = 0, max_threads = 1)) = 0
FROM (SELECT k, max(v) AS m FROM (SELECT toLowCardinality(if(number % 4 = 1, NULL, toNullable(toString(if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000))))) AS k, multiIf(number % 4 = 1, toDateTime('2100-01-01 00:00:00', 'UTC') - number, number % 4 = 0, toDateTime('2050-01-01 00:00:00', 'UTC') - number, toDateTime('1971-01-01 00:00:00', 'UTC') + number % 1000) AS v, number FROM numbers_mt(40000)) GROUP BY k ORDER BY m DESC LIMIT 10)
SETTINGS log_comment = '05978/max DateTime, LowCardinality(Nullable) key, classic', enable_adaptive_aggregator = 0, transform_null_in = 1;

SELECT 'spilled records',
    arraySort(groupArray(m)) = (SELECT arraySort(groupArray(m)) FROM (SELECT k, max(v) AS m FROM (SELECT if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000) AS k, if(number % 4 = 0, toUInt64(1000000000000 - number), number % 1000) AS v, number FROM numbers_mt(40000)) GROUP BY k ORDER BY m DESC, k LIMIT 10 SETTINGS enable_adaptive_aggregator = 0, max_threads = 1)),
    countIf((k, m) NOT IN (SELECT k, max(v) AS m FROM (SELECT if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000) AS k, if(number % 4 = 0, toUInt64(1000000000000 - number), number % 1000) AS v, number FROM numbers_mt(40000)) GROUP BY k SETTINGS query_plan_aggregation_bucket_top_k = 0, max_bytes_before_external_group_by = 0, max_threads = 1)) = 0
FROM (SELECT k, max(v) AS m FROM (SELECT if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000) AS k, if(number % 4 = 0, toUInt64(1000000000000 - number), number % 1000) AS v, number FROM numbers_mt(40000)) GROUP BY k ORDER BY m DESC LIMIT 10)
SETTINGS log_comment = '05978/spilled records', max_bytes_before_external_group_by = 800000;

SELECT 'streams that never froze',
    arraySort(groupArray((m, u))) = (SELECT arraySort(groupArray((m, u))) FROM (SELECT k, max(v) AS m, uniqExact(number % 97) AS u FROM (SELECT if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000) AS k, if(number % 4 = 0, toUInt64(1000000000000 - number), number % 1000) AS v, number FROM numbers_mt(60000)) GROUP BY k ORDER BY m DESC, k LIMIT 10 SETTINGS enable_adaptive_aggregator = 0, max_threads = 1)),
    countIf((k, m, u) NOT IN (SELECT k, max(v) AS m, uniqExact(number % 97) AS u FROM (SELECT if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000) AS k, if(number % 4 = 0, toUInt64(1000000000000 - number), number % 1000) AS v, number FROM numbers_mt(60000)) GROUP BY k SETTINGS query_plan_aggregation_bucket_top_k = 0, max_threads = 1)) = 0
FROM (SELECT k, max(v) AS m, uniqExact(number % 97) AS u FROM (SELECT if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000) AS k, if(number % 4 = 0, toUInt64(1000000000000 - number), number % 1000) AS v, number FROM numbers_mt(60000)) GROUP BY k ORDER BY m DESC LIMIT 10)
SETTINGS log_comment = '05978/streams that never froze', max_threads = 16, adaptive_aggregator_freeze_threshold = 100000;

SELECT 'JIT',
    arraySort(groupArray((m, c))) = (SELECT arraySort(groupArray((m, c))) FROM (SELECT k, max(v) AS m, count() AS c FROM (SELECT if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000) AS k, if(number % 4 = 0, toUInt64(1000000000000 - number), number % 1000) AS v, number FROM numbers_mt(40000)) GROUP BY k ORDER BY m DESC, k LIMIT 10 SETTINGS enable_adaptive_aggregator = 0, max_threads = 1)),
    countIf((k, m, c) NOT IN (SELECT k, max(v) AS m, count() AS c FROM (SELECT if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000) AS k, if(number % 4 = 0, toUInt64(1000000000000 - number), number % 1000) AS v, number FROM numbers_mt(40000)) GROUP BY k SETTINGS query_plan_aggregation_bucket_top_k = 0, max_threads = 1)) = 0
FROM (SELECT k, max(v) AS m, count() AS c FROM (SELECT if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000) AS k, if(number % 4 = 0, toUInt64(1000000000000 - number), number % 1000) AS v, number FROM numbers_mt(40000)) GROUP BY k ORDER BY m DESC LIMIT 10)
SETTINGS log_comment = '05978/JIT', compile_aggregate_expressions = 1, min_count_to_compile_aggregate_expression = 0;

SELECT 'JIT, classic',
    arraySort(groupArray((m, c))) = (SELECT arraySort(groupArray((m, c))) FROM (SELECT k, max(v) AS m, count() AS c FROM (SELECT if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000) AS k, if(number % 4 = 0, toUInt64(1000000000000 - number), number % 1000) AS v, number FROM numbers_mt(40000)) GROUP BY k ORDER BY m DESC, k LIMIT 10 SETTINGS enable_adaptive_aggregator = 0, max_threads = 1)),
    countIf((k, m, c) NOT IN (SELECT k, max(v) AS m, count() AS c FROM (SELECT if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000) AS k, if(number % 4 = 0, toUInt64(1000000000000 - number), number % 1000) AS v, number FROM numbers_mt(40000)) GROUP BY k SETTINGS query_plan_aggregation_bucket_top_k = 0, max_threads = 1)) = 0
FROM (SELECT k, max(v) AS m, count() AS c FROM (SELECT if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000) AS k, if(number % 4 = 0, toUInt64(1000000000000 - number), number % 1000) AS v, number FROM numbers_mt(40000)) GROUP BY k ORDER BY m DESC LIMIT 10)
SETTINGS log_comment = '05978/JIT, classic', compile_aggregate_expressions = 1, min_count_to_compile_aggregate_expression = 0, enable_adaptive_aggregator = 0;

SELECT 'ties at the limit',
    arraySort(groupArray(m)) = (SELECT arraySort(groupArray(m)) FROM (SELECT k, max(v) AS m FROM (SELECT if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000) AS k, if(number % 4 = 0, toUInt64(1000000000000 - intDiv(intDiv(number % 400, 4), 20)), number % 1000) AS v, number FROM numbers_mt(40000)) GROUP BY k ORDER BY m DESC, k LIMIT 10 SETTINGS enable_adaptive_aggregator = 0, max_threads = 1)),
    countIf((k, m) NOT IN (SELECT k, max(v) AS m FROM (SELECT if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000) AS k, if(number % 4 = 0, toUInt64(1000000000000 - intDiv(intDiv(number % 400, 4), 20)), number % 1000) AS v, number FROM numbers_mt(40000)) GROUP BY k SETTINGS query_plan_aggregation_bucket_top_k = 0, max_threads = 1)) = 0
FROM (SELECT k, max(v) AS m FROM (SELECT if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000) AS k, if(number % 4 = 0, toUInt64(1000000000000 - intDiv(intDiv(number % 400, 4), 20)), number % 1000) AS v, number FROM numbers_mt(40000)) GROUP BY k ORDER BY m DESC LIMIT 10)
SETTINGS log_comment = '05978/ties at the limit';

SELECT 'classic, table-held',
    arraySort(groupArray(m)) = (SELECT arraySort(groupArray(m)) FROM (SELECT k, max(v) AS m FROM (SELECT if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000) AS k, if(number % 4 = 0, toUInt64(1000000000000 - number), number % 1000) AS v, number FROM numbers_mt(40000)) GROUP BY k ORDER BY m DESC, k LIMIT 10 SETTINGS enable_adaptive_aggregator = 0, max_threads = 1)),
    countIf((k, m) NOT IN (SELECT k, max(v) AS m FROM (SELECT if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000) AS k, if(number % 4 = 0, toUInt64(1000000000000 - number), number % 1000) AS v, number FROM numbers_mt(40000)) GROUP BY k SETTINGS query_plan_aggregation_bucket_top_k = 0, max_threads = 1)) = 0
FROM (SELECT k, max(v) AS m FROM (SELECT if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000) AS k, if(number % 4 = 0, toUInt64(1000000000000 - number), number % 1000) AS v, number FROM numbers_mt(40000)) GROUP BY k ORDER BY m DESC LIMIT 10)
SETTINGS log_comment = '05978/classic, table-held', enable_adaptive_aggregator = 0;

SELECT 'classic, staged',
    arraySort(groupArray(m)) = (SELECT arraySort(groupArray(m)) FROM (SELECT k, max(v) AS m FROM (SELECT toUInt64(if(number < 32768, number + 1000000, 100 + intDiv(number - 32768, 8192))) AS k, if(number >= 32768, toUInt64(1000000000 + number), number % 1000) AS v, number FROM numbers_mt(131072)) GROUP BY k ORDER BY m DESC, k LIMIT 10 SETTINGS enable_adaptive_aggregator = 0, max_threads = 1)),
    countIf((k, m) NOT IN (SELECT k, max(v) AS m FROM (SELECT toUInt64(if(number < 32768, number + 1000000, 100 + intDiv(number - 32768, 8192))) AS k, if(number >= 32768, toUInt64(1000000000 + number), number % 1000) AS v, number FROM numbers_mt(131072)) GROUP BY k SETTINGS query_plan_aggregation_bucket_top_k = 0, max_threads = 1)) = 0
FROM (SELECT k, max(v) AS m FROM (SELECT toUInt64(if(number < 32768, number + 1000000, 100 + intDiv(number - 32768, 8192))) AS k, if(number >= 32768, toUInt64(1000000000 + number), number % 1000) AS v, number FROM numbers_mt(131072)) GROUP BY k ORDER BY m DESC LIMIT 10)
SETTINGS log_comment = '05978/classic, staged', max_block_size = 1024, adaptive_aggregator_freeze_threshold = 512, enable_adaptive_aggregator = 0;

SELECT 'classic, offset',
    arraySort(groupArray(m)) = (SELECT arraySort(groupArray(m)) FROM (SELECT k, max(v) AS m FROM (SELECT if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000) AS k, if(number % 4 = 0, toUInt64(1000000000000 - number), number % 1000) AS v, number FROM numbers_mt(40000)) GROUP BY k ORDER BY m DESC, k LIMIT 5 OFFSET 3 SETTINGS enable_adaptive_aggregator = 0, max_threads = 1)),
    countIf((k, m) NOT IN (SELECT k, max(v) AS m FROM (SELECT if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000) AS k, if(number % 4 = 0, toUInt64(1000000000000 - number), number % 1000) AS v, number FROM numbers_mt(40000)) GROUP BY k SETTINGS query_plan_aggregation_bucket_top_k = 0, max_threads = 1)) = 0
FROM (SELECT k, max(v) AS m FROM (SELECT if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000) AS k, if(number % 4 = 0, toUInt64(1000000000000 - number), number % 1000) AS v, number FROM numbers_mt(40000)) GROUP BY k ORDER BY m DESC LIMIT 5 OFFSET 3)
SETTINGS log_comment = '05978/classic, offset', enable_adaptive_aggregator = 0;

SELECT 'offset',
    arraySort(groupArray(m)) = (SELECT arraySort(groupArray(m)) FROM (SELECT k, max(v) AS m FROM (SELECT if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000) AS k, if(number % 4 = 0, toUInt64(1000000000000 - number), number % 1000) AS v, number FROM numbers_mt(40000)) GROUP BY k ORDER BY m DESC, k LIMIT 5 OFFSET 3 SETTINGS enable_adaptive_aggregator = 0, max_threads = 1)),
    countIf((k, m) NOT IN (SELECT k, max(v) AS m FROM (SELECT if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000) AS k, if(number % 4 = 0, toUInt64(1000000000000 - number), number % 1000) AS v, number FROM numbers_mt(40000)) GROUP BY k SETTINGS query_plan_aggregation_bucket_top_k = 0, max_threads = 1)) = 0
FROM (SELECT k, max(v) AS m FROM (SELECT if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000) AS k, if(number % 4 = 0, toUInt64(1000000000000 - number), number % 1000) AS v, number FROM numbers_mt(40000)) GROUP BY k ORDER BY m DESC LIMIT 5 OFFSET 3)
SETTINGS log_comment = '05978/offset';

SELECT 'classic, IPv4',
    arraySort(groupArray(m)) = (SELECT arraySort(groupArray(m)) FROM (SELECT k, max(v) AS m FROM (SELECT if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000) AS k, if(number % 4 = 0, toIPv4(toUInt32(4000000000 - number)), toIPv4(toUInt32(number % 1000))) AS v, number FROM numbers_mt(40000)) GROUP BY k ORDER BY m DESC, k LIMIT 10 SETTINGS enable_adaptive_aggregator = 0, max_threads = 1)),
    countIf((k, m) NOT IN (SELECT k, max(v) AS m FROM (SELECT if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000) AS k, if(number % 4 = 0, toIPv4(toUInt32(4000000000 - number)), toIPv4(toUInt32(number % 1000))) AS v, number FROM numbers_mt(40000)) GROUP BY k SETTINGS query_plan_aggregation_bucket_top_k = 0, max_threads = 1)) = 0
FROM (SELECT k, max(v) AS m FROM (SELECT if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000) AS k, if(number % 4 = 0, toIPv4(toUInt32(4000000000 - number)), toIPv4(toUInt32(number % 1000))) AS v, number FROM numbers_mt(40000)) GROUP BY k ORDER BY m DESC LIMIT 10)
SETTINGS log_comment = '05978/classic, IPv4', enable_adaptive_aggregator = 0;

SELECT 'classic, min IPv4',
    arraySort(groupArray(m)) = (SELECT arraySort(groupArray(m)) FROM (SELECT k, min(v) AS m FROM (SELECT if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000) AS k, if(number % 4 = 0, toIPv4(toUInt32(number + 1000)), toIPv4(toUInt32(4000000000 - number % 1000))) AS v, number FROM numbers_mt(40000)) GROUP BY k ORDER BY m ASC, k LIMIT 10 SETTINGS enable_adaptive_aggregator = 0, max_threads = 1)),
    countIf((k, m) NOT IN (SELECT k, min(v) AS m FROM (SELECT if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000) AS k, if(number % 4 = 0, toIPv4(toUInt32(number + 1000)), toIPv4(toUInt32(4000000000 - number % 1000))) AS v, number FROM numbers_mt(40000)) GROUP BY k SETTINGS query_plan_aggregation_bucket_top_k = 0, max_threads = 1)) = 0
FROM (SELECT k, min(v) AS m FROM (SELECT if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000) AS k, if(number % 4 = 0, toIPv4(toUInt32(number + 1000)), toIPv4(toUInt32(4000000000 - number % 1000))) AS v, number FROM numbers_mt(40000)) GROUP BY k ORDER BY m ASC LIMIT 10)
SETTINGS log_comment = '05978/classic, min IPv4', enable_adaptive_aggregator = 0;

SELECT 'classic, IPv4, limit above the bucket groups',
    arraySort(groupArray(m)) = (SELECT arraySort(groupArray(m)) FROM (SELECT k, max(v) AS m FROM (SELECT if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000) AS k, if(number % 4 = 0, toIPv4(toUInt32(4000000000 - number)), toIPv4(toUInt32(number % 1000))) AS v, number FROM numbers_mt(40000)) GROUP BY k ORDER BY m DESC, k LIMIT 1000 SETTINGS enable_adaptive_aggregator = 0, max_threads = 1)),
    countIf((k, m) NOT IN (SELECT k, max(v) AS m FROM (SELECT if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000) AS k, if(number % 4 = 0, toIPv4(toUInt32(4000000000 - number)), toIPv4(toUInt32(number % 1000))) AS v, number FROM numbers_mt(40000)) GROUP BY k SETTINGS query_plan_aggregation_bucket_top_k = 0, max_threads = 1)) = 0
FROM (SELECT k, max(v) AS m FROM (SELECT if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000) AS k, if(number % 4 = 0, toIPv4(toUInt32(4000000000 - number)), toIPv4(toUInt32(number % 1000))) AS v, number FROM numbers_mt(40000)) GROUP BY k ORDER BY m DESC LIMIT 1000)
SETTINGS log_comment = '05978/classic, IPv4, limit above the bucket groups', enable_adaptive_aggregator = 0;

SELECT 'thaw',
    arraySort(groupArray(m)) = (SELECT arraySort(groupArray(m)) FROM (SELECT k, max(v) AS m FROM (SELECT toUInt64(number % 20000) AS k, if(k < 100, toUInt64(1000000000000 - number), number % 1000) AS v, number FROM numbers(800000)) GROUP BY k ORDER BY m DESC, k LIMIT 10 SETTINGS enable_adaptive_aggregator = 0, max_threads = 1)),
    countIf((k, m) NOT IN (SELECT k, max(v) AS m FROM (SELECT toUInt64(number % 20000) AS k, if(k < 100, toUInt64(1000000000000 - number), number % 1000) AS v, number FROM numbers(800000)) GROUP BY k SETTINGS query_plan_aggregation_bucket_top_k = 0, max_threads = 1)) = 0
FROM (SELECT k, max(v) AS m FROM (SELECT toUInt64(number % 20000) AS k, if(k < 100, toUInt64(1000000000000 - number), number % 1000) AS v, number FROM numbers(800000)) GROUP BY k ORDER BY m DESC LIMIT 10)
SETTINGS log_comment = '05978/thaw', max_threads = 1, adaptive_aggregator_freeze_threshold = 16384, adaptive_aggregator_disable_thaw = 0;

SELECT 'sparse argument',
    arraySort(groupArray(m)) = (SELECT arraySort(groupArray(m)) FROM (SELECT k, max(v) AS m FROM (SELECT k, v, number FROM t_sparse) GROUP BY k ORDER BY m DESC, k LIMIT 10 SETTINGS enable_adaptive_aggregator = 0, max_threads = 1)),
    countIf((k, m) NOT IN (SELECT k, max(v) AS m FROM (SELECT k, v, number FROM t_sparse) GROUP BY k SETTINGS query_plan_aggregation_bucket_top_k = 0, max_threads = 1)) = 0
FROM (SELECT k, max(v) AS m FROM (SELECT k, v, number FROM t_sparse) GROUP BY k ORDER BY m DESC LIMIT 10)
SETTINGS log_comment = '05978/sparse argument';

-- The plan: the selection of `max` descending and `min` ascending by their value, and of every other shape by its result.
SELECT 'EXPLAIN max DESC', arrayStringConcat(groupArray(extract(explain, 'Bucket top-K.*')), '; ') FROM (EXPLAIN actions = 1 SELECT k, max(number) AS m FROM (SELECT toUInt64(number % 1000) AS k, number FROM numbers(10)) GROUP BY k ORDER BY m DESC LIMIT 10) WHERE explain LIKE '%Bucket top-K%';
SELECT 'EXPLAIN min ASC', arrayStringConcat(groupArray(extract(explain, 'Bucket top-K.*')), '; ') FROM (EXPLAIN actions = 1 SELECT k, min(number) AS m FROM (SELECT toUInt64(number % 1000) AS k, number FROM numbers(10)) GROUP BY k ORDER BY m ASC LIMIT 10) WHERE explain LIKE '%Bucket top-K%';
SELECT 'EXPLAIN offset', arrayStringConcat(groupArray(extract(explain, 'Bucket top-K.*')), '; ') FROM (EXPLAIN actions = 1 SELECT k, max(number) AS m FROM (SELECT toUInt64(number % 1000) AS k, number FROM numbers(10)) GROUP BY k ORDER BY m DESC LIMIT 5 OFFSET 3) WHERE explain LIKE '%Bucket top-K%';
SELECT 'EXPLAIN DateTime64', arrayStringConcat(groupArray(extract(explain, 'Bucket top-K.*')), '; ') FROM (EXPLAIN actions = 1 SELECT k, max(toDateTime64(number, 3, 'UTC')) AS m FROM (SELECT toUInt64(number % 1000) AS k, number FROM numbers(10)) GROUP BY k ORDER BY m DESC LIMIT 10) WHERE explain LIKE '%Bucket top-K%';
SELECT 'EXPLAIN Decimal64', arrayStringConcat(groupArray(extract(explain, 'Bucket top-K.*')), '; ') FROM (EXPLAIN actions = 1 SELECT k, min(toDecimal64(number, 4)) AS m FROM (SELECT toUInt64(number % 1000) AS k, number FROM numbers(10)) GROUP BY k ORDER BY m ASC LIMIT 10) WHERE explain LIKE '%Bucket top-K%';
SELECT 'EXPLAIN Enum8', arrayStringConcat(groupArray(extract(explain, 'Bucket top-K.*')), '; ') FROM (EXPLAIN actions = 1 SELECT k, max(CAST(number % 2 AS Enum8('a' = 0, 'b' = 1))) AS m FROM (SELECT toUInt64(number % 1000) AS k, number FROM numbers(10)) GROUP BY k ORDER BY m DESC LIMIT 10) WHERE explain LIKE '%Bucket top-K%';
SELECT 'EXPLAIN IPv4', arrayStringConcat(groupArray(extract(explain, 'Bucket top-K.*')), '; ') FROM (EXPLAIN actions = 1 SELECT k, max(toIPv4(toUInt32(number))) AS m FROM (SELECT toUInt64(number % 1000) AS k, number FROM numbers(10)) GROUP BY k ORDER BY m DESC LIMIT 10) WHERE explain LIKE '%Bucket top-K%';
SELECT 'EXPLAIN max ASC', arrayStringConcat(groupArray(extract(explain, 'Bucket top-K.*')), '; ') FROM (EXPLAIN actions = 1 SELECT k, max(number) AS m FROM (SELECT toUInt64(number % 1000) AS k, number FROM numbers(10)) GROUP BY k ORDER BY m ASC LIMIT 10) WHERE explain LIKE '%Bucket top-K%';
SELECT 'EXPLAIN min DESC', arrayStringConcat(groupArray(extract(explain, 'Bucket top-K.*')), '; ') FROM (EXPLAIN actions = 1 SELECT k, min(number) AS m FROM (SELECT toUInt64(number % 1000) AS k, number FROM numbers(10)) GROUP BY k ORDER BY m DESC LIMIT 10) WHERE explain LIKE '%Bucket top-K%';
SELECT 'EXPLAIN Float64', arrayStringConcat(groupArray(extract(explain, 'Bucket top-K.*')), '; ') FROM (EXPLAIN actions = 1 SELECT k, max(toFloat64(number)) AS m FROM (SELECT toUInt64(number % 1000) AS k, number FROM numbers(10)) GROUP BY k ORDER BY m DESC LIMIT 10) WHERE explain LIKE '%Bucket top-K%';
SELECT 'EXPLAIN Nullable', arrayStringConcat(groupArray(extract(explain, 'Bucket top-K.*')), '; ') FROM (EXPLAIN actions = 1 SELECT k, max(toNullable(toInt64(number))) AS m FROM (SELECT toUInt64(number % 1000) AS k, number FROM numbers(10)) GROUP BY k ORDER BY m DESC LIMIT 10) WHERE explain LIKE '%Bucket top-K%';
SELECT 'EXPLAIN maxIf', arrayStringConcat(groupArray(extract(explain, 'Bucket top-K.*')), '; ') FROM (EXPLAIN actions = 1 SELECT k, maxIf(number, number > 5) AS m FROM (SELECT toUInt64(number % 1000) AS k, number FROM numbers(10)) GROUP BY k ORDER BY m DESC LIMIT 10) WHERE explain LIKE '%Bucket top-K%';
SELECT 'EXPLAIN String', arrayStringConcat(groupArray(extract(explain, 'Bucket top-K.*')), '; ') FROM (EXPLAIN actions = 1 SELECT k, max(toString(number)) AS m FROM (SELECT toUInt64(number % 1000) AS k, number FROM numbers(10)) GROUP BY k ORDER BY m DESC LIMIT 10) WHERE explain LIKE '%Bucket top-K%';
SELECT 'EXPLAIN IPv6', arrayStringConcat(groupArray(extract(explain, 'Bucket top-K.*')), '; ') FROM (EXPLAIN actions = 1 SELECT k, max(toIPv6(toIPv4(toUInt32(number)))) AS m FROM (SELECT toUInt64(number % 1000) AS k, number FROM numbers(10)) GROUP BY k ORDER BY m DESC LIMIT 10) WHERE explain LIKE '%Bucket top-K%';
SELECT 'EXPLAIN Int128', arrayStringConcat(groupArray(extract(explain, 'Bucket top-K.*')), '; ') FROM (EXPLAIN actions = 1 SELECT k, max(toInt128(number)) AS m FROM (SELECT toUInt64(number % 1000) AS k, number FROM numbers(10)) GROUP BY k ORDER BY m DESC LIMIT 10) WHERE explain LIKE '%Bucket top-K%';
SELECT 'EXPLAIN Decimal128', arrayStringConcat(groupArray(extract(explain, 'Bucket top-K.*')), '; ') FROM (EXPLAIN actions = 1 SELECT k, max(toDecimal128(number, 4)) AS m FROM (SELECT toUInt64(number % 1000) AS k, number FROM numbers(10)) GROUP BY k ORDER BY m DESC LIMIT 10) WHERE explain LIKE '%Bucket top-K%';

SYSTEM FLUSH LOGS query_log;

-- Per cell: units skipped, records skipped, buckets converted by the bucket top-K selection, buckets merged by the
-- threshold merge, rows combined into staged records, and thaws.
SELECT substring(log_comment, 7) AS label,
    ProfileEvents['AdaptiveAggregationPrunedUnits'] > 0,
    ProfileEvents['AdaptiveAggregationPrunedRecords'] > 0,
    ProfileEvents['AggregationBucketTopKConversions'] > 0,
    ProfileEvents['AggregationThresholdTopKMerges'] > 0,
    ProfileEvents['AdaptiveAggregationCombinedRows'] > 0,
    ProfileEvents['AdaptiveAggregationThaws'] > 0
FROM system.query_log
WHERE event_date >= yesterday() AND current_database = currentDatabase() AND type = 'QueryFinish'
    AND startsWith(log_comment, '05978/')
ORDER BY event_time_microseconds;

-- Whether two cells reached the paths they name: the staged records went to disk, and no table froze.
SELECT substring(log_comment, 7) AS label,
    ProfileEvents['AdaptiveAggregationSpills'] > 0,
    ProfileEvents['AdaptiveAggregationLocalFreezes'] > 0
FROM system.query_log
WHERE event_date >= yesterday() AND current_database = currentDatabase() AND type = 'QueryFinish'
    AND log_comment IN ('05978/spilled records', '05978/streams that never froze')
ORDER BY event_time_microseconds;

DROP TABLE t_sparse;
