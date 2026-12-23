-- An aggregation that feeds `ORDER BY sum(x) DESC LIMIT n`, or `countIf(c)` or `sumIf(x, c)` of an integer of up to
-- 32 bits, ranks its groups by the order-preserving key of the sum. The adaptive aggregator adds the magnitudes of the
-- values of the rows and groups of a bin's hash into the bin, so the bin bounds the sum of every group in it, and the
-- merge skips the bins bounded below the n-th best sum. Each cell compares the top with the one of the same query with
-- the feature off, as a multiset that ties cannot reorder, and checks every returned row against the full
-- aggregation. The logs then say whether the merge skipped units and records, and whether a bucket was converted by
-- the bucket top-K selection or merged by the threshold merge.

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

SELECT 'sum Int32, mixed sign, staged',
    arraySort(groupArray(s)) = (SELECT arraySort(groupArray(s)) FROM (SELECT k, sum(v) AS s FROM (SELECT toUInt64(if(number < 32768, number + 1000000, 100 + intDiv(number - 32768, 4096))) AS k, toInt32(multiIf(number < 32768, toInt64(number % 1000) - 500, k < 112, 100000 + toInt64(k), if(number % 2 = 0, 1000000, -1000000))) AS v, number FROM numbers(131072)) GROUP BY k ORDER BY s DESC, k LIMIT 10 SETTINGS enable_adaptive_aggregator = 0, max_threads = 1)),
    countIf((k, s) NOT IN (SELECT k, sum(v) AS s FROM (SELECT toUInt64(if(number < 32768, number + 1000000, 100 + intDiv(number - 32768, 4096))) AS k, toInt32(multiIf(number < 32768, toInt64(number % 1000) - 500, k < 112, 100000 + toInt64(k), if(number % 2 = 0, 1000000, -1000000))) AS v, number FROM numbers(131072)) GROUP BY k SETTINGS query_plan_aggregation_bucket_top_k = 0, max_threads = 1)) = 0
FROM (SELECT k, sum(v) AS s FROM (SELECT toUInt64(if(number < 32768, number + 1000000, 100 + intDiv(number - 32768, 4096))) AS k, toInt32(multiIf(number < 32768, toInt64(number % 1000) - 500, k < 112, 100000 + toInt64(k), if(number % 2 = 0, 1000000, -1000000))) AS v, number FROM numbers(131072)) GROUP BY k ORDER BY s DESC LIMIT 10)
SETTINGS log_comment = '06373/sum Int32, mixed sign, staged', max_threads = 1, max_block_size = 1024, adaptive_aggregator_freeze_threshold = 512, adaptive_aggregator_disable_thaw = 1;

SELECT 'sum Int32, negative rows after the top',
    arraySort(groupArray(s)) = (SELECT arraySort(groupArray(s)) FROM (SELECT k, sum(v) AS s FROM (SELECT multiIf(number < 10240, 200 + number % 10, number < 11264, 3000000 + number, number < 21504, 100 + number % 10, 1000000 + number) AS k, toInt32(multiIf(number < 10240, 10, number < 11264, 0, number < 21504, 100, -1000000)) AS v, number FROM numbers(621504)) GROUP BY k ORDER BY s DESC, k LIMIT 10 SETTINGS enable_adaptive_aggregator = 0, max_threads = 1)),
    countIf((k, s) NOT IN (SELECT k, sum(v) AS s FROM (SELECT multiIf(number < 10240, 200 + number % 10, number < 11264, 3000000 + number, number < 21504, 100 + number % 10, 1000000 + number) AS k, toInt32(multiIf(number < 10240, 10, number < 11264, 0, number < 21504, 100, -1000000)) AS v, number FROM numbers(621504)) GROUP BY k SETTINGS query_plan_aggregation_bucket_top_k = 0, max_threads = 1)) = 0
FROM (SELECT k, sum(v) AS s FROM (SELECT multiIf(number < 10240, 200 + number % 10, number < 11264, 3000000 + number, number < 21504, 100 + number % 10, 1000000 + number) AS k, toInt32(multiIf(number < 10240, 10, number < 11264, 0, number < 21504, 100, -1000000)) AS v, number FROM numbers(621504)) GROUP BY k ORDER BY s DESC LIMIT 10)
SETTINGS log_comment = '06373/sum Int32, negative rows after the top', max_threads = 1, max_block_size = 1024, adaptive_aggregator_freeze_threshold = 512, adaptive_aggregator_disable_thaw = 1;

SELECT 'sum UInt32 near 2^32, staged on four threads',
    arraySort(groupArray(s)) = (SELECT arraySort(groupArray(s)) FROM (SELECT k, sum(v) AS s FROM (SELECT toUInt64(if(number < 32768, number + 1000000, 100 + intDiv(number - 32768, 8192))) AS k, toUInt32(if(number < 32768, number % 1000, 4294967295 - number % 100000)) AS v, number FROM numbers_mt(131072)) GROUP BY k ORDER BY s DESC, k LIMIT 10 SETTINGS enable_adaptive_aggregator = 0, max_threads = 1)),
    countIf((k, s) NOT IN (SELECT k, sum(v) AS s FROM (SELECT toUInt64(if(number < 32768, number + 1000000, 100 + intDiv(number - 32768, 8192))) AS k, toUInt32(if(number < 32768, number % 1000, 4294967295 - number % 100000)) AS v, number FROM numbers_mt(131072)) GROUP BY k SETTINGS query_plan_aggregation_bucket_top_k = 0, max_threads = 1)) = 0
FROM (SELECT k, sum(v) AS s FROM (SELECT toUInt64(if(number < 32768, number + 1000000, 100 + intDiv(number - 32768, 8192))) AS k, toUInt32(if(number < 32768, number % 1000, 4294967295 - number % 100000)) AS v, number FROM numbers_mt(131072)) GROUP BY k ORDER BY s DESC LIMIT 10)
SETTINGS log_comment = '06373/sum UInt32 near 2^32, staged on four threads', max_block_size = 1024, adaptive_aggregator_freeze_threshold = 512, adaptive_aggregator_disable_thaw = 1;

SELECT 'countIf, staged on four threads',
    arraySort(groupArray(s)) = (SELECT arraySort(groupArray(s)) FROM (SELECT k, countIf(c) AS s FROM (SELECT toUInt64(if(number < 32768, number + 1000000, 100 + intDiv(number - 32768, 8192))) AS k, number >= 32768 AND number % 3 != 0 OR number < 32768 AND number % 2 = 0 AS c, number FROM numbers_mt(131072)) GROUP BY k ORDER BY s DESC, k LIMIT 10 SETTINGS enable_adaptive_aggregator = 0, max_threads = 1)),
    countIf((k, s) NOT IN (SELECT k, countIf(c) AS s FROM (SELECT toUInt64(if(number < 32768, number + 1000000, 100 + intDiv(number - 32768, 8192))) AS k, number >= 32768 AND number % 3 != 0 OR number < 32768 AND number % 2 = 0 AS c, number FROM numbers_mt(131072)) GROUP BY k SETTINGS query_plan_aggregation_bucket_top_k = 0, max_threads = 1)) = 0
FROM (SELECT k, countIf(c) AS s FROM (SELECT toUInt64(if(number < 32768, number + 1000000, 100 + intDiv(number - 32768, 8192))) AS k, number >= 32768 AND number % 3 != 0 OR number < 32768 AND number % 2 = 0 AS c, number FROM numbers_mt(131072)) GROUP BY k ORDER BY s DESC LIMIT 10)
SETTINGS log_comment = '06373/countIf, staged on four threads', max_block_size = 1024, adaptive_aggregator_freeze_threshold = 512, adaptive_aggregator_disable_thaw = 1;

SELECT 'sum UInt8 flag, mostly 0',
    arraySort(groupArray(s)) = (SELECT arraySort(groupArray(s)) FROM (SELECT k, sum(v) AS s FROM (SELECT toUInt64(if(number < 32768, number + 1000000, 100 + intDiv(number - 32768, 8192))) AS k, toUInt8(number >= 32768 AND number % (k - 90) = 0) AS v, number FROM numbers_mt(131072)) GROUP BY k ORDER BY s DESC, k LIMIT 10 SETTINGS enable_adaptive_aggregator = 0, max_threads = 1)),
    countIf((k, s) NOT IN (SELECT k, sum(v) AS s FROM (SELECT toUInt64(if(number < 32768, number + 1000000, 100 + intDiv(number - 32768, 8192))) AS k, toUInt8(number >= 32768 AND number % (k - 90) = 0) AS v, number FROM numbers_mt(131072)) GROUP BY k SETTINGS query_plan_aggregation_bucket_top_k = 0, max_threads = 1)) = 0
FROM (SELECT k, sum(v) AS s FROM (SELECT toUInt64(if(number < 32768, number + 1000000, 100 + intDiv(number - 32768, 8192))) AS k, toUInt8(number >= 32768 AND number % (k - 90) = 0) AS v, number FROM numbers_mt(131072)) GROUP BY k ORDER BY s DESC LIMIT 10)
SETTINGS log_comment = '06373/sum UInt8 flag, mostly 0', max_block_size = 1024, adaptive_aggregator_freeze_threshold = 512, adaptive_aggregator_disable_thaw = 1;

SELECT 'sum UInt16, near-uniform bins given up',
    arraySort(groupArray(s)) = (SELECT arraySort(groupArray(s)) FROM (SELECT k, sum(v) AS s FROM (SELECT if(number < 1200000, number % 600000, 1000000 + number % 10) AS k, toUInt16(1) AS v, number FROM numbers(1200300)) GROUP BY k ORDER BY s DESC, k LIMIT 10 SETTINGS enable_adaptive_aggregator = 0, max_threads = 1)),
    countIf((k, s) NOT IN (SELECT k, sum(v) AS s FROM (SELECT if(number < 1200000, number % 600000, 1000000 + number % 10) AS k, toUInt16(1) AS v, number FROM numbers(1200300)) GROUP BY k SETTINGS query_plan_aggregation_bucket_top_k = 0, max_threads = 1)) = 0
FROM (SELECT k, sum(v) AS s FROM (SELECT if(number < 1200000, number % 600000, 1000000 + number % 10) AS k, toUInt16(1) AS v, number FROM numbers(1200300)) GROUP BY k ORDER BY s DESC LIMIT 10)
SETTINGS log_comment = '06373/sum UInt16, near-uniform bins given up', max_threads = 1, max_block_size = 1024, adaptive_aggregator_freeze_threshold = 512, adaptive_aggregator_disable_thaw = 1;

SELECT 'countIf, rare condition',
    arraySort(groupArray(s)) = (SELECT arraySort(groupArray(s)) FROM (SELECT k, countIf(c) AS s FROM (SELECT toUInt64(if(number < 32768, number + 1000000, 100 + intDiv(number - 32768, 8192))) AS k, number >= 32768 AND number % (100 + k % 7) = 0 OR number < 32768 AND number % 1000 = 0 AS c, number FROM numbers_mt(131072)) GROUP BY k ORDER BY s DESC, k LIMIT 10 SETTINGS enable_adaptive_aggregator = 0, max_threads = 1)),
    countIf((k, s) NOT IN (SELECT k, countIf(c) AS s FROM (SELECT toUInt64(if(number < 32768, number + 1000000, 100 + intDiv(number - 32768, 8192))) AS k, number >= 32768 AND number % (100 + k % 7) = 0 OR number < 32768 AND number % 1000 = 0 AS c, number FROM numbers_mt(131072)) GROUP BY k SETTINGS query_plan_aggregation_bucket_top_k = 0, max_threads = 1)) = 0
FROM (SELECT k, countIf(c) AS s FROM (SELECT toUInt64(if(number < 32768, number + 1000000, 100 + intDiv(number - 32768, 8192))) AS k, number >= 32768 AND number % (100 + k % 7) = 0 OR number < 32768 AND number % 1000 = 0 AS c, number FROM numbers_mt(131072)) GROUP BY k ORDER BY s DESC LIMIT 10)
SETTINGS log_comment = '06373/countIf, rare condition', max_block_size = 1024, adaptive_aggregator_freeze_threshold = 512, adaptive_aggregator_disable_thaw = 1;

SELECT 'countIf, never true',
    arraySort(groupArray(s)) = (SELECT arraySort(groupArray(s)) FROM (SELECT k, countIf(c) AS s FROM (SELECT toUInt64(if(number < 32768, number + 1000000, 100 + intDiv(number - 32768, 8192))) AS k, number > 1000000000 AS c, number FROM numbers_mt(131072)) GROUP BY k ORDER BY s DESC, k LIMIT 10 SETTINGS enable_adaptive_aggregator = 0, max_threads = 1)),
    countIf((k, s) NOT IN (SELECT k, countIf(c) AS s FROM (SELECT toUInt64(if(number < 32768, number + 1000000, 100 + intDiv(number - 32768, 8192))) AS k, number > 1000000000 AS c, number FROM numbers_mt(131072)) GROUP BY k SETTINGS query_plan_aggregation_bucket_top_k = 0, max_threads = 1)) = 0
FROM (SELECT k, countIf(c) AS s FROM (SELECT toUInt64(if(number < 32768, number + 1000000, 100 + intDiv(number - 32768, 8192))) AS k, number > 1000000000 AS c, number FROM numbers_mt(131072)) GROUP BY k ORDER BY s DESC LIMIT 10)
SETTINGS log_comment = '06373/countIf, never true', max_block_size = 1024, adaptive_aggregator_freeze_threshold = 512, adaptive_aggregator_disable_thaw = 1;

SELECT 'sumIf Int32',
    arraySort(groupArray(s)) = (SELECT arraySort(groupArray(s)) FROM (SELECT k, sumIf(v, c) AS s FROM (SELECT toUInt64(if(number < 32768, number + 1000000, 100 + intDiv(number - 32768, 8192))) AS k, toInt32(if(number < 32768, toInt64(number % 1000) - 500, 100000 + toInt64(k))) AS v, number % 3 != 0 AS c, number FROM numbers_mt(131072)) GROUP BY k ORDER BY s DESC, k LIMIT 10 SETTINGS enable_adaptive_aggregator = 0, max_threads = 1)),
    countIf((k, s) NOT IN (SELECT k, sumIf(v, c) AS s FROM (SELECT toUInt64(if(number < 32768, number + 1000000, 100 + intDiv(number - 32768, 8192))) AS k, toInt32(if(number < 32768, toInt64(number % 1000) - 500, 100000 + toInt64(k))) AS v, number % 3 != 0 AS c, number FROM numbers_mt(131072)) GROUP BY k SETTINGS query_plan_aggregation_bucket_top_k = 0, max_threads = 1)) = 0
FROM (SELECT k, sumIf(v, c) AS s FROM (SELECT toUInt64(if(number < 32768, number + 1000000, 100 + intDiv(number - 32768, 8192))) AS k, toInt32(if(number < 32768, toInt64(number % 1000) - 500, 100000 + toInt64(k))) AS v, number % 3 != 0 AS c, number FROM numbers_mt(131072)) GROUP BY k ORDER BY s DESC LIMIT 10)
SETTINGS log_comment = '06373/sumIf Int32', max_block_size = 1024, adaptive_aggregator_freeze_threshold = 512, adaptive_aggregator_disable_thaw = 1;

SELECT 'sumIf UInt16',
    arraySort(groupArray(s)) = (SELECT arraySort(groupArray(s)) FROM (SELECT k, sumIf(v, c) AS s FROM (SELECT toUInt64(if(number < 32768, number + 1000000, 100 + intDiv(number - 32768, 8192))) AS k, toUInt16(if(number < 32768, number % 100, 60000 - k)) AS v, number % 5 != 1 AS c, number FROM numbers_mt(131072)) GROUP BY k ORDER BY s DESC, k LIMIT 10 SETTINGS enable_adaptive_aggregator = 0, max_threads = 1)),
    countIf((k, s) NOT IN (SELECT k, sumIf(v, c) AS s FROM (SELECT toUInt64(if(number < 32768, number + 1000000, 100 + intDiv(number - 32768, 8192))) AS k, toUInt16(if(number < 32768, number % 100, 60000 - k)) AS v, number % 5 != 1 AS c, number FROM numbers_mt(131072)) GROUP BY k SETTINGS query_plan_aggregation_bucket_top_k = 0, max_threads = 1)) = 0
FROM (SELECT k, sumIf(v, c) AS s FROM (SELECT toUInt64(if(number < 32768, number + 1000000, 100 + intDiv(number - 32768, 8192))) AS k, toUInt16(if(number < 32768, number % 100, 60000 - k)) AS v, number % 5 != 1 AS c, number FROM numbers_mt(131072)) GROUP BY k ORDER BY s DESC LIMIT 10)
SETTINGS log_comment = '06373/sumIf UInt16', max_block_size = 1024, adaptive_aggregator_freeze_threshold = 512, adaptive_aggregator_disable_thaw = 1;

SELECT 'sumIf, the top staged behind groups of the table',
    arraySort(groupArray(s)) = (SELECT arraySort(groupArray(s)) FROM (SELECT k, sumIf(v, c) AS s FROM (SELECT multiIf(number < 10240, 200 + number % 10, number < 11264, 3000000 + number, number < 21504, 100 + number % 10, 1000000 + number) AS k, toInt32(multiIf(number < 10240, 10, number < 11264, 0, 100)) AS v, number % 7 != 3 AS c, number FROM numbers(21504)) GROUP BY k ORDER BY s DESC, k LIMIT 10 SETTINGS enable_adaptive_aggregator = 0, max_threads = 1)),
    countIf((k, s) NOT IN (SELECT k, sumIf(v, c) AS s FROM (SELECT multiIf(number < 10240, 200 + number % 10, number < 11264, 3000000 + number, number < 21504, 100 + number % 10, 1000000 + number) AS k, toInt32(multiIf(number < 10240, 10, number < 11264, 0, 100)) AS v, number % 7 != 3 AS c, number FROM numbers(21504)) GROUP BY k SETTINGS query_plan_aggregation_bucket_top_k = 0, max_threads = 1)) = 0
FROM (SELECT k, sumIf(v, c) AS s FROM (SELECT multiIf(number < 10240, 200 + number % 10, number < 11264, 3000000 + number, number < 21504, 100 + number % 10, 1000000 + number) AS k, toInt32(multiIf(number < 10240, 10, number < 11264, 0, 100)) AS v, number % 7 != 3 AS c, number FROM numbers(21504)) GROUP BY k ORDER BY s DESC LIMIT 10)
SETTINGS log_comment = '06373/sumIf, the top staged behind groups of the table', max_threads = 1, max_block_size = 1024, adaptive_aggregator_freeze_threshold = 512, adaptive_aggregator_disable_thaw = 1;

SELECT 'countIf, the top staged behind groups of the table',
    arraySort(groupArray(s)) = (SELECT arraySort(groupArray(s)) FROM (SELECT k, countIf(c) AS s FROM (SELECT multiIf(number < 10240, 200 + number % 10, number < 11264, 3000000 + number, number < 21504, 100 + number % 10, 1000000 + number) AS k, multiIf(number < 10240, number % 3 = 0, number < 11264, 0, 1) AS c, number FROM numbers(21504)) GROUP BY k ORDER BY s DESC, k LIMIT 10 SETTINGS enable_adaptive_aggregator = 0, max_threads = 1)),
    countIf((k, s) NOT IN (SELECT k, countIf(c) AS s FROM (SELECT multiIf(number < 10240, 200 + number % 10, number < 11264, 3000000 + number, number < 21504, 100 + number % 10, 1000000 + number) AS k, multiIf(number < 10240, number % 3 = 0, number < 11264, 0, 1) AS c, number FROM numbers(21504)) GROUP BY k SETTINGS query_plan_aggregation_bucket_top_k = 0, max_threads = 1)) = 0
FROM (SELECT k, countIf(c) AS s FROM (SELECT multiIf(number < 10240, 200 + number % 10, number < 11264, 3000000 + number, number < 21504, 100 + number % 10, 1000000 + number) AS k, multiIf(number < 10240, number % 3 = 0, number < 11264, 0, 1) AS c, number FROM numbers(21504)) GROUP BY k ORDER BY s DESC LIMIT 10)
SETTINGS log_comment = '06373/countIf, the top staged behind groups of the table', max_threads = 1, max_block_size = 1024, adaptive_aggregator_freeze_threshold = 512, adaptive_aggregator_disable_thaw = 1;

SELECT 'Nullable key, sum Int32, NULL first',
    arraySort(groupArray(s)) = (SELECT arraySort(groupArray(s)) FROM (SELECT k, sum(v) AS s FROM (SELECT if(number % 4 = 1, NULL, toNullable(toUInt64(if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000)))) AS k, toInt32(multiIf(number % 4 = 1, 500, number % 4 = 0, 100000 - toInt64(number), toInt64(number % 1000) - 500)) AS v, number FROM numbers_mt(131072)) GROUP BY k ORDER BY s DESC, k LIMIT 10 SETTINGS enable_adaptive_aggregator = 0, max_threads = 1)),
    countIf((k, s) NOT IN (SELECT k, sum(v) AS s FROM (SELECT if(number % 4 = 1, NULL, toNullable(toUInt64(if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000)))) AS k, toInt32(multiIf(number % 4 = 1, 500, number % 4 = 0, 100000 - toInt64(number), toInt64(number % 1000) - 500)) AS v, number FROM numbers_mt(131072)) GROUP BY k SETTINGS query_plan_aggregation_bucket_top_k = 0, max_threads = 1)) = 0
FROM (SELECT k, sum(v) AS s FROM (SELECT if(number % 4 = 1, NULL, toNullable(toUInt64(if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000)))) AS k, toInt32(multiIf(number % 4 = 1, 500, number % 4 = 0, 100000 - toInt64(number), toInt64(number % 1000) - 500)) AS v, number FROM numbers_mt(131072)) GROUP BY k ORDER BY s DESC LIMIT 10)
SETTINGS log_comment = '06373/Nullable key, sum Int32, NULL first', max_block_size = 1024, adaptive_aggregator_freeze_threshold = 512, adaptive_aggregator_disable_thaw = 1, transform_null_in = 1;

SELECT 'Nullable key, sum Int32, NULL cancels',
    arraySort(groupArray(s)) = (SELECT arraySort(groupArray(s)) FROM (SELECT k, sum(v) AS s FROM (SELECT if(number % 4 = 1, NULL, toNullable(toUInt64(if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000)))) AS k, toInt32(multiIf(number % 4 = 1, if(intDiv(number, 4) % 2 = 0, 1000, -1000), number % 4 = 0, 200000 - toInt64(number), toInt64(number % 1000) - 500)) AS v, number FROM numbers_mt(131072)) GROUP BY k ORDER BY s DESC, k LIMIT 10 SETTINGS enable_adaptive_aggregator = 0, max_threads = 1)),
    countIf((k, s) NOT IN (SELECT k, sum(v) AS s FROM (SELECT if(number % 4 = 1, NULL, toNullable(toUInt64(if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000)))) AS k, toInt32(multiIf(number % 4 = 1, if(intDiv(number, 4) % 2 = 0, 1000, -1000), number % 4 = 0, 200000 - toInt64(number), toInt64(number % 1000) - 500)) AS v, number FROM numbers_mt(131072)) GROUP BY k SETTINGS query_plan_aggregation_bucket_top_k = 0, max_threads = 1)) = 0
FROM (SELECT k, sum(v) AS s FROM (SELECT if(number % 4 = 1, NULL, toNullable(toUInt64(if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000)))) AS k, toInt32(multiIf(number % 4 = 1, if(intDiv(number, 4) % 2 = 0, 1000, -1000), number % 4 = 0, 200000 - toInt64(number), toInt64(number % 1000) - 500)) AS v, number FROM numbers_mt(131072)) GROUP BY k ORDER BY s DESC LIMIT 10)
SETTINGS log_comment = '06373/Nullable key, sum Int32, NULL cancels', max_block_size = 1024, adaptive_aggregator_freeze_threshold = 512, adaptive_aggregator_disable_thaw = 1, transform_null_in = 1;

SELECT 'Nullable key, sum UInt32, NULL first',
    arraySort(groupArray(s)) = (SELECT arraySort(groupArray(s)) FROM (SELECT k, sum(v) AS s FROM (SELECT if(number % 4 = 1, NULL, toNullable(toUInt64(if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000)))) AS k, toUInt32(multiIf(number % 4 = 1, 4000, number % 4 = 0, 200000 - number, number % 1000)) AS v, number FROM numbers_mt(131072)) GROUP BY k ORDER BY s DESC, k LIMIT 10 SETTINGS enable_adaptive_aggregator = 0, max_threads = 1)),
    countIf((k, s) NOT IN (SELECT k, sum(v) AS s FROM (SELECT if(number % 4 = 1, NULL, toNullable(toUInt64(if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000)))) AS k, toUInt32(multiIf(number % 4 = 1, 4000, number % 4 = 0, 200000 - number, number % 1000)) AS v, number FROM numbers_mt(131072)) GROUP BY k SETTINGS query_plan_aggregation_bucket_top_k = 0, max_threads = 1)) = 0
FROM (SELECT k, sum(v) AS s FROM (SELECT if(number % 4 = 1, NULL, toNullable(toUInt64(if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000)))) AS k, toUInt32(multiIf(number % 4 = 1, 4000, number % 4 = 0, 200000 - number, number % 1000)) AS v, number FROM numbers_mt(131072)) GROUP BY k ORDER BY s DESC LIMIT 10)
SETTINGS log_comment = '06373/Nullable key, sum UInt32, NULL first', max_block_size = 1024, adaptive_aggregator_freeze_threshold = 512, adaptive_aggregator_disable_thaw = 1, transform_null_in = 1;

SELECT 'Nullable key, sum UInt32, NULL below the top',
    arraySort(groupArray(s)) = (SELECT arraySort(groupArray(s)) FROM (SELECT k, sum(v) AS s FROM (SELECT if(number % 4 = 1, NULL, toNullable(toUInt64(if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000)))) AS k, toUInt32(multiIf(number % 4 = 1, 1, number % 4 = 0, 200000 - number, number % 1000)) AS v, number FROM numbers_mt(131072)) GROUP BY k ORDER BY s DESC, k LIMIT 10 SETTINGS enable_adaptive_aggregator = 0, max_threads = 1)),
    countIf((k, s) NOT IN (SELECT k, sum(v) AS s FROM (SELECT if(number % 4 = 1, NULL, toNullable(toUInt64(if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000)))) AS k, toUInt32(multiIf(number % 4 = 1, 1, number % 4 = 0, 200000 - number, number % 1000)) AS v, number FROM numbers_mt(131072)) GROUP BY k SETTINGS query_plan_aggregation_bucket_top_k = 0, max_threads = 1)) = 0
FROM (SELECT k, sum(v) AS s FROM (SELECT if(number % 4 = 1, NULL, toNullable(toUInt64(if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000)))) AS k, toUInt32(multiIf(number % 4 = 1, 1, number % 4 = 0, 200000 - number, number % 1000)) AS v, number FROM numbers_mt(131072)) GROUP BY k ORDER BY s DESC LIMIT 10)
SETTINGS log_comment = '06373/Nullable key, sum UInt32, NULL below the top', max_block_size = 1024, adaptive_aggregator_freeze_threshold = 512, adaptive_aggregator_disable_thaw = 1, transform_null_in = 1;

SELECT 'Nullable key, countIf, NULL first',
    arraySort(groupArray(s)) = (SELECT arraySort(groupArray(s)) FROM (SELECT k, countIf(c) AS s FROM (SELECT if(number % 4 = 1, NULL, toNullable(toUInt64(if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000)))) AS k, number % 4 = 1 OR number % 4 = 0 AND number % 3 = 0 AS c, number FROM numbers_mt(131072)) GROUP BY k ORDER BY s DESC, k LIMIT 10 SETTINGS enable_adaptive_aggregator = 0, max_threads = 1)),
    countIf((k, s) NOT IN (SELECT k, countIf(c) AS s FROM (SELECT if(number % 4 = 1, NULL, toNullable(toUInt64(if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000)))) AS k, number % 4 = 1 OR number % 4 = 0 AND number % 3 = 0 AS c, number FROM numbers_mt(131072)) GROUP BY k SETTINGS query_plan_aggregation_bucket_top_k = 0, max_threads = 1)) = 0
FROM (SELECT k, countIf(c) AS s FROM (SELECT if(number % 4 = 1, NULL, toNullable(toUInt64(if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000)))) AS k, number % 4 = 1 OR number % 4 = 0 AND number % 3 = 0 AS c, number FROM numbers_mt(131072)) GROUP BY k ORDER BY s DESC LIMIT 10)
SETTINGS log_comment = '06373/Nullable key, countIf, NULL first', max_block_size = 1024, adaptive_aggregator_freeze_threshold = 512, adaptive_aggregator_disable_thaw = 1, transform_null_in = 1;

SELECT 'Nullable key, sum UInt16, bins given up, NULL first',
    arraySort(groupArray(s)) = (SELECT arraySort(groupArray(s)) FROM (SELECT k, sum(v) AS s FROM (SELECT multiIf(number < 1200000, toNullable(number % 600000), number < 1200050, NULL, toNullable(1000000 + number % 10)) AS k, toUInt16(1) AS v, number FROM numbers(1200350)) GROUP BY k ORDER BY s DESC, k LIMIT 10 SETTINGS enable_adaptive_aggregator = 0, max_threads = 1)),
    countIf((k, s) NOT IN (SELECT k, sum(v) AS s FROM (SELECT multiIf(number < 1200000, toNullable(number % 600000), number < 1200050, NULL, toNullable(1000000 + number % 10)) AS k, toUInt16(1) AS v, number FROM numbers(1200350)) GROUP BY k SETTINGS query_plan_aggregation_bucket_top_k = 0, max_threads = 1)) = 0
FROM (SELECT k, sum(v) AS s FROM (SELECT multiIf(number < 1200000, toNullable(number % 600000), number < 1200050, NULL, toNullable(1000000 + number % 10)) AS k, toUInt16(1) AS v, number FROM numbers(1200350)) GROUP BY k ORDER BY s DESC LIMIT 10)
SETTINGS log_comment = '06373/Nullable key, sum UInt16, bins given up, NULL first', max_threads = 1, max_block_size = 1024, adaptive_aggregator_freeze_threshold = 512, adaptive_aggregator_disable_thaw = 1, transform_null_in = 1;

SELECT 'Nullable key, countIf, bins given up, NULL first',
    arraySort(groupArray(s)) = (SELECT arraySort(groupArray(s)) FROM (SELECT k, countIf(c) AS s FROM (SELECT multiIf(number < 1200000, toNullable(number % 600000), number < 1200050, NULL, toNullable(1000000 + number % 10)) AS k, number % 5 != 1 AS c, number FROM numbers(1200350)) GROUP BY k ORDER BY s DESC, k LIMIT 10 SETTINGS enable_adaptive_aggregator = 0, max_threads = 1)),
    countIf((k, s) NOT IN (SELECT k, countIf(c) AS s FROM (SELECT multiIf(number < 1200000, toNullable(number % 600000), number < 1200050, NULL, toNullable(1000000 + number % 10)) AS k, number % 5 != 1 AS c, number FROM numbers(1200350)) GROUP BY k SETTINGS query_plan_aggregation_bucket_top_k = 0, max_threads = 1)) = 0
FROM (SELECT k, countIf(c) AS s FROM (SELECT multiIf(number < 1200000, toNullable(number % 600000), number < 1200050, NULL, toNullable(1000000 + number % 10)) AS k, number % 5 != 1 AS c, number FROM numbers(1200350)) GROUP BY k ORDER BY s DESC LIMIT 10)
SETTINGS log_comment = '06373/Nullable key, countIf, bins given up, NULL first', max_threads = 1, max_block_size = 1024, adaptive_aggregator_freeze_threshold = 512, adaptive_aggregator_disable_thaw = 1, transform_null_in = 1;

SELECT 'two keys, one Nullable',
    arraySort(groupArray(s)) = (SELECT arraySort(groupArray(s)) FROM (SELECT k, k2, sum(v) AS s FROM (SELECT toUInt64(if(number < 32768, number + 1000000, 100 + intDiv(number - 32768, 8192))) AS k, if(number % 5 = 0, NULL, toNullable(toUInt8(number % 3))) AS k2, toInt32(if(number < 32768, toInt64(number % 1000) - 500, 100000 - toInt64(number % 1000))) AS v, number FROM numbers_mt(131072)) GROUP BY k, k2 ORDER BY s DESC, k, k2 LIMIT 10 SETTINGS enable_adaptive_aggregator = 0, max_threads = 1)),
    countIf((k, k2, s) NOT IN (SELECT k, k2, sum(v) AS s FROM (SELECT toUInt64(if(number < 32768, number + 1000000, 100 + intDiv(number - 32768, 8192))) AS k, if(number % 5 = 0, NULL, toNullable(toUInt8(number % 3))) AS k2, toInt32(if(number < 32768, toInt64(number % 1000) - 500, 100000 - toInt64(number % 1000))) AS v, number FROM numbers_mt(131072)) GROUP BY k, k2 SETTINGS query_plan_aggregation_bucket_top_k = 0, max_threads = 1)) = 0
FROM (SELECT k, k2, sum(v) AS s FROM (SELECT toUInt64(if(number < 32768, number + 1000000, 100 + intDiv(number - 32768, 8192))) AS k, if(number % 5 = 0, NULL, toNullable(toUInt8(number % 3))) AS k2, toInt32(if(number < 32768, toInt64(number % 1000) - 500, 100000 - toInt64(number % 1000))) AS v, number FROM numbers_mt(131072)) GROUP BY k, k2 ORDER BY s DESC LIMIT 10)
SETTINGS log_comment = '06373/two keys, one Nullable', max_block_size = 1024, adaptive_aggregator_freeze_threshold = 512, adaptive_aggregator_disable_thaw = 1, transform_null_in = 1;

SELECT 'LowCardinality(Nullable) key, countIf',
    arraySort(groupArray(s)) = (SELECT arraySort(groupArray(s)) FROM (SELECT k, countIf(c) AS s FROM (SELECT toLowCardinality(if(number % 4 = 1, NULL, toNullable(toString(if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000))))) AS k, number % 4 != 3 AS c, number FROM numbers_mt(131072)) GROUP BY k ORDER BY s DESC, k LIMIT 10 SETTINGS enable_adaptive_aggregator = 0, max_threads = 1)),
    countIf((k, s) NOT IN (SELECT k, countIf(c) AS s FROM (SELECT toLowCardinality(if(number % 4 = 1, NULL, toNullable(toString(if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000))))) AS k, number % 4 != 3 AS c, number FROM numbers_mt(131072)) GROUP BY k SETTINGS query_plan_aggregation_bucket_top_k = 0, max_threads = 1)) = 0
FROM (SELECT k, countIf(c) AS s FROM (SELECT toLowCardinality(if(number % 4 = 1, NULL, toNullable(toString(if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000))))) AS k, number % 4 != 3 AS c, number FROM numbers_mt(131072)) GROUP BY k ORDER BY s DESC LIMIT 10)
SETTINGS log_comment = '06373/LowCardinality(Nullable) key, countIf', max_block_size = 1024, adaptive_aggregator_freeze_threshold = 512, adaptive_aggregator_disable_thaw = 1, transform_null_in = 1;

SELECT 'streams that never froze',
    arraySort(groupArray((s, u))) = (SELECT arraySort(groupArray((s, u))) FROM (SELECT k, sum(v) AS s, uniqExact(number % 97) AS u FROM (SELECT if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000) AS k, toInt32(if(number % 4 = 0, 100000 - toInt64(number), toInt64(number % 1000) - 500)) AS v, number FROM numbers_mt(60000)) GROUP BY k ORDER BY s DESC, k LIMIT 10 SETTINGS enable_adaptive_aggregator = 0, max_threads = 1)),
    countIf((k, s, u) NOT IN (SELECT k, sum(v) AS s, uniqExact(number % 97) AS u FROM (SELECT if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000) AS k, toInt32(if(number % 4 = 0, 100000 - toInt64(number), toInt64(number % 1000) - 500)) AS v, number FROM numbers_mt(60000)) GROUP BY k SETTINGS query_plan_aggregation_bucket_top_k = 0, max_threads = 1)) = 0
FROM (SELECT k, sum(v) AS s, uniqExact(number % 97) AS u FROM (SELECT if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000) AS k, toInt32(if(number % 4 = 0, 100000 - toInt64(number), toInt64(number % 1000) - 500)) AS v, number FROM numbers_mt(60000)) GROUP BY k ORDER BY s DESC LIMIT 10)
SETTINGS log_comment = '06373/streams that never froze', max_threads = 16, adaptive_aggregator_freeze_threshold = 100000;

SELECT 'JIT',
    arraySort(groupArray((s, n))) = (SELECT arraySort(groupArray((s, n))) FROM (SELECT k, sum(v) AS s, count() AS n FROM (SELECT toUInt64(if(number < 32768, number + 1000000, 100 + intDiv(number - 32768, 8192))) AS k, toInt32(if(number < 32768, toInt64(number % 1000) - 500, 100000 + toInt64(k))) AS v, number FROM numbers_mt(131072)) GROUP BY k ORDER BY s DESC, k LIMIT 10 SETTINGS enable_adaptive_aggregator = 0, max_threads = 1)),
    countIf((k, s, n) NOT IN (SELECT k, sum(v) AS s, count() AS n FROM (SELECT toUInt64(if(number < 32768, number + 1000000, 100 + intDiv(number - 32768, 8192))) AS k, toInt32(if(number < 32768, toInt64(number % 1000) - 500, 100000 + toInt64(k))) AS v, number FROM numbers_mt(131072)) GROUP BY k SETTINGS query_plan_aggregation_bucket_top_k = 0, max_threads = 1)) = 0
FROM (SELECT k, sum(v) AS s, count() AS n FROM (SELECT toUInt64(if(number < 32768, number + 1000000, 100 + intDiv(number - 32768, 8192))) AS k, toInt32(if(number < 32768, toInt64(number % 1000) - 500, 100000 + toInt64(k))) AS v, number FROM numbers_mt(131072)) GROUP BY k ORDER BY s DESC LIMIT 10)
SETTINGS log_comment = '06373/JIT', max_block_size = 1024, adaptive_aggregator_freeze_threshold = 512, adaptive_aggregator_disable_thaw = 1, compile_aggregate_expressions = 1, min_count_to_compile_aggregate_expression = 0;

SELECT 'thaw',
    arraySort(groupArray(s)) = (SELECT arraySort(groupArray(s)) FROM (SELECT k, sum(v) AS s FROM (SELECT toUInt64(number % 20000) AS k, toUInt32(if(k < 100, 1000000 - k, number % 1000)) AS v, number FROM numbers(800000)) GROUP BY k ORDER BY s DESC, k LIMIT 10 SETTINGS enable_adaptive_aggregator = 0, max_threads = 1)),
    countIf((k, s) NOT IN (SELECT k, sum(v) AS s FROM (SELECT toUInt64(number % 20000) AS k, toUInt32(if(k < 100, 1000000 - k, number % 1000)) AS v, number FROM numbers(800000)) GROUP BY k SETTINGS query_plan_aggregation_bucket_top_k = 0, max_threads = 1)) = 0
FROM (SELECT k, sum(v) AS s FROM (SELECT toUInt64(number % 20000) AS k, toUInt32(if(k < 100, 1000000 - k, number % 1000)) AS v, number FROM numbers(800000)) GROUP BY k ORDER BY s DESC LIMIT 10)
SETTINGS log_comment = '06373/thaw', max_threads = 1, adaptive_aggregator_freeze_threshold = 16384;

SELECT 'classic, sum Int32',
    arraySort(groupArray(s)) = (SELECT arraySort(groupArray(s)) FROM (SELECT k, sum(v) AS s FROM (SELECT if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000) AS k, toInt32(if(number % 4 = 0, 100000 - toInt64(number), toInt64(number % 1000) - 500)) AS v, number FROM numbers_mt(40000)) GROUP BY k ORDER BY s DESC, k LIMIT 10 SETTINGS enable_adaptive_aggregator = 0, max_threads = 1)),
    countIf((k, s) NOT IN (SELECT k, sum(v) AS s FROM (SELECT if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000) AS k, toInt32(if(number % 4 = 0, 100000 - toInt64(number), toInt64(number % 1000) - 500)) AS v, number FROM numbers_mt(40000)) GROUP BY k SETTINGS query_plan_aggregation_bucket_top_k = 0, max_threads = 1)) = 0
FROM (SELECT k, sum(v) AS s FROM (SELECT if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000) AS k, toInt32(if(number % 4 = 0, 100000 - toInt64(number), toInt64(number % 1000) - 500)) AS v, number FROM numbers_mt(40000)) GROUP BY k ORDER BY s DESC LIMIT 10)
SETTINGS log_comment = '06373/classic, sum Int32', enable_adaptive_aggregator = 0;

SELECT 'classic, sum Int32, limit above the bucket groups',
    arraySort(groupArray(s)) = (SELECT arraySort(groupArray(s)) FROM (SELECT k, sum(v) AS s FROM (SELECT if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000) AS k, toInt32(if(number % 4 = 0, 100000 - toInt64(number), toInt64(number % 1000) - 500)) AS v, number FROM numbers_mt(40000)) GROUP BY k ORDER BY s DESC, k LIMIT 1000 SETTINGS enable_adaptive_aggregator = 0, max_threads = 1)),
    countIf((k, s) NOT IN (SELECT k, sum(v) AS s FROM (SELECT if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000) AS k, toInt32(if(number % 4 = 0, 100000 - toInt64(number), toInt64(number % 1000) - 500)) AS v, number FROM numbers_mt(40000)) GROUP BY k SETTINGS query_plan_aggregation_bucket_top_k = 0, max_threads = 1)) = 0
FROM (SELECT k, sum(v) AS s FROM (SELECT if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000) AS k, toInt32(if(number % 4 = 0, 100000 - toInt64(number), toInt64(number % 1000) - 500)) AS v, number FROM numbers_mt(40000)) GROUP BY k ORDER BY s DESC LIMIT 1000)
SETTINGS log_comment = '06373/classic, sum Int32, limit above the bucket groups', enable_adaptive_aggregator = 0;

SELECT 'classic, sum UInt32',
    arraySort(groupArray(s)) = (SELECT arraySort(groupArray(s)) FROM (SELECT k, sum(v) AS s FROM (SELECT if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000) AS k, toUInt32(if(number % 4 = 0, 100000 - number, number % 1000)) AS v, number FROM numbers_mt(40000)) GROUP BY k ORDER BY s DESC, k LIMIT 10 SETTINGS enable_adaptive_aggregator = 0, max_threads = 1)),
    countIf((k, s) NOT IN (SELECT k, sum(v) AS s FROM (SELECT if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000) AS k, toUInt32(if(number % 4 = 0, 100000 - number, number % 1000)) AS v, number FROM numbers_mt(40000)) GROUP BY k SETTINGS query_plan_aggregation_bucket_top_k = 0, max_threads = 1)) = 0
FROM (SELECT k, sum(v) AS s FROM (SELECT if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000) AS k, toUInt32(if(number % 4 = 0, 100000 - number, number % 1000)) AS v, number FROM numbers_mt(40000)) GROUP BY k ORDER BY s DESC LIMIT 10)
SETTINGS log_comment = '06373/classic, sum UInt32', enable_adaptive_aggregator = 0;

-- The plan: the selection by the key of a narrow `sum`, `countIf` or `sumIf` descending, and of every other shape by its result.
SELECT 'EXPLAIN sum UInt32 DESC', arrayStringConcat(groupArray(extract(explain, 'Bucket top-K.*')), '; ') FROM (EXPLAIN actions = 1 SELECT k, sum(toUInt32(number)) AS s FROM (SELECT toUInt64(number % 1000) AS k, number FROM numbers(10)) GROUP BY k ORDER BY s DESC LIMIT 10) WHERE explain LIKE '%Bucket top-K%';
SELECT 'EXPLAIN sum Int8 DESC', arrayStringConcat(groupArray(extract(explain, 'Bucket top-K.*')), '; ') FROM (EXPLAIN actions = 1 SELECT k, sum(toInt8(number)) AS s FROM (SELECT toUInt64(number % 1000) AS k, number FROM numbers(10)) GROUP BY k ORDER BY s DESC LIMIT 10) WHERE explain LIKE '%Bucket top-K%';
SELECT 'EXPLAIN sum Bool DESC', arrayStringConcat(groupArray(extract(explain, 'Bucket top-K.*')), '; ') FROM (EXPLAIN actions = 1 SELECT k, sum(number % 2 = 0) AS s FROM (SELECT toUInt64(number % 1000) AS k, number FROM numbers(10)) GROUP BY k ORDER BY s DESC LIMIT 10) WHERE explain LIKE '%Bucket top-K%';
SELECT 'EXPLAIN countIf DESC', arrayStringConcat(groupArray(extract(explain, 'Bucket top-K.*')), '; ') FROM (EXPLAIN actions = 1 SELECT k, countIf(number > 5) AS s FROM (SELECT toUInt64(number % 1000) AS k, number FROM numbers(10)) GROUP BY k ORDER BY s DESC LIMIT 10) WHERE explain LIKE '%Bucket top-K%';
SELECT 'EXPLAIN sumIf Int16 DESC', arrayStringConcat(groupArray(extract(explain, 'Bucket top-K.*')), '; ') FROM (EXPLAIN actions = 1 SELECT k, sumIf(toInt16(number), number > 5) AS s FROM (SELECT toUInt64(number % 1000) AS k, number FROM numbers(10)) GROUP BY k ORDER BY s DESC LIMIT 10) WHERE explain LIKE '%Bucket top-K%';
SELECT 'EXPLAIN sum Int64 DESC', arrayStringConcat(groupArray(extract(explain, 'Bucket top-K.*')), '; ') FROM (EXPLAIN actions = 1 SELECT k, sum(toInt64(number)) AS s FROM (SELECT toUInt64(number % 1000) AS k, number FROM numbers(10)) GROUP BY k ORDER BY s DESC LIMIT 10) WHERE explain LIKE '%Bucket top-K%';
SELECT 'EXPLAIN sum UInt32 ASC', arrayStringConcat(groupArray(extract(explain, 'Bucket top-K.*')), '; ') FROM (EXPLAIN actions = 1 SELECT k, sum(toUInt32(number)) AS s FROM (SELECT toUInt64(number % 1000) AS k, number FROM numbers(10)) GROUP BY k ORDER BY s ASC LIMIT 10) WHERE explain LIKE '%Bucket top-K%';
SELECT 'EXPLAIN countIf ASC', arrayStringConcat(groupArray(extract(explain, 'Bucket top-K.*')), '; ') FROM (EXPLAIN actions = 1 SELECT k, countIf(number > 5) AS s FROM (SELECT toUInt64(number % 1000) AS k, number FROM numbers(10)) GROUP BY k ORDER BY s ASC LIMIT 10) WHERE explain LIKE '%Bucket top-K%';
SELECT 'EXPLAIN sumIf Nullable DESC', arrayStringConcat(groupArray(extract(explain, 'Bucket top-K.*')), '; ') FROM (EXPLAIN actions = 1 SELECT k, sumIf(toNullable(toInt32(number)), number > 5) AS s FROM (SELECT toUInt64(number % 1000) AS k, number FROM numbers(10)) GROUP BY k ORDER BY s DESC LIMIT 10) WHERE explain LIKE '%Bucket top-K%';
SELECT 'EXPLAIN countIf Nullable condition DESC', arrayStringConcat(groupArray(extract(explain, 'Bucket top-K.*')), '; ') FROM (EXPLAIN actions = 1 SELECT k, countIf(toNullable(number > 5)) AS s FROM (SELECT toUInt64(number % 1000) AS k, number FROM numbers(10)) GROUP BY k ORDER BY s DESC LIMIT 10) WHERE explain LIKE '%Bucket top-K%';
SELECT 'EXPLAIN sumIf UInt64 DESC', arrayStringConcat(groupArray(extract(explain, 'Bucket top-K.*')), '; ') FROM (EXPLAIN actions = 1 SELECT k, sumIf(number, number > 5) AS s FROM (SELECT toUInt64(number % 1000) AS k, number FROM numbers(10)) GROUP BY k ORDER BY s DESC LIMIT 10) WHERE explain LIKE '%Bucket top-K%';
SELECT 'EXPLAIN sum Float64 DESC', arrayStringConcat(groupArray(extract(explain, 'Bucket top-K.*')), '; ') FROM (EXPLAIN actions = 1 SELECT k, sum(toFloat64(number)) AS s FROM (SELECT toUInt64(number % 1000) AS k, number FROM numbers(10)) GROUP BY k ORDER BY s DESC LIMIT 10) WHERE explain LIKE '%Bucket top-K%';
SELECT 'EXPLAIN sum Decimal32 DESC', arrayStringConcat(groupArray(extract(explain, 'Bucket top-K.*')), '; ') FROM (EXPLAIN actions = 1 SELECT k, sum(toDecimal32(number, 2)) AS s FROM (SELECT toUInt64(number % 1000) AS k, number FROM numbers(10)) GROUP BY k ORDER BY s DESC LIMIT 10) WHERE explain LIKE '%Bucket top-K%';

SYSTEM FLUSH LOGS query_log;

-- Per cell: units skipped, records skipped, buckets converted by the bucket top-K selection, buckets merged by the
-- threshold merge, and thaws. Without the adaptive aggregator an unsigned sum tries the threshold merge first, whose
-- verdict the first bucket decides, so that cell has no line here.
SELECT substring(log_comment, 7) AS label,
    ProfileEvents['AdaptiveAggregationPrunedUnits'] > 0,
    ProfileEvents['AdaptiveAggregationPrunedRecords'] > 0,
    ProfileEvents['AggregationBucketTopKConversions'] > 0,
    ProfileEvents['AggregationThresholdTopKMerges'] > 0,
    ProfileEvents['AdaptiveAggregationThaws'] > 0
FROM system.query_log
WHERE event_date >= yesterday() AND current_database = currentDatabase() AND type = 'QueryFinish'
    AND startsWith(log_comment, '06373/') AND log_comment != '06373/classic, sum UInt32'
ORDER BY event_time_microseconds;

-- Whether the cell of the tables that never froze reached that path.
SELECT substring(log_comment, 7) AS label, ProfileEvents['AdaptiveAggregationLocalFreezes'] > 0
FROM system.query_log
WHERE event_date >= yesterday() AND current_database = currentDatabase() AND type = 'QueryFinish'
    AND log_comment = '06373/streams that never froze';
