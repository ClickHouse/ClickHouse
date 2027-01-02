-- `ORDER BY max(v) DESC LIMIT n` and `ORDER BY min(v) ASC LIMIT n` select the top groups by an order-preserving key of
-- the value, and the adaptive aggregator skips merging the groups that cannot reach the top, also for a `Nullable` `v`
-- ordered `NULLS LAST`: a NULL ranks after every value. Each cell compares the top with the one of the same query with
-- the feature off, as a multiset that keeps the NULLs, and checks every returned row against the full aggregation
-- (`transform_null_in` makes a NULL result match). The logs then say whether the merge skipped units and records, and
-- whether a bucket was converted by the bucket top-K selection.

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

CREATE TABLE t_sparse_nullable (number UInt64, k UInt64, v Nullable(UInt32)) ENGINE = MergeTree ORDER BY number
SETTINGS ratio_of_defaults_for_sparse_serialization = 0.5, nullable_serialization_version = 'allow_sparse', serialization_info_version = 'with_types',
    index_granularity = 8192, min_bytes_for_wide_part = 0;
INSERT INTO t_sparse_nullable SELECT number, if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000), if(number % 40 = 0, toUInt32(4000000000 - number), NULL) FROM numbers(100000);
SELECT column, serialization_kind FROM system.parts_columns
WHERE database = currentDatabase() AND table = 't_sparse_nullable' AND column = 'v' AND active;

CREATE VIEW v_head AS SELECT if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000) AS k, multiIf(number % 4 = 1 OR number % 16 = 0, NULL, number % 4 = 0, toUInt32(4000000000 - number), toUInt32(number % 1000)) AS v FROM numbers_mt(40000);
CREATE VIEW v_lc AS SELECT if(number % 4 = 0, intDiv(number % 400, 4), number + 1000000) AS k, toLowCardinality(multiIf(number % 4 = 1 OR number % 16 = 0, NULL, number % 4 = 0, toUInt32(4000000000 - number), toUInt32(number % 1000))) AS v FROM numbers_mt(40000);
CREATE VIEW v_staged AS SELECT toUInt64(if(number < 2048, intDiv(number, 2) + 1000000, 100 + number % 32)) AS k, if(number < 2048, if(number % 2 = 0, NULL, toUInt32(4000000000 - number)), toUInt32(number)) AS v FROM numbers(20000);
CREATE VIEW v_negative AS SELECT toUInt64(number % 3000) AS k, if(number % 3000 % 3 = 0, NULL, toInt32(-1 - number)) AS v FROM numbers_mt(30000);
CREATE VIEW v_few AS SELECT toUInt64(number % 30000) AS k, if(number % 30000 < 5, toUInt32(1000 + number), NULL) AS v FROM numbers_mt(60000);
-- The merge prunes once 10 of the groups with a value are converted. Each of the other three threads can hold one of them
-- unfinished, so there are 24 of them.
CREATE VIEW v_units AS SELECT toUInt64(if(number < 32768, number + 1000000, 100 + intDiv(number - 32768, 4096))) AS k, if(number < 32768, NULL, toInt32(-1 - intDiv(number - 32768, 4096) * 1000 - number % 7)) AS v FROM numbers_mt(131072);
CREATE VIEW v_zero_uint64 AS SELECT number AS k, if(number < 20, toUInt64(0), NULL) AS v FROM numbers_mt(50020);
CREATE VIEW v_min_int64 AS SELECT number AS k, if(number < 20, toInt64(-9223372036854775808), NULL) AS v FROM numbers_mt(50020);
CREATE VIEW v_max_uint64 AS SELECT number AS k, if(number < 20, toUInt64(18446744073709551615), NULL) AS v FROM numbers_mt(50020);
CREATE VIEW v_null_key AS SELECT if(number % 1000 = 999, NULL, toNullable(number)) AS k, if(number < 20, toUInt64(0), NULL) AS v FROM numbers_mt(50020);
CREATE VIEW v_all_null AS SELECT toUInt64(number % 4000) AS k, CAST(NULL AS Nullable(UInt32)) AS v FROM numbers_mt(40000);
CREATE VIEW v_repeated AS SELECT toUInt64(if(number < 1024, number + 1000000, 100 + number % 32)) AS k, if(number < 1024, toUInt32(number % 1000), if(number % 64 < 32, NULL, toUInt32(1000000000 + number % 64))) AS v FROM numbers(20000);
CREATE VIEW v_sparse AS SELECT k, v FROM t_sparse_nullable;

SELECT 'max, table-held',
    arraySort(groupArray(tuple(m))) = (SELECT arraySort(groupArray(tuple(m))) FROM (SELECT k, max(v) AS m FROM v_head GROUP BY k ORDER BY m DESC, k LIMIT 10 SETTINGS query_plan_aggregation_bucket_top_k = 0, enable_adaptive_aggregator = 0, max_threads = 1)),
    countIf((k, m) NOT IN (SELECT k, max(v) AS m FROM v_head GROUP BY k SETTINGS query_plan_aggregation_bucket_top_k = 0, max_threads = 1)) = 0
FROM (SELECT k, max(v) AS m FROM v_head GROUP BY k ORDER BY m DESC LIMIT 10)
SETTINGS log_comment = '06373/max, table-held', transform_null_in = 1;

SELECT 'max with a count() rider',
    arraySort(groupArray(tuple(m, c))) = (SELECT arraySort(groupArray(tuple(m, c))) FROM (SELECT k, max(v) AS m, count() AS c FROM v_head GROUP BY k ORDER BY m DESC, k LIMIT 10 SETTINGS query_plan_aggregation_bucket_top_k = 0, enable_adaptive_aggregator = 0, max_threads = 1)),
    countIf((k, m, c) NOT IN (SELECT k, max(v) AS m, count() AS c FROM v_head GROUP BY k SETTINGS query_plan_aggregation_bucket_top_k = 0, max_threads = 1)) = 0
FROM (SELECT k, max(v) AS m, count() AS c FROM v_head GROUP BY k ORDER BY m DESC LIMIT 10)
SETTINGS log_comment = '06373/max with a count() rider', transform_null_in = 1;

SELECT 'min, staged',
    arraySort(groupArray(tuple(m))) = (SELECT arraySort(groupArray(tuple(m))) FROM (SELECT k, min(v) AS m FROM v_staged GROUP BY k ORDER BY m ASC, k LIMIT 10 SETTINGS query_plan_aggregation_bucket_top_k = 0, enable_adaptive_aggregator = 0, max_threads = 1)),
    countIf((k, m) NOT IN (SELECT k, min(v) AS m FROM v_staged GROUP BY k SETTINGS query_plan_aggregation_bucket_top_k = 0, max_threads = 1)) = 0
FROM (SELECT k, min(v) AS m FROM v_staged GROUP BY k ORDER BY m ASC LIMIT 10)
SETTINGS log_comment = '06373/min, staged', transform_null_in = 1, max_threads = 1, max_block_size = 1024, adaptive_aggregator_freeze_threshold = 512, adaptive_aggregator_disable_thaw = 1;

SELECT 'max, Int32 below the nested default of NULL',
    arraySort(groupArray(tuple(m))) = (SELECT arraySort(groupArray(tuple(m))) FROM (SELECT k, max(v) AS m FROM v_negative GROUP BY k ORDER BY m DESC, k LIMIT 10 SETTINGS query_plan_aggregation_bucket_top_k = 0, enable_adaptive_aggregator = 0, max_threads = 1)),
    countIf((k, m) NOT IN (SELECT k, max(v) AS m FROM v_negative GROUP BY k SETTINGS query_plan_aggregation_bucket_top_k = 0, max_threads = 1)) = 0
FROM (SELECT k, max(v) AS m FROM v_negative GROUP BY k ORDER BY m DESC LIMIT 10)
SETTINGS log_comment = '06373/max, Int32 below the nested default of NULL', transform_null_in = 1;

SELECT 'min, fewer groups with a value than the limit',
    arraySort(groupArray(tuple(m))) = (SELECT arraySort(groupArray(tuple(m))) FROM (SELECT k, min(v) AS m FROM v_few GROUP BY k ORDER BY m ASC, k LIMIT 10 SETTINGS query_plan_aggregation_bucket_top_k = 0, enable_adaptive_aggregator = 0, max_threads = 1)),
    countIf((k, m) NOT IN (SELECT k, min(v) AS m FROM v_few GROUP BY k SETTINGS query_plan_aggregation_bucket_top_k = 0, max_threads = 1)) = 0
FROM (SELECT k, min(v) AS m FROM v_few GROUP BY k ORDER BY m ASC LIMIT 10)
SETTINGS log_comment = '06373/min, fewer groups with a value than the limit', transform_null_in = 1;

SELECT 'max, staged on four threads, NULL fill',
    arraySort(groupArray(tuple(m))) = (SELECT arraySort(groupArray(tuple(m))) FROM (SELECT k, max(v) AS m FROM v_units GROUP BY k ORDER BY m DESC, k LIMIT 10 SETTINGS query_plan_aggregation_bucket_top_k = 0, enable_adaptive_aggregator = 0, max_threads = 1)),
    countIf((k, m) NOT IN (SELECT k, max(v) AS m FROM v_units GROUP BY k SETTINGS query_plan_aggregation_bucket_top_k = 0, max_threads = 1)) = 0
FROM (SELECT k, max(v) AS m FROM v_units GROUP BY k ORDER BY m DESC LIMIT 10)
SETTINGS log_comment = '06373/max, staged on four threads, NULL fill', transform_null_in = 1, max_block_size = 1024, adaptive_aggregator_freeze_threshold = 512;

SELECT 'max, UInt64 0 among NULL groups',
    arraySort(groupArray(tuple(m))) = (SELECT arraySort(groupArray(tuple(m))) FROM (SELECT k, max(v) AS m FROM v_zero_uint64 GROUP BY k ORDER BY m DESC, k LIMIT 3 SETTINGS query_plan_aggregation_bucket_top_k = 0, enable_adaptive_aggregator = 0, max_threads = 1)),
    countIf((k, m) NOT IN (SELECT k, max(v) AS m FROM v_zero_uint64 GROUP BY k SETTINGS query_plan_aggregation_bucket_top_k = 0, max_threads = 1)) = 0
FROM (SELECT k, max(v) AS m FROM v_zero_uint64 GROUP BY k ORDER BY m DESC LIMIT 3)
SETTINGS log_comment = '06373/max, UInt64 0 among NULL groups', transform_null_in = 1;

SELECT 'max, Int64 minimum among NULL groups',
    arraySort(groupArray(tuple(m))) = (SELECT arraySort(groupArray(tuple(m))) FROM (SELECT k, max(v) AS m FROM v_min_int64 GROUP BY k ORDER BY m DESC, k LIMIT 3 SETTINGS query_plan_aggregation_bucket_top_k = 0, enable_adaptive_aggregator = 0, max_threads = 1)),
    countIf((k, m) NOT IN (SELECT k, max(v) AS m FROM v_min_int64 GROUP BY k SETTINGS query_plan_aggregation_bucket_top_k = 0, max_threads = 1)) = 0
FROM (SELECT k, max(v) AS m FROM v_min_int64 GROUP BY k ORDER BY m DESC LIMIT 3)
SETTINGS log_comment = '06373/max, Int64 minimum among NULL groups', transform_null_in = 1;

SELECT 'min, UInt64 maximum among NULL groups',
    arraySort(groupArray(tuple(m))) = (SELECT arraySort(groupArray(tuple(m))) FROM (SELECT k, min(v) AS m FROM v_max_uint64 GROUP BY k ORDER BY m ASC, k LIMIT 3 SETTINGS query_plan_aggregation_bucket_top_k = 0, enable_adaptive_aggregator = 0, max_threads = 1)),
    countIf((k, m) NOT IN (SELECT k, min(v) AS m FROM v_max_uint64 GROUP BY k SETTINGS query_plan_aggregation_bucket_top_k = 0, max_threads = 1)) = 0
FROM (SELECT k, min(v) AS m FROM v_max_uint64 GROUP BY k ORDER BY m ASC LIMIT 3)
SETTINGS log_comment = '06373/min, UInt64 maximum among NULL groups', transform_null_in = 1;

SELECT 'classic, max, UInt64 0 among NULL groups',
    arraySort(groupArray(tuple(m))) = (SELECT arraySort(groupArray(tuple(m))) FROM (SELECT k, max(v) AS m FROM v_zero_uint64 GROUP BY k ORDER BY m DESC, k LIMIT 3 SETTINGS query_plan_aggregation_bucket_top_k = 0, enable_adaptive_aggregator = 0, max_threads = 1)),
    countIf((k, m) NOT IN (SELECT k, max(v) AS m FROM v_zero_uint64 GROUP BY k SETTINGS query_plan_aggregation_bucket_top_k = 0, max_threads = 1)) = 0
FROM (SELECT k, max(v) AS m FROM v_zero_uint64 GROUP BY k ORDER BY m DESC LIMIT 3)
SETTINGS log_comment = '06373/classic, max, UInt64 0 among NULL groups', transform_null_in = 1, enable_adaptive_aggregator = 0;

SELECT 'classic, max, Int64 minimum among NULL groups',
    arraySort(groupArray(tuple(m))) = (SELECT arraySort(groupArray(tuple(m))) FROM (SELECT k, max(v) AS m FROM v_min_int64 GROUP BY k ORDER BY m DESC, k LIMIT 3 SETTINGS query_plan_aggregation_bucket_top_k = 0, enable_adaptive_aggregator = 0, max_threads = 1)),
    countIf((k, m) NOT IN (SELECT k, max(v) AS m FROM v_min_int64 GROUP BY k SETTINGS query_plan_aggregation_bucket_top_k = 0, max_threads = 1)) = 0
FROM (SELECT k, max(v) AS m FROM v_min_int64 GROUP BY k ORDER BY m DESC LIMIT 3)
SETTINGS log_comment = '06373/classic, max, Int64 minimum among NULL groups', transform_null_in = 1, enable_adaptive_aggregator = 0;

SELECT 'classic, min, UInt64 maximum among NULL groups',
    arraySort(groupArray(tuple(m))) = (SELECT arraySort(groupArray(tuple(m))) FROM (SELECT k, min(v) AS m FROM v_max_uint64 GROUP BY k ORDER BY m ASC, k LIMIT 3 SETTINGS query_plan_aggregation_bucket_top_k = 0, enable_adaptive_aggregator = 0, max_threads = 1)),
    countIf((k, m) NOT IN (SELECT k, min(v) AS m FROM v_max_uint64 GROUP BY k SETTINGS query_plan_aggregation_bucket_top_k = 0, max_threads = 1)) = 0
FROM (SELECT k, min(v) AS m FROM v_max_uint64 GROUP BY k ORDER BY m ASC LIMIT 3)
SETTINGS log_comment = '06373/classic, min, UInt64 maximum among NULL groups', transform_null_in = 1, enable_adaptive_aggregator = 0;

SELECT 'NULL key with a NULL result',
    arraySort(groupArray(tuple(m))) = (SELECT arraySort(groupArray(tuple(m))) FROM (SELECT k, max(v) AS m FROM v_null_key GROUP BY k ORDER BY m DESC, k LIMIT 3 SETTINGS query_plan_aggregation_bucket_top_k = 0, enable_adaptive_aggregator = 0, max_threads = 1)),
    countIf((k, m) NOT IN (SELECT k, max(v) AS m FROM v_null_key GROUP BY k SETTINGS query_plan_aggregation_bucket_top_k = 0, max_threads = 1)) = 0
FROM (SELECT k, max(v) AS m FROM v_null_key GROUP BY k ORDER BY m DESC LIMIT 3)
SETTINGS log_comment = '06373/NULL key with a NULL result', transform_null_in = 1;

SELECT 'NULL key with a NULL result, NULL fill',
    arraySort(groupArray(tuple(m))) = (SELECT arraySort(groupArray(tuple(m))) FROM (SELECT k, max(v) AS m FROM v_null_key GROUP BY k ORDER BY m DESC, k LIMIT 30 SETTINGS query_plan_aggregation_bucket_top_k = 0, enable_adaptive_aggregator = 0, max_threads = 1)),
    countIf((k, m) NOT IN (SELECT k, max(v) AS m FROM v_null_key GROUP BY k SETTINGS query_plan_aggregation_bucket_top_k = 0, max_threads = 1)) = 0
FROM (SELECT k, max(v) AS m FROM v_null_key GROUP BY k ORDER BY m DESC LIMIT 30)
SETTINGS log_comment = '06373/NULL key with a NULL result, NULL fill', transform_null_in = 1;

SELECT 'classic, NULL key with a NULL result',
    arraySort(groupArray(tuple(m))) = (SELECT arraySort(groupArray(tuple(m))) FROM (SELECT k, max(v) AS m FROM v_null_key GROUP BY k ORDER BY m DESC, k LIMIT 3 SETTINGS query_plan_aggregation_bucket_top_k = 0, enable_adaptive_aggregator = 0, max_threads = 1)),
    countIf((k, m) NOT IN (SELECT k, max(v) AS m FROM v_null_key GROUP BY k SETTINGS query_plan_aggregation_bucket_top_k = 0, max_threads = 1)) = 0
FROM (SELECT k, max(v) AS m FROM v_null_key GROUP BY k ORDER BY m DESC LIMIT 3)
SETTINGS log_comment = '06373/classic, NULL key with a NULL result', transform_null_in = 1, enable_adaptive_aggregator = 0;

SELECT 'LowCardinality(Nullable) argument',
    arraySort(groupArray(tuple(m))) = (SELECT arraySort(groupArray(tuple(m))) FROM (SELECT k, max(v) AS m FROM v_lc GROUP BY k ORDER BY m DESC, k LIMIT 10 SETTINGS query_plan_aggregation_bucket_top_k = 0, enable_adaptive_aggregator = 0, max_threads = 1)),
    countIf((k, m) NOT IN (SELECT k, max(v) AS m FROM v_lc GROUP BY k SETTINGS query_plan_aggregation_bucket_top_k = 0, max_threads = 1)) = 0
FROM (SELECT k, max(v) AS m FROM v_lc GROUP BY k ORDER BY m DESC LIMIT 10)
SETTINGS log_comment = '06373/LowCardinality(Nullable) argument', transform_null_in = 1;

SELECT 'classic, table-held',
    arraySort(groupArray(tuple(m))) = (SELECT arraySort(groupArray(tuple(m))) FROM (SELECT k, max(v) AS m FROM v_head GROUP BY k ORDER BY m DESC, k LIMIT 10 SETTINGS query_plan_aggregation_bucket_top_k = 0, enable_adaptive_aggregator = 0, max_threads = 1)),
    countIf((k, m) NOT IN (SELECT k, max(v) AS m FROM v_head GROUP BY k SETTINGS query_plan_aggregation_bucket_top_k = 0, max_threads = 1)) = 0
FROM (SELECT k, max(v) AS m FROM v_head GROUP BY k ORDER BY m DESC LIMIT 10)
SETTINGS log_comment = '06373/classic, table-held', transform_null_in = 1, enable_adaptive_aggregator = 0;

SELECT 'classic, limit above the bucket groups',
    arraySort(groupArray(tuple(m))) = (SELECT arraySort(groupArray(tuple(m))) FROM (SELECT k, max(v) AS m FROM v_head GROUP BY k ORDER BY m DESC, k LIMIT 1000 SETTINGS query_plan_aggregation_bucket_top_k = 0, enable_adaptive_aggregator = 0, max_threads = 1)),
    countIf((k, m) NOT IN (SELECT k, max(v) AS m FROM v_head GROUP BY k SETTINGS query_plan_aggregation_bucket_top_k = 0, max_threads = 1)) = 0
FROM (SELECT k, max(v) AS m FROM v_head GROUP BY k ORDER BY m DESC LIMIT 1000)
SETTINGS log_comment = '06373/classic, limit above the bucket groups', transform_null_in = 1, enable_adaptive_aggregator = 0;

SELECT 'all NULL',
    arraySort(groupArray(tuple(m))) = (SELECT arraySort(groupArray(tuple(m))) FROM (SELECT k, max(v) AS m FROM v_all_null GROUP BY k ORDER BY m DESC, k LIMIT 10 SETTINGS query_plan_aggregation_bucket_top_k = 0, enable_adaptive_aggregator = 0, max_threads = 1)),
    countIf((k, m) NOT IN (SELECT k, max(v) AS m FROM v_all_null GROUP BY k SETTINGS query_plan_aggregation_bucket_top_k = 0, max_threads = 1)) = 0
FROM (SELECT k, max(v) AS m FROM v_all_null GROUP BY k ORDER BY m DESC LIMIT 10)
SETTINGS log_comment = '06373/all NULL', transform_null_in = 1;

SELECT 'repeated rows, staged',
    arraySort(groupArray(tuple(m))) = (SELECT arraySort(groupArray(tuple(m))) FROM (SELECT k, max(v) AS m FROM v_repeated GROUP BY k ORDER BY m DESC, k LIMIT 10 SETTINGS query_plan_aggregation_bucket_top_k = 0, enable_adaptive_aggregator = 0, max_threads = 1)),
    countIf((k, m) NOT IN (SELECT k, max(v) AS m FROM v_repeated GROUP BY k SETTINGS query_plan_aggregation_bucket_top_k = 0, max_threads = 1)) = 0
FROM (SELECT k, max(v) AS m FROM v_repeated GROUP BY k ORDER BY m DESC LIMIT 10)
SETTINGS log_comment = '06373/repeated rows, staged', transform_null_in = 1, max_threads = 1, max_block_size = 1024, adaptive_aggregator_freeze_threshold = 512, adaptive_aggregator_disable_thaw = 1;

SELECT 'sparse argument',
    arraySort(groupArray(tuple(m))) = (SELECT arraySort(groupArray(tuple(m))) FROM (SELECT k, max(v) AS m FROM v_sparse GROUP BY k ORDER BY m DESC, k LIMIT 10 SETTINGS query_plan_aggregation_bucket_top_k = 0, enable_adaptive_aggregator = 0, max_threads = 1)),
    countIf((k, m) NOT IN (SELECT k, max(v) AS m FROM v_sparse GROUP BY k SETTINGS query_plan_aggregation_bucket_top_k = 0, max_threads = 1)) = 0
FROM (SELECT k, max(v) AS m FROM v_sparse GROUP BY k ORDER BY m DESC LIMIT 10)
SETTINGS log_comment = '06373/sparse argument', transform_null_in = 1;

SELECT 'NULLS FIRST',
    arraySort(groupArray(tuple(m))) = (SELECT arraySort(groupArray(tuple(m))) FROM (SELECT k, max(v) AS m FROM v_head GROUP BY k ORDER BY m DESC NULLS FIRST, k LIMIT 10 SETTINGS query_plan_aggregation_bucket_top_k = 0, enable_adaptive_aggregator = 0, max_threads = 1)),
    countIf((k, m) NOT IN (SELECT k, max(v) AS m FROM v_head GROUP BY k SETTINGS query_plan_aggregation_bucket_top_k = 0, max_threads = 1)) = 0
FROM (SELECT k, max(v) AS m FROM v_head GROUP BY k ORDER BY m DESC NULLS FIRST LIMIT 10)
SETTINGS log_comment = '06373/NULLS FIRST', transform_null_in = 1;

SELECT 'EXPLAIN max DESC', arrayStringConcat(groupArray(extract(explain, 'Bucket top-K.*')), '; ') FROM (EXPLAIN actions = 1 SELECT k, max(v) AS m FROM v_head GROUP BY k ORDER BY m DESC LIMIT 10) WHERE explain LIKE '%Bucket top-K%';
SELECT 'EXPLAIN min ASC', arrayStringConcat(groupArray(extract(explain, 'Bucket top-K.*')), '; ') FROM (EXPLAIN actions = 1 SELECT k, min(v) AS m FROM v_staged GROUP BY k ORDER BY m ASC LIMIT 10) WHERE explain LIKE '%Bucket top-K%';
SELECT 'EXPLAIN NULLS LAST', arrayStringConcat(groupArray(extract(explain, 'Bucket top-K.*')), '; ') FROM (EXPLAIN actions = 1 SELECT k, max(v) AS m FROM v_head GROUP BY k ORDER BY m DESC NULLS LAST LIMIT 10) WHERE explain LIKE '%Bucket top-K%';
SELECT 'EXPLAIN LowCardinality(Nullable)', arrayStringConcat(groupArray(extract(explain, 'Bucket top-K.*')), '; ') FROM (EXPLAIN actions = 1 SELECT k, max(v) AS m FROM v_lc GROUP BY k ORDER BY m DESC LIMIT 10) WHERE explain LIKE '%Bucket top-K%';
SELECT 'EXPLAIN Nullable(DateTime64)', arrayStringConcat(groupArray(extract(explain, 'Bucket top-K.*')), '; ') FROM (EXPLAIN actions = 1 SELECT k, max(toNullable(toDateTime64(number, 3, 'UTC'))) AS m FROM (SELECT toUInt64(number % 1000) AS k, number FROM numbers(10)) GROUP BY k ORDER BY m DESC LIMIT 10) WHERE explain LIKE '%Bucket top-K%';
SELECT 'EXPLAIN Nullable(Int64)', arrayStringConcat(groupArray(extract(explain, 'Bucket top-K.*')), '; ') FROM (EXPLAIN actions = 1 SELECT k, max(v) AS m FROM v_min_int64 GROUP BY k ORDER BY m DESC LIMIT 3) WHERE explain LIKE '%Bucket top-K%';
SELECT 'EXPLAIN Nullable(UInt64) min', arrayStringConcat(groupArray(extract(explain, 'Bucket top-K.*')), '; ') FROM (EXPLAIN actions = 1 SELECT k, min(v) AS m FROM v_max_uint64 GROUP BY k ORDER BY m ASC LIMIT 3) WHERE explain LIKE '%Bucket top-K%';
SELECT 'EXPLAIN NULLS FIRST', arrayStringConcat(groupArray(extract(explain, 'Bucket top-K.*')), '; ') FROM (EXPLAIN actions = 1 SELECT k, max(v) AS m FROM v_head GROUP BY k ORDER BY m DESC NULLS FIRST LIMIT 10) WHERE explain LIKE '%Bucket top-K%';
SELECT 'EXPLAIN min ASC NULLS FIRST', arrayStringConcat(groupArray(extract(explain, 'Bucket top-K.*')), '; ') FROM (EXPLAIN actions = 1 SELECT k, min(v) AS m FROM v_staged GROUP BY k ORDER BY m ASC NULLS FIRST LIMIT 10) WHERE explain LIKE '%Bucket top-K%';
SELECT 'EXPLAIN maxIf', arrayStringConcat(groupArray(extract(explain, 'Bucket top-K.*')), '; ') FROM (EXPLAIN actions = 1 SELECT k, maxIf(v, k > 5) AS m FROM v_head GROUP BY k ORDER BY m DESC LIMIT 10) WHERE explain LIKE '%Bucket top-K%';
SELECT 'EXPLAIN Nullable(Float64)', arrayStringConcat(groupArray(extract(explain, 'Bucket top-K.*')), '; ') FROM (EXPLAIN actions = 1 SELECT k, max(toNullable(toFloat64(number))) AS m FROM (SELECT toUInt64(number % 1000) AS k, number FROM numbers(10)) GROUP BY k ORDER BY m DESC LIMIT 10) WHERE explain LIKE '%Bucket top-K%';
SELECT 'EXPLAIN aggregate_functions_null_for_empty', arrayStringConcat(groupArray(extract(explain, 'Bucket top-K.*')), '; ') FROM (EXPLAIN actions = 1 SELECT k, max(number) AS m FROM (SELECT toUInt64(number % 1000) AS k, number FROM numbers(10)) GROUP BY k ORDER BY m DESC LIMIT 10 SETTINGS aggregate_functions_null_for_empty = 1) WHERE explain LIKE '%Bucket top-K%';

SYSTEM FLUSH LOGS query_log;

-- Per cell: units skipped, records skipped, buckets converted by the bucket top-K selection, and rows combined into
-- staged records.
SELECT substring(log_comment, 7) AS label,
    ProfileEvents['AdaptiveAggregationPrunedUnits'] > 0,
    ProfileEvents['AdaptiveAggregationPrunedRecords'] > 0,
    ProfileEvents['AggregationBucketTopKConversions'] > 0,
    ProfileEvents['AdaptiveAggregationCombinedRows'] > 0
FROM system.query_log
WHERE event_date >= yesterday() AND current_database = currentDatabase() AND type = 'QueryFinish'
    AND startsWith(log_comment, '06373/')
ORDER BY event_time_microseconds;

DROP VIEW v_sparse;
DROP VIEW v_repeated;
DROP VIEW v_all_null;
DROP VIEW v_null_key;
DROP VIEW v_max_uint64;
DROP VIEW v_min_int64;
DROP VIEW v_zero_uint64;
DROP VIEW v_units;
DROP VIEW v_few;
DROP VIEW v_negative;
DROP VIEW v_staged;
DROP VIEW v_lc;
DROP VIEW v_head;
DROP TABLE t_sparse_nullable;
