-- Tags: no-fasttest
-- no-fasttest: COLLATE needs ICU, which the Fast test build does not have
-- The bucket-local Top-K by the result of a rank aggregate that is not a count (`result_bucket_top_k`) keeps only each
-- two-level bucket's best groups by the sort's own comparison. It must return what the plain conversion and sort return.
-- The EXPLAIN block checks that n is the limit plus the offset. The last block checks that the selection ran
-- (`AggregationBucketTopKConversions`) for every case of the first half but four: `small buckets`, whose buckets hold
-- fewer groups than the limit (its twin with `LIMIT 1` selects), `adaptive off`, where the threshold merge serves `max`
-- of an integer first, and `many groups limit 1000` and `many groups classic limit 100`, whose buckets hold fewer than
-- 64 groups per selected row above a limit of 50 (`many groups classic limit 51` selects). A query without the
-- optimization is the negative control. A `max` descending or `min` ascending of an integer is selected by its value
-- instead (`bucket_top_k`, 05978), so the cases `max v desc`, `min v asc`, `two keys`, `nullable key`,
-- `nullable key null first`, `low cardinality key`, `other aggregates` and `adaptive off` take that selection, and
-- the `... by result` cases rank the same groups by `toFloat64(v)` to keep the selection by result covered.

DROP TABLE IF EXISTS t_bucket_top_k_result;
CREATE TABLE t_bucket_top_k_result (k UInt64, v Int64, f Float64, s String, u String, n Nullable(Int64), d Decimal(18, 4))
ENGINE = Memory;

-- `v` and `u` are unique per row, so `max(v)`, `min(v)` and `argMax(u, v)` rank the groups without ties.
-- `f` is a multiple of 0.25, so its sums and averages do not depend on the order of the merge.
INSERT INTO t_bucket_top_k_result
SELECT
    number % 40000 AS k,
    toInt64((number * 2654435761) % 1000003) - 500000 AS v,
    if(number % 99991 = 0, nan, ((number * 37) % 10007) / 4.) AS f,
    toString((number * 7919) % 100003) AS s,
    toString(number) AS u,
    if(number % 7 = 0 OR k < 3, NULL, v) AS n,
    toDecimal64(v, 4) / 3 AS d
FROM numbers(200000);

SET max_threads = 4, max_block_size = 4096, group_by_two_level_threshold = 1, group_by_two_level_threshold_bytes = 1;
SET query_plan_enable_optimizations = 1, query_plan_push_down_limit = 1, automatic_parallel_replicas_mode = 0, exact_rows_before_limit = 0;
-- A spilled aggregation merges through `mergeBlocks`, which has no selection.
SET max_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0;
-- Without spilling, one scan stream disables the two-level aggregation, so memory pressure must not lower `max_threads`.
SET max_threads_min_free_memory_per_thread = 0;
-- CI may disable the adaptive aggregator or keep its tables from freezing, and then the selection counted in the last block
-- does not run. The cases that need other values set them.
SET enable_adaptive_aggregator = 1, adaptive_aggregator_freeze_threshold = 16384, adaptive_aggregator_freeze_threshold_bytes = 4194304;
-- CI may disable the optimization itself, which the EXPLAIN block below reads before the test sets it.
SET query_plan_aggregation_bucket_top_k = 1;

SELECT 'explain';
SELECT count() FROM (EXPLAIN actions = 1 SELECT k, sum(v) AS r FROM t_bucket_top_k_result GROUP BY k ORDER BY r DESC LIMIT 10) WHERE explain LIKE '%Bucket top-K by result: 10 descending%';
SELECT count() FROM (EXPLAIN actions = 1 SELECT k, avg(f) AS r FROM t_bucket_top_k_result GROUP BY k ORDER BY r ASC LIMIT 5) WHERE explain LIKE '%Bucket top-K by result: 5 ascending%';
-- A collation is not part of the selection's comparison, and a count takes the count selection.
SELECT count() FROM (EXPLAIN actions = 1 SELECT k, min(s) AS r FROM t_bucket_top_k_result GROUP BY k ORDER BY r COLLATE 'en' LIMIT 10) WHERE explain LIKE '%Bucket top-K by result%';
SELECT count() FROM (EXPLAIN actions = 1 SELECT k, count() AS r FROM t_bucket_top_k_result GROUP BY k ORDER BY r DESC LIMIT 10) WHERE explain LIKE '%Bucket top-K by result%';
SELECT count() FROM (EXPLAIN actions = 1 SELECT k, sum(v) AS r FROM t_bucket_top_k_result GROUP BY k ORDER BY r DESC LIMIT 10 SETTINGS query_plan_aggregation_bucket_top_k = 0) WHERE explain LIKE '%Bucket top-K by result%';
SELECT count() FROM (EXPLAIN actions = 1 SELECT k, sum(v) AS r FROM t_bucket_top_k_result GROUP BY k ORDER BY r DESC LIMIT 50) WHERE explain LIKE '%Bucket top-K by result: 50 descending%';
SELECT count() FROM (EXPLAIN actions = 1 SELECT k, sum(v) AS r FROM t_bucket_top_k_result GROUP BY k ORDER BY r DESC LIMIT 1000) WHERE explain LIKE '%Bucket top-K by result: 1000 descending%';
SELECT count() FROM (EXPLAIN actions = 1 SELECT k, sum(v) AS r FROM t_bucket_top_k_result GROUP BY k ORDER BY r DESC LIMIT 46 OFFSET 5) WHERE explain LIKE '%Bucket top-K by result: 51 descending%';
SELECT count() FROM (EXPLAIN actions = 1 SELECT n % 10000 AS g, max(toFloat64(v)) AS r FROM t_bucket_top_k_result GROUP BY g ORDER BY r DESC LIMIT 10) WHERE explain LIKE '%Bucket top-K by result: 10 descending%';

-- Tables that never freeze stay single-level and merge without the selection, and whether a table reaches the default
-- threshold depends on the blocks its thread scans, so every adaptive table freezes at its first row.
SET adaptive_aggregator_freeze_threshold = 0;

-- Every query runs with the optimization and without it; the two halves of the reference are equal.
SELECT 'on';
SET query_plan_aggregation_bucket_top_k = 1;
SELECT 'many groups limit 10', cityHash64(groupArray(r)) FROM (SELECT number % 400000 AS g, sum(toInt64(intHash64(number) % 1000003) - 500000) AS r FROM numbers_mt(2000000) GROUP BY g ORDER BY r DESC LIMIT 10) SETTINGS log_comment = '05909_aggregation_bucket_top_k_by_result_on_many_groups_limit_10';
SELECT 'many groups limit 50', cityHash64(groupArray(r)) FROM (SELECT number % 400000 AS g, sum(toInt64(intHash64(number) % 1000003) - 500000) AS r FROM numbers_mt(2000000) GROUP BY g ORDER BY r DESC LIMIT 50) SETTINGS log_comment = '05909_aggregation_bucket_top_k_by_result_on_many_groups_limit_50';
SELECT 'many groups limit 1000', cityHash64(groupArray(r)) FROM (SELECT number % 400000 AS g, sum(toInt64(intHash64(number) % 1000003) - 500000) AS r FROM numbers_mt(2000000) GROUP BY g ORDER BY r DESC LIMIT 1000) SETTINGS log_comment = '05909_aggregation_bucket_top_k_by_result_on_many_groups_limit_1000';
SELECT 'many groups max asc limit 50', cityHash64(groupArray(r)) FROM (SELECT number % 400000 AS g, max(intHash64(number) % 1000003) AS r FROM numbers_mt(2000000) GROUP BY g ORDER BY r ASC LIMIT 50) SETTINGS log_comment = '05909_aggregation_bucket_top_k_by_result_on_many_groups_max_asc_limit_50';
SELECT 'many groups classic limit 50', cityHash64(groupArray(r)) FROM (SELECT number % 400000 AS g, sum(toInt64(intHash64(number) % 1000003) - 500000) AS r FROM numbers_mt(2000000) GROUP BY g ORDER BY r DESC LIMIT 50) SETTINGS enable_adaptive_aggregator = 0, log_comment = '05909_aggregation_bucket_top_k_by_result_on_many_groups_classic_limit_50';
SELECT 'many groups classic limit 51', cityHash64(groupArray(r)) FROM (SELECT number % 1000000 AS g, sum(toInt64(intHash64(number) % 1000003) - 500000) AS r FROM numbers_mt(2000000) GROUP BY g ORDER BY r DESC LIMIT 51) SETTINGS enable_adaptive_aggregator = 0, log_comment = '05909_aggregation_bucket_top_k_by_result_on_many_groups_classic_limit_51';
SELECT 'many groups classic limit 100', cityHash64(groupArray(r)) FROM (SELECT number % 1000000 AS g, sum(toInt64(intHash64(number) % 1000003) - 500000) AS r FROM numbers_mt(2000000) GROUP BY g ORDER BY r DESC LIMIT 100) SETTINGS enable_adaptive_aggregator = 0, log_comment = '05909_aggregation_bucket_top_k_by_result_on_many_groups_classic_limit_100';
SELECT 'max v desc', groupArray((k, r)) FROM (SELECT k, max(v) AS r FROM t_bucket_top_k_result GROUP BY k ORDER BY r DESC LIMIT 10) SETTINGS log_comment = '05909_aggregation_bucket_top_k_by_result_on_max_v_desc';
SELECT 'min v asc', groupArray((k, r)) FROM (SELECT k, min(v) AS r FROM t_bucket_top_k_result GROUP BY k ORDER BY r ASC LIMIT 10) SETTINGS log_comment = '05909_aggregation_bucket_top_k_by_result_on_min_v_asc';
SELECT 'argMax desc', groupArray((k, r)) FROM (SELECT k, argMax(u, v) AS r FROM t_bucket_top_k_result GROUP BY k ORDER BY r DESC LIMIT 10) SETTINGS log_comment = '05909_aggregation_bucket_top_k_by_result_on_argMax_desc';
SELECT 'sum desc', groupArray(r) FROM (SELECT k, sum(v) AS r FROM t_bucket_top_k_result GROUP BY k ORDER BY r DESC LIMIT 10) SETTINGS log_comment = '05909_aggregation_bucket_top_k_by_result_on_sum_desc';
SELECT 'sum asc offset', groupArray(r) FROM (SELECT k, sum(v) AS r FROM t_bucket_top_k_result GROUP BY k ORDER BY r ASC LIMIT 10 OFFSET 5) SETTINGS log_comment = '05909_aggregation_bucket_top_k_by_result_on_sum_asc_offset';
SELECT 'avg desc', groupArray(r) FROM (SELECT k, avg(f) AS r FROM t_bucket_top_k_result GROUP BY k ORDER BY r DESC LIMIT 10) SETTINGS log_comment = '05909_aggregation_bucket_top_k_by_result_on_avg_desc';
SELECT 'avg desc nulls first', groupArray(r) FROM (SELECT k, avg(f) AS r FROM t_bucket_top_k_result GROUP BY k ORDER BY r DESC NULLS FIRST LIMIT 10) SETTINGS log_comment = '05909_aggregation_bucket_top_k_by_result_on_avg_desc_nulls_first';
SELECT 'max f asc', groupArray(r) FROM (SELECT k, max(f) AS r FROM t_bucket_top_k_result GROUP BY k ORDER BY r ASC LIMIT 10) SETTINGS log_comment = '05909_aggregation_bucket_top_k_by_result_on_max_f_asc';
SELECT 'uniq desc', groupArray(r) FROM (SELECT intDiv(k, 2) AS g, uniq(s) AS r FROM t_bucket_top_k_result GROUP BY g ORDER BY r DESC LIMIT 10) SETTINGS log_comment = '05909_aggregation_bucket_top_k_by_result_on_uniq_desc';
SELECT 'min s asc', groupArray(r) FROM (SELECT k, min(s) AS r FROM t_bucket_top_k_result GROUP BY k ORDER BY r ASC LIMIT 10) SETTINGS log_comment = '05909_aggregation_bucket_top_k_by_result_on_min_s_asc';
SELECT 'sum nullable desc', groupArray(r) FROM (SELECT k, sum(n) AS r FROM t_bucket_top_k_result GROUP BY k ORDER BY r DESC LIMIT 10) SETTINGS log_comment = '05909_aggregation_bucket_top_k_by_result_on_sum_nullable_desc';
SELECT 'sum nullable desc nulls first', groupArray(r) FROM (SELECT k, sum(n) AS r FROM t_bucket_top_k_result GROUP BY k ORDER BY r DESC NULLS FIRST LIMIT 10) SETTINGS log_comment = '05909_aggregation_bucket_top_k_by_result_on_sum_nullable_desc_nulls_first';
SELECT 'sum decimal desc', groupArray(r) FROM (SELECT k, sum(d) AS r FROM t_bucket_top_k_result GROUP BY k ORDER BY r DESC LIMIT 10) SETTINGS log_comment = '05909_aggregation_bucket_top_k_by_result_on_sum_decimal_desc';
SELECT 'quantileExact desc', groupArray(r) FROM (SELECT k, quantileExact(v) AS r FROM t_bucket_top_k_result GROUP BY k ORDER BY r DESC LIMIT 10) SETTINGS log_comment = '05909_aggregation_bucket_top_k_by_result_on_quantileExact_desc';
SELECT 'quantileTDigest desc', groupArray(r) FROM (SELECT k, quantileTDigest(f) AS r FROM t_bucket_top_k_result GROUP BY k ORDER BY r DESC LIMIT 10) SETTINGS log_comment = '05909_aggregation_bucket_top_k_by_result_on_quantileTDigest_desc';
SELECT 'jit', groupArray(r) FROM (SELECT k, sum(v) AS r, max(v) AS m FROM t_bucket_top_k_result GROUP BY k ORDER BY r DESC LIMIT 10) SETTINGS compile_aggregate_expressions = 1, min_count_to_compile_aggregate_expression = 0, log_comment = '05909_aggregation_bucket_top_k_by_result_on_jit';
SELECT 'string key', groupArray(r) FROM (SELECT s, sum(v) AS r FROM t_bucket_top_k_result GROUP BY s ORDER BY r DESC LIMIT 10) SETTINGS log_comment = '05909_aggregation_bucket_top_k_by_result_on_string_key';
SELECT 'two keys', groupArray((g, r)) FROM (SELECT k % 1000 AS g, s, max(v) AS r FROM t_bucket_top_k_result GROUP BY g, s ORDER BY r DESC LIMIT 10) SETTINGS log_comment = '05909_aggregation_bucket_top_k_by_result_on_two_keys';
SELECT 'nullable key', groupArray((g, r)) FROM (SELECT n % 10000 AS g, max(v) AS r FROM t_bucket_top_k_result GROUP BY g ORDER BY r DESC LIMIT 10) SETTINGS log_comment = '05909_aggregation_bucket_top_k_by_result_on_nullable_key';
SELECT 'nullable key null first', groupArray((g, r)) FROM (SELECT n % 10000 AS g, min(v) AS r FROM t_bucket_top_k_result GROUP BY g ORDER BY r ASC LIMIT 3) SETTINGS log_comment = '05909_aggregation_bucket_top_k_by_result_on_nullable_key_null_first';
SELECT 'low cardinality key', groupArray((g, r)) FROM (SELECT toLowCardinality(toString(k % 5000)) AS g, max(v) AS r FROM t_bucket_top_k_result GROUP BY g ORDER BY r DESC LIMIT 10) SETTINGS log_comment = '05909_aggregation_bucket_top_k_by_result_on_low_cardinality_key';
SELECT 'other aggregates', groupArray((k, r, c, a)) FROM (SELECT k, max(v) AS r, count() AS c, any(s) = any(s) AS a FROM t_bucket_top_k_result GROUP BY k ORDER BY r DESC LIMIT 10) SETTINGS log_comment = '05909_aggregation_bucket_top_k_by_result_on_other_aggregates';
SELECT 'two keys by result', groupArray((g, r)) FROM (SELECT k % 1000 AS g, s, max(toFloat64(v)) AS r FROM t_bucket_top_k_result GROUP BY g, s ORDER BY r DESC LIMIT 10) SETTINGS log_comment = '05909_aggregation_bucket_top_k_by_result_on_two_keys_by_result';
SELECT 'nullable key by result', groupArray((g, r)) FROM (SELECT n % 10000 AS g, max(toFloat64(v)) AS r FROM t_bucket_top_k_result GROUP BY g ORDER BY r DESC LIMIT 10) SETTINGS log_comment = '05909_aggregation_bucket_top_k_by_result_on_nullable_key_by_result';
SELECT 'nullable key null first by result', groupArray((g, r)) FROM (SELECT n % 10000 AS g, min(toFloat64(v)) AS r FROM t_bucket_top_k_result GROUP BY g ORDER BY r ASC LIMIT 3) SETTINGS log_comment = '05909_aggregation_bucket_top_k_by_result_on_nullable_key_null_first_by_result';
SELECT 'low cardinality key by result', groupArray((g, r)) FROM (SELECT toLowCardinality(toString(k % 5000)) AS g, max(toFloat64(v)) AS r FROM t_bucket_top_k_result GROUP BY g ORDER BY r DESC LIMIT 10) SETTINGS log_comment = '05909_aggregation_bucket_top_k_by_result_on_low_cardinality_key_by_result';
SELECT 'other aggregates by result', groupArray((k, r, c, a)) FROM (SELECT k, max(toFloat64(v)) AS r, count() AS c, any(s) = any(s) AS a FROM t_bucket_top_k_result GROUP BY k ORDER BY r DESC LIMIT 10) SETTINGS log_comment = '05909_aggregation_bucket_top_k_by_result_on_other_aggregates_by_result';
SELECT 'adaptive off', groupArray((k, r)) FROM (SELECT k, max(v) AS r FROM t_bucket_top_k_result GROUP BY k ORDER BY r DESC LIMIT 10) SETTINGS enable_adaptive_aggregator = 0, log_comment = '05909_aggregation_bucket_top_k_by_result_on_adaptive_off';
SELECT 'adaptive off sum', groupArray(r) FROM (SELECT k, sum(v) AS r FROM t_bucket_top_k_result GROUP BY k ORDER BY r DESC LIMIT 10) SETTINGS enable_adaptive_aggregator = 0, log_comment = '05909_aggregation_bucket_top_k_by_result_on_adaptive_off_sum';
SELECT 'small buckets', cityHash64(groupArray(r)) FROM (SELECT k % toUInt64(1600) AS g, sum(v) AS r FROM t_bucket_top_k_result GROUP BY g ORDER BY r DESC LIMIT 50) SETTINGS log_comment = '05909_aggregation_bucket_top_k_by_result_on_small_buckets';
SELECT 'small buckets twin', cityHash64(groupArray(r)) FROM (SELECT k % toUInt64(1600) AS g, sum(v) AS r FROM t_bucket_top_k_result GROUP BY g ORDER BY r DESC LIMIT 1) SETTINGS log_comment = '05909_aggregation_bucket_top_k_by_result_on_small_buckets_twin';

SELECT 'off';
SET query_plan_aggregation_bucket_top_k = 0;
SELECT 'many groups limit 10', cityHash64(groupArray(r)) FROM (SELECT number % 400000 AS g, sum(toInt64(intHash64(number) % 1000003) - 500000) AS r FROM numbers_mt(2000000) GROUP BY g ORDER BY r DESC LIMIT 10);
SELECT 'many groups limit 50', cityHash64(groupArray(r)) FROM (SELECT number % 400000 AS g, sum(toInt64(intHash64(number) % 1000003) - 500000) AS r FROM numbers_mt(2000000) GROUP BY g ORDER BY r DESC LIMIT 50);
SELECT 'many groups limit 1000', cityHash64(groupArray(r)) FROM (SELECT number % 400000 AS g, sum(toInt64(intHash64(number) % 1000003) - 500000) AS r FROM numbers_mt(2000000) GROUP BY g ORDER BY r DESC LIMIT 1000);
SELECT 'many groups max asc limit 50', cityHash64(groupArray(r)) FROM (SELECT number % 400000 AS g, max(intHash64(number) % 1000003) AS r FROM numbers_mt(2000000) GROUP BY g ORDER BY r ASC LIMIT 50);
SELECT 'many groups classic limit 50', cityHash64(groupArray(r)) FROM (SELECT number % 400000 AS g, sum(toInt64(intHash64(number) % 1000003) - 500000) AS r FROM numbers_mt(2000000) GROUP BY g ORDER BY r DESC LIMIT 50) SETTINGS enable_adaptive_aggregator = 0;
SELECT 'many groups classic limit 51', cityHash64(groupArray(r)) FROM (SELECT number % 1000000 AS g, sum(toInt64(intHash64(number) % 1000003) - 500000) AS r FROM numbers_mt(2000000) GROUP BY g ORDER BY r DESC LIMIT 51) SETTINGS enable_adaptive_aggregator = 0;
SELECT 'many groups classic limit 100', cityHash64(groupArray(r)) FROM (SELECT number % 1000000 AS g, sum(toInt64(intHash64(number) % 1000003) - 500000) AS r FROM numbers_mt(2000000) GROUP BY g ORDER BY r DESC LIMIT 100) SETTINGS enable_adaptive_aggregator = 0;
SELECT 'max v desc', groupArray((k, r)) FROM (SELECT k, max(v) AS r FROM t_bucket_top_k_result GROUP BY k ORDER BY r DESC LIMIT 10);
SELECT 'min v asc', groupArray((k, r)) FROM (SELECT k, min(v) AS r FROM t_bucket_top_k_result GROUP BY k ORDER BY r ASC LIMIT 10);
SELECT 'argMax desc', groupArray((k, r)) FROM (SELECT k, argMax(u, v) AS r FROM t_bucket_top_k_result GROUP BY k ORDER BY r DESC LIMIT 10);
SELECT 'sum desc', groupArray(r) FROM (SELECT k, sum(v) AS r FROM t_bucket_top_k_result GROUP BY k ORDER BY r DESC LIMIT 10) SETTINGS log_comment = '05909_aggregation_bucket_top_k_by_result_off_sum_desc';
SELECT 'sum asc offset', groupArray(r) FROM (SELECT k, sum(v) AS r FROM t_bucket_top_k_result GROUP BY k ORDER BY r ASC LIMIT 10 OFFSET 5);
SELECT 'avg desc', groupArray(r) FROM (SELECT k, avg(f) AS r FROM t_bucket_top_k_result GROUP BY k ORDER BY r DESC LIMIT 10);
SELECT 'avg desc nulls first', groupArray(r) FROM (SELECT k, avg(f) AS r FROM t_bucket_top_k_result GROUP BY k ORDER BY r DESC NULLS FIRST LIMIT 10);
SELECT 'max f asc', groupArray(r) FROM (SELECT k, max(f) AS r FROM t_bucket_top_k_result GROUP BY k ORDER BY r ASC LIMIT 10);
SELECT 'uniq desc', groupArray(r) FROM (SELECT intDiv(k, 2) AS g, uniq(s) AS r FROM t_bucket_top_k_result GROUP BY g ORDER BY r DESC LIMIT 10);
SELECT 'min s asc', groupArray(r) FROM (SELECT k, min(s) AS r FROM t_bucket_top_k_result GROUP BY k ORDER BY r ASC LIMIT 10);
SELECT 'sum nullable desc', groupArray(r) FROM (SELECT k, sum(n) AS r FROM t_bucket_top_k_result GROUP BY k ORDER BY r DESC LIMIT 10);
SELECT 'sum nullable desc nulls first', groupArray(r) FROM (SELECT k, sum(n) AS r FROM t_bucket_top_k_result GROUP BY k ORDER BY r DESC NULLS FIRST LIMIT 10);
SELECT 'sum decimal desc', groupArray(r) FROM (SELECT k, sum(d) AS r FROM t_bucket_top_k_result GROUP BY k ORDER BY r DESC LIMIT 10);
SELECT 'quantileExact desc', groupArray(r) FROM (SELECT k, quantileExact(v) AS r FROM t_bucket_top_k_result GROUP BY k ORDER BY r DESC LIMIT 10);
SELECT 'quantileTDigest desc', groupArray(r) FROM (SELECT k, quantileTDigest(f) AS r FROM t_bucket_top_k_result GROUP BY k ORDER BY r DESC LIMIT 10);
SELECT 'jit', groupArray(r) FROM (SELECT k, sum(v) AS r, max(v) AS m FROM t_bucket_top_k_result GROUP BY k ORDER BY r DESC LIMIT 10) SETTINGS compile_aggregate_expressions = 1, min_count_to_compile_aggregate_expression = 0;
SELECT 'string key', groupArray(r) FROM (SELECT s, sum(v) AS r FROM t_bucket_top_k_result GROUP BY s ORDER BY r DESC LIMIT 10);
SELECT 'two keys', groupArray((g, r)) FROM (SELECT k % 1000 AS g, s, max(v) AS r FROM t_bucket_top_k_result GROUP BY g, s ORDER BY r DESC LIMIT 10);
SELECT 'nullable key', groupArray((g, r)) FROM (SELECT n % 10000 AS g, max(v) AS r FROM t_bucket_top_k_result GROUP BY g ORDER BY r DESC LIMIT 10);
SELECT 'nullable key null first', groupArray((g, r)) FROM (SELECT n % 10000 AS g, min(v) AS r FROM t_bucket_top_k_result GROUP BY g ORDER BY r ASC LIMIT 3);
SELECT 'low cardinality key', groupArray((g, r)) FROM (SELECT toLowCardinality(toString(k % 5000)) AS g, max(v) AS r FROM t_bucket_top_k_result GROUP BY g ORDER BY r DESC LIMIT 10);
SELECT 'other aggregates', groupArray((k, r, c, a)) FROM (SELECT k, max(v) AS r, count() AS c, any(s) = any(s) AS a FROM t_bucket_top_k_result GROUP BY k ORDER BY r DESC LIMIT 10);
SELECT 'two keys by result', groupArray((g, r)) FROM (SELECT k % 1000 AS g, s, max(toFloat64(v)) AS r FROM t_bucket_top_k_result GROUP BY g, s ORDER BY r DESC LIMIT 10);
SELECT 'nullable key by result', groupArray((g, r)) FROM (SELECT n % 10000 AS g, max(toFloat64(v)) AS r FROM t_bucket_top_k_result GROUP BY g ORDER BY r DESC LIMIT 10);
SELECT 'nullable key null first by result', groupArray((g, r)) FROM (SELECT n % 10000 AS g, min(toFloat64(v)) AS r FROM t_bucket_top_k_result GROUP BY g ORDER BY r ASC LIMIT 3);
SELECT 'low cardinality key by result', groupArray((g, r)) FROM (SELECT toLowCardinality(toString(k % 5000)) AS g, max(toFloat64(v)) AS r FROM t_bucket_top_k_result GROUP BY g ORDER BY r DESC LIMIT 10);
SELECT 'other aggregates by result', groupArray((k, r, c, a)) FROM (SELECT k, max(toFloat64(v)) AS r, count() AS c, any(s) = any(s) AS a FROM t_bucket_top_k_result GROUP BY k ORDER BY r DESC LIMIT 10);
SELECT 'adaptive off', groupArray((k, r)) FROM (SELECT k, max(v) AS r FROM t_bucket_top_k_result GROUP BY k ORDER BY r DESC LIMIT 10) SETTINGS enable_adaptive_aggregator = 0;
SELECT 'adaptive off sum', groupArray(r) FROM (SELECT k, sum(v) AS r FROM t_bucket_top_k_result GROUP BY k ORDER BY r DESC LIMIT 10) SETTINGS enable_adaptive_aggregator = 0;
SELECT 'small buckets', cityHash64(groupArray(r)) FROM (SELECT k % toUInt64(1600) AS g, sum(v) AS r FROM t_bucket_top_k_result GROUP BY g ORDER BY r DESC LIMIT 50);
SELECT 'small buckets twin', cityHash64(groupArray(r)) FROM (SELECT k % toUInt64(1600) AS g, sum(v) AS r FROM t_bucket_top_k_result GROUP BY g ORDER BY r DESC LIMIT 1);

SELECT 'events';
SYSTEM FLUSH LOGS query_log;
SELECT substring(log_comment, length('05909_aggregation_bucket_top_k_by_result_') + 1) AS name, ProfileEvents['AggregationBucketTopKConversions'] > 0
FROM system.query_log
WHERE event_date >= yesterday() AND current_database = currentDatabase() AND type = 'QueryFinish' AND is_initial_query
    AND startsWith(log_comment, '05909_aggregation_bucket_top_k_by_result_')
ORDER BY log_comment;

DROP TABLE t_bucket_top_k_result;
