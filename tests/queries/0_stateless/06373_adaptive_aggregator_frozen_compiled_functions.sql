-- The rows whose key is in a frozen table of the adaptive aggregator are added by the compiled aggregate functions,
-- which skip the other rows (they are staged and merged later). Each result must equal the interpreted one.

SET enable_adaptive_aggregator = 1;
-- The tables freeze in the first block: 50 hot keys hold 90% of the rows, every other row has a key of its own.
SET adaptive_aggregator_freeze_threshold = 64;
SET max_block_size = 4096;
-- A run that found the staged records repetitive would keep the next runs of the query off the adaptive aggregation.
SET collect_hash_table_stats_during_aggregation = 0;
SET max_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0;
-- The profile events of a query are checked at the end.
SET enable_parallel_replicas = 0;

DROP TABLE IF EXISTS src;
DROP TABLE IF EXISTS res;

CREATE TABLE src (k UInt64, x UInt64, y UInt64, nx Nullable(UInt64), nk Nullable(UInt64), s UInt64)
ENGINE = MergeTree ORDER BY tuple()
SETTINGS ratio_of_defaults_for_sparse_serialization = 0.5;

INSERT INTO src
SELECT
    if(number % 10 = 0, 1000 + number, intHash32(number) % 50) AS k,
    number,
    number * 3,
    if(number % 7 = 0, NULL, number),
    if(k < 50 AND number % 11 = 0, NULL, k),
    if(number % 50 = 0, number, 0)
FROM numbers(100000);

SELECT '-- s is sparse';
SELECT serialization_kind FROM system.parts_columns
WHERE database = currentDatabase() AND table = 'src' AND column = 's' AND active;

CREATE TABLE res (name String, threads UInt8, compiled UInt8, h UInt64) ENGINE = Memory;

-- sum_avg
INSERT INTO res SELECT 'sum_avg', 1, 1, sum(cityHash64(*)) FROM (SELECT k, sum(x), avg(y) FROM src GROUP BY k)
SETTINGS max_threads = 1, compile_aggregate_expressions = 1, min_count_to_compile_aggregate_expression = 0, log_comment = '06373_sum_avg_1';
INSERT INTO res SELECT 'sum_avg', 1, 0, sum(cityHash64(*)) FROM (SELECT k, sum(x), avg(y) FROM src GROUP BY k)
SETTINGS max_threads = 1, compile_aggregate_expressions = 0, min_count_to_compile_aggregate_expression = 0;
INSERT INTO res SELECT 'sum_avg', 4, 1, sum(cityHash64(*)) FROM (SELECT k, sum(x), avg(y) FROM src GROUP BY k)
SETTINGS max_threads = 4, compile_aggregate_expressions = 1, min_count_to_compile_aggregate_expression = 0, log_comment = '06373_sum_avg_4';
INSERT INTO res SELECT 'sum_avg', 4, 0, sum(cityHash64(*)) FROM (SELECT k, sum(x), avg(y) FROM src GROUP BY k)
SETTINGS max_threads = 4, compile_aggregate_expressions = 0, min_count_to_compile_aggregate_expression = 0;

-- five_functions
INSERT INTO res SELECT 'five_functions', 1, 1, sum(cityHash64(*)) FROM (SELECT k, count(), sum(x), avg(y), min(x), max(y) FROM src GROUP BY k)
SETTINGS max_threads = 1, compile_aggregate_expressions = 1, min_count_to_compile_aggregate_expression = 0;
INSERT INTO res SELECT 'five_functions', 1, 0, sum(cityHash64(*)) FROM (SELECT k, count(), sum(x), avg(y), min(x), max(y) FROM src GROUP BY k)
SETTINGS max_threads = 1, compile_aggregate_expressions = 0, min_count_to_compile_aggregate_expression = 0;
INSERT INTO res SELECT 'five_functions', 4, 1, sum(cityHash64(*)) FROM (SELECT k, count(), sum(x), avg(y), min(x), max(y) FROM src GROUP BY k)
SETTINGS max_threads = 4, compile_aggregate_expressions = 1, min_count_to_compile_aggregate_expression = 0;
INSERT INTO res SELECT 'five_functions', 4, 0, sum(cityHash64(*)) FROM (SELECT k, count(), sum(x), avg(y), min(x), max(y) FROM src GROUP BY k)
SETTINGS max_threads = 4, compile_aggregate_expressions = 0, min_count_to_compile_aggregate_expression = 0;

-- if_combinator
INSERT INTO res SELECT 'if_combinator', 1, 1, sum(cityHash64(*)) FROM (SELECT k, sumIf(x, y % 3 = 0), avgIf(y, x % 5 = 0) FROM src GROUP BY k)
SETTINGS max_threads = 1, compile_aggregate_expressions = 1, min_count_to_compile_aggregate_expression = 0;
INSERT INTO res SELECT 'if_combinator', 1, 0, sum(cityHash64(*)) FROM (SELECT k, sumIf(x, y % 3 = 0), avgIf(y, x % 5 = 0) FROM src GROUP BY k)
SETTINGS max_threads = 1, compile_aggregate_expressions = 0, min_count_to_compile_aggregate_expression = 0;
INSERT INTO res SELECT 'if_combinator', 4, 1, sum(cityHash64(*)) FROM (SELECT k, sumIf(x, y % 3 = 0), avgIf(y, x % 5 = 0) FROM src GROUP BY k)
SETTINGS max_threads = 4, compile_aggregate_expressions = 1, min_count_to_compile_aggregate_expression = 0;
INSERT INTO res SELECT 'if_combinator', 4, 0, sum(cityHash64(*)) FROM (SELECT k, sumIf(x, y % 3 = 0), avgIf(y, x % 5 = 0) FROM src GROUP BY k)
SETTINGS max_threads = 4, compile_aggregate_expressions = 0, min_count_to_compile_aggregate_expression = 0;

-- nullable_argument
INSERT INTO res SELECT 'nullable_argument', 1, 1, sum(cityHash64(*)) FROM (SELECT k, sum(nx), avg(nx), min(nx) FROM src GROUP BY k)
SETTINGS max_threads = 1, compile_aggregate_expressions = 1, min_count_to_compile_aggregate_expression = 0;
INSERT INTO res SELECT 'nullable_argument', 1, 0, sum(cityHash64(*)) FROM (SELECT k, sum(nx), avg(nx), min(nx) FROM src GROUP BY k)
SETTINGS max_threads = 1, compile_aggregate_expressions = 0, min_count_to_compile_aggregate_expression = 0;
INSERT INTO res SELECT 'nullable_argument', 4, 1, sum(cityHash64(*)) FROM (SELECT k, sum(nx), avg(nx), min(nx) FROM src GROUP BY k)
SETTINGS max_threads = 4, compile_aggregate_expressions = 1, min_count_to_compile_aggregate_expression = 0;
INSERT INTO res SELECT 'nullable_argument', 4, 0, sum(cityHash64(*)) FROM (SELECT k, sum(nx), avg(nx), min(nx) FROM src GROUP BY k)
SETTINGS max_threads = 4, compile_aggregate_expressions = 0, min_count_to_compile_aggregate_expression = 0;

-- not_compiled_function
INSERT INTO res SELECT 'not_compiled_function', 1, 1, sum(cityHash64(*)) FROM (SELECT k, sum(x), avg(y), uniqExact(x % 100) FROM src GROUP BY k)
SETTINGS max_threads = 1, compile_aggregate_expressions = 1, min_count_to_compile_aggregate_expression = 0;
INSERT INTO res SELECT 'not_compiled_function', 1, 0, sum(cityHash64(*)) FROM (SELECT k, sum(x), avg(y), uniqExact(x % 100) FROM src GROUP BY k)
SETTINGS max_threads = 1, compile_aggregate_expressions = 0, min_count_to_compile_aggregate_expression = 0;
INSERT INTO res SELECT 'not_compiled_function', 4, 1, sum(cityHash64(*)) FROM (SELECT k, sum(x), avg(y), uniqExact(x % 100) FROM src GROUP BY k)
SETTINGS max_threads = 4, compile_aggregate_expressions = 1, min_count_to_compile_aggregate_expression = 0;
INSERT INTO res SELECT 'not_compiled_function', 4, 0, sum(cityHash64(*)) FROM (SELECT k, sum(x), avg(y), uniqExact(x % 100) FROM src GROUP BY k)
SETTINGS max_threads = 4, compile_aggregate_expressions = 0, min_count_to_compile_aggregate_expression = 0;

-- nullable_key
INSERT INTO res SELECT 'nullable_key', 1, 1, sum(cityHash64(*)) FROM (SELECT nk, sum(x), avg(y) FROM src GROUP BY nk)
SETTINGS max_threads = 1, compile_aggregate_expressions = 1, min_count_to_compile_aggregate_expression = 0;
INSERT INTO res SELECT 'nullable_key', 1, 0, sum(cityHash64(*)) FROM (SELECT nk, sum(x), avg(y) FROM src GROUP BY nk)
SETTINGS max_threads = 1, compile_aggregate_expressions = 0, min_count_to_compile_aggregate_expression = 0;
INSERT INTO res SELECT 'nullable_key', 4, 1, sum(cityHash64(*)) FROM (SELECT nk, sum(x), avg(y) FROM src GROUP BY nk)
SETTINGS max_threads = 4, compile_aggregate_expressions = 1, min_count_to_compile_aggregate_expression = 0;
INSERT INTO res SELECT 'nullable_key', 4, 0, sum(cityHash64(*)) FROM (SELECT nk, sum(x), avg(y) FROM src GROUP BY nk)
SETTINGS max_threads = 4, compile_aggregate_expressions = 0, min_count_to_compile_aggregate_expression = 0;

-- sparse_argument
INSERT INTO res SELECT 'sparse_argument', 1, 1, sum(cityHash64(*)) FROM (SELECT k, sum(s) FROM src GROUP BY k)
SETTINGS max_threads = 1, compile_aggregate_expressions = 1, min_count_to_compile_aggregate_expression = 0;
INSERT INTO res SELECT 'sparse_argument', 1, 0, sum(cityHash64(*)) FROM (SELECT k, sum(s) FROM src GROUP BY k)
SETTINGS max_threads = 1, compile_aggregate_expressions = 0, min_count_to_compile_aggregate_expression = 0;
INSERT INTO res SELECT 'sparse_argument', 4, 1, sum(cityHash64(*)) FROM (SELECT k, sum(s) FROM src GROUP BY k)
SETTINGS max_threads = 4, compile_aggregate_expressions = 1, min_count_to_compile_aggregate_expression = 0;
INSERT INTO res SELECT 'sparse_argument', 4, 0, sum(cityHash64(*)) FROM (SELECT k, sum(s) FROM src GROUP BY k)
SETTINGS max_threads = 4, compile_aggregate_expressions = 0, min_count_to_compile_aggregate_expression = 0;

SELECT '-- The compiled results equal the interpreted ones';
SELECT name, threads, uniqExact(h) = 1, count() FROM res GROUP BY name, threads ORDER BY name, threads;

SYSTEM FLUSH LOGS query_log;

SELECT '-- The tables froze and probed every row';
SELECT
    log_comment,
    ProfileEvents['AdaptiveAggregationLocalFreezes'] > 0 AS froze,
    ProfileEvents['AdaptiveAggregationStagedRecords'] > 0 AS staged,
    ProfileEvents['AdaptiveAggregationProbeBypasses'] AS bypasses
FROM system.query_log
WHERE current_database = currentDatabase() AND event_date >= yesterday() AND type = 'QueryFinish'
    AND log_comment IN ('06373_sum_avg_1', '06373_sum_avg_4')
ORDER BY log_comment;

DROP TABLE src;
DROP TABLE res;
