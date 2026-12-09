-- The `aggregations` column of `system.query_log` has an element per executed aggregation with its method, threads, keys,
-- memory and spill.

SET enable_analyzer = 1;
SET log_queries = 1;
SET log_aggregations = 1;
SET log_processors_profiles = 1;
-- With parallel replicas every replica logs the aggregation of the part it read. The test checks the rows of one server.
SET enable_parallel_replicas = 0;
-- The settings that the tests randomize and that change how the aggregation runs.
SET max_threads = 4;
SET max_block_size = 1000;
SET group_by_two_level_threshold = 100000;
SET group_by_two_level_threshold_bytes = 50000000;
SET max_bytes_before_external_group_by = 0;
SET max_bytes_ratio_before_external_group_by = 0;
SET optimize_aggregation_in_order = 0;
SET enable_adaptive_aggregator = 0;
SET distributed_aggregation_memory_efficient = 0;
SET enable_memory_bound_merging_of_aggregation_results = 0;
SET compile_aggregate_expressions = 0;

DROP TABLE IF EXISTS aggregations_data;

CREATE TABLE aggregations_data (k UInt64, s String) ENGINE = MergeTree ORDER BY k
AS SELECT number, toString(number % 1000) FROM numbers(100000);

SELECT toUInt64(k % 1000) AS key, sum(k) FROM aggregations_data GROUP BY key FORMAT Null
SETTINGS log_comment = '06057_one_key';

SELECT count(), sum(k) FROM aggregations_data FORMAT Null
SETTINGS optimize_use_implicit_projections = 0, optimize_trivial_count_query = 0, log_comment = '06057_without_key';

SELECT s, count() FROM aggregations_data GROUP BY s FORMAT Null
SETTINGS log_comment = '06057_key_string';

SELECT toUInt32(k % 10) AS a, toUInt32(k % 7) AS b, max(s) FROM aggregations_data GROUP BY a, b FORMAT Null
SETTINGS log_comment = '06057_keys64';

-- Two streams, each with all 1000 keys, so both tables cross the threshold of 100 keys.
SELECT toUInt64(number % 1000) AS key, sum(number) FROM numbers_mt(100000) GROUP BY key FORMAT Null
SETTINGS max_threads = 2, group_by_two_level_threshold = 100, log_comment = '06057_two_level';

-- With one stream and no external aggregation the tables never become two-level, so the threshold that applied is 0.
SELECT toUInt64(k % 1000) AS key, sum(k) FROM aggregations_data GROUP BY key FORMAT Null
SETTINGS max_threads = 1, group_by_two_level_threshold = 100, log_comment = '06057_one_stream';

SELECT toUInt64(k % 1000) AS key, sum(k) FROM aggregations_data GROUP BY key FORMAT Null
SETTINGS max_threads = 1, max_bytes_before_external_group_by = 1, group_by_two_level_threshold = 1, log_comment = '06057_external';

SELECT k, sum(k) FROM aggregations_data GROUP BY k FORMAT Null
SETTINGS optimize_aggregation_in_order = 1, log_comment = '06057_in_order';

SELECT k % 10 AS a, s, count() FROM aggregations_data GROUP BY GROUPING SETS ((a), (s)) FORMAT Null
SETTINGS log_comment = '06057_grouping_sets';

SELECT concat(s, 'secret_literal') AS key, count() FROM aggregations_data GROUP BY key FORMAT Null
SETTINGS log_comment = '06057_masked_keys';

-- Every shard aggregates its part and the initiator merges the partial results.
SELECT toUInt64(k % 1000) AS key, sum(k) FROM remote('127.0.0.{1,2}', currentDatabase(), aggregations_data) GROUP BY key FORMAT Null
SETTINGS prefer_localhost_replica = 0, log_comment = '06057_distributed';

SELECT toUInt64(k % 1000) AS key, sum(k) FROM remote('127.0.0.{1,2}', currentDatabase(), aggregations_data) GROUP BY key FORMAT Null
SETTINGS prefer_localhost_replica = 0, distributed_aggregation_memory_efficient = 1, log_comment = '06057_distributed_memory_efficient';

-- A `uniqExact` without keys computed by buckets, which spill to disk.
SELECT uniqExact(number) FROM numbers(100000) FORMAT Null
SETTINGS optimize_uniq_exact_radix_partitioning = 1, max_threads = 1, max_bytes_before_external_group_by = 1, log_comment = '06057_radix_external';

-- A `uniqExact` without keys over the input read in order of its argument.
SELECT uniqExact(k) FROM aggregations_data FORMAT Null
SETTINGS optimize_aggregation_in_order = 1, optimize_read_in_order = 1, max_threads = 1, optimize_use_implicit_projections = 0, log_comment = '06057_uniq_exact_in_order';

-- The set of an `IN` subquery on the primary key is built for index analysis, in a pipeline apart from the main one.
SELECT count() FROM aggregations_data WHERE k IN (SELECT k FROM aggregations_data GROUP BY k HAVING count() = 1) FORMAT Null
SETTINGS use_index_for_in_with_subqueries = 1, optimize_use_implicit_projections = 0, optimize_trivial_count_query = 0, log_comment = '06057_in_subquery';

-- A scalar subquery is evaluated in a pipeline of its own before the query runs.
SELECT (SELECT sum(k) FROM aggregations_data) + 1 FORMAT Null
SETTINGS optimize_use_implicit_projections = 0, log_comment = '06057_scalar_subquery';

SELECT toUInt64(k % 1000) AS key, sum(k) FROM aggregations_data GROUP BY key FORMAT Null
SETTINGS max_rows_to_group_by = 10, group_by_overflow_mode = 'throw', log_comment = '06057_exception'; -- { serverError TOO_MANY_ROWS }

-- The scalar subquery ran before the analysis of the query failed.
SELECT (SELECT sum(k) FROM aggregations_data) AS s, nonExistentFunction(s) FORMAT Null
SETTINGS optimize_use_implicit_projections = 0, log_comment = '06057_exception_before_start'; -- { serverError UNKNOWN_FUNCTION }

-- The task of a distributed plan that merges the partial sums fails after the merge.
SELECT throwIf(sum(k) > 0) FROM aggregations_data FORMAT Null
SETTINGS make_distributed_plan = 1, distributed_plan_execute_locally = 1, distributed_plan_fallback_to_local_execution = 0,
    distributed_plan_default_reader_bucket_count = 2, optimize_use_implicit_projections = 0,
    log_comment = '06057_distributed_plan_error'; -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }

-- The scalar subquery fails after its aggregation ran.
SELECT (SELECT throwIf(sum(k) > 0) FROM aggregations_data) FORMAT Null
SETTINGS optimize_use_implicit_projections = 0, log_comment = '06057_scalar_subquery_error'; -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }

SELECT toUInt64(k % 1000) AS key, sum(k) FROM aggregations_data GROUP BY key FORMAT Null
SETTINGS log_aggregations = 0, log_comment = '06057_disabled';

SYSTEM FLUSH LOGS query_log;

-- The aggregations of the queries with the given `log_comment`, those of their secondary queries included.
CREATE TEMPORARY TABLE aggregations AS
SELECT log_comment AS comment, type AS query_type, is_initial_query, exception_code, a
FROM system.query_log
ARRAY JOIN aggregations AS a
WHERE event_date >= yesterday() AND type != 'QueryStart' AND initial_query_id IN
(
    SELECT query_id
    FROM system.query_log
    WHERE current_database = currentDatabase() AND event_date >= yesterday() AND is_initial_query
        AND log_comment LIKE '06057\_%'
);

SELECT '-- one key';
SELECT
    a.step, is_initial_query, a.is_final, a.in_order, a.only_merge, a.aggregators, a.keys, a.key_types, a.aggregate_functions,
    a.method, a.hash_tables = a.threads, a.threads >= 1, a.two_level_hash_tables, a.two_level_conversions, a.adaptive,
    a.input_rows, a.keys_before_merge BETWEEN 1000 AND 1000 * a.threads, a.max_hash_table_keys, a.output_rows,
    a.peak_memory_usage > 0, a.hash_tables_bytes > 0, a.aggregate_state_bytes_per_key,
    a.spilled_parts, a.spilled_bytes, a.aggregation_time_us IS NOT NULL, a.merge_time_us IS NOT NULL, exception_code
FROM aggregations WHERE comment = '06057_one_key';

SELECT '-- without key';
SELECT a.keys, a.aggregate_functions, a.method, a.input_rows, a.keys_before_merge = a.hash_tables, a.output_rows
FROM aggregations WHERE comment = '06057_without_key';

SELECT '-- key_string';
SELECT a.key_types, a.method, a.output_rows FROM aggregations WHERE comment = '06057_key_string';

SELECT '-- keys64';
SELECT a.key_types, a.method, a.output_rows FROM aggregations WHERE comment = '06057_keys64';

SELECT '-- two level';
SELECT a.method, a.threads, a.hash_tables, a.two_level_hash_tables, a.two_level_conversions, a.group_by_two_level_threshold,
    a.two_level_hash_tables > 0, a.keys_before_merge, a.output_rows
FROM aggregations WHERE comment = '06057_two_level';
SELECT a.method, a.hash_tables, a.two_level_hash_tables, a.two_level_conversions, a.group_by_two_level_threshold
FROM aggregations WHERE comment = '06057_one_stream';

SELECT '-- external';
SELECT a.method, a.spilled_parts > 0, a.spilled_keys >= 1000, a.spilled_bytes > 0, a.max_bytes_before_external_group_by, a.output_rows
FROM aggregations WHERE comment = '06057_external';

SELECT '-- in order';
SELECT a.in_order, a.method, a.hash_tables, a.keys_before_merge, a.input_rows, a.output_rows FROM aggregations WHERE comment = '06057_in_order';

SELECT '-- grouping sets';
SELECT a.aggregators, a.method != '', a.hash_tables >= 2, a.input_rows, a.output_rows FROM aggregations WHERE comment = '06057_grouping_sets';

SELECT '-- masked keys';
SELECT a.keys, arrayExists(x -> position(x, 'secret_literal') > 0, a.keys), a.output_rows FROM aggregations WHERE comment = '06057_masked_keys';

SELECT '-- distributed';
SELECT a.step, is_initial_query, a.is_final, a.only_merge, a.method != '', a.input_rows, a.output_rows
FROM aggregations WHERE comment = '06057_distributed'
ORDER BY is_initial_query, a.step;

SELECT '-- distributed memory efficient';
SELECT a.method, a.hash_tables > 0, a.keys_before_merge > 0, a.output_rows
FROM aggregations WHERE comment = '06057_distributed_memory_efficient' AND is_initial_query AND a.only_merge;

SELECT '-- radix external';
SELECT a.method, a.spilled_parts > 0, a.spilled_keys > 0, a.spilled_bytes > 0, a.max_bytes_before_external_group_by, a.output_rows
FROM aggregations WHERE comment = '06057_radix_external';

SELECT '-- uniqExact in order';
SELECT a.in_order, a.method, a.aggregate_functions, a.threads, a.input_rows, a.output_rows
FROM aggregations WHERE comment = '06057_uniq_exact_in_order';

SELECT '-- in subquery';
SELECT count(), uniqExact(a.plan_step), groupArraySorted(10)(a.method), groupArraySorted(10)(a.output_rows) FROM aggregations WHERE comment = '06057_in_subquery';

SELECT '-- scalar subquery';
SELECT a.method, a.keys, a.aggregate_functions, a.input_rows, a.output_rows FROM aggregations WHERE comment = '06057_scalar_subquery';

SELECT '-- exception';
SELECT query_type, exception_code, a.method FROM aggregations WHERE comment = '06057_exception';

SELECT '-- exception before start';
SELECT query_type, exception_code, a.method, a.aggregate_functions, a.output_rows FROM aggregations WHERE comment = '06057_exception_before_start';

SELECT '-- scalar subquery error';
SELECT query_type, exception_code, a.method, a.aggregate_functions, a.input_rows FROM aggregations WHERE comment = '06057_scalar_subquery_error';

SELECT '-- distributed plan error';
SELECT query_type, exception_code, a.step, a.input_rows, a.output_rows
FROM aggregations WHERE comment = '06057_distributed_plan_error' AND exception_code != 0;

SELECT '-- disabled';
SELECT count() FROM aggregations WHERE comment = '06057_disabled';

SELECT '-- no aggregations in the rows of the start of the queries';
SELECT count() FROM system.query_log
WHERE current_database = currentDatabase() AND event_date >= yesterday() AND type = 'QueryStart' AND log_comment LIKE '06057\_%'
    AND notEmpty(aggregations);

DROP TABLE aggregations_data;
