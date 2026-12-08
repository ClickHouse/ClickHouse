-- `system.aggregation_log` has one row per executed aggregation with its method, threads, keys, memory and spill.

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

DROP TABLE IF EXISTS aggregation_log_data;

CREATE TABLE aggregation_log_data (k UInt64, s String) ENGINE = MergeTree ORDER BY k
AS SELECT number, toString(number % 1000) FROM numbers(100000);

SELECT toUInt64(k % 1000) AS key, sum(k) FROM aggregation_log_data GROUP BY key FORMAT Null
SETTINGS log_comment = '06057_one_key';

SELECT count(), sum(k) FROM aggregation_log_data FORMAT Null
SETTINGS optimize_use_implicit_projections = 0, optimize_trivial_count_query = 0, log_comment = '06057_without_key';

SELECT s, count() FROM aggregation_log_data GROUP BY s FORMAT Null
SETTINGS log_comment = '06057_key_string';

SELECT toUInt32(k % 10) AS a, toUInt32(k % 7) AS b, max(s) FROM aggregation_log_data GROUP BY a, b FORMAT Null
SETTINGS log_comment = '06057_keys64';

-- Two streams, each with all 1000 keys, so both tables cross the threshold of 100 keys.
SELECT toUInt64(number % 1000) AS key, sum(number) FROM numbers_mt(100000) GROUP BY key FORMAT Null
SETTINGS max_threads = 2, group_by_two_level_threshold = 100, log_comment = '06057_two_level';

-- With one stream and no external aggregation the tables never become two-level, so the threshold that applied is 0.
SELECT toUInt64(k % 1000) AS key, sum(k) FROM aggregation_log_data GROUP BY key FORMAT Null
SETTINGS max_threads = 1, group_by_two_level_threshold = 100, log_comment = '06057_one_stream';

SELECT toUInt64(k % 1000) AS key, sum(k) FROM aggregation_log_data GROUP BY key FORMAT Null
SETTINGS max_threads = 1, max_bytes_before_external_group_by = 1, group_by_two_level_threshold = 1, log_comment = '06057_external';

SELECT k, sum(k) FROM aggregation_log_data GROUP BY k FORMAT Null
SETTINGS optimize_aggregation_in_order = 1, log_comment = '06057_in_order';

SELECT k % 10 AS a, s, count() FROM aggregation_log_data GROUP BY GROUPING SETS ((a), (s)) FORMAT Null
SETTINGS log_comment = '06057_grouping_sets';

SELECT concat(s, 'secret_literal') AS key, count() FROM aggregation_log_data GROUP BY key FORMAT Null
SETTINGS log_comment = '06057_masked_keys';

-- Every shard aggregates its part and the initiator merges the partial results.
SELECT toUInt64(k % 1000) AS key, sum(k) FROM remote('127.0.0.{1,2}', currentDatabase(), aggregation_log_data) GROUP BY key FORMAT Null
SETTINGS prefer_localhost_replica = 0, log_comment = '06057_distributed';

SELECT toUInt64(k % 1000) AS key, sum(k) FROM remote('127.0.0.{1,2}', currentDatabase(), aggregation_log_data) GROUP BY key FORMAT Null
SETTINGS prefer_localhost_replica = 0, distributed_aggregation_memory_efficient = 1, log_comment = '06057_distributed_memory_efficient';

-- A `uniqExact` without keys computed by buckets, which spill to disk.
SELECT uniqExact(number) FROM numbers(100000) FORMAT Null
SETTINGS optimize_uniq_exact_radix_partitioning = 1, max_threads = 1, max_bytes_before_external_group_by = 1, log_comment = '06057_radix_external';

-- A `uniqExact` without keys over the input read in order of its argument.
SELECT uniqExact(k) FROM aggregation_log_data FORMAT Null
SETTINGS optimize_aggregation_in_order = 1, optimize_read_in_order = 1, max_threads = 1, optimize_use_implicit_projections = 0, log_comment = '06057_uniq_exact_in_order';

-- The set of an `IN` subquery on the primary key is built for index analysis, in a pipeline apart from the main one.
SELECT count() FROM aggregation_log_data WHERE k IN (SELECT k FROM aggregation_log_data GROUP BY k HAVING count() = 1) FORMAT Null
SETTINGS use_index_for_in_with_subqueries = 1, optimize_use_implicit_projections = 0, optimize_trivial_count_query = 0, log_comment = '06057_in_subquery';

-- A scalar subquery is evaluated in a pipeline of its own before the query runs.
SELECT (SELECT sum(k) FROM aggregation_log_data) + 1 FORMAT Null
SETTINGS optimize_use_implicit_projections = 0, log_comment = '06057_scalar_subquery';

SELECT toUInt64(k % 1000) AS key, sum(k) FROM aggregation_log_data GROUP BY key FORMAT Null
SETTINGS max_rows_to_group_by = 10, group_by_overflow_mode = 'throw', log_comment = '06057_exception'; -- { serverError TOO_MANY_ROWS }

-- The scalar subquery ran before the analysis of the query failed.
SELECT (SELECT sum(k) FROM aggregation_log_data) AS s, nonExistentFunction(s) FORMAT Null
SETTINGS optimize_use_implicit_projections = 0, log_comment = '06057_exception_before_start'; -- { serverError UNKNOWN_FUNCTION }

SELECT toUInt64(k % 1000) AS key, sum(k) FROM aggregation_log_data GROUP BY key FORMAT Null
SETTINGS log_aggregations = 0, log_comment = '06057_disabled';

SYSTEM FLUSH LOGS query_log, aggregation_log;

-- The rows of the queries with the given `log_comment`, the rows of their secondary queries included.
CREATE TEMPORARY TABLE aggregation_log_rows AS
SELECT q.log_comment AS comment, q.type AS query_type, a.*, a.two_level AS two_level, a.spilled AS spilled
FROM system.aggregation_log AS a
INNER JOIN
(
    SELECT query_id, log_comment, type
    FROM system.query_log
    WHERE current_database = currentDatabase() AND event_date >= yesterday() AND type != 'QueryStart' AND is_initial_query
        AND log_comment LIKE '06057\_%'
) AS q ON a.initial_query_id = q.query_id
WHERE a.event_date >= yesterday();

SELECT '-- one key';
SELECT
    step, is_initial_query, is_final, in_order, only_merge, aggregators, keys, key_types, aggregate_functions,
    method, hash_tables = threads, threads >= 1, two_level_hash_tables, two_level_conversions, adaptive,
    input_rows, keys_before_merge BETWEEN 1000 AND 1000 * threads, max_hash_table_keys, output_rows,
    peak_memory_usage > 0, hash_tables_bytes > 0, aggregate_state_bytes_per_key,
    spilled_parts, spilled_bytes, aggregation_time_us IS NOT NULL, merge_time_us IS NOT NULL, exception_code
FROM aggregation_log_rows WHERE comment = '06057_one_key';

SELECT '-- without key';
SELECT keys, aggregate_functions, method, input_rows, keys_before_merge = hash_tables, output_rows
FROM aggregation_log_rows WHERE comment = '06057_without_key';

SELECT '-- key_string';
SELECT key_types, method, output_rows FROM aggregation_log_rows WHERE comment = '06057_key_string';

SELECT '-- keys64';
SELECT key_types, method, output_rows FROM aggregation_log_rows WHERE comment = '06057_keys64';

SELECT '-- two level';
SELECT method, threads, hash_tables, two_level_hash_tables, two_level_conversions, group_by_two_level_threshold, two_level, keys_before_merge, output_rows
FROM aggregation_log_rows WHERE comment = '06057_two_level';
SELECT method, hash_tables, two_level_hash_tables, two_level_conversions, group_by_two_level_threshold
FROM aggregation_log_rows WHERE comment = '06057_one_stream';

SELECT '-- external';
SELECT method, spilled, spilled_parts > 0, spilled_keys >= 1000, spilled_bytes > 0, max_bytes_before_external_group_by, output_rows
FROM aggregation_log_rows WHERE comment = '06057_external';

SELECT '-- in order';
SELECT in_order, method, hash_tables, keys_before_merge, input_rows, output_rows FROM aggregation_log_rows WHERE comment = '06057_in_order';

SELECT '-- grouping sets';
SELECT aggregators, method != '', hash_tables >= 2, input_rows, output_rows FROM aggregation_log_rows WHERE comment = '06057_grouping_sets';

SELECT '-- masked keys';
SELECT keys, arrayExists(x -> position(x, 'secret_literal') > 0, keys), output_rows FROM aggregation_log_rows WHERE comment = '06057_masked_keys';

SELECT '-- distributed';
SELECT step, is_initial_query, is_final, only_merge, method != '', input_rows, output_rows
FROM aggregation_log_rows WHERE comment = '06057_distributed'
ORDER BY is_initial_query, step;

SELECT '-- distributed memory efficient';
SELECT method, hash_tables > 0, keys_before_merge > 0, output_rows
FROM aggregation_log_rows WHERE comment = '06057_distributed_memory_efficient' AND is_initial_query AND only_merge;

SELECT '-- radix external';
SELECT method, spilled, spilled_parts > 0, spilled_keys > 0, spilled_bytes > 0, max_bytes_before_external_group_by, output_rows
FROM aggregation_log_rows WHERE comment = '06057_radix_external';

SELECT '-- uniqExact in order';
SELECT in_order, method, aggregate_functions, threads, input_rows, output_rows
FROM aggregation_log_rows WHERE comment = '06057_uniq_exact_in_order';

SELECT '-- in subquery';
SELECT count(), uniqExact(plan_step), groupArraySorted(10)(method), groupArraySorted(10)(output_rows) FROM aggregation_log_rows WHERE comment = '06057_in_subquery';

SELECT '-- scalar subquery';
SELECT method, keys, aggregate_functions, input_rows, output_rows FROM aggregation_log_rows WHERE comment = '06057_scalar_subquery';

SELECT '-- exception';
SELECT query_type, exception_code, method FROM aggregation_log_rows WHERE comment = '06057_exception';

SELECT '-- exception before start';
SELECT query_type, exception_code, method, aggregate_functions, output_rows FROM aggregation_log_rows WHERE comment = '06057_exception_before_start';

SELECT '-- disabled';
SELECT count() FROM aggregation_log_rows WHERE comment = '06057_disabled';

DROP TABLE aggregation_log_data;
