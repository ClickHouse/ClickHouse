-- With a single stream, the exact and boundary reads would each need one stream, and their union
-- would feed two partial aggregations instead of one, which can double the memory of a `GROUP BY`.
-- The rewrite must keep the original read in that case, also when more streams are requested
-- but the original read is narrowed to one stream because it is small.

SET max_threads = 1,
    serialize_query_plan = 0,
    enable_parallel_replicas = 0,
    optimize_use_projections = 0,
    optimize_use_implicit_projections = 0,
    optimize_read_in_order = 0,
    optimize_aggregation_in_order = 0,
    optimize_move_to_prewhere = 0,
    compile_expressions = 0,
    use_query_condition_cache = 0,
    merge_tree_min_rows_for_concurrent_read = 64,
    merge_tree_min_bytes_for_concurrent_read = 1,
    merge_tree_read_split_ranges_into_intersecting_and_non_intersecting_injection_probability = 0;

DROP TABLE IF EXISTS pk_filter_elimination_single_stream;
CREATE TABLE pk_filter_elimination_single_stream (tenant UInt32, ts UInt64, amount UInt64)
ENGINE = MergeTree ORDER BY (tenant, ts)
SETTINGS index_granularity = 64, index_granularity_bytes = 0,
    min_bytes_for_wide_part = 0, add_minmax_index_for_numeric_columns = 0;

INSERT INTO pk_filter_elimination_single_stream
SELECT intDiv(number, 2048), number % 2048, number % 512 FROM numbers(65536)
SETTINGS max_insert_threads = 1, min_insert_block_size_rows = 100000000, min_insert_block_size_bytes = 0;

SELECT 'single_stream', countIf(explain LIKE '%Primary key proven filter%')
FROM (EXPLAIN description = 1 SELECT amount, uniqExact(tenant) FROM pk_filter_elimination_single_stream WHERE ts < 1900 GROUP BY amount
    SETTINGS query_plan_optimize_primary_key_filter_elimination = 1);

-- Two streams are requested, but the read is too small for concurrent reading, so it creates one stream.
-- The thresholds for a remote filesystem are set too, because the table can be stored on S3 in CI.
SELECT 'small_read', countIf(explain LIKE '%Primary key proven filter%')
FROM (EXPLAIN description = 1 SELECT amount, uniqExact(tenant) FROM pk_filter_elimination_single_stream WHERE ts < 1900 GROUP BY amount
    SETTINGS query_plan_optimize_primary_key_filter_elimination = 1, max_threads = 2,
        merge_tree_min_rows_for_concurrent_read = 20000000, merge_tree_min_bytes_for_concurrent_read = 1000000000,
        merge_tree_min_rows_for_concurrent_read_for_remote_filesystem = 20000000,
        merge_tree_min_bytes_for_concurrent_read_for_remote_filesystem = 1000000000);

SELECT 'small_read_aggregations', countIf(explain LIKE '%AggregatingTransform%')
FROM (EXPLAIN PIPELINE SELECT amount, uniqExact(tenant) FROM pk_filter_elimination_single_stream WHERE ts < 1900 GROUP BY amount
    SETTINGS query_plan_optimize_primary_key_filter_elimination = 1, max_threads = 2,
        merge_tree_min_rows_for_concurrent_read = 20000000, merge_tree_min_bytes_for_concurrent_read = 1000000000,
        merge_tree_min_rows_for_concurrent_read_for_remote_filesystem = 20000000,
        merge_tree_min_bytes_for_concurrent_read_for_remote_filesystem = 1000000000);

-- With two streams, the same query is rewritten.
SELECT 'two_streams', countIf(explain LIKE '%Primary key proven filter%') > 0
FROM (EXPLAIN description = 1 SELECT amount, uniqExact(tenant) FROM pk_filter_elimination_single_stream WHERE ts < 1900 GROUP BY amount
    SETTINGS query_plan_optimize_primary_key_filter_elimination = 1, max_threads = 2);

SELECT 'result', count(), sum(u) FROM
(
    SELECT amount, uniqExact(tenant) AS u FROM pk_filter_elimination_single_stream WHERE ts < 1900 GROUP BY amount
    SETTINGS query_plan_optimize_primary_key_filter_elimination = 1
);

DROP TABLE pk_filter_elimination_single_stream;
