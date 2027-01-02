-- With asynchronous reads, the internal read pool of `ReadFromMergeTree` is wider than its output.
-- Splitting the read must keep the original output width, so that the number of partial
-- aggregations (and the memory of a high-cardinality `GROUP BY`) does not grow.

SET max_threads = 4,
    max_streams_for_merge_tree_reading = 16,
    allow_asynchronous_read_from_io_pool_for_merge_tree = 1,
    merge_tree_min_rows_for_concurrent_read = 64,
    merge_tree_min_bytes_for_concurrent_read = 1,
    serialize_query_plan = 0,
    enable_parallel_replicas = 0,
    optimize_use_projections = 0,
    optimize_use_implicit_projections = 0,
    optimize_read_in_order = 0,
    optimize_aggregation_in_order = 0,
    optimize_move_to_prewhere = 0,
    compile_expressions = 0,
    use_query_condition_cache = 0,
    merge_tree_read_split_ranges_into_intersecting_and_non_intersecting_injection_probability = 0;

DROP TABLE IF EXISTS pk_filter_elimination_streams;
CREATE TABLE pk_filter_elimination_streams (tenant UInt32, ts UInt64, amount UInt64)
ENGINE = MergeTree ORDER BY (tenant, ts)
SETTINGS index_granularity = 64, index_granularity_bytes = 0,
    min_bytes_for_wide_part = 0, add_minmax_index_for_numeric_columns = 0;

INSERT INTO pk_filter_elimination_streams
SELECT intDiv(number, 2048), number % 2048, cityHash64(number) FROM numbers(65536)
SETTINGS max_insert_threads = 1, min_insert_block_size_rows = 100000000, min_insert_block_size_bytes = 0;

SELECT 'proven_filter', countIf(explain LIKE '%Primary key proven filter%') > 0
FROM (EXPLAIN description = 1 SELECT amount, count() FROM pk_filter_elimination_streams WHERE ts < 1900 GROUP BY amount
    SETTINGS query_plan_optimize_primary_key_filter_elimination = 1);

SELECT 'aggregating_transforms', extract(explain, 'AggregatingTransform × (\\d+)')
FROM (EXPLAIN PIPELINE SELECT amount, count() FROM pk_filter_elimination_streams WHERE ts < 1900 GROUP BY amount
    SETTINGS query_plan_optimize_primary_key_filter_elimination = 0)
WHERE explain LIKE '%AggregatingTransform%';

SELECT 'aggregating_transforms', extract(explain, 'AggregatingTransform × (\\d+)')
FROM (EXPLAIN PIPELINE SELECT amount, count() FROM pk_filter_elimination_streams WHERE ts < 1900 GROUP BY amount
    SETTINGS query_plan_optimize_primary_key_filter_elimination = 1)
WHERE explain LIKE '%AggregatingTransform%';

SELECT 'result', count(), sum(c) FROM
(
    SELECT amount, count() AS c FROM pk_filter_elimination_streams WHERE ts < 1900 GROUP BY amount
    SETTINGS query_plan_optimize_primary_key_filter_elimination = 1
);

DROP TABLE pk_filter_elimination_streams;
