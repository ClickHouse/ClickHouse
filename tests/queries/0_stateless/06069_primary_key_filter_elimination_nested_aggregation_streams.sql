-- The rewrite splits a read into two reads that share the streams of the original read. When the original
-- read creates fewer streams than requested because it is small, the aggregation keeps this width instead of
-- expanding to `max_threads`, and so does a following aggregation. The split reads must keep this behavior,
-- otherwise the outer aggregation of a nested `GROUP BY` creates `max_threads` partial states.

SET max_threads = 12,
    serialize_query_plan = 0,
    enable_parallel_replicas = 0,
    optimize_use_projections = 0,
    optimize_use_implicit_projections = 0,
    optimize_read_in_order = 0,
    optimize_aggregation_in_order = 0,
    optimize_move_to_prewhere = 0,
    compile_expressions = 0,
    use_query_condition_cache = 0,
    max_bytes_before_external_group_by = 0,
    max_bytes_ratio_before_external_group_by = 0,
    max_streams_for_merge_tree_reading = 0,
    merge_tree_min_rows_for_concurrent_read = 1000000000,
    merge_tree_min_bytes_for_concurrent_read = 1000000000,
    merge_tree_min_rows_for_concurrent_read_for_remote_filesystem = 1000000000,
    merge_tree_min_bytes_for_concurrent_read_for_remote_filesystem = 1000000000,
    merge_tree_read_split_ranges_into_intersecting_and_non_intersecting_injection_probability = 0;

DROP TABLE IF EXISTS pk_filter_elimination_nested_aggregation;
CREATE TABLE pk_filter_elimination_nested_aggregation (tenant UInt32, ts UInt64, amount UInt64)
ENGINE = MergeTree ORDER BY (tenant, ts)
SETTINGS index_granularity = 64, index_granularity_bytes = 0,
    min_bytes_for_wide_part = 0, add_minmax_index_for_numeric_columns = 0;

SYSTEM STOP MERGES pk_filter_elimination_nested_aggregation;

-- Two parts, so the small read creates two streams instead of the requested twelve.
INSERT INTO pk_filter_elimination_nested_aggregation SELECT intDiv(number, 2048), number % 2048, number % 512 FROM numbers(16384)
SETTINGS max_insert_threads = 1, min_insert_block_size_rows = 100000000, min_insert_block_size_bytes = 0;
INSERT INTO pk_filter_elimination_nested_aggregation SELECT intDiv(number, 2048) + 8, number % 2048, number % 512 FROM numbers(16384)
SETTINGS max_insert_threads = 1, min_insert_block_size_rows = 100000000, min_insert_block_size_bytes = 0;

SELECT 'rewritten', countIf(explain LIKE '%Primary key proven filter%') > 0
FROM (EXPLAIN description = 1
    SELECT amount, uniqExact(tenant) FROM
    (
        SELECT tenant, amount, sum(amount + tenant) AS x FROM pk_filter_elimination_nested_aggregation
        WHERE ts < 1900 GROUP BY tenant, amount
    )
    WHERE x > 0 GROUP BY amount
    SETTINGS query_plan_optimize_primary_key_filter_elimination = 1);

-- The widths of the pipeline after the inner aggregation: the same with and without the rewrite.
SELECT 'disabled', arrayStringConcat(groupArray(trimLeft(explain)), ', ')
FROM (EXPLAIN PIPELINE
    SELECT amount, uniqExact(tenant) FROM
    (
        SELECT tenant, amount, sum(amount + tenant) AS x FROM pk_filter_elimination_nested_aggregation
        WHERE ts < 1900 GROUP BY tenant, amount
    )
    WHERE x > 0 GROUP BY amount
    SETTINGS query_plan_optimize_primary_key_filter_elimination = 0)
WHERE explain LIKE '%AggregatingTransform%' OR explain LIKE '%Resize%';

-- The split reads may create one stream more than the original read; the trailing `Resize 3 → 2`
-- of the union brings them back to the original width before the inner aggregation.
SELECT 'enabled', arrayStringConcat(groupArray(trimLeft(explain)), ', ')
FROM (EXPLAIN PIPELINE
    SELECT amount, uniqExact(tenant) FROM
    (
        SELECT tenant, amount, sum(amount + tenant) AS x FROM pk_filter_elimination_nested_aggregation
        WHERE ts < 1900 GROUP BY tenant, amount
    )
    WHERE x > 0 GROUP BY amount
    SETTINGS query_plan_optimize_primary_key_filter_elimination = 1)
WHERE explain LIKE '%AggregatingTransform%' OR explain LIKE '%Resize%';

SELECT 'result', count(), sum(u) FROM
(
    SELECT amount, uniqExact(tenant) AS u FROM
    (
        SELECT tenant, amount, sum(amount + tenant) AS x FROM pk_filter_elimination_nested_aggregation
        WHERE ts < 1900 GROUP BY tenant, amount
    )
    WHERE x > 0 GROUP BY amount
    SETTINGS query_plan_optimize_primary_key_filter_elimination = 1
);

DROP TABLE pk_filter_elimination_nested_aggregation;
