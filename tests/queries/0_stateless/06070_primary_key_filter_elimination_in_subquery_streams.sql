-- The subquery of an `IN` set over a view is cloned after the optimization of its plan to build the set for the
-- primary key analysis. The rewrite replaces a small read with a read of the ranges proven by the primary key, and
-- marks it so that the following aggregations keep the reduced number of streams. The copy must keep the marker,
-- otherwise the outer aggregation of the view creates `max_threads` partial states. The test needs the prefetched read pool
-- and a `SQL SECURITY NONE` view, which is read by `ReadFromSealedViewStep`, to reach this path.

SET max_threads = 12,
    allow_prefetched_read_pool_for_local_filesystem = 1,
    allow_prefetched_read_pool_for_remote_filesystem = 1,
    serialize_query_plan = 0,
    enable_parallel_replicas = 0,
    optimize_use_projections = 0,
    optimize_use_implicit_projections = 0,
    optimize_read_in_order = 0,
    optimize_aggregation_in_order = 0,
    optimize_move_to_prewhere = 0,
    compile_expressions = 0,
    use_query_condition_cache = 0,
    use_index_for_in_with_subqueries = 1,
    max_bytes_before_external_group_by = 0,
    max_bytes_ratio_before_external_group_by = 0,
    max_streams_for_merge_tree_reading = 0,
    merge_tree_min_rows_for_concurrent_read = 1000000000,
    merge_tree_min_bytes_for_concurrent_read = 1000000000000000,
    merge_tree_min_rows_for_concurrent_read_for_remote_filesystem = 1000000000,
    merge_tree_min_bytes_for_concurrent_read_for_remote_filesystem = 1000000000000000,
    merge_tree_read_split_ranges_into_intersecting_and_non_intersecting_injection_probability = 0;

DROP VIEW IF EXISTS pk_filter_elimination_in_subquery_view;
DROP TABLE IF EXISTS pk_filter_elimination_in_subquery;
DROP TABLE IF EXISTS pk_filter_elimination_in_subquery_outer;

CREATE TABLE pk_filter_elimination_in_subquery (tenant UInt32, ts Int64, amount UInt64)
ENGINE = MergeTree ORDER BY ts
SETTINGS index_granularity = 64, index_granularity_bytes = 10485760,
    min_bytes_for_wide_part = 0, add_minmax_index_for_numeric_columns = 0;

SYSTEM STOP MERGES pk_filter_elimination_in_subquery;

-- Two parts, so the small read creates two streams instead of the requested twelve.
INSERT INTO pk_filter_elimination_in_subquery SELECT intDiv(number, 65536), number % 65536, number % 16384 FROM numbers(524288)
SETTINGS max_insert_threads = 1, min_insert_block_size_rows = 100000000, min_insert_block_size_bytes = 0;
INSERT INTO pk_filter_elimination_in_subquery SELECT intDiv(number, 65536) + 8, number % 65536, number % 16384 FROM numbers(524288)
SETTINGS max_insert_threads = 1, min_insert_block_size_rows = 100000000, min_insert_block_size_bytes = 0;

CREATE TABLE pk_filter_elimination_in_subquery_outer (amount UInt64, u UInt64)
ENGINE = MergeTree ORDER BY amount SETTINGS index_granularity = 64, add_minmax_index_for_numeric_columns = 0;
INSERT INTO pk_filter_elimination_in_subquery_outer SELECT number, 16 FROM numbers(16384);

-- Every row matches `ts > -1`, so the whole read is replaced by the read of the proven ranges.
CREATE VIEW pk_filter_elimination_in_subquery_view SQL SECURITY NONE AS
SELECT amount, uniqExact(tenant) AS u FROM
(
    SELECT tenant, amount, sum(amount + tenant) AS x FROM pk_filter_elimination_in_subquery
    WHERE ts > -1 GROUP BY tenant, amount
)
WHERE x > 0 GROUP BY amount;

SELECT 'disabled', count() FROM pk_filter_elimination_in_subquery_outer
WHERE (amount, u) IN (SELECT amount, u FROM pk_filter_elimination_in_subquery_view)
SETTINGS query_plan_optimize_primary_key_filter_elimination = 0, log_processors_profiles = 1, log_comment = '06070_disabled';

SELECT 'enabled', count() FROM pk_filter_elimination_in_subquery_outer
WHERE (amount, u) IN (SELECT amount, u FROM pk_filter_elimination_in_subquery_view)
SETTINGS query_plan_optimize_primary_key_filter_elimination = 1, log_processors_profiles = 1, log_comment = '06070_enabled';

SYSTEM FLUSH LOGS query_log, processors_profile_log;

-- The number of partial aggregations is the same with and without the rewrite.
SELECT 'same width',
    countIf(name = 'AggregatingTransform' AND log_comment = '06070_enabled')
        = countIf(name = 'AggregatingTransform' AND log_comment = '06070_disabled')
FROM system.processors_profile_log AS p
INNER JOIN system.query_log AS q USING (query_id)
WHERE q.current_database = currentDatabase() AND q.event_date >= yesterday() AND p.event_date >= yesterday()
    AND q.type = 'QueryFinish' AND q.log_comment IN ('06070_disabled', '06070_enabled');

DROP VIEW pk_filter_elimination_in_subquery_view;
DROP TABLE pk_filter_elimination_in_subquery;
DROP TABLE pk_filter_elimination_in_subquery_outer;
