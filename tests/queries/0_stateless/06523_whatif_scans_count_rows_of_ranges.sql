-- Tags: no-parallel-replicas, no-replicated-database
-- The scans of EXPLAIN WHATIF count against `max_rows_to_read` of the enclosing query with the rows of the ranges they read, not of whole parts

SET optimize_use_projections = 1, optimize_use_implicit_projections = 0, prefer_optimize_projection = 0, force_optimize_projection = 0,
    enable_parallel_replicas = 0, force_primary_key_reverse_order = 0, use_skip_indexes = 1, use_query_condition_cache = 0,
    merge_tree_min_rows_for_seek = 0, merge_tree_min_bytes_for_seek = 0, max_insert_threads = 1;

DROP TABLE IF EXISTS t_whatif_total;
CREATE TABLE t_whatif_total (a UInt64, b UInt64) ENGINE = MergeTree ORDER BY a
    SETTINGS index_granularity = 100, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, add_minmax_index_for_numeric_columns = 0;
INSERT INTO t_whatif_total SELECT number, number % 1000 FROM numbers(100000);
CREATE HYPOTHETICAL INDEX i_b ON t_whatif_total (b) TYPE minmax GRANULARITY 1;

SET max_rows_to_read = 50000, read_overflow_mode = 'throw';
SELECT count() FROM t_whatif_total WHERE a < 5000 AND b = 42;

SELECT '-- the index scan reads 50 of the 1000 granules';
SELECT trim(explain) FROM (EXPLAIN WHATIF SELECT a FROM t_whatif_total WHERE a < 5000 AND b = 42)
WHERE match(explain, '^ +(empirical_status|sampled_marks):');

DROP HYPOTHETICAL INDEX i_b ON t_whatif_total;
CREATE HYPOTHETICAL PROJECTION p_b ON t_whatif_total (SELECT a, b ORDER BY b);
SELECT '-- the projection scan reads a sample of 100 of the 1000 granules';
SELECT trim(explain) FROM (EXPLAIN WHATIF projection_scan_budget_rows = 10000 SELECT a FROM t_whatif_total WHERE a < 5000 AND b = 42)
WHERE match(explain, '^ +(empirical_status|sampled_marks):');

DROP TABLE t_whatif_total;
