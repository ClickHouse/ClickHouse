-- Tags: no-parallel-replicas, no-replicated-database
-- a scan of EXPLAIN WHATIF that reads more than `max_bytes_to_read` gives `unsupported`, in the `throw` and the `break` mode

SET optimize_use_projections = 1, optimize_use_implicit_projections = 0, prefer_optimize_projection = 0, force_optimize_projection = 0,
    enable_parallel_replicas = 0, force_primary_key_reverse_order = 0, use_skip_indexes = 1;

DROP TABLE IF EXISTS t_past_limit;
CREATE TABLE t_past_limit (a UInt64, b UInt64) ENGINE = MergeTree ORDER BY a
    SETTINGS index_granularity = 100, add_minmax_index_for_numeric_columns = 0;
INSERT INTO t_past_limit SELECT number, number % 100 FROM numbers(10000);

CREATE HYPOTHETICAL INDEX idx_b ON t_past_limit (b) TYPE minmax GRANULARITY 1;

SELECT '-- index, throw';
SELECT replaceRegexpAll(trim(explain), '\\s+', ' ')
FROM (EXPLAIN WHATIF SELECT a FROM t_past_limit WHERE b = 42 SETTINGS max_bytes_to_read = 1000)
WHERE match(explain, '^With |^ +(status|empirical_status|empirical_reason):');

SELECT '-- index, break';
SELECT replaceRegexpAll(trim(explain), '\\s+', ' ')
FROM (EXPLAIN WHATIF SELECT a FROM t_past_limit WHERE b = 42 SETTINGS max_bytes_to_read = 1000, read_overflow_mode = 'break')
WHERE match(explain, '^With |^ +(status|empirical_status|empirical_reason):');

CREATE HYPOTHETICAL PROJECTION p_b ON t_past_limit (SELECT a, b ORDER BY b);

SELECT '-- the projection still has a row after the index scan passed the limit';
SELECT replaceRegexpAll(trim(explain), '\\s+', ' ')
FROM (EXPLAIN WHATIF SELECT a FROM t_past_limit WHERE b = 42 SETTINGS max_bytes_to_read = 1000)
WHERE match(explain, '^With |^ +(status|empirical_status|empirical_reason):');

DROP HYPOTHETICAL INDEX idx_b ON t_past_limit;

SELECT '-- projection, throw';
SELECT replaceRegexpAll(trim(explain), '\\s+', ' ')
FROM (EXPLAIN WHATIF SELECT a FROM t_past_limit WHERE b = 42 SETTINGS max_bytes_to_read = 1000)
WHERE match(explain, '^With |^ +(status|empirical_status|empirical_reason):');

SELECT '-- projection, break';
SELECT replaceRegexpAll(trim(explain), '\\s+', ' ')
FROM (EXPLAIN WHATIF SELECT a FROM t_past_limit WHERE b = 42 SETTINGS max_bytes_to_read = 1000, read_overflow_mode = 'break')
WHERE match(explain, '^With |^ +(status|empirical_status|empirical_reason):');

-- the scan reads 160000 bytes and the set 480, and without PREWHERE only the estimate needs the set: it comes first as in the query
SELECT '-- projection with an IN subquery, throw';
SELECT replaceRegexpAll(trim(explain), '\\s+', ' ')
FROM (EXPLAIN WHATIF SELECT a FROM t_past_limit WHERE a < 6000 AND b IN (SELECT number FROM numbers(60))
      SETTINGS max_bytes_to_read = 160200, optimize_move_to_prewhere = 0, rewrite_in_to_join = 0)
WHERE match(explain, '^With |^ +(status|empirical_status|empirical_reason):');

SELECT '-- projection with an IN subquery, break';
SELECT replaceRegexpAll(trim(explain), '\\s+', ' ')
FROM (EXPLAIN WHATIF SELECT a FROM t_past_limit WHERE a < 6000 AND b IN (SELECT number FROM numbers(60))
      SETTINGS max_bytes_to_read = 160200, read_overflow_mode = 'break', optimize_move_to_prewhere = 0, rewrite_in_to_join = 0)
WHERE match(explain, '^With |^ +(status|empirical_status|empirical_reason):');

SELECT '-- only the scope of the read uses the set for the index analysis';
SELECT replaceRegexpAll(trim(explain), '\\s+', ' ')
FROM (EXPLAIN WHATIF SELECT a FROM
      (SELECT a, b FROM t_past_limit WHERE a < 6000 AND b IN (SELECT number FROM numbers(60)) SETTINGS use_index_for_in_with_subqueries = 1)
      SETTINGS use_index_for_in_with_subqueries = 0, max_bytes_to_read = 160200, optimize_move_to_prewhere = 0, rewrite_in_to_join = 0)
WHERE match(explain, '^With |^ +(status|empirical_status|empirical_reason):');

SELECT '-- the IN subquery that holds the read to estimate does not run before the estimates';
SELECT replaceRegexpAll(trim(explain), '\\s+', ' ')
FROM (EXPLAIN WHATIF SELECT 1 WHERE 42 IN (SELECT a FROM t_past_limit WHERE b = 42)
      SETTINGS max_bytes_to_read = 1000000, rewrite_in_to_join = 0)
WHERE match(explain, '^With |^ +(status|empirical_status|empirical_reason):');

DROP TABLE t_past_limit;
