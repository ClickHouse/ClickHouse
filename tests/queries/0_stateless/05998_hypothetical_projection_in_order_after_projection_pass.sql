-- a pass after the projection pass can request a read in order, so the optimizer weighs a projection before that
-- EXPLAIN WHATIF gives the verdict of the optimizer, and the twin table with the real projection shows what the optimizer does

SET optimize_use_projections = 1, optimize_use_implicit_projections = 0, prefer_optimize_projection = 0, enable_parallel_replicas = 0;
SET optimize_read_in_order = 1, optimize_distinct_in_order = 1, optimize_aggregation_in_order = 1, optimize_limit_by_in_order = 1;

CREATE TABLE t_in_order (a UInt64, b UInt64) ENGINE = MergeTree ORDER BY a
    SETTINGS index_granularity = 100, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, add_minmax_index_for_numeric_columns = 0;
CREATE TABLE t_in_order_real (a UInt64, b UInt64, PROJECTION p_b (SELECT a, b ORDER BY b)) ENGINE = MergeTree ORDER BY a
    SETTINGS index_granularity = 100, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, add_minmax_index_for_numeric_columns = 0;
INSERT INTO t_in_order SELECT number, number % 1000 FROM numbers(100000);
INSERT INTO t_in_order_real SELECT * FROM t_in_order;

CREATE HYPOTHETICAL PROJECTION p_b ON t_in_order (SELECT a, b ORDER BY b);

SELECT '-- LIMIT BY in order: after the projection pass';
SELECT replaceRegexpAll(trim(explain), '\\s+', ' ')
FROM (EXPLAIN WHATIF SELECT a FROM t_in_order WHERE b = 42 LIMIT 1 BY a)
WHERE match(explain, '^ +(status|verdict|reason):');
SELECT a FROM t_in_order_real WHERE b = 42 LIMIT 1 BY a FORMAT Null SETTINGS log_comment = 'limit_by';

SELECT '-- aggregation in order: after the projection pass';
SELECT replaceRegexpAll(trim(explain), '\\s+', ' ')
FROM (EXPLAIN WHATIF SELECT a, count() FROM t_in_order WHERE b = 42 GROUP BY a)
WHERE match(explain, '^ +(status|verdict|reason):');
SELECT a, count() FROM t_in_order_real WHERE b = 42 GROUP BY a FORMAT Null SETTINGS log_comment = 'aggregation';

SELECT '-- ORDER BY in order: before the projection pass';
SELECT replaceRegexpAll(trim(explain), '\\s+', ' ')
FROM (EXPLAIN WHATIF SELECT a FROM t_in_order WHERE b = 42 ORDER BY a)
WHERE match(explain, '^ +(status|verdict|reason):');
SELECT a FROM t_in_order_real WHERE b = 42 ORDER BY a FORMAT Null SETTINGS log_comment = 'order_by';

SELECT '-- DISTINCT in order: before the projection pass';
SELECT replaceRegexpAll(trim(explain), '\\s+', ' ')
FROM (EXPLAIN WHATIF SELECT DISTINCT a FROM t_in_order WHERE b = 42)
WHERE match(explain, '^ +(status|verdict|reason):');
SELECT DISTINCT a FROM t_in_order_real WHERE b = 42 FORMAT Null SETTINGS log_comment = 'distinct';

SYSTEM FLUSH LOGS query_log;
SELECT '-- the projections that the twin table read';
SELECT log_comment, arrayMap(x -> splitByChar('.', x)[-1], projections)
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment IN ('limit_by', 'aggregation', 'order_by', 'distinct')
ORDER BY event_time_microseconds;
