-- the optimizer weighs a projection against a read of the table that defers the skip indexes to the data read
-- EXPLAIN WHATIF gives the verdict of the optimizer, and the twin table with the real projection shows what the optimizer does

SET optimize_use_projections = 1, optimize_use_implicit_projections = 0, prefer_optimize_projection = 0, enable_parallel_replicas = 0;
SET use_skip_indexes = 1, use_skip_indexes_on_data_read = 1, optimize_projection_skip_index_ratio = 0.5, max_rows_to_read = 0;

CREATE TABLE t_skip (a UInt64, b UInt64, c UInt64, INDEX idx_c c TYPE minmax GRANULARITY 1) ENGINE = MergeTree ORDER BY a
    SETTINGS index_granularity = 10, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, add_minmax_index_for_numeric_columns = 0;
CREATE TABLE t_skip_real (a UInt64, b UInt64, c UInt64, INDEX idx_c c TYPE minmax GRANULARITY 1, PROJECTION p_b (SELECT a, b, c ORDER BY b))
    ENGINE = MergeTree ORDER BY a
    SETTINGS index_granularity = 10, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, add_minmax_index_for_numeric_columns = 0;
INSERT INTO t_skip SELECT number, number % 20, number FROM numbers(20000);
INSERT INTO t_skip_real SELECT * FROM t_skip;

CREATE HYPOTHETICAL PROJECTION p_b ON t_skip (SELECT a, b, c ORDER BY b);

SELECT '-- few marks of the projection: the optimizer does not apply the skip index of the table';
SELECT replaceRegexpAll(trim(explain), '\\s+', ' ')
FROM (EXPLAIN WHATIF SELECT a FROM t_skip WHERE b = 3 AND c < 10)
WHERE match(explain, '^ +(status|verdict|reason):');
SELECT a FROM t_skip_real WHERE b = 3 AND c < 10 FORMAT Null SETTINGS log_comment = 'few_marks';

SELECT '-- many marks of the projection: the optimizer applies the skip index of the table';
SELECT replaceRegexpAll(trim(explain), '\\s+', ' ')
FROM (EXPLAIN WHATIF SELECT a FROM t_skip WHERE b < 15 AND c < 10)
WHERE match(explain, '^ +(status|verdict|reason):');
SELECT a FROM t_skip_real WHERE b < 15 AND c < 10 FORMAT Null SETTINGS log_comment = 'many_marks';

SELECT '-- the skip index is not deferred';
SELECT replaceRegexpAll(trim(explain), '\\s+', ' ')
FROM (EXPLAIN WHATIF SELECT a FROM t_skip WHERE b = 3 AND c < 10 SETTINGS use_skip_indexes_on_data_read = 0)
WHERE match(explain, '^ +(status|verdict|reason):');
SELECT a FROM t_skip_real WHERE b = 3 AND c < 10 FORMAT Null SETTINGS use_skip_indexes_on_data_read = 0, log_comment = 'not_deferred';

SYSTEM FLUSH LOGS query_log;
SELECT '-- the projections that the twin table read';
SELECT log_comment, arrayMap(x -> splitByChar('.', x)[-1], projections)
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment IN ('few_marks', 'many_marks', 'not_deferred')
ORDER BY event_time_microseconds;
