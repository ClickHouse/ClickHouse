-- the optimizer weighs a projection on the parts of its own read, which keeps the parts that a deferred skip index removes later
-- EXPLAIN WHATIF gives the verdict of the optimizer, and the twin table with the real projections shows what the optimizer does

SET optimize_use_projections = 1, optimize_use_implicit_projections = 0, prefer_optimize_projection = 0, enable_parallel_replicas = 0;
SET use_skip_indexes = 1, use_skip_indexes_on_data_read = 1, optimize_projection_skip_index_ratio = 0.5, max_rows_to_read = 0;

-- the value 50 of c is in one granule of the first part, and the value 77 is in no granule
CREATE TABLE t_parts (a UInt64, b UInt64, c UInt64, INDEX idx_c c TYPE set(0) GRANULARITY 1)
    ENGINE = MergeTree PARTITION BY intDiv(a, 1000) ORDER BY a
    SETTINGS index_granularity = 10, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, add_minmax_index_for_numeric_columns = 0;
CREATE TABLE t_parts_real AS t_parts;
ALTER TABLE t_parts_real ADD PROJECTION p_b (SELECT a, b, c ORDER BY b), ADD PROJECTION p_c (SELECT c, count() GROUP BY c);
INSERT INTO t_parts SELECT number, number % 20, if(number = 3, 50, (number % 2) * 100) FROM numbers(2000);
INSERT INTO t_parts_real SELECT * FROM t_parts;
OPTIMIZE TABLE t_parts FINAL;
OPTIMIZE TABLE t_parts_real FINAL;

CREATE HYPOTHETICAL PROJECTION p_b ON t_parts (SELECT a, b, c ORDER BY b);

SELECT '-- the skip index removes one part of two';
SELECT replaceRegexpAll(trim(explain), '\\s+', ' ')
FROM (EXPLAIN WHATIF SELECT a FROM t_parts WHERE b = 3 AND c = 50)
WHERE match(explain, '^ +(parts|status|verdict|reason):');
SELECT a FROM t_parts_real WHERE b = 3 AND c = 50 FORMAT Null SETTINGS log_comment = 'one_part';

SELECT '-- the skip index removes all parts';
SELECT replaceRegexpAll(trim(explain), '\\s+', ' ')
FROM (EXPLAIN WHATIF SELECT a FROM t_parts WHERE b = 3 AND c = 77)
WHERE match(explain, '^ +(parts|status|verdict|reason):');
SELECT a FROM t_parts_real WHERE b = 3 AND c = 77 FORMAT Null SETTINGS log_comment = 'no_part';

DROP HYPOTHETICAL PROJECTION p_b ON t_parts;
CREATE HYPOTHETICAL PROJECTION p_c ON t_parts (SELECT c, count() GROUP BY c);

SELECT '-- an aggregate projection, the skip index removes all parts';
SELECT replaceRegexpAll(trim(explain), '\\s+', ' ')
FROM (EXPLAIN WHATIF SELECT c, count() FROM t_parts WHERE c = 77 GROUP BY c)
WHERE match(explain, '^ +(parts|status|verdict|reason):');
SELECT c, count() FROM t_parts_real WHERE c = 77 GROUP BY c FORMAT Null SETTINGS log_comment = 'aggregate_no_part';

SYSTEM FLUSH LOGS query_log;
SELECT '-- the projections that the twin table read';
SELECT log_comment, arrayMap(x -> splitByChar('.', x)[-1], projections)
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment IN ('one_part', 'no_part', 'aggregate_no_part')
ORDER BY event_time_microseconds;
