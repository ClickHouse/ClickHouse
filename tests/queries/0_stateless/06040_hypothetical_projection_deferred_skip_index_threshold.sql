-- the optimizer applies the deferred skip indexes of the base table only for a projection of more than
-- `optimize_projection_skip_index_ratio` of the marks of the base table, so the marks that a projection is compared with depend on its own marks
-- EXPLAIN WHATIF uses this rule at both ends of `marks_span`, and the twin table with the real projection shows what the optimizer does

SET optimize_use_projections = 1, optimize_use_implicit_projections = 0, prefer_optimize_projection = 0, enable_parallel_replicas = 0;
SET use_skip_indexes = 1, use_skip_indexes_on_data_read = 1, optimize_projection_skip_index_ratio = 0.5, max_rows_to_read = 0;

-- the base table has 2000 marks, so the threshold is 1000 marks
CREATE TABLE t_threshold (a UInt64, b UInt64, c UInt64, INDEX idx_c c TYPE minmax GRANULARITY 1)
    ENGINE = MergeTree ORDER BY a
    SETTINGS index_granularity = 10, index_granularity_bytes = 0, min_bytes_for_wide_part = 0;
CREATE TABLE t_threshold_real AS t_threshold;
ALTER TABLE t_threshold_real ADD PROJECTION p_b (SELECT a, b, c ORDER BY b);
INSERT INTO t_threshold SELECT number, intHash64(number) % 1000, number FROM numbers(20000);
INSERT INTO t_threshold_real SELECT * FROM t_threshold;
OPTIMIZE TABLE t_threshold FINAL;
OPTIMIZE TABLE t_threshold_real FINAL;

CREATE HYPOTHETICAL PROJECTION p_b ON t_threshold (SELECT a, b, c ORDER BY b);

-- the sample gives about 1000 marks, and the span is more than 100 marks to each side
SELECT '-- the threshold is in the span, the skip index leaves 1 mark';
SELECT replaceRegexpAll(trim(explain), '\\s+', ' ')
FROM (EXPLAIN WHATIF projection_scan_budget_rows = 300 SELECT a FROM t_threshold WHERE b < 510 AND c < 10)
WHERE match(explain, '^ +(verdict|reason):');
SELECT a FROM t_threshold_real WHERE b < 510 AND c < 10 FORMAT Null SETTINGS log_comment = 'skip_index_leaves_less';

SELECT '-- the threshold is in the span, the skip index leaves 1500 marks, which is more than the span';
SELECT replaceRegexpAll(trim(explain), '\\s+', ' ')
FROM (EXPLAIN WHATIF projection_scan_budget_rows = 300 SELECT a FROM t_threshold WHERE b < 510 AND c < 15000)
WHERE match(explain, '^ +verdict:');
SELECT a FROM t_threshold_real WHERE b < 510 AND c < 15000 FORMAT Null SETTINGS log_comment = 'skip_index_leaves_more';

SYSTEM FLUSH LOGS query_log;
SELECT '-- the projections that the twin table read';
SELECT log_comment, arrayMap(x -> splitByChar('.', x)[-1], projections)
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment IN ('skip_index_leaves_less', 'skip_index_leaves_more')
ORDER BY event_time_microseconds;
