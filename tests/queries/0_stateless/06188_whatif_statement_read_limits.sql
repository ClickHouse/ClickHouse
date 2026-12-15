-- Tags: no-parallel-replicas, no-replicated-database
-- `max_rows_to_read` and `max_bytes_to_read` apply to the whole EXPLAIN WHATIF statement, and its candidates share the row limit

SET optimize_use_projections = 1, optimize_use_implicit_projections = 0, prefer_optimize_projection = 0, force_optimize_projection = 0,
    enable_parallel_replicas = 0, force_primary_key_reverse_order = 0, use_skip_indexes = 1;

DROP TABLE IF EXISTS t_limits;
CREATE TABLE t_limits (a UInt64, b UInt64, c UInt64) ENGINE = MergeTree ORDER BY a
    SETTINGS index_granularity = 10, index_granularity_bytes = 0, min_bytes_for_wide_part = 0,
             add_minmax_index_for_numeric_columns = 0, ratio_of_defaults_for_sparse_serialization = 1;
SYSTEM STOP MERGES t_limits;
-- 4 parts of 600 granules
INSERT INTO t_limits SELECT number, number % 100, number % 7 FROM numbers(6000);
INSERT INTO t_limits SELECT number, number % 100, number % 7 FROM numbers(6000);
INSERT INTO t_limits SELECT number, number % 100, number % 7 FROM numbers(6000);
INSERT INTO t_limits SELECT number, number % 100, number % 7 FROM numbers(6000);

CREATE HYPOTHETICAL INDEX idx_b ON t_limits (b) TYPE minmax GRANULARITY 1;
CREATE HYPOTHETICAL INDEX idx_c ON t_limits (c) TYPE minmax GRANULARITY 1;
CREATE HYPOTHETICAL PROJECTION p_b ON t_limits (SELECT a, b, c ORDER BY b);

-- each index reads 5600 baseline rows alone, and the projection 6000
SELECT '-- three candidates share max_rows_to_read';
SELECT replaceRegexpAll(trim(explain), '\\s+', ' ') AS line
FROM (EXPLAIN WHATIF SELECT a, b, c FROM t_limits WHERE a < 1400 AND b = 5 AND c = 3
      SETTINGS max_rows_to_read = 6000, merge_tree_min_rows_for_seek = 0, merge_tree_min_bytes_for_seek = 0)
WHERE match(explain, '^(With |\\(combined)|^ +empirical_status:')
SETTINGS log_comment = 'whatif_statement_read_limits_rows';

SYSTEM FLUSH LOGS query_log;
SELECT read_rows <= 6000
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = 'whatif_statement_read_limits_rows'
ORDER BY event_time_microseconds DESC
LIMIT 1;

SELECT '-- the reason names the share of the candidate';
SELECT replaceRegexpAll(trim(explain), '\\s+', ' ')
FROM (EXPLAIN WHATIF SELECT a, b, c FROM t_limits WHERE a < 20 AND b = 5 AND c = 3
      SETTINGS max_rows_to_read = 600, merge_tree_min_rows_for_seek = 0, merge_tree_min_bytes_for_seek = 0)
WHERE match(explain, '^(With |\\(combined)|^ +(empirical_status|empirical_reason):');

DROP HYPOTHETICAL INDEX idx_b ON t_limits;
DROP HYPOTHETICAL INDEX idx_c ON t_limits;

-- a full scan of the projection reads 576000 bytes
SELECT '-- one projection with max_bytes_to_read';
SELECT replaceRegexpAll(trim(explain), '\\s+', ' ')
FROM (EXPLAIN WHATIF SELECT a, b, c FROM t_limits WHERE a < 1400 AND b = 5 AND c = 3
      SETTINGS max_rows_to_read = 0, max_bytes_to_read = 1000000, merge_tree_min_rows_for_seek = 0, merge_tree_min_bytes_for_seek = 0)
WHERE match(explain, '^ +empirical_status:')
SETTINGS log_comment = 'whatif_statement_read_limits_bytes';

SYSTEM FLUSH LOGS query_log;
SELECT read_bytes <= 1000000
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = 'whatif_statement_read_limits_bytes'
ORDER BY event_time_microseconds DESC
LIMIT 1;

-- the second scan passes the bytes that the statement may read, so the third does not scan
SELECT '-- the projections share max_bytes_to_read, and a projection after the limit reads nothing';
CREATE HYPOTHETICAL PROJECTION p_c ON t_limits (SELECT a, b, c ORDER BY c);
SELECT explain FROM (EXPLAIN WHATIF SELECT a, b, c FROM t_limits WHERE a < 1400 AND b = 5 AND c = 3
      SETTINGS max_rows_to_read = 0, max_bytes_to_read = 1000000, merge_tree_min_rows_for_seek = 0, merge_tree_min_bytes_for_seek = 0)
SETTINGS log_comment = 'whatif_statement_read_limits_projections_without' FORMAT Null;
CREATE HYPOTHETICAL PROJECTION p_cb ON t_limits (SELECT a, b, c ORDER BY (c, b));
SELECT replaceRegexpAll(trim(explain), '\\s+', ' ')
FROM (EXPLAIN WHATIF SELECT a, b, c FROM t_limits WHERE a < 1400 AND b = 5 AND c = 3
      SETTINGS max_rows_to_read = 0, max_bytes_to_read = 1000000, merge_tree_min_rows_for_seek = 0, merge_tree_min_bytes_for_seek = 0)
WHERE match(explain, '^With |^ +(empirical_status|empirical_reason):');
SELECT explain FROM (EXPLAIN WHATIF SELECT a, b, c FROM t_limits WHERE a < 1400 AND b = 5 AND c = 3
      SETTINGS max_rows_to_read = 0, max_bytes_to_read = 1000000, merge_tree_min_rows_for_seek = 0, merge_tree_min_bytes_for_seek = 0)
SETTINGS log_comment = 'whatif_statement_read_limits_projections_with' FORMAT Null;

DROP HYPOTHETICAL PROJECTION p_b ON t_limits;
DROP HYPOTHETICAL PROJECTION p_c ON t_limits;
DROP HYPOTHETICAL PROJECTION p_cb ON t_limits;

SELECT '-- one candidate plans against the whole limit';
CREATE HYPOTHETICAL INDEX idx_b ON t_limits (b) TYPE minmax GRANULARITY 1;
SELECT replaceRegexpAll(trim(explain), '\\s+', ' ')
FROM (EXPLAIN WHATIF SELECT a, b, c FROM t_limits WHERE a < 1400 AND b = 5 AND c = 3
      SETTINGS max_rows_to_read = 6000, merge_tree_min_rows_for_seek = 0, merge_tree_min_bytes_for_seek = 0)
WHERE match(explain, '^With |^ +(status|marks|skip_ratio|empirical_status|sampled_marks):');

SELECT '-- with read_overflow_mode = break, an index after the byte limit reads nothing';
CREATE HYPOTHETICAL INDEX idx_c ON t_limits (c) TYPE minmax GRANULARITY 1;
SELECT explain FROM (EXPLAIN WHATIF SELECT a, b, c FROM t_limits WHERE a < 1400 AND b = 5 AND c = 3
      SETTINGS max_rows_to_read = 0, max_bytes_to_read = 60000, read_overflow_mode = 'break',
               merge_tree_min_rows_for_seek = 0, merge_tree_min_bytes_for_seek = 0)
SETTINGS log_comment = 'whatif_statement_read_limits_indexes_without' FORMAT Null;
CREATE HYPOTHETICAL INDEX idx_c2 ON t_limits (c) TYPE minmax GRANULARITY 2;
SELECT replaceRegexpAll(trim(explain), '\\s+', ' ')
FROM (EXPLAIN WHATIF SELECT a, b, c FROM t_limits WHERE a < 1400 AND b = 5 AND c = 3
      SETTINGS max_rows_to_read = 0, max_bytes_to_read = 60000, read_overflow_mode = 'break',
               merge_tree_min_rows_for_seek = 0, merge_tree_min_bytes_for_seek = 0)
WHERE match(explain, '^(With |\\(combined)|^ +(empirical_status|empirical_reason):');
SELECT explain FROM (EXPLAIN WHATIF SELECT a, b, c FROM t_limits WHERE a < 1400 AND b = 5 AND c = 3
      SETTINGS max_rows_to_read = 0, max_bytes_to_read = 60000, read_overflow_mode = 'break',
               merge_tree_min_rows_for_seek = 0, merge_tree_min_bytes_for_seek = 0)
SETTINGS log_comment = 'whatif_statement_read_limits_indexes_with' FORMAT Null;
DROP HYPOTHETICAL INDEX idx_c ON t_limits;
DROP HYPOTHETICAL INDEX idx_c2 ON t_limits;

-- one index scan reads 44800 bytes, so the index uses up max_bytes_to_read exactly
SELECT '-- with read_overflow_mode = break, a projection after an index that used up max_bytes_to_read reads nothing';
SELECT explain FROM (EXPLAIN WHATIF SELECT a, b, c FROM t_limits WHERE a < 1400 AND b = 5 AND c = 3
      SETTINGS max_rows_to_read = 0, max_bytes_to_read = 44800, read_overflow_mode = 'break',
               merge_tree_min_rows_for_seek = 0, merge_tree_min_bytes_for_seek = 0)
SETTINGS log_comment = 'whatif_statement_read_limits_exact_without' FORMAT Null;
CREATE HYPOTHETICAL PROJECTION p_b ON t_limits (SELECT a, b, c ORDER BY b);
SELECT replaceRegexpAll(trim(explain), '\\s+', ' ')
FROM (EXPLAIN WHATIF SELECT a, b, c FROM t_limits WHERE a < 1400 AND b = 5 AND c = 3
      SETTINGS max_rows_to_read = 0, max_bytes_to_read = 44800, read_overflow_mode = 'break',
               merge_tree_min_rows_for_seek = 0, merge_tree_min_bytes_for_seek = 0)
WHERE match(explain, '^With |^ +(empirical_status|empirical_reason):');
SELECT explain FROM (EXPLAIN WHATIF SELECT a, b, c FROM t_limits WHERE a < 1400 AND b = 5 AND c = 3
      SETTINGS max_rows_to_read = 0, max_bytes_to_read = 44800, read_overflow_mode = 'break',
               merge_tree_min_rows_for_seek = 0, merge_tree_min_bytes_for_seek = 0)
SETTINGS log_comment = 'whatif_statement_read_limits_exact_with' FORMAT Null;
DROP HYPOTHETICAL PROJECTION p_b ON t_limits;

-- the first block of a scan of idx_c would go past the limit, which fails the statement with read_overflow_mode = throw
SELECT '-- an index after an index that used up max_bytes_to_read reads nothing';
CREATE HYPOTHETICAL INDEX idx_c ON t_limits (c) TYPE minmax GRANULARITY 1;
SELECT replaceRegexpAll(trim(explain), '\\s+', ' ')
FROM (EXPLAIN WHATIF SELECT a, b, c FROM t_limits WHERE a < 1400 AND b = 5 AND c = 3
      SETTINGS max_rows_to_read = 0, max_bytes_to_read = 44800, read_overflow_mode = 'throw',
               merge_tree_min_rows_for_seek = 0, merge_tree_min_bytes_for_seek = 0)
WHERE match(explain, '^(With |\\(combined)|^ +(empirical_status|empirical_reason):');
DROP HYPOTHETICAL INDEX idx_c ON t_limits;

SELECT '-- the statement scans the same rows with and without the candidate after the limit';
SYSTEM FLUSH LOGS query_log;
SELECT replaceRegexpOne(log_comment, '_with(out)?$', '') AS pair, count() = 2 AND uniqExact(read_rows - result_rows) = 1
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish'
    AND log_comment IN ('whatif_statement_read_limits_projections_without', 'whatif_statement_read_limits_projections_with',
                        'whatif_statement_read_limits_indexes_without', 'whatif_statement_read_limits_indexes_with',
                        'whatif_statement_read_limits_exact_without', 'whatif_statement_read_limits_exact_with')
GROUP BY pair
ORDER BY pair;

-- the set of the `IN` subquery reads 11200 bytes and each index scan 44800, so the statement reads 100800 bytes
SELECT '-- the reads of the statement before the estimates count, here the set of an IN subquery';
CREATE HYPOTHETICAL INDEX idx_c ON t_limits (c) TYPE minmax GRANULARITY 1;
EXPLAIN WHATIF SELECT a, b, c FROM t_limits WHERE a IN (SELECT number FROM numbers(1400)) AND b = 5 AND c = 3
    SETTINGS max_rows_to_read = 0, max_bytes_to_read = 95000, rewrite_in_to_join = 0,
             merge_tree_min_rows_for_seek = 0, merge_tree_min_bytes_for_seek = 0
FORMAT Null; -- { serverError TOO_MANY_BYTES }
SELECT replaceRegexpAll(trim(explain), '\\s+', ' ')
FROM (EXPLAIN WHATIF SELECT a, b, c FROM t_limits WHERE a IN (SELECT number FROM numbers(1400)) AND b = 5 AND c = 3
      SETTINGS max_rows_to_read = 0, max_bytes_to_read = 101000, rewrite_in_to_join = 0,
               merge_tree_min_rows_for_seek = 0, merge_tree_min_bytes_for_seek = 0)
WHERE match(explain, '^(With |\\(combined)|^ +empirical_status:');

-- the set reads 1400 rows, so each index plans against (6900 - 1400) / 2 rows, not 6900 / 2
SELECT '-- the candidates share the rows that remain after the reads before the estimates';
SELECT replaceRegexpAll(trim(explain), '\\s+', ' ')
FROM (EXPLAIN WHATIF SELECT a, b, c FROM t_limits WHERE a IN (SELECT number FROM numbers(1400)) AND b = 5 AND c = 3
      SETTINGS max_rows_to_read = 6900, read_overflow_mode = 'break', rewrite_in_to_join = 0,
               merge_tree_min_rows_for_seek = 0, merge_tree_min_bytes_for_seek = 0)
WHERE match(explain, '^(With |\\(combined)|^ +empirical_status:');
SELECT explain FROM (EXPLAIN WHATIF SELECT a, b, c FROM t_limits WHERE a IN (SELECT number FROM numbers(1400)) AND b = 5 AND c = 3
      SETTINGS max_rows_to_read = 6900, read_overflow_mode = 'break', rewrite_in_to_join = 0,
               merge_tree_min_rows_for_seek = 0, merge_tree_min_bytes_for_seek = 0)
SETTINGS log_comment = 'whatif_statement_read_limits_rows_before' FORMAT Null;
SYSTEM FLUSH LOGS query_log;
SELECT read_rows - result_rows <= 6900
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = 'whatif_statement_read_limits_rows_before'
ORDER BY event_time_microseconds DESC
LIMIT 1;

-- the set reads 50 rows and each index 200, so the share of each is (300 - 50) / 2 rows, and with one index 200 - 50
SELECT '-- the reason names the rows that the statement read before the estimates';
SELECT replaceRegexpAll(trim(explain), '\\s+', ' ')
FROM (EXPLAIN WHATIF SELECT a, b, c FROM t_limits WHERE a IN (SELECT number FROM numbers(50)) AND b = 5 AND c = 3
      SETTINGS max_rows_to_read = 300, rewrite_in_to_join = 0, merge_tree_min_rows_for_seek = 0, merge_tree_min_bytes_for_seek = 0)
WHERE match(explain, '^(With |\\(combined)|^ +empirical_reason:');
DROP HYPOTHETICAL INDEX idx_c ON t_limits;
SELECT replaceRegexpAll(trim(explain), '\\s+', ' ')
FROM (EXPLAIN WHATIF SELECT a, b, c FROM t_limits WHERE a IN (SELECT number FROM numbers(50)) AND b = 5 AND c = 3
      SETTINGS max_rows_to_read = 200, rewrite_in_to_join = 0, merge_tree_min_rows_for_seek = 0, merge_tree_min_bytes_for_seek = 0)
WHERE match(explain, '^(With |\\(combined)|^ +empirical_reason:');

-- each index reads 5600 rows, so the two use up max_rows_to_read = 11200 exactly
SELECT '-- with read_overflow_mode = break, the candidates that use up max_rows_to_read exactly get estimates in any order';
CREATE HYPOTHETICAL INDEX idx_c ON t_limits (c) TYPE minmax GRANULARITY 1;
SELECT replaceRegexpAll(trim(explain), '\\s+', ' ')
FROM (EXPLAIN WHATIF SELECT a, b, c FROM t_limits WHERE a < 1400 AND b = 5 AND c = 3
      SETTINGS max_rows_to_read = 11200, read_overflow_mode = 'break', merge_tree_min_rows_for_seek = 0, merge_tree_min_bytes_for_seek = 0)
WHERE match(explain, '^(With |\\(combined)|^ +empirical_status:');
DROP HYPOTHETICAL INDEX idx_b ON t_limits;
CREATE HYPOTHETICAL INDEX idx_b ON t_limits (b) TYPE minmax GRANULARITY 1;
SELECT replaceRegexpAll(trim(explain), '\\s+', ' ')
FROM (EXPLAIN WHATIF SELECT a, b, c FROM t_limits WHERE a < 1400 AND b = 5 AND c = 3
      SETTINGS max_rows_to_read = 11200, read_overflow_mode = 'break', merge_tree_min_rows_for_seek = 0, merge_tree_min_bytes_for_seek = 0)
WHERE match(explain, '^(With |\\(combined)|^ +empirical_status:');

-- the first table of the join reads 2000 rows before the statement runs, so counting them would make both indexes sample
SELECT '-- the reads of an outer query before the statement do not count';
SELECT replaceRegexpAll(trim(e.explain), '\\s+', ' ')
FROM (SELECT (SELECT sum(number) FROM numbers(2000)) AS s) AS x,
     (EXPLAIN WHATIF SELECT a, b, c FROM t_limits WHERE a < 1400 AND b = 5 AND c = 3
      SETTINGS max_rows_to_read = 11300, merge_tree_min_rows_for_seek = 0, merge_tree_min_bytes_for_seek = 0) AS e
WHERE x.s > 0 AND match(e.explain, '^(With |\\(combined)|^ +empirical_status:');
DROP HYPOTHETICAL INDEX idx_c ON t_limits;

-- the scan of one part reads 1400 rows of 8 bytes, and three parts are left
SELECT '-- with read_overflow_mode = break, an index scan that reaches max_bytes_to_read with parts left stops there';
SELECT replaceRegexpAll(trim(explain), '\\s+', ' ')
FROM (EXPLAIN WHATIF SELECT a, b, c FROM t_limits WHERE a < 1400 AND b = 5 AND c = 3
      SETTINGS max_rows_to_read = 0, max_bytes_to_read = 11200, read_overflow_mode = 'break',
               merge_tree_min_rows_for_seek = 0, merge_tree_min_bytes_for_seek = 0)
WHERE match(explain, '^With |^ +(empirical_status|empirical_reason):');
SELECT explain FROM (EXPLAIN WHATIF SELECT a, b, c FROM t_limits WHERE a < 1400 AND b = 5 AND c = 3
      SETTINGS max_rows_to_read = 0, max_bytes_to_read = 11200, read_overflow_mode = 'break',
               merge_tree_min_rows_for_seek = 0, merge_tree_min_bytes_for_seek = 0)
SETTINGS log_comment = 'whatif_statement_read_limits_stop_at_limit' FORMAT Null;
SYSTEM FLUSH LOGS query_log;
SELECT read_rows - result_rows
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = 'whatif_statement_read_limits_stop_at_limit'
ORDER BY event_time_microseconds DESC
LIMIT 1;

-- idx_b scans 560 of 2400 marks, as when it is the only candidate
SELECT '-- a candidate that is not applicable takes no share of max_rows_to_read';
CREATE HYPOTHETICAL INDEX idx_a3 ON t_limits (a % 3) TYPE minmax GRANULARITY 1;
CREATE HYPOTHETICAL PROJECTION p_ab ON t_limits (SELECT a, b ORDER BY b);
SELECT replaceRegexpAll(trim(explain), '\\s+', ' ')
FROM (EXPLAIN WHATIF SELECT a, b, c FROM t_limits WHERE a < 1400 AND b = 5 AND c = 3
      SETTINGS max_rows_to_read = 6000, merge_tree_min_rows_for_seek = 0, merge_tree_min_bytes_for_seek = 0)
WHERE match(explain, '^With |^ +(status|empirical_status|sampled_marks):');
DROP HYPOTHETICAL INDEX idx_a3 ON t_limits;
DROP HYPOTHETICAL PROJECTION p_ab ON t_limits;

-- the estimate of idx_b does not scan with a seek gap, so p_b samples 600 of 2400 marks, as when it is the only candidate
SELECT '-- a candidate whose estimate does not scan takes no share of max_rows_to_read';
CREATE HYPOTHETICAL PROJECTION p_b ON t_limits (SELECT a, b, c ORDER BY b);
SELECT replaceRegexpAll(trim(explain), '\\s+', ' ')
FROM (EXPLAIN WHATIF SELECT a, b, c FROM t_limits WHERE a < 1400 AND b = 5 AND c = 3
      SETTINGS max_rows_to_read = 6000, merge_tree_min_rows_for_seek = 1, merge_tree_min_bytes_for_seek = 0)
WHERE match(explain, '^With |^ +(status|empirical_status|sampled_marks):');
DROP HYPOTHETICAL PROJECTION p_b ON t_limits;

-- p_agg would sample its 24000 rows even with the whole limit, and an aggregate projection is not estimated from a sample,
-- so idx_b scans 560 of 2400 marks, as when it is the only candidate
SELECT '-- a candidate whose estimate would not scan as the only candidate takes no share of max_rows_to_read';
CREATE HYPOTHETICAL PROJECTION p_agg ON t_limits (SELECT a, b, c, count() GROUP BY a, b, c);
SELECT replaceRegexpAll(trim(explain), '\\s+', ' ')
FROM (EXPLAIN WHATIF SELECT a, b, c, count() FROM t_limits WHERE a < 1400 AND b = 5 AND c = 3 GROUP BY a, b, c
      SETTINGS max_rows_to_read = 6000, merge_tree_min_rows_for_seek = 0, merge_tree_min_bytes_for_seek = 0)
WHERE match(explain, '^With |^ +(status|empirical_status|sampled_marks):');
DROP HYPOTHETICAL PROJECTION p_agg ON t_limits;

DROP HYPOTHETICAL INDEX idx_b ON t_limits;
DROP TABLE t_limits;

-- the existing index idx_c leaves the baseline no granules, so the estimate of idx_nb reads nothing,
-- and p_nb samples 200 of 200 marks, as when it is the only candidate
SELECT '-- a candidate whose baseline has no granules takes no share of max_rows_to_read';
DROP TABLE IF EXISTS t_no_granules;
CREATE TABLE t_no_granules (a UInt64, b UInt64, c UInt64, INDEX idx_c c TYPE set(0) GRANULARITY 1)
    ENGINE = MergeTree PARTITION BY intDiv(a, 1000) ORDER BY a
    SETTINGS index_granularity = 10, index_granularity_bytes = 0, min_bytes_for_wide_part = 0,
             add_minmax_index_for_numeric_columns = 0;
INSERT INTO t_no_granules SELECT number, number % 20, (number % 2) * 100 FROM numbers(2000);
CREATE HYPOTHETICAL PROJECTION p_nb ON t_no_granules (SELECT a, b, c ORDER BY b);
CREATE HYPOTHETICAL INDEX idx_nb ON t_no_granules (b) TYPE minmax GRANULARITY 1;
SELECT replaceRegexpAll(trim(explain), '\\s+', ' ')
FROM (EXPLAIN WHATIF SELECT a FROM t_no_granules WHERE b = 3 AND c = 77
      SETTINGS max_rows_to_read = 2000, read_overflow_mode = 'break', use_skip_indexes_on_data_read = 1,
               merge_tree_min_rows_for_seek = 0, merge_tree_min_bytes_for_seek = 0)
WHERE match(explain, '^With |^ +(status|empirical_status|empirical_reason|sampled_marks):');
DROP TABLE t_no_granules;

-- without PREWHERE the baseline does not need the set of the IN subquery: the plan of p1 with its scenario builds it after the scan of p1,
-- and the 600 rows of 8 bytes of the set count for the scan of p2. A scan reads 1000 rows of 16 bytes, or a sample of 500 rows
SELECT '-- the reads of a set that the estimates build count';
DROP TABLE IF EXISTS t_sets;
CREATE TABLE t_sets (a UInt64, b UInt64) ENGINE = MergeTree ORDER BY a
    SETTINGS index_granularity = 10, index_granularity_bytes = 0, min_bytes_for_wide_part = 0,
             add_minmax_index_for_numeric_columns = 0, ratio_of_defaults_for_sparse_serialization = 1;
INSERT INTO t_sets SELECT number, number % 100 FROM numbers(1000);
CREATE HYPOTHETICAL PROJECTION p1 ON t_sets (SELECT a, b ORDER BY b);
CREATE HYPOTHETICAL PROJECTION p2 ON t_sets (SELECT a, b ORDER BY b);
SELECT replaceRegexpAll(trim(explain), '\\s+', ' ')
FROM (EXPLAIN WHATIF SELECT a, b FROM t_sets WHERE a < 600 AND b IN (SELECT number FROM numbers(600))
      SETTINGS max_rows_to_read = 0, max_bytes_to_read = 34000, optimize_move_to_prewhere = 0, rewrite_in_to_join = 0,
               merge_tree_min_rows_for_seek = 0, merge_tree_min_bytes_for_seek = 0)
WHERE match(explain, '^With |^ +(empirical_status|empirical_reason):');
SELECT replaceRegexpAll(trim(explain), '\\s+', ' ')
FROM (EXPLAIN WHATIF SELECT a, b FROM t_sets WHERE a < 600 AND b IN (SELECT number FROM numbers(600))
      SETTINGS max_rows_to_read = 1200, read_overflow_mode = 'break', optimize_move_to_prewhere = 0, rewrite_in_to_join = 0,
               merge_tree_min_rows_for_seek = 0, merge_tree_min_bytes_for_seek = 0)
WHERE match(explain, '^With |^ +(empirical_status|empirical_reason):');
DROP TABLE t_sets;
