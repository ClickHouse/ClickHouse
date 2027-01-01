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
DROP HYPOTHETICAL PROJECTION p_b ON t_limits;

-- 4 parts of 60 granules, so a full scan of a projection reads 57600 bytes
DROP TABLE IF EXISTS t_bytes;
CREATE TABLE t_bytes (a UInt64, b UInt64, c UInt64) ENGINE = MergeTree ORDER BY a
    SETTINGS index_granularity = 10, index_granularity_bytes = 0, min_bytes_for_wide_part = 0,
             add_minmax_index_for_numeric_columns = 0, ratio_of_defaults_for_sparse_serialization = 1;
SYSTEM STOP MERGES t_bytes;
INSERT INTO t_bytes SELECT number, number % 100, number % 7 FROM numbers(600);
INSERT INTO t_bytes SELECT number, number % 100, number % 7 FROM numbers(600);
INSERT INTO t_bytes SELECT number, number % 100, number % 7 FROM numbers(600);
INSERT INTO t_bytes SELECT number, number % 100, number % 7 FROM numbers(600);
CREATE HYPOTHETICAL PROJECTION p_b ON t_bytes (SELECT a, b, c ORDER BY b);

SELECT '-- one projection with max_bytes_to_read';
SELECT replaceRegexpAll(trim(explain), '\\s+', ' ')
FROM (EXPLAIN WHATIF SELECT a, b, c FROM t_bytes WHERE a < 140 AND b = 5 AND c = 3
      SETTINGS max_rows_to_read = 0, max_bytes_to_read = 100000, merge_tree_min_rows_for_seek = 0, merge_tree_min_bytes_for_seek = 0)
WHERE match(explain, '^ +empirical_status:')
SETTINGS log_comment = 'whatif_statement_read_limits_bytes';

SYSTEM FLUSH LOGS query_log;
SELECT read_bytes <= 100000
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = 'whatif_statement_read_limits_bytes'
ORDER BY event_time_microseconds DESC
LIMIT 1;

-- the second scan passes the bytes that the statement may read, so the third does not scan
SELECT '-- the projections share max_bytes_to_read, and a projection after the limit reads nothing';
CREATE HYPOTHETICAL PROJECTION p_c ON t_bytes (SELECT a, b, c ORDER BY c);
SELECT explain FROM (EXPLAIN WHATIF SELECT a, b, c FROM t_bytes WHERE a < 140 AND b = 5 AND c = 3
      SETTINGS max_rows_to_read = 0, max_bytes_to_read = 100000, merge_tree_min_rows_for_seek = 0, merge_tree_min_bytes_for_seek = 0)
SETTINGS log_comment = 'whatif_statement_read_limits_projections_without' FORMAT Null;
CREATE HYPOTHETICAL PROJECTION p_cb ON t_bytes (SELECT a, b, c ORDER BY (c, b));
SELECT replaceRegexpAll(trim(explain), '\\s+', ' ')
FROM (EXPLAIN WHATIF SELECT a, b, c FROM t_bytes WHERE a < 140 AND b = 5 AND c = 3
      SETTINGS max_rows_to_read = 0, max_bytes_to_read = 100000, merge_tree_min_rows_for_seek = 0, merge_tree_min_bytes_for_seek = 0)
WHERE match(explain, '^With |^ +(empirical_status|empirical_reason):');
SELECT explain FROM (EXPLAIN WHATIF SELECT a, b, c FROM t_bytes WHERE a < 140 AND b = 5 AND c = 3
      SETTINGS max_rows_to_read = 0, max_bytes_to_read = 100000, merge_tree_min_rows_for_seek = 0, merge_tree_min_bytes_for_seek = 0)
SETTINGS log_comment = 'whatif_statement_read_limits_projections_with' FORMAT Null;

DROP TABLE t_bytes;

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

DROP HYPOTHETICAL INDEX idx_b ON t_limits;
DROP TABLE t_limits;
