-- A projection with a smaller `index_granularity` that reads all the rows of the table costs exactly as many marks as the table,
-- so it must not win the tie by a rounding error. `EXPLAIN WHATIF` must price each layout of a projection by its own weight of a mark.

SET max_threads = 1, optimize_use_projections = 1, optimize_use_implicit_projections = 0, prefer_optimize_projection = 0,
    force_optimize_projection = 0, enable_parallel_replicas = 0, use_query_condition_cache = 0, optimize_move_to_prewhere = 0;

DROP TABLE IF EXISTS t_finer;
CREATE TABLE t_finer (a UInt64, b UInt64, PROJECTION p_b (SELECT a, b ORDER BY b) WITH SETTINGS (index_granularity = 1))
ENGINE = MergeTree ORDER BY a
SETTINGS index_granularity = 8192, index_granularity_bytes = '10Mi', min_bytes_for_wide_part = 0, add_minmax_index_for_numeric_columns = 0;
INSERT INTO t_finer SELECT number, number % 100 FROM numbers(100000);

-- the full scan reads the table
SELECT trim(explain) FROM (EXPLAIN projections = 1 SELECT sum(b) FROM t_finer WHERE a % 7 = 3) WHERE explain LIKE '%ReadFromMergeTree%';
-- a selective filter on the projection key reads the projection
SELECT trim(explain) FROM (EXPLAIN projections = 1 SELECT sum(a) FROM t_finer WHERE b = 3) WHERE explain LIKE '%ReadFromMergeTree%';
SELECT sum(b) FROM t_finer WHERE a % 7 = 3;

DROP TABLE t_finer;

DROP TABLE IF EXISTS t_est;
CREATE TABLE t_est (a UInt64, b UInt64) ENGINE = MergeTree ORDER BY a
SETTINGS index_granularity = 150, index_granularity_bytes = '10Mi', use_const_adaptive_granularity = 0, add_minmax_index_for_numeric_columns = 0,
    min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, merge_max_block_size = 150;

SYSTEM STOP MERGES t_est;
INSERT INTO t_est SELECT number, number % 100 FROM numbers(188);
INSERT INTO t_est SELECT number + 188, (number + 188) % 100 FROM numbers(188);
SYSTEM START MERGES t_est;
OPTIMIZE TABLE t_est FINAL;

CREATE HYPOTHETICAL PROJECTION p_b ON t_est (SELECT a, b ORDER BY b)
WITH SETTINGS (index_granularity = 100, min_bytes_for_wide_part = 1000000000, min_rows_for_wide_part = 1000000000);

-- the merged layout costs 5 marks of 2/3 and the materialized one 4 marks of 3/4, neither less than the 3 marks of the table
SELECT replaceRegexpAll(trim(explain), '\\s+', ' ') AS line
FROM (EXPLAIN WHATIF SELECT a, b FROM t_est WHERE a % 7 = 3)
WHERE match(line, '^(marks_span|verdict):');

DROP TABLE t_est;
