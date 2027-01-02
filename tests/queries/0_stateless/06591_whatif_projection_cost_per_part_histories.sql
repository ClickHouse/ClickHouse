-- Parts have their own projection histories, so `EXPLAIN WHATIF` bounds the cost of a projection with a smaller
-- `index_granularity` over each layout of each part, like `marks_span`. Here the projection wins when every partition is
-- merged, and ties with the table (and loses) when only partition 2 has a materialized projection, with the same marks.
-- The implicit minmax indices would give the projection its own skip indexes, which `EXPLAIN WHATIF` does not estimate.
-- A vertical merge leaves other granules, so the test keeps the horizontal one.

SET max_threads = 1, optimize_use_projections = 1, optimize_use_implicit_projections = 0, prefer_optimize_projection = 0,
    force_optimize_projection = 0, enable_parallel_replicas = 0, use_query_condition_cache = 0, mutations_sync = 1,
    max_rows_to_read = 0, max_rows_to_read_leaf = 0;

DROP TABLE IF EXISTS hist_cost_est;
DROP TABLE IF EXISTS hist_cost_real;
CREATE TABLE hist_cost_est (p UInt8, a UInt64, b Int64)
ENGINE = MergeTree PARTITION BY p ORDER BY a
SETTINGS index_granularity = 150, index_granularity_bytes = '10Mi', use_const_adaptive_granularity = 0,
    add_minmax_index_for_numeric_columns = 0, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, merge_max_block_size = 150,
    enable_vertical_merge_algorithm = 0;
CREATE TABLE hist_cost_real AS hist_cost_est;
ALTER TABLE hist_cost_real ADD PROJECTION p_b (SELECT p, a, b ORDER BY b)
    WITH SETTINGS (index_granularity = 100, min_bytes_for_wide_part = 1000000000, min_rows_for_wide_part = 1000000000);
SYSTEM STOP MERGES hist_cost_est;
SYSTEM STOP MERGES hist_cost_real;
INSERT INTO hist_cost_est
SELECT 0, number * 2, toInt64(number) * 2 FROM numbers(308)
UNION ALL SELECT 1, number * 2, toInt64(number) * 2 - 211 FROM numbers(424)
UNION ALL SELECT 2, number * 2, toInt64(number) * 2 - 186 FROM numbers(125);
INSERT INTO hist_cost_est
SELECT 0, number * 2 + 1, toInt64(number) * 2 + 1 FROM numbers(308)
UNION ALL SELECT 1, number * 2 + 1, toInt64(number) * 2 - 210 FROM numbers(423)
UNION ALL SELECT 2, number * 2 + 1, toInt64(number) * 2 - 185 FROM numbers(124);
INSERT INTO hist_cost_real SELECT * FROM hist_cost_est WHERE a % 2 = 0;
INSERT INTO hist_cost_real SELECT * FROM hist_cost_est WHERE a % 2 = 1;
SYSTEM START MERGES hist_cost_est;
SYSTEM START MERGES hist_cost_real;
OPTIMIZE TABLE hist_cost_est FINAL;
OPTIMIZE TABLE hist_cost_real FINAL;

CREATE HYPOTHETICAL PROJECTION p_b ON hist_cost_est (SELECT p, a, b ORDER BY b)
    WITH SETTINGS (index_granularity = 100, min_bytes_for_wide_part = 1000000000, min_rows_for_wide_part = 1000000000);
SELECT replaceRegexpAll(trim(explain), '\\s+', ' ') AS line
FROM (EXPLAIN WHATIF SELECT p, a, b FROM hist_cost_est WHERE b >= 0)
WHERE match(line, '^(marks_span|verdict):');

-- all the partitions merged: the projection is read
SELECT extract(explain, 'ReadFromMergeTree.*') FROM (EXPLAIN SELECT p, a, b FROM hist_cost_real WHERE b >= 0) WHERE explain LIKE '%ReadFromMergeTree%';
-- only partition 2 with a materialized projection: the table is read
ALTER TABLE hist_cost_real CLEAR PROJECTION p_b IN PARTITION 2;
ALTER TABLE hist_cost_real MATERIALIZE PROJECTION p_b IN PARTITION 2;
SELECT extract(explain, 'ReadFromMergeTree.*') FROM (EXPLAIN SELECT p, a, b FROM hist_cost_real WHERE b >= 0) WHERE explain LIKE '%ReadFromMergeTree%';

DROP TABLE hist_cost_real;
DROP TABLE hist_cost_est;
