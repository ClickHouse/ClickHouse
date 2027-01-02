-- The optimizer applies the deferred skip indexes of the base table only for a projection with a cost of more than
-- `optimize_projection_skip_index_ratio` of the marks of the base table. The cost of a projection with a smaller
-- `index_granularity` is fractional, so `EXPLAIN WHATIF` must compare it with the fractional threshold, not a truncated one.

SET optimize_projection_skip_index_ratio = 0.74, use_skip_indexes = 1, use_skip_indexes_on_data_read = 1;
SET optimize_use_projections = 1, optimize_use_implicit_projections = 0, prefer_optimize_projection = 0, enable_parallel_replicas = 0, force_optimize_projection = 0;

CREATE TABLE history_est (p UInt8, a UInt64, b UInt64, INDEX idx_b b TYPE minmax GRANULARITY 1) ENGINE = MergeTree PARTITION BY p ORDER BY a
    SETTINGS index_granularity = 150, index_granularity_bytes = '10Mi', use_const_adaptive_granularity = 0, add_minmax_index_for_numeric_columns = 0,
        min_bytes_for_wide_part = 1000000000, min_rows_for_wide_part = 1000000000, merge_max_block_size = 150;

SYSTEM STOP MERGES history_est;
INSERT INTO history_est SELECT p, number, number + p * 50 FROM numbers(150) ARRAY JOIN [0, 1] AS p;
INSERT INTO history_est SELECT p, number + 150, number + 150 + p * 50 FROM numbers(150) ARRAY JOIN [0, 1] AS p;
SYSTEM START MERGES history_est;
OPTIMIZE TABLE history_est FINAL;

CREATE HYPOTHETICAL PROJECTION p_b ON history_est (SELECT p, a, b ORDER BY b) WITH SETTINGS (index_granularity = 100);

-- the base table reads 4 marks, so the threshold is 2.96 marks, and every layout of `marks_span` costs less
SELECT replaceRegexpAll(trim(explain), '\\s+', ' ') AS line
FROM (EXPLAIN WHATIF SELECT p, a, b FROM history_est WHERE b = 250)
WHERE match(line, '^(marks_span|verdict):');

DROP TABLE history_est;
