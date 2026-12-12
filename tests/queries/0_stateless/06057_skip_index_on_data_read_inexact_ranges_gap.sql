-- The exact count optimization removes the exact ranges from the ranges to read, which leaves small gaps
-- between the remaining inexact ranges. The skip index applied at data read time merged the selected ranges
-- across such a gap (of at most `merge_tree_min_rows_for_seek` rows), so it returned more marks than it was given.

DROP TABLE IF EXISTS t_skip_index_inexact_ranges_gap;

CREATE TABLE t_skip_index_inexact_ranges_gap
(
    a UInt32,
    b UInt32,
    INDEX idx_b b TYPE minmax GRANULARITY 1
)
ENGINE = MergeTree ORDER BY (a, b)
SETTINGS index_granularity = 2, index_granularity_bytes = '10Mi', add_minmax_index_for_numeric_columns = 0;

INSERT INTO t_skip_index_inexact_ranges_gap SELECT 1, number FROM numbers(100);

SET optimize_use_projections = 1, optimize_use_implicit_projections = 1;
SET use_skip_indexes = 1, use_skip_indexes_on_data_read = 1, use_query_condition_cache = 0;
-- `max_rows_to_read` with `read_overflow_mode = 'throw'` (set by the CI config) disables `use_skip_indexes_on_data_read`.
SET max_rows_to_read = 0;
SET merge_tree_min_bytes_for_seek = 0;
-- With parallel replicas the marks are split between replicas, so `SelectedMarks` of the initial query varies between runs.
SET enable_parallel_replicas = 0;

-- The primary key selects the marks 5..13; the marks 6, 7, 11, 12 match exactly and are counted without reading,
-- the index drops the mark 9, so the marks 5, 8, 10, 13 remain to be read. With a seek threshold of 4 marks, the mark 9
-- is read again to avoid a seek (it is one of the given marks), but the exactly counted marks 6, 7, 11, 12 are not.
SELECT count() FROM t_skip_index_inexact_ranges_gap WHERE (b BETWEEN 11 AND 16) OR (b BETWEEN 21 AND 26)
SETTINGS merge_tree_min_rows_for_seek = 0, log_comment = '06057_no_seek';

SELECT count() FROM t_skip_index_inexact_ranges_gap WHERE (b BETWEEN 11 AND 16) OR (b BETWEEN 21 AND 26)
SETTINGS merge_tree_min_rows_for_seek = 8, log_comment = '06057_seek';

SYSTEM FLUSH LOGS query_log;

SELECT log_comment, ProfileEvents['SelectedMarks']
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment IN ('06057_no_seek', '06057_seek')
ORDER BY log_comment;

DROP TABLE t_skip_index_inexact_ranges_gap;
-- Temporary line to make the flaky check run this test.
