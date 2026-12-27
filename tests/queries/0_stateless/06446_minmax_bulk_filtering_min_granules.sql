-- Tags: no-parallel-replicas
-- no-parallel-replicas: the profile events of index analysis are checked on the executing replica.

-- Bulk `minmax` filtering builds an expression for the condition, which costs more than evaluating a few granules
-- one by one. `minmax_index_bulk_filtering_min_granules` keeps the parts with fewer granules on the scalar path.

SET secondary_indices_enable_bulk_filtering = 1, use_minmax_index_bulk_filtering = 1, use_skip_indexes_on_data_read = 0,
    use_query_condition_cache = 0, use_statistics_for_part_pruning = 0;

DROP TABLE IF EXISTS t_minmax_min_granules;

CREATE TABLE t_minmax_min_granules (k UInt64, v UInt64, INDEX idx_v v TYPE minmax GRANULARITY 1)
ENGINE = MergeTree ORDER BY k
SETTINGS index_granularity = 10, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

-- One part of 100 granules.
INSERT INTO t_minmax_min_granules SELECT number, number FROM numbers(1000);

SELECT count() FROM t_minmax_min_granules WHERE v < 25 SETTINGS minmax_index_bulk_filtering_min_granules = 101, log_comment = '06446_above';
SELECT count() FROM t_minmax_min_granules WHERE v < 25 SETTINGS minmax_index_bulk_filtering_min_granules = 100, log_comment = '06446_equal';

SYSTEM FLUSH LOGS query_log;

SELECT log_comment, ProfileEvents['IndexBulkFilteringEvaluatedGranules']
FROM system.query_log
WHERE current_database = currentDatabase() AND log_comment IN ('06446_above', '06446_equal') AND type = 'QueryFinish'
ORDER BY log_comment;

DROP TABLE t_minmax_min_granules;
