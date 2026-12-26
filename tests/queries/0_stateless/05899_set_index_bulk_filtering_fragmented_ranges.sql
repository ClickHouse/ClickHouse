-- Tags: no-parallel-replicas
-- no-parallel-replicas: the profile events of index analysis are checked on the executing replica.

-- Bulk filtering of skip indexes evaluates the granules in batches, and a batch must not be tied to one
-- mark range. An earlier index leaves here 500 ranges of one granule each. The next index must
-- still evaluate its condition a few times, not 500 times, and map the granules back to the right marks.

-- The parts of this test are small, so evaluate them in batches as well.
SET minmax_index_bulk_filtering_min_granules = 0;

SET use_skip_indexes_on_data_read = 0, use_query_condition_cache = 0, use_statistics_for_part_pruning = 0;
SET use_skip_indexes_for_disjunctions = 0, merge_tree_min_rows_for_seek = 0, merge_tree_min_bytes_for_seek = 0;

DROP TABLE IF EXISTS t_bulk_fragmented;
CREATE TABLE t_bulk_fragmented
(
    k UInt64,
    a UInt64,
    b UInt64,
    c UInt64,
    INDEX idx_a a TYPE minmax GRANULARITY 1,
    INDEX idx_b b TYPE set(100) GRANULARITY 1,
    INDEX idx_c c TYPE minmax GRANULARITY 1
)
ENGINE = MergeTree ORDER BY k
SETTINGS index_granularity = 8, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, add_minmax_index_for_numeric_columns = 0;

-- Granule `g` holds `a = g % 2`, `b = g % 7` and `c` in `[8 * g, 8 * g + 7]`.
INSERT INTO t_bulk_fragmented SELECT number, intDiv(number, 8) % 2, intDiv(number, 8) % 7, number FROM numbers(8000);
OPTIMIZE TABLE t_bulk_fragmented FINAL;

-- `idx_a` keeps every second granule; `idx_b` (set) then works on 500 separate ranges.
SELECT 'set, scalar', count(), sum(k) FROM t_bulk_fragmented WHERE a = 1 AND b = 3
SETTINGS secondary_indices_enable_bulk_filtering = 0, use_minmax_index_bulk_filtering = 0;

SELECT 'set, bulk', count(), sum(k) FROM t_bulk_fragmented WHERE a = 1 AND b = 3
SETTINGS secondary_indices_enable_bulk_filtering = 1, use_minmax_index_bulk_filtering = 0, max_block_size = 1,
    log_comment = '05899_set';

SELECT 'set, bulk, bulk minmax', count(), sum(k) FROM t_bulk_fragmented WHERE a = 1 AND b = 3
SETTINGS secondary_indices_enable_bulk_filtering = 1, use_minmax_index_bulk_filtering = 1, max_block_size = 3;

-- The same for a minmax index: `idx_c` works on the 500 ranges left by `idx_a`, with batches of 100 granules.
SELECT 'minmax, scalar', count(), sum(k) FROM t_bulk_fragmented WHERE a = 1 AND c BETWEEN 1000 AND 6003
SETTINGS secondary_indices_enable_bulk_filtering = 0, use_minmax_index_bulk_filtering = 0;

SELECT 'minmax, bulk', count(), sum(k) FROM t_bulk_fragmented WHERE a = 1 AND c BETWEEN 1000 AND 6003
SETTINGS secondary_indices_enable_bulk_filtering = 1, use_minmax_index_bulk_filtering = 1, max_block_size = 100,
    log_comment = '05899_minmax';

SELECT 'minmax, bulk, small batches', count(), sum(k) FROM t_bulk_fragmented WHERE a = 1 AND c BETWEEN 1000 AND 6003
SETTINGS secondary_indices_enable_bulk_filtering = 1, use_minmax_index_bulk_filtering = 1, max_block_size = 7;

-- The granules kept by the indexes are the same on both paths.
SELECT 'granules', trim(explain) FROM (EXPLAIN indexes = 1 SELECT count() FROM t_bulk_fragmented WHERE a = 1 AND b = 3 AND c BETWEEN 1000 AND 6003
    SETTINGS secondary_indices_enable_bulk_filtering = 0, use_minmax_index_bulk_filtering = 0)
WHERE explain LIKE '%Granules: %/%';

SELECT 'granules, bulk', trim(explain) FROM (EXPLAIN indexes = 1 SELECT count() FROM t_bulk_fragmented WHERE a = 1 AND b = 3 AND c BETWEEN 1000 AND 6003
    SETTINGS secondary_indices_enable_bulk_filtering = 1, use_minmax_index_bulk_filtering = 1, max_block_size = 7)
WHERE explain LIKE '%Granules: %/%';

SYSTEM FLUSH LOGS query_log;

-- One batch for the 500 granules of `idx_b`: a small `max_block_size` does not split a batch of a `set` index.
SELECT 'set events', ProfileEvents['IndexBulkFilteringEvaluatedGranules'], ProfileEvents['IndexBulkFilteringBatches']
FROM system.query_log
WHERE current_database = currentDatabase() AND log_comment = '05899_set' AND type = 'QueryFinish'
ORDER BY event_time_microseconds DESC LIMIT 1;

-- 10 batches for the 1000 granules of `idx_a` and 5 batches for the 500 granules of `idx_c`.
SELECT 'minmax events', ProfileEvents['IndexBulkFilteringEvaluatedGranules'], ProfileEvents['IndexBulkFilteringBatches']
FROM system.query_log
WHERE current_database = currentDatabase() AND log_comment = '05899_minmax' AND type = 'QueryFinish'
ORDER BY event_time_microseconds DESC LIMIT 1;

DROP TABLE t_bulk_fragmented;
