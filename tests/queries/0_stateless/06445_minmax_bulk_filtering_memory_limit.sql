-- The parts of this test are small, so evaluate them in batches as well.
SET minmax_index_bulk_filtering_min_granules = 0;

SET secondary_indexes_enable_bulk_filtering = 1, use_minmax_index_bulk_filtering = 1,
    use_skip_indexes_on_data_read = 0, use_query_condition_cache = 0, use_statistics_for_part_pruning = 0;

DROP TABLE IF EXISTS t_minmax_bulk_memory;
CREATE TABLE t_minmax_bulk_memory
(
    k UInt64,
    s String,
    INDEX idx s TYPE minmax GRANULARITY 1
)
ENGINE = MergeTree ORDER BY k
SETTINGS index_granularity = 1, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

-- The 6000 granules fit in one block by count, but their string bounds take over 93 MiB.
INSERT INTO t_minmax_bulk_memory
SELECT number, concat('a', toString(number), repeat('x', 8192)) FROM numbers(6000);
OPTIMIZE TABLE t_minmax_bulk_memory FINAL;

SELECT count() FROM t_minmax_bulk_memory WHERE s > 'z'
SETTINGS max_memory_usage = '32M', max_threads = 1, max_block_size = 65409, force_data_skipping_indices = 'idx';

-- A batch can span gaps in the primary key ranges and end partway through a range.
-- The matching keys are 90..99, 950..999 and 5999.
SELECT count(), min(k), max(k), sum(k) FROM t_minmax_bulk_memory
WHERE (k BETWEEN 90 AND 150 OR k BETWEEN 950 AND 1150 OR k BETWEEN 5000 AND 5999)
    AND s >= 'a5999'
SETTINGS merge_tree_min_rows_for_seek = 0, merge_tree_min_bytes_for_seek = 0, use_skip_indexes_for_disjunctions = 0;

DROP TABLE t_minmax_bulk_memory;
