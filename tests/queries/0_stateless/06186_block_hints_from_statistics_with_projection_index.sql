-- The projection indexes of the data parts are read by several threads through one shared reader. The bounds of the
-- column values from the statistics of the data parts (see `use_statistics_for_block_hints`) are attached to the blocks
-- of the table only, and the readers of the projection indexes work as without them.
-- Every query prints one line. The reference is made without the hints.

SET optimize_use_projections = 1, optimize_use_projection_filtering = 1, use_query_condition_cache = 0, use_indexes_refiner_in_read_pools = 0, max_threads_min_free_memory_per_thread = 0;
SET max_projection_rows_to_use_projection_index = 1000000000, min_table_rows_to_use_projection_index = 0;
-- A task reads at least 1024 rows: 8 marks of 128 rows, so that the projection index of a part is read by several tasks.
SET merge_tree_min_rows_for_concurrent_read = 1024, merge_tree_min_bytes_for_concurrent_read = 0;
SET max_threads = 16;

DROP TABLE IF EXISTS t_hints_projection_index;
CREATE TABLE t_hints_projection_index
(
    a UInt32,
    b UInt32,
    c UInt64,
    d UInt32 STATISTICS(basic),
    PROJECTION pa INDEX a TYPE basic,
    PROJECTION pb INDEX b TYPE basic
)
ENGINE = MergeTree
ORDER BY c
SETTINGS index_granularity = 128, index_granularity_bytes = 0, min_bytes_for_wide_part = 0;

-- Sixteen parts, which the threads read at the same time, with different bounds of `d`.
SYSTEM STOP MERGES t_hints_projection_index;
INSERT INTO t_hints_projection_index
SELECT number % 50, intDiv(number, 50) % 50, number, [1000, 0, 60000, 300][intDiv(number, 6250) % 4 + 1] + number % 97 FROM numbers(100000)
SETTINGS max_insert_threads = 1, min_insert_block_size_rows = 6250, min_insert_block_size_bytes = 0, max_insert_block_size = 6250, max_block_size = 6250;

SET use_statistics_for_block_hints = 1;
SELECT 1, count(), sum(d), sum(n), sum(s) FROM (SELECT d, count() AS n, sum(c) AS s FROM t_hints_projection_index WHERE a IN (1, 4, 40) AND b BETWEEN 2 AND 6 GROUP BY d);
SELECT 2, count(), sum(d), sum(a), sum(n), sum(s) FROM (SELECT d, a, count() AS n, sum(c) AS s FROM t_hints_projection_index WHERE a < 10 AND b = 7 GROUP BY d, a);

DROP TABLE t_hints_projection_index;
