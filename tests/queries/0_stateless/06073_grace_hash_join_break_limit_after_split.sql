-- Tags: memory-engine
-- Random settings limits: query_plan_optimize_join_order_randomize=(0, 0)

-- A `break` limit keeps the right rows read before it. The spill threshold refuses the last block, which splits the bucket,
-- and the limit then falls in the rows that the split puts back. They go back in the order they were read, so the limit
-- stops at the last block and keeps the small blocks before it.

SET join_algorithm = 'grace_hash', grace_hash_join_initial_buckets = 1, max_threads = 1;
SET max_bytes_ratio_before_external_join = 0, max_bytes_before_external_join = 1600000;
SET query_plan_join_swap_table = 0, enable_join_runtime_filters = 0, collect_hash_table_stats_during_joins = 0;
SET min_joined_block_size_rows = 0, min_joined_block_size_bytes = 0;
SET max_bytes_in_join = 500000, join_overflow_mode = 'break';

DROP TABLE IF EXISTS right_blocks;
CREATE TABLE right_blocks (k UInt64, block UInt32) ENGINE = Memory;

-- Each insert keeps its blocks: 6 of 1000 rows, 1 of 20000, 10 of 1000 and 1 of 20000.
INSERT INTO right_blocks SELECT number, intDiv(number, 1000) FROM numbers(6000) SETTINGS max_block_size = 1000, max_insert_block_size = 1000, min_insert_block_size_rows = 0, min_insert_block_size_bytes = 0;
INSERT INTO right_blocks SELECT number + 6000, 6 FROM numbers(20000) SETTINGS max_block_size = 20000, max_insert_block_size = 20000, min_insert_block_size_rows = 0, min_insert_block_size_bytes = 0;
INSERT INTO right_blocks SELECT number + 26000, 7 + intDiv(number, 1000) FROM numbers(10000) SETTINGS max_block_size = 1000, max_insert_block_size = 1000, min_insert_block_size_rows = 0, min_insert_block_size_bytes = 0;
INSERT INTO right_blocks SELECT number + 36000, 17 FROM numbers(20000) SETTINGS max_block_size = 20000, max_insert_block_size = 20000, min_insert_block_size_rows = 0, min_insert_block_size_bytes = 0;

-- The bucket keeps half of the rows of each block.
SELECT multiIf(block < 6, 'small blocks 1', block = 6, 'large block 1', block < 17, 'small blocks 2', 'large block 2') AS blocks, count()
FROM (SELECT number AS k FROM numbers(100000)) AS l INNER JOIN right_blocks AS r USING (k)
GROUP BY blocks
ORDER BY min(block);

DROP TABLE right_blocks;
