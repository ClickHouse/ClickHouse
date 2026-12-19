-- The large block 6 makes the only bucket split, so the bucket kept in memory inserts its rows again. `ANY` keeps the first
-- row of each key, so after the split the keys below 3000 must still come from blocks 0 to 2, not from blocks 3 to 5, which
-- repeat them, nor from block 6. The split keeps half of the keys. `break` stops the join after that bucket, so no row comes
-- from blocks 7 to 17.
SET join_any_take_last_row = 0, join_algorithm = 'grace_hash', grace_hash_join_initial_buckets = 1, max_threads = 1;
SET max_bytes_ratio_before_external_join = 0, max_bytes_before_external_join = 1100000;
SET query_plan_join_swap_table = 0, enable_join_runtime_filters = 0, collect_hash_table_stats_during_joins = 0;
SET min_joined_block_size_rows = 0, min_joined_block_size_bytes = 0;
SET max_bytes_in_join = 500000, join_overflow_mode = 'break';

DROP TABLE IF EXISTS right_blocks;
CREATE TABLE right_blocks (k UInt64, block UInt32) ENGINE = Memory;

INSERT INTO right_blocks SELECT number, intDiv(number, 1000) FROM numbers(3000) SETTINGS max_block_size = 1000, max_insert_block_size = 1000, min_insert_block_size_rows = 0, min_insert_block_size_bytes = 0;
INSERT INTO right_blocks SELECT number, 3 + intDiv(number, 1000) FROM numbers(3000) SETTINGS max_block_size = 1000, max_insert_block_size = 1000, min_insert_block_size_rows = 0, min_insert_block_size_bytes = 0;
INSERT INTO right_blocks SELECT number, 6 FROM numbers(100000) SETTINGS max_block_size = 100000, max_insert_block_size = 100000, min_insert_block_size_rows = 0, min_insert_block_size_bytes = 0;
INSERT INTO right_blocks SELECT number + 106000, 7 + intDiv(number, 1000) FROM numbers(10000) SETTINGS max_block_size = 1000, max_insert_block_size = 1000, min_insert_block_size_rows = 0, min_insert_block_size_bytes = 0;
INSERT INTO right_blocks SELECT number + 116000, 17 FROM numbers(100000) SETTINGS max_block_size = 100000, max_insert_block_size = 100000, min_insert_block_size_rows = 0, min_insert_block_size_bytes = 0;

SELECT block, count(), min(k), max(k)
FROM (SELECT number AS k FROM numbers(300000)) AS l ANY INNER JOIN right_blocks AS r USING (k)
GROUP BY block
ORDER BY block;

DROP TABLE right_blocks;
