-- Tags: memory-engine
-- Random settings limits: query_plan_optimize_join_order_randomize=(0, 0)

-- The first and last blocks have the same keys. The middle block forces a split.
-- Rows already queued in file 1 must precede duplicates assigned to its new child, file 3.
SET max_threads = 1, query_plan_join_swap_table = 'false', enable_join_runtime_filters = 0;
SET join_algorithm = 'grace_hash', grace_hash_join_initial_buckets = 2, grace_hash_join_max_buckets = 4;
SET max_bytes_ratio_before_external_join = 0, max_bytes_before_external_join = 1048576;
SET min_joined_block_size_rows = 0, min_joined_block_size_bytes = 0, collect_hash_table_stats_during_joins = 0;
SET max_block_size = 65536, min_insert_block_size_rows = 0, min_insert_block_size_bytes = 0;

DROP TABLE IF EXISTS right_blocks;
CREATE TABLE right_blocks (k UInt64, v UInt64) ENGINE = Memory;
INSERT INTO right_blocks SELECT number, 1 FROM numbers(1024);
INSERT INTO right_blocks SELECT number + 1000000, 2 FROM numbers(200000) SETTINGS max_block_size = 200000, max_insert_block_size = 200000;
INSERT INTO right_blocks SELECT number, 3 FROM numbers(1024);

SELECT count(), countIf(v = 1) FROM (SELECT number AS k FROM numbers(1024)) AS l ANY LEFT JOIN right_blocks AS r USING (k)
SETTINGS join_any_take_last_row = 0;
SELECT count(), countIf(v = 3) FROM (SELECT number AS k FROM numbers(1024)) AS l ANY LEFT JOIN right_blocks AS r USING (k)
SETTINGS join_any_take_last_row = 1;

DROP TABLE right_blocks;
