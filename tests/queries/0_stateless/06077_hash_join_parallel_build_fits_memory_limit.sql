-- Tags: memory-engine
-- Tag memory-engine: the join reads the blocks of the `Memory` table without a copy, so only the join counts against the limit.

-- A parallel build of 16 blocks of repeated `String` keys fits in the query memory limit. The keys that the build saves ahead
-- for the waiting blocks must together leave room for the buffers of the last round, which scatter each block by slot.

DROP TABLE IF EXISTS rhs_06077;
CREATE TABLE rhs_06077 (k String, v UInt64) ENGINE = Memory;
INSERT INTO rhs_06077 SELECT concat(toString(number % 100), repeat('x', 20)), number % 250000 FROM numbers(4000000)
SETTINGS max_block_size = 250000, max_threads = 1, min_insert_block_size_rows = 0, min_insert_block_size_bytes = 0;

SELECT count(), sum(r.v)
FROM (SELECT concat('0', repeat('x', 20)) AS k) AS l
ANY LEFT JOIN rhs_06077 AS r USING (k)
SETTINGS join_algorithm = 'hash', hash_join_layout = 'parallel', max_threads = 4, max_block_size = 250000, max_memory_usage = '40Mi',
    max_bytes_ratio_before_external_join = 0, max_bytes_before_external_join = '1Ti', join_any_take_last_row = 1,
    query_plan_join_swap_table = 'false', enable_join_runtime_filters = 0, collect_hash_table_stats_during_joins = 0,
    enable_packed_string_keys_in_hash_join = 1;

-- With 8 workers, the buffers of the last round do not fit beside the saved keys, so fewer workers insert at once.
TRUNCATE TABLE rhs_06077;
INSERT INTO rhs_06077 SELECT concat(toString(number % 100), repeat('x', 20)), number % 500000 FROM numbers(4000000)
SETTINGS max_block_size = 500000, max_threads = 1, min_insert_block_size_rows = 0, min_insert_block_size_bytes = 0;

SELECT count(), sum(r.v)
FROM (SELECT concat('0', repeat('x', 20)) AS k) AS l
ANY LEFT JOIN rhs_06077 AS r USING (k)
SETTINGS join_algorithm = 'hash', hash_join_layout = 'parallel', max_threads = 8, max_block_size = 500000, max_memory_usage = '64Mi',
    max_bytes_ratio_before_external_join = 0, max_bytes_before_external_join = '1Ti', join_any_take_last_row = 1,
    query_plan_join_swap_table = 'false', enable_join_runtime_filters = 0, collect_hash_table_stats_during_joins = 0,
    enable_packed_string_keys_in_hash_join = 0;

DROP TABLE rhs_06077;
