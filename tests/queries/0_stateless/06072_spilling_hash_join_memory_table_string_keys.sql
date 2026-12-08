-- Tags: memory-engine
-- Random settings limits: max_block_size=(65409, 65409); grace_hash_join_initial_buckets=(1, 1); query_plan_optimize_join_order_randomize=(0, 0); query_plan_read_in_order_through_join=(0, 0); enable_join_runtime_filters=(0, 0)

SET join_algorithm = 'hash';
SET max_bytes_ratio_before_external_join = 0;
SET collect_hash_table_stats_during_joins = 0;
SET query_plan_join_swap_table = 'false';

-- A `Memory` table holds the right side outside the query, so keys or hashes built ahead for its 1M rows would take the query
-- past `max_memory_usage`. They are kept only within half of the memory the query has left.
DROP TABLE IF EXISTS rhs_string_keys;
CREATE TABLE rhs_string_keys (k String) ENGINE = Memory;
INSERT INTO rhs_string_keys SELECT concat(toString(number % 100), repeat('x', 20)) FROM numbers(1000000) SETTINGS max_block_size = 1000000;

SELECT 'String keys of a Memory table', count()
FROM (SELECT concat(toString(toUInt64(0)), repeat('x', 20)) AS k) AS l
LEFT SEMI JOIN rhs_string_keys AS r USING (k)
SETTINGS hash_join_layout = 'serial', max_threads = 1, max_block_size = 1000000, max_bytes_before_external_join = 1000000000,
    max_memory_usage = 5000000, enable_packed_string_keys_in_hash_join = 1, min_rows_for_packed_string_keys_in_hash_join = 0;

SELECT 'exact String keys of a Memory table', count()
FROM (SELECT concat(toString(toUInt64(0)), repeat('x', 20)) AS k) AS l
LEFT SEMI JOIN rhs_string_keys AS r USING (k)
SETTINGS hash_join_layout = 'serial', max_threads = 1, max_block_size = 1000000, max_bytes_before_external_join = 1000000000,
    max_memory_usage = 5000000, enable_packed_string_keys_in_hash_join = 0;

DROP TABLE rhs_string_keys;
