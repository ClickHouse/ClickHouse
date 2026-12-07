-- A right block of 1M `String` keys, 1000 of them 20 KB long, copies about 20 MB of keys into the hash table arena. The join
-- fits in a 25 MB query memory limit, so the per-row hashes that the build may save for the block (8 MB) must leave room for
-- those copies.

DROP TABLE IF EXISTS rhs_06061;
CREATE TABLE rhs_06061 (k String) ENGINE = Memory;
INSERT INTO rhs_06061 SELECT if(number < 1000, concat(toString(number), repeat('x', 20000)), '') FROM numbers(1000000)
SETTINGS max_block_size = 1000000, max_threads = 1;

SELECT count()
FROM (SELECT concat(toString(number), repeat('x', 20000)) AS k FROM numbers(1)) AS l
LEFT SEMI JOIN rhs_06061 AS r USING (k)
SETTINGS join_algorithm = 'hash', hash_join_layout = 'serial', max_threads = 1, max_block_size = 1000000,
    max_bytes_ratio_before_external_join = 0, max_bytes_before_external_join = 100000000, max_memory_usage = 25000000,
    query_plan_join_swap_table = 'false', enable_join_runtime_filters = 0, collect_hash_table_stats_during_joins = 0,
    enable_packed_string_keys_in_hash_join = 0;

DROP TABLE rhs_06061;
