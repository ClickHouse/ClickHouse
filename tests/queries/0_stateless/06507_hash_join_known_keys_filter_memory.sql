-- Tags: memory-engine
-- Tag memory-engine: the join reads the blocks of the `Memory` table without a copy, so only the join counts against the limit.

-- The join looks for the rows of a block whose keys are in the hash table already. Here the memory limit has no room for a filter
-- with a byte per row, or for a copy of the other rows. The join must then run without them.

SET max_threads = 1, max_insert_threads = 1, max_block_size = 10000000, join_algorithm = 'hash', hash_join_layout = 'serial',
    query_plan_join_swap_table = 'false', enable_join_runtime_filters = 0, collect_hash_table_stats_during_joins = 0;

DROP TABLE IF EXISTS rhs_06507;
CREATE TABLE rhs_06507 (k UInt64) ENGINE = Memory;

INSERT INTO rhs_06507 SELECT number % 100 FROM numbers(1048576);
INSERT INTO rhs_06507 SELECT number % 100 FROM numbers(10000000);

SELECT 'every key of the second block is known', count()
FROM (SELECT toUInt64(0) AS k) AS l
LEFT SEMI JOIN rhs_06507 AS r USING (k)
SETTINGS max_memory_usage = '8Mi', max_bytes_ratio_before_external_join = 0, max_bytes_before_external_join = 0;

TRUNCATE TABLE rhs_06507;
INSERT INTO rhs_06507 SELECT number % 100 FROM numbers(65536);
INSERT INTO rhs_06507 SELECT number % 100 FROM numbers(10000000);

SELECT 'the same with a spill threshold', count()
FROM (SELECT toUInt64(0) AS k) AS l
LEFT SEMI JOIN rhs_06507 AS r USING (k)
SETTINGS max_memory_usage = '8Mi', max_bytes_ratio_before_external_join = 0.5, max_bytes_before_external_join = 0;

TRUNCATE TABLE rhs_06507;
INSERT INTO rhs_06507 SELECT number % 100 FROM numbers(1048576);
INSERT INTO rhs_06507 SELECT if(number % 10 < 4, 1000, number % 100) FROM numbers(10000000);

SELECT '40% of the rows have a new key', count()
FROM (SELECT toUInt64(0) AS k) AS l
LEFT SEMI JOIN rhs_06507 AS r USING (k)
SETTINGS max_memory_usage = '8Mi', max_bytes_ratio_before_external_join = 0, max_bytes_before_external_join = 0;

DROP TABLE rhs_06507;
