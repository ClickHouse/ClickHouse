-- Tags: memory-engine
-- Tag memory-engine: the join reads the blocks of the `Memory` table without a copy, so only the join counts against the limit.

-- The memory limit has no room for a second copy of the right-side filter in `ON`, which takes a byte per row.

SET max_threads = 1, max_insert_threads = 1, max_block_size = 10000000, join_algorithm = 'hash', hash_join_layout = 'serial',
    max_bytes_before_external_join = 0, max_bytes_ratio_before_external_join = 0,
    query_plan_join_swap_table = 'false', enable_join_runtime_filters = 0, collect_hash_table_stats_during_joins = 0;

DROP TABLE IF EXISTS rhs_06508;
CREATE TABLE rhs_06508 (k UInt64, keep UInt8) ENGINE = Memory;
INSERT INTO rhs_06508 SELECT number % 100, number % 2 FROM numbers(10000000);

SELECT 'OR, with a filter on one side', count(), sum(r.keep)
FROM (SELECT arrayJoin([0, 1, 2])::UInt64 AS a, a + 1 AS b) AS l
LEFT ANY JOIN rhs_06508 AS r ON (l.a = r.k AND r.keep) OR l.b = r.k
SETTINGS max_memory_usage = '8Mi';

SELECT 'one condition with a filter', count(), sum(r.keep)
FROM (SELECT arrayJoin([0, 1, 2])::UInt64 AS a) AS l
LEFT ANY JOIN rhs_06508 AS r ON l.a = r.k AND r.keep
SETTINGS max_memory_usage = '8Mi';

-- The join checks which keys of the second block it holds already.
TRUNCATE TABLE rhs_06508;
INSERT INTO rhs_06508 SELECT number % 100, number % 2 FROM numbers(1048576);
INSERT INTO rhs_06508 SELECT number % 200, number % 2 FROM numbers(10000000);

SELECT 'a smaller block first', count(), sum(r.keep)
FROM (SELECT arrayJoin([0, 1, 2, 151])::UInt64 AS a) AS l
LEFT ANY JOIN rhs_06508 AS r ON l.a = r.k AND r.keep
SETTINGS max_memory_usage = '8Mi';

DROP TABLE rhs_06508;
