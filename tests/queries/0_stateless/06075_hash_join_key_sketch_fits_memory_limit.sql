-- Tags: memory-engine
-- Tag memory-engine: the join reads the blocks of the `Memory` tables without a copy, so only the join counts against the limit.

-- The join sketches the keys of a right block before the memory limit admits the block, so the sketch takes memory for a
-- chunk of rows, not for the block: each block of 1M rows fits in a 5 MB limit.

DROP TABLE IF EXISTS rhs_06075;
DROP TABLE IF EXISTS rhs_array_06075;
DROP TABLE IF EXISTS rhs_one_key_06075;
CREATE TABLE rhs_06075 (k String, n UInt64) ENGINE = Memory;
INSERT INTO rhs_06075 SELECT concat(toString(number % 100), repeat('x', 20)), number % 7 FROM numbers(1000000)
SETTINGS max_block_size = 1000000, max_threads = 1;
CREATE TABLE rhs_array_06075 (k Array(UInt32)) ENGINE = Memory;
INSERT INTO rhs_array_06075 SELECT range(toUInt32(3000000));
INSERT INTO rhs_array_06075 SELECT [toUInt32(number)] FROM numbers(10);
CREATE TABLE rhs_one_key_06075 (k String, n UInt64) ENGINE = Memory;
INSERT INTO rhs_one_key_06075 SELECT 'key0', 7 FROM numbers(1048576) SETTINGS max_block_size = 1048576, max_threads = 1;

SET join_algorithm = 'hash', hash_join_layout = 'serial', max_threads = 1, max_block_size = 1000000;
SET max_bytes_ratio_before_external_join = 0, max_bytes_before_external_join = 1000000000;
SET query_plan_join_swap_table = 'false', enable_join_runtime_filters = 0, collect_hash_table_stats_during_joins = 0;

-- A packed `String` key.
SELECT count()
FROM (SELECT concat('0', repeat('x', 20)) AS k) AS l
LEFT SEMI JOIN rhs_06075 AS r USING (k)
SETTINGS max_memory_usage = 5000000, min_rows_for_packed_string_keys_in_hash_join = 0;

-- A `hashed` key.
SELECT count()
FROM (SELECT concat('0', repeat('x', 20)) AS k, toUInt64(0) AS n) AS l
LEFT SEMI JOIN rhs_06075 AS r USING (k, n)
SETTINGS max_memory_usage = 5000000;

-- An `Array` key of 3M elements.
SELECT count()
FROM (SELECT [toUInt32(0)] AS k) AS l
LEFT SEMI JOIN rhs_array_06075 AS r USING (k)
SETTINGS max_memory_usage = 5000000;

-- The keys that the sketch saves for the insert of a packed `String` key take 16 MiB for this block, so they are saved only
-- with room for them: the block fits in a 24 MiB limit.
SELECT count(), sum(r.n)
FROM (SELECT 'key0' AS k) AS l
ANY LEFT JOIN rhs_one_key_06075 AS r USING (k)
SETTINGS max_memory_usage = '24Mi', max_block_size = 1048576, enable_packed_string_keys_in_hash_join = 1,
    min_rows_for_packed_string_keys_in_hash_join = 0, enable_hash_join_row_store = 0;

DROP TABLE rhs_06075;
DROP TABLE rhs_array_06075;
DROP TABLE rhs_one_key_06075;
