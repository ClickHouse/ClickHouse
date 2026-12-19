DROP DICTIONARY IF EXISTS dict_cache_storage;
DROP DICTIONARY IF EXISTS dict_cache_storage_read;
DROP TABLE IF EXISTS t_cache_storage_src;

-- The storage of a cache dictionary is not accounted to the source query of an update: its max_memory_usage bounds only the read.
CREATE TABLE t_cache_storage_src (id UInt64, a String, b UInt64) ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 8;
INSERT INTO t_cache_storage_src SELECT number, repeat(toString(number % 10), 60000), number FROM numbers(1, 600);
INSERT INTO t_cache_storage_src SELECT number, concat('A', toString(number), repeat('-', 50000)), number FROM numbers(1001, 3);

CREATE DICTIONARY dict_cache_storage (id UInt64, a String DEFAULT 'none', b UInt64 DEFAULT 0)
PRIMARY KEY id
SOURCE(CLICKHOUSE(TABLE 't_cache_storage_src' DB currentDatabase()))
LAYOUT(CACHE(SIZE_IN_CELLS 4096))
LIFETIME(MIN 1000 MAX 1000)
SETTINGS(max_memory_usage = 30000000, parallel_replicas_for_non_replicated_merge_tree = 0, make_distributed_plan = 0);

-- One update per block of 25 keys; the storage grows past the limit of the source query.
SELECT sum(dictGet('dict_cache_storage', 'b', number)) FROM numbers(1, 600) SETTINGS max_block_size = 25;

SELECT number, substring(dictGet('dict_cache_storage', 'a', number), 1, 5), length(dictGet('dict_cache_storage', 'a', number)), dictGet('dict_cache_storage', 'b', number)
FROM numbers(1001, 3) ORDER BY number;

-- The same limit still bounds the read: a single update of all 600 keys reads more than 30 MB.
CREATE DICTIONARY dict_cache_storage_read (id UInt64, a String DEFAULT 'none', b UInt64 DEFAULT 0)
PRIMARY KEY id
SOURCE(CLICKHOUSE(TABLE 't_cache_storage_src' DB currentDatabase()))
LAYOUT(CACHE(SIZE_IN_CELLS 4096))
LIFETIME(MIN 1000 MAX 1000)
SETTINGS(max_memory_usage = 30000000, parallel_replicas_for_non_replicated_merge_tree = 0, make_distributed_plan = 0);

SELECT sum(dictGet('dict_cache_storage_read', 'b', number)) FROM numbers(1, 600) SETTINGS max_block_size = 600; -- { serverError CACHE_DICTIONARY_UPDATE_FAIL }

-- Without rows in the source, the values can only come from the storage.
TRUNCATE TABLE t_cache_storage_src;

SELECT number, substring(dictGet('dict_cache_storage', 'a', number), 1, 5), length(dictGet('dict_cache_storage', 'a', number)), dictGet('dict_cache_storage', 'b', number)
FROM numbers(1001, 3) ORDER BY number;
SELECT sum(dictGet('dict_cache_storage', 'b', number)), sum(length(dictGet('dict_cache_storage', 'a', number))) FROM numbers(1, 600) SETTINGS max_block_size = 25;

DROP DICTIONARY dict_cache_storage;
DROP DICTIONARY dict_cache_storage_read;
DROP TABLE t_cache_storage_src;
