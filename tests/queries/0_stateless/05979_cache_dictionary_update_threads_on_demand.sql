-- A cache dictionary takes an update thread only while it requests keys from the source.
-- So `MAX_THREADS_FOR_UPDATES` can be larger than the global thread pool, and the dictionary still loads and works.

DROP DICTIONARY IF EXISTS d_cache;
DROP DICTIONARY IF EXISTS d_eager;
DROP DICTIONARY IF EXISTS d_expired;
DROP DICTIONARY IF EXISTS d_one;
DROP TABLE IF EXISTS src;

CREATE TABLE src (id UInt64, v String) ENGINE = MergeTree ORDER BY id;
INSERT INTO src SELECT number, 'v' || toString(number) FROM numbers(1000);

SELECT 'lazy load';
CREATE DICTIONARY d_cache (id UInt64, v String DEFAULT 'none')
PRIMARY KEY id
SOURCE(CLICKHOUSE(DB currentDatabase() TABLE 'src'))
LIFETIME(MIN 1000 MAX 2000)
LAYOUT(CACHE(SIZE_IN_CELLS 4096 MAX_THREADS_FOR_UPDATES 100000));

SELECT dictGet('d_cache', 'v', toUInt64(7));
SELECT countIf(dictGet('d_cache', 'v', number) != 'none') FROM numbers(2000);
-- More distinct keys than cells in the cache, so the threads request keys from the source all the time.
SELECT count() FROM numbers_mt(200000) WHERE dictGet('d_cache', 'v', number % 100000) = 'v' || toString(number % 100000) SETTINGS max_threads = 8, max_block_size = 1000;

SELECT 'eager load';
CREATE DICTIONARY d_eager (id UInt64, v String DEFAULT 'none')
PRIMARY KEY id
SOURCE(CLICKHOUSE(DB currentDatabase() TABLE 'src'))
LIFETIME(MIN 1000 MAX 2000)
LAYOUT(COMPLEX_KEY_CACHE(SIZE_IN_CELLS 4096 MAX_THREADS_FOR_UPDATES 100000))
SETTINGS(dictionary_lazy_load = 0);

SELECT status FROM system.dictionaries WHERE database = currentDatabase() AND name = 'd_eager';
SELECT dictGet('d_eager', 'v', tuple(toUInt64(7)));

SELECT 'expired keys';
CREATE DICTIONARY d_expired (id UInt64, v String DEFAULT 'none')
PRIMARY KEY id
SOURCE(CLICKHOUSE(DB currentDatabase() TABLE 'src'))
LIFETIME(MIN 1 MAX 1)
LAYOUT(CACHE(SIZE_IN_CELLS 4096 ALLOW_READ_EXPIRED_KEYS 1 MAX_THREADS_FOR_UPDATES 100000));

SELECT countIf(dictGet('d_expired', 'v', number) != 'none') FROM numbers(1000);
SELECT sleep(2) FORMAT Null;
-- All keys are in the cache and expired: the lookup returns them and the update runs after it.
SELECT countIf(dictGet('d_expired', 'v', number) != 'none') FROM numbers(1000);

SELECT 'one update thread';
CREATE DICTIONARY d_one (id UInt64, v String DEFAULT 'none')
PRIMARY KEY id
SOURCE(CLICKHOUSE(DB currentDatabase() TABLE 'src'))
LIFETIME(MIN 1000 MAX 2000)
LAYOUT(CACHE(SIZE_IN_CELLS 4096 MAX_THREADS_FOR_UPDATES 1));

-- The dictionary is at its limit of threads, so the parallel lookups leave their requests to the running thread.
SELECT countIf(dictGet('d_one', 'v', number) != 'none') FROM numbers_mt(1000) SETTINGS max_threads = 8, max_block_size = 16;

SELECT 'reload and drop';
SYSTEM RELOAD DICTIONARY d_cache;
SELECT dictGet('d_cache', 'v', toUInt64(8));

DROP DICTIONARY d_one;
DROP DICTIONARY d_expired;
DROP DICTIONARY d_eager;
DROP DICTIONARY d_cache;
DROP TABLE src;
