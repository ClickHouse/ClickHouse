-- Tags: no-parallel
-- Tag no-parallel: the test runs SYSTEM DROP QUERY CACHE, which empties the server-global query result cache

-- Three decisions of the query result cache writer that no other test reaches.
-- Expected behaviour source: docs/concepts/features/performance/caches/query-cache.mdx ("The query cache
-- of ClickHouse is transactionally inconsistent. A cached query result is not invalidated when the data of
-- the underlying tables changes." and "Entries in the query cache become stale after a certain time period
-- (time-to-live).") and the documentation of the settings in src/Core/Settings.cpp and of
-- query_cache.max_entry_size_in_bytes in src/Core/ServerSettings.cpp:
--   query_cache_squash_partial_results: "Squash partial result blocks to blocks of size max_block_size."
--   query_cache_ttl:                    "After this time in seconds entries in the query cache become stale."
--   enable_reads_from_query_cache:      "If turned on, results of SELECT queries are retrieved from the query cache."
--   query_cache.max_entry_size_in_bytes: "The maximum size in bytes SELECT query results may have to be
--                                        saved in the cache." (1 MiB by default)

SELECT '-- a result chunk larger than max_block_size is cached as several chunks of max_block_size';

SYSTEM DROP QUERY CACHE;

-- The `values` table storage hands out all of its rows as one chunk, so this result is a single chunk of
-- 7 rows, larger than max_block_size = 3. Squashing has to cut that one chunk into 3 + 3 + 1 rows. This
-- run computes the result and fills the cache; its own chunks come from `values`, so nothing is asserted
-- about them here.
SELECT * FROM values('x UInt8', 0, 1, 2, 3, 4, 5, 6)
SETTINGS use_query_cache = 1, query_cache_squash_partial_results = 1, max_block_size = 3, query_cache_ttl = 300, query_cache_compress_entries = 1
FORMAT Null;

-- The result was stored once, as one compressed entry.
SELECT count(), max(compressed) FROM system.query_cache;

-- Same query again: it is served from the cache, so the chunks printed below are exactly the chunks that
-- the writer stored. A Pretty format prints one table per chunk when consecutive chunks are neither
-- squashed nor glued, so the stored chunk boundaries are visible: 3 + 3 + 1 rows, values in order.
-- Had the single stored chunk of 7 rows been replayed unchanged, this would print one table of 7 rows.
SELECT * FROM values('x UInt8', 0, 1, 2, 3, 4, 5, 6)
SETTINGS use_query_cache = 1, query_cache_squash_partial_results = 1, max_block_size = 3, query_cache_ttl = 300, query_cache_compress_entries = 1,
         output_format_pretty_squash_consecutive_ms = 0, output_format_pretty_glue_chunks = 0, output_format_pretty_row_numbers = 0
FORMAT PrettyCompactNoEscapes;

SELECT '-- a non-stale entry is kept, a stale entry of the same query is replaced';

DROP TABLE IF EXISTS t;
CREATE TABLE t (s String) ENGINE = MergeTree ORDER BY tuple();

-- The two blocks below differ in exactly one thing: the TTL of their first run. In both, the second run
-- bypasses the cache for reading (enable_reads_from_query_cache = 0), so the query really runs and the
-- writer is the component that decides whether the cached entry is replaced. The table content changes
-- before every run, so the third run tells the two outcomes apart: it is served from the cache and shows
-- which result the cache holds.

SYSTEM DROP QUERY CACHE;
INSERT INTO t VALUES ('first');

SELECT s FROM t SETTINGS use_query_cache = 1, query_cache_ttl = 300, query_cache_compress_entries = 1;

TRUNCATE TABLE t;
INSERT INTO t VALUES ('second');

-- Runs the query and returns the current table content, but the cached entry is not stale, so the writer
-- skips the insert.
SELECT s FROM t SETTINGS use_query_cache = 1, enable_reads_from_query_cache = 0, query_cache_ttl = 300, query_cache_compress_entries = 1;

TRUNCATE TABLE t;
INSERT INTO t VALUES ('third');

-- Cache hit: 'first'. The entry was kept: not replaced by 'second', and not recomputed as 'third'.
SELECT s FROM t SETTINGS use_query_cache = 1, query_cache_ttl = 300, query_cache_compress_entries = 1;

SYSTEM DROP QUERY CACHE;
TRUNCATE TABLE t;
INSERT INTO t VALUES ('first');

-- query_cache_ttl = 0 makes the entry stale at the moment it is written.
SELECT s FROM t SETTINGS use_query_cache = 1, query_cache_ttl = 0, query_cache_compress_entries = 1;

TRUNCATE TABLE t;
INSERT INTO t VALUES ('second');

-- The same statement as in the block above, but now the cached entry is stale, so the writer replaces it
-- with the new result and gives it a live TTL.
SELECT s FROM t SETTINGS use_query_cache = 1, enable_reads_from_query_cache = 0, query_cache_ttl = 300, query_cache_compress_entries = 1;

TRUNCATE TABLE t;
INSERT INTO t VALUES ('third');

-- Cache hit: 'second'. The stale entry really was replaced; had it been kept, this would read 'first'.
SELECT s FROM t SETTINGS use_query_cache = 1, query_cache_ttl = 300, query_cache_compress_entries = 1;

DROP TABLE t;

SELECT '-- a result above the maximum entry size is not cached at all';

SYSTEM DROP QUERY CACHE;

-- 20000 uncompressed strings of about 98 characters are roughly 1.9 MiB, above the 1 MiB default of
-- query_cache.max_entry_size_in_bytes. FORMAT Null keeps the result out of the reference.
SELECT repeat(toString(number), 20) FROM numbers(20000)
SETTINGS use_query_cache = 1, query_cache_compress_entries = 0, query_cache_squash_partial_results = 0, max_block_size = 65505, query_cache_ttl = 300
FORMAT Null;

SELECT count() FROM system.query_cache;

-- Control: the same source with an aggregated, small result is below the limit and is cached.
SELECT count() FROM numbers(20000)
SETTINGS use_query_cache = 1, query_cache_compress_entries = 0, query_cache_squash_partial_results = 0, max_block_size = 65505, query_cache_ttl = 300;

SELECT count(), max(stale) FROM system.query_cache WHERE query LIKE '%numbers(20000)%';

SYSTEM DROP QUERY CACHE;
