-- Tags: no-ordinary-database, no-async-insert, no-fasttest, no-replicated-database, no-shared-merge-tree
-- The SST reader cache: a repeated dedup probe of the same part reuses the opened reader
-- instead of reopening the SST. Each read batch uses a temporary buffer with the probing
-- query's own settings, so a probe that sets a read limit shares the cached reader too.

SET enable_unique_key = 1;

DROP TABLE IF EXISTS uk_sst_reader_cache;
CREATE TABLE uk_sst_reader_cache (id UInt64, v String)
ENGINE = MergeTree
UNIQUE KEY (id)
ORDER BY (id)
SETTINGS min_rows_for_wide_part = 1, min_bytes_for_wide_part = 1,
         max_bytes_to_merge_at_max_space_in_pool = 1,
         -- Local, so the throttled probe below reads through the local read throttler.
         storage_policy = 'default',
         -- A conflicting INSERT writes no part, so every later probe hits the one cached reader.
         unique_key_conflict_action = 'ignore';

-- Enough rows for several SST data blocks, so the throttled probe below reads a block no earlier probe put in the block cache.
-- Only ids 1 and 2 get non-empty values, and the output checks no other row.
INSERT INTO uk_sst_reader_cache SELECT number + 1, ['a', 'b'][number + 1] FROM numbers(20000);

-- First probe of the part opens its SST reader (miss) and caches it, without a read limit.
SET log_comment = 'uk_sst_reader_cache_miss';
INSERT INTO uk_sst_reader_cache SETTINGS max_local_read_bandwidth = 0 VALUES (1, 'x');

-- Second probe hits the cache.
SET log_comment = 'uk_sst_reader_cache_hit';
INSERT INTO uk_sst_reader_cache VALUES (2, 'y');

-- A query-level read limit does not keep the probe off the shared reader.
SET log_comment = 'uk_sst_reader_cache_throttled';
-- No userspace page cache: a block served from it would reach neither counter checked below.
INSERT INTO uk_sst_reader_cache SETTINGS max_local_read_bandwidth = 1000000000, use_page_cache_for_local_disks = 0 VALUES (20000, 'z');

-- A probe above `unique_key_sst_reader_cache_max_probe_rows` leaves the cache alone; a probe at the limit uses it.
SET log_comment = 'uk_sst_reader_cache_above_max_probe_rows';
INSERT INTO uk_sst_reader_cache SETTINGS unique_key_sst_reader_cache_max_probe_rows = 1 VALUES (1, 'p'), (2, 'q');

SET log_comment = 'uk_sst_reader_cache_at_max_probe_rows';
INSERT INTO uk_sst_reader_cache SETTINGS unique_key_sst_reader_cache_max_probe_rows = 2 VALUES (1, 'r'), (2, 's');

SYSTEM FLUSH LOGS query_log;

SELECT 'hit_observed';
SELECT ProfileEvents['UniqueKeySSTReaderCacheHits'] > 0
FROM system.query_log
WHERE log_comment = 'uk_sst_reader_cache_hit' AND type = 'QueryFinish' AND query_kind = 'Insert'
    AND current_database = currentDatabase();

-- The probe of key 2 reads the data block that the probe of key 1 put in the server's UNIQUE KEY index cache.
SELECT 'hit_reads_the_block_cache';
SELECT ProfileEvents['UniqueKeyIndexCacheHits'] > 0
FROM system.query_log
WHERE log_comment = 'uk_sst_reader_cache_hit' AND type = 'QueryFinish' AND query_kind = 'Insert'
    AND current_database = currentDatabase();

SELECT 'throttled_hit_observed';
SELECT ProfileEvents['UniqueKeySSTReaderCacheHits'] > 0
FROM system.query_log
WHERE log_comment = 'uk_sst_reader_cache_throttled' AND type = 'QueryFinish' AND query_kind = 'Insert'
    AND current_database = currentDatabase();

-- The hit reads the data block of key 20000 through its own query's throttler, although the reader
-- was opened without one. Page cache reads are counted there, not charged.
SELECT 'throttled_hit_reads_through_its_throttler';
SELECT ProfileEvents['UniqueKeySSTReaderCacheMisses'] = 0
    AND ProfileEvents['QueryLocalReadThrottlerBytes'] + ProfileEvents['ReadBufferFromFileDescriptorPageCacheHitBytes'] > 0
FROM system.query_log
WHERE log_comment = 'uk_sst_reader_cache_throttled' AND type = 'QueryFinish' AND query_kind = 'Insert'
    AND current_database = currentDatabase();

SELECT 'above_max_probe_rows_bypasses_the_cache';
SELECT ProfileEvents['UniqueKeySSTReaderCacheHits'] = 0 AND ProfileEvents['UniqueKeySSTReaderCacheMisses'] = 0
FROM system.query_log
WHERE log_comment = 'uk_sst_reader_cache_above_max_probe_rows' AND type = 'QueryFinish' AND query_kind = 'Insert'
    AND current_database = currentDatabase();

-- The probe's own reader reads the block of keys 1 and 2 from the server's UNIQUE KEY index cache too.
SELECT 'above_max_probe_rows_reads_the_block_cache';
SELECT ProfileEvents['UniqueKeyIndexCacheHits'] > 0
FROM system.query_log
WHERE log_comment = 'uk_sst_reader_cache_above_max_probe_rows' AND type = 'QueryFinish' AND query_kind = 'Insert'
    AND current_database = currentDatabase();

-- A hit or a miss: another test can evict the reader from the server-wide cache in between.
SELECT 'at_max_probe_rows_uses_the_cache';
SELECT ProfileEvents['UniqueKeySSTReaderCacheHits'] + ProfileEvents['UniqueKeySSTReaderCacheMisses'] > 0
FROM system.query_log
WHERE log_comment = 'uk_sst_reader_cache_at_max_probe_rows' AND type = 'QueryFinish' AND query_kind = 'Insert'
    AND current_database = currentDatabase();

SELECT 'rows';
SELECT id, v FROM uk_sst_reader_cache WHERE id <= 2 ORDER BY id;

DROP TABLE uk_sst_reader_cache;
