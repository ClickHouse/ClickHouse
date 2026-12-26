-- Tags: no-fasttest
-- Tag no-fasttest: the test needs a cache disk over the `local_disk` object storage disk, which the fasttest build does not configure.

-- With `enable_filesystem_cache_on_write_operations = 1` an INSERT writes its files through the cache
-- and logs one row per cached file segment into `system.filesystem_cache_log`, where
-- `file_segment_range` is the cached byte range of the file and `size` is the size of the segment
-- (docs/reference/system-tables/filesystem_cache_log.mdx). A logged range therefore never ends before
-- it starts and never exceeds the segment. A segment whose space reservation failed before any byte
-- was written to it holds no cached range at all and contributes no row.
-- The second invariant is checked as `last >= first + size` and never as a subtraction of the two
-- bounds: `UInt64 - UInt64` has the result type `Int64`, so the empty range `(0, SIZE_MAX)` that a
-- segment without a single downloaded byte would be logged with gives -1 and would slip through.

DROP TABLE IF EXISTS t_cache_log_room;
DROP TABLE IF EXISTS t_cache_log_full;

CREATE TABLE t_cache_log_room (id UInt64, value String) ENGINE = MergeTree ORDER BY tuple()
SETTINGS min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0,
    disk = disk(type = cache, path = '06327_cache_room/', max_size = '128Mi',
                cache_on_write_operations = 1, disk = 'local_disk');

-- A cache that cannot hold one data file: the first reservation for a fresh segment already fails,
-- so the segment stays empty. CODEC(NONE) keeps the data file over the cache size whatever
-- compression the settings randomizer picks.
CREATE TABLE t_cache_log_full (id UInt64, value String CODEC(NONE)) ENGINE = MergeTree ORDER BY tuple()
SETTINGS min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0,
    disk = disk(type = cache, path = '06327_cache_full/', max_size = '1Ki', cache_policy = 'LRU',
                max_file_segment_size = '1Mi', boundary_alignment = '1Mi',
                cache_on_write_operations = 1, disk = 'local_disk');

-- `async_insert = 0` is pinned because an asynchronous insert writes the part from the flush task of the
-- queue, under a query id that is not the id of this INSERT, so the write would not be attributable to it
-- (the AsyncInsert test configuration turns `async_insert` on in the default profile).
INSERT INTO t_cache_log_room SELECT number, toString(number) FROM numbers(50000)
SETTINGS enable_filesystem_cache_on_write_operations = 1, enable_filesystem_cache_log = 1,
         throw_on_error_from_cache_on_write_operations = 0, async_insert = 0;

INSERT INTO t_cache_log_full SELECT number, toString(number) FROM numbers(50000)
SETTINGS enable_filesystem_cache_on_write_operations = 1, enable_filesystem_cache_log = 1,
         throw_on_error_from_cache_on_write_operations = 0, async_insert = 0;

SYSTEM FLUSH LOGS filesystem_cache_log, query_log;

-- the write-through write of a cache with room: it is logged, and every logged range is well formed
SELECT count() > 0, countIf(file_segment_range.2 < file_segment_range.1),
       countIf(file_segment_range.2 >= file_segment_range.1 + size)
FROM system.filesystem_cache_log
WHERE event_date >= yesterday() AND read_type = 'WRITE_THROUGH_CACHE'
  AND query_id = (SELECT query_id FROM system.query_log
                  WHERE current_database = currentDatabase() AND type = 'QueryFinish'
                    AND query_kind = 'Insert' AND query LIKE '%t_cache_log_room%'
                  ORDER BY event_time_microseconds DESC LIMIT 1);

-- the write-through write that ran out of cache space: it gave up on caching ...
SELECT ProfileEvents['CachedWriteBufferCacheWriteStopped'] > 0
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish'
  AND query_kind = 'Insert' AND query LIKE '%t_cache_log_full%'
ORDER BY event_time_microseconds DESC LIMIT 1;

-- ... and the segments it left empty are not logged at all: no row of this write runs backwards
-- (an empty segment at a non-zero offset) and none reaches the end of its segment (an empty segment
-- at offset 0, whose logged range would be the whole UInt64 space)
SELECT countIf(file_segment_range.2 < file_segment_range.1),
       countIf(file_segment_range.2 >= file_segment_range.1 + size)
FROM system.filesystem_cache_log
WHERE event_date >= yesterday() AND read_type = 'WRITE_THROUGH_CACHE'
  AND query_id = (SELECT query_id FROM system.query_log
                  WHERE current_database = currentDatabase() AND type = 'QueryFinish'
                    AND query_kind = 'Insert' AND query LIKE '%t_cache_log_full%'
                  ORDER BY event_time_microseconds DESC LIMIT 1);

-- a cache write that was given up does not lose rows
SELECT count() FROM t_cache_log_room;
SELECT count() FROM t_cache_log_full;

DROP TABLE t_cache_log_room;
DROP TABLE t_cache_log_full;
