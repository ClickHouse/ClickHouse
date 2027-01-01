-- Tags: no-fasttest, no-ordinary-database, no-replicated-database, no-shared-merge-tree, no-distributed-cache
-- UNIQUE KEY: an INSERT puts its key index and its delete bitmaps in the filesystem cache of the disk, also if the query
-- does not write to the cache, so the probe of the next INSERT does not read them from S3.
-- Red if a file is not `cached`. Nothing has read the files of the second part yet.
-- no-fasttest: needs the S3 disk and RocksDB.
-- no-distributed-cache: the distributed cache would be used instead of the filesystem cache.

SET enable_unique_key = 1, async_insert = 0, enable_filesystem_cache_on_write_operations = 0;

DROP TABLE IF EXISTS uk_cached;
CREATE TABLE uk_cached (id UInt64, v String) ENGINE = MergeTree ORDER BY id UNIQUE KEY (id)
SETTINGS merge_selector_algorithm = 'Manual',
    disk = disk(type = cache, name = '06501_uk_cache', path = '06501_uk_cache/', max_size = '128Mi', cache_on_write_operations = 1, disk = 's3_disk');

INSERT INTO uk_cached VALUES (1, 'a'), (2, 'a'), (3, 'a');
INSERT INTO uk_cached VALUES (1, 'b');

SELECT extract(local_path, '[^/]+/[^/]+$') AS file, notEmpty(cache_paths) AS cached
FROM system.remote_data_paths
WHERE disk_name = '06501_uk_cache' AND file IN ('all_2_2_0/unique_key_index.sst', 'all_2_2_0/delete_bitmaps.packed')
    AND local_path LIKE (SELECT '%' || toString(uuid) || '%' FROM system.tables WHERE database = currentDatabase() AND name = 'uk_cached')
ORDER BY file;

DROP TABLE uk_cached;
