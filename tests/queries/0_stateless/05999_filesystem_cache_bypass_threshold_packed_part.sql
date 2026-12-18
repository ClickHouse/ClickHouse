-- Tags: no-fasttest
-- no-fasttest: needs an S3 disk

-- A file of a part in packed storage is a range inside one object. Reading a small file (the marks here) through
-- a filesystem cache whose bypass threshold is lower than its boundary alignment asked the cache for the range of that
-- file, and the cache looked for the file segments after that range in a way that applied the bypass threshold to the
-- rest of the object. That cut the last byte of the requested range off and led to the logical error exception
-- `Attempt to create incorrect range`.

DROP TABLE IF EXISTS test_bypass_threshold_packed;

CREATE TABLE test_bypass_threshold_packed (key UInt32, value String)
ENGINE = MergeTree
ORDER BY key
SETTINGS min_bytes_for_wide_part = '10M',
         min_bytes_for_full_part_storage = '1G',
         compress_marks = false,
         compress_primary_key = false,
         serialization_info_version = 'basic',
         disk = disk(
            type = cache,
            name = '05999_bypass_threshold_packed',
            max_size = '128Mi',
            path = '05999_bypass_threshold_packed/',
            enable_bypass_cache_with_threshold = 1,
            bypass_cache_threshold = 100,
            disk = 's3_disk');

INSERT INTO test_bypass_threshold_packed SELECT number, toString(number) FROM numbers(100)
SETTINGS enable_filesystem_cache_on_write_operations = 0;

SELECT part_type, part_storage_type FROM system.parts
WHERE database = currentDatabase() AND table = 'test_bypass_threshold_packed' AND active;

SYSTEM CLEAR MARK CACHE;

SELECT count(), sum(key), sum(length(value)) FROM test_bypass_threshold_packed
SETTINGS enable_filesystem_cache = 1, read_from_filesystem_cache_if_exists_otherwise_bypass_cache = 0;

SYSTEM CLEAR MARK CACHE;

SELECT count(), sum(key), sum(length(value)) FROM test_bypass_threshold_packed
SETTINGS enable_filesystem_cache = 1, read_from_filesystem_cache_if_exists_otherwise_bypass_cache = 0;

SELECT * FROM test_bypass_threshold_packed ORDER BY key LIMIT 3
SETTINGS enable_filesystem_cache = 1, read_from_filesystem_cache_if_exists_otherwise_bypass_cache = 0;

DROP TABLE test_bypass_threshold_packed;
