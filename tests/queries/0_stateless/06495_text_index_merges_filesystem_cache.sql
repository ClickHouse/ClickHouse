-- Tags: no-fasttest, no-distributed-cache, no-random-detach
-- no-fasttest: needs the S3 disk.
-- no-distributed-cache: the distributed cache would serve the reads instead of the filesystem cache.
-- no-random-detach: the test counts the bytes that merges and mutations write to the filesystem cache, and after
--   a reattach the mutation also loads the reloaded part data that is not read by a merge, which writes to the cache

-- Merges and mutations store the text index data that they miss in the filesystem cache only with `force_read_through_cache_for_merges`.
-- The inserts do not write to the cache, so every range is a miss.

SET enable_filesystem_cache_on_write_operations = 0;
SET mutations_sync = 2;

DROP TABLE IF EXISTS t_wide_full_off;
DROP TABLE IF EXISTS t_compact_packed_off;
DROP TABLE IF EXISTS t_wide_full_on;

CREATE TABLE t_wide_full_off (k UInt64, a String, INDEX i a TYPE text(tokenizer = splitByNonAlpha)) ENGINE = MergeTree ORDER BY k
SETTINGS force_read_through_cache_for_merges = 0, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0, auto_statistics_types = '',
    disk = disk(type = cache, name = '06495_text_index_cache', path = '06495_text_index_cache/', max_size = '1Gi', cache_on_write_operations = 0, disk = 's3_disk');
INSERT INTO t_wide_full_off SELECT number, concat('row', number % 100, ' ', hex(cityHash64(number))) FROM numbers(10000);
INSERT INTO t_wide_full_off SELECT number, concat('row', number % 100, ' ', hex(cityHash64(number))) FROM numbers(10000);
OPTIMIZE TABLE t_wide_full_off FINAL;
ALTER TABLE t_wide_full_off UPDATE a = concat(a, ' updated') WHERE 1;

CREATE TABLE t_compact_packed_off (k UInt64, a String, INDEX i a TYPE text(tokenizer = splitByNonAlpha)) ENGINE = MergeTree ORDER BY k
SETTINGS force_read_through_cache_for_merges = 0, min_bytes_for_wide_part = '1Gi', min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = '1Gi', auto_statistics_types = '',
    disk = disk(type = cache, name = '06495_text_index_cache', path = '06495_text_index_cache/', max_size = '1Gi', cache_on_write_operations = 0, disk = 's3_disk');
INSERT INTO t_compact_packed_off SELECT number, concat('row', number % 100, ' ', hex(cityHash64(number))) FROM numbers(10000);
INSERT INTO t_compact_packed_off SELECT number, concat('row', number % 100, ' ', hex(cityHash64(number))) FROM numbers(10000);
OPTIMIZE TABLE t_compact_packed_off FINAL;
ALTER TABLE t_compact_packed_off UPDATE a = concat(a, ' updated') WHERE 1;

CREATE TABLE t_wide_full_on (k UInt64, a String, INDEX i a TYPE text(tokenizer = splitByNonAlpha)) ENGINE = MergeTree ORDER BY k
SETTINGS force_read_through_cache_for_merges = 1, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0, auto_statistics_types = '',
    disk = disk(type = cache, name = '06495_text_index_cache', path = '06495_text_index_cache/', max_size = '1Gi', cache_on_write_operations = 0, disk = 's3_disk');
INSERT INTO t_wide_full_on SELECT number, concat('row', number % 100, ' ', hex(cityHash64(number))) FROM numbers(10000);
INSERT INTO t_wide_full_on SELECT number, concat('row', number % 100, ' ', hex(cityHash64(number))) FROM numbers(10000);
OPTIMIZE TABLE t_wide_full_on FINAL;
ALTER TABLE t_wide_full_on UPDATE a = concat(a, ' updated') WHERE 1;

SYSTEM FLUSH LOGS part_log;

-- The reads of the columns use the same counters, so the setting must decide about all missed bytes, not about some of them.
-- ClickHouse Cloud always stores the ranges that merges miss.
WITH (SELECT value FROM system.build_options WHERE name = 'CLICKHOUSE_CLOUD') = '1' AS is_cloud
SELECT
    table,
    event_type,
    sum(ProfileEvents[if(event_type = 'MergeParts', 'MergedTextIndexes', 'TextIndexTemporarySegmentsWritten')]) > 0 AS has_text_index,
    multiIf(
        sum(ProfileEvents['CachedReadBufferReadFromSourceBytes']) = 0, 'no misses',
        (is_cloud AND endsWith(table, '_off')) OR sum(ProfileEvents['CachedReadBufferCacheWriteBytes']) = 0, 'none',
        sum(ProfileEvents['CachedReadBufferCacheWriteBytes']) = sum(ProfileEvents['CachedReadBufferReadFromSourceBytes']), 'all',
        'some') AS stored
FROM system.part_log
WHERE database = currentDatabase() AND event_type IN ('MergeParts', 'MutatePart') AND event_date >= yesterday()
GROUP BY table, event_type
ORDER BY table, event_type;

SELECT count() FROM t_wide_full_off WHERE hasToken(a, 'row7') AND hasToken(a, 'updated') SETTINGS force_data_skipping_indices = 'i';
SELECT count() FROM t_wide_full_off WHERE hasToken(a, 'row7') AND hasToken(a, 'updated') SETTINGS use_skip_indexes = 0;
SELECT count() FROM t_compact_packed_off WHERE hasToken(a, 'row7') AND hasToken(a, 'updated') SETTINGS force_data_skipping_indices = 'i';
SELECT count() FROM t_compact_packed_off WHERE hasToken(a, 'row7') AND hasToken(a, 'updated') SETTINGS use_skip_indexes = 0;
SELECT count() FROM t_wide_full_on WHERE hasToken(a, 'row7') AND hasToken(a, 'updated') SETTINGS force_data_skipping_indices = 'i';
SELECT count() FROM t_wide_full_on WHERE hasToken(a, 'row7') AND hasToken(a, 'updated') SETTINGS use_skip_indexes = 0;

DROP TABLE t_wide_full_off;
DROP TABLE t_compact_packed_off;
DROP TABLE t_wide_full_on;
