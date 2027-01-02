-- Tags: no-fasttest, no-distributed-cache
-- no-fasttest: needs the S3 disk.
-- no-distributed-cache: the distributed cache would serve the reads instead of the filesystem cache.

-- `force_read_through_cache_for_merges` makes merges and mutations store the ranges they miss in the filesystem cache.
-- The inserts do not write to the cache, so every range is a miss.

SELECT tier FROM system.merge_tree_settings WHERE name = 'force_read_through_cache_for_merges';

SET enable_filesystem_cache_on_write_operations = 0;
SET mutations_sync = 2;

DROP TABLE IF EXISTS t_compact_off;
DROP TABLE IF EXISTS t_compact_on;
DROP TABLE IF EXISTS t_wide_off;
DROP TABLE IF EXISTS t_wide_on;

CREATE TABLE t_compact_off (k UInt64, s String, v UInt64) ENGINE = MergeTree ORDER BY k
SETTINGS force_read_through_cache_for_merges = 0,
    min_bytes_for_wide_part = '1Gi', min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0, auto_statistics_types = '', add_minmax_index_for_numeric_columns = 0,
    disk = disk(type = cache, name = '06493_merges_cache', path = '06493_merges_cache/', max_size = '1Gi', cache_on_write_operations = 0, disk = 's3_disk');
INSERT INTO t_compact_off SELECT number, toString(cityHash64(number)), number FROM numbers(10000);
INSERT INTO t_compact_off SELECT number, toString(cityHash64(number)), number FROM numbers(10000);
OPTIMIZE TABLE t_compact_off FINAL;
ALTER TABLE t_compact_off UPDATE v = v + 1 WHERE 1;

CREATE TABLE t_compact_on (k UInt64, s String, v UInt64) ENGINE = MergeTree ORDER BY k
SETTINGS force_read_through_cache_for_merges = 1,
    min_bytes_for_wide_part = '1Gi', min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0, auto_statistics_types = '', add_minmax_index_for_numeric_columns = 0,
    disk = disk(type = cache, name = '06493_merges_cache', path = '06493_merges_cache/', max_size = '1Gi', cache_on_write_operations = 0, disk = 's3_disk');
INSERT INTO t_compact_on SELECT number, toString(cityHash64(number)), number FROM numbers(10000);
INSERT INTO t_compact_on SELECT number, toString(cityHash64(number)), number FROM numbers(10000);
OPTIMIZE TABLE t_compact_on FINAL;
ALTER TABLE t_compact_on UPDATE v = v + 1 WHERE 1;

CREATE TABLE t_wide_off (k UInt64, s String, v UInt64) ENGINE = MergeTree ORDER BY k
SETTINGS force_read_through_cache_for_merges = 0,
    min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0, auto_statistics_types = '', add_minmax_index_for_numeric_columns = 0,
    disk = disk(type = cache, name = '06493_merges_cache', path = '06493_merges_cache/', max_size = '1Gi', cache_on_write_operations = 0, disk = 's3_disk');
INSERT INTO t_wide_off SELECT number, toString(cityHash64(number)), number FROM numbers(10000);
INSERT INTO t_wide_off SELECT number, toString(cityHash64(number)), number FROM numbers(10000);
OPTIMIZE TABLE t_wide_off FINAL;
ALTER TABLE t_wide_off UPDATE v = v + 1 WHERE 1;

CREATE TABLE t_wide_on (k UInt64, s String, v UInt64) ENGINE = MergeTree ORDER BY k
SETTINGS force_read_through_cache_for_merges = 1,
    min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0, auto_statistics_types = '', add_minmax_index_for_numeric_columns = 0,
    disk = disk(type = cache, name = '06493_merges_cache', path = '06493_merges_cache/', max_size = '1Gi', cache_on_write_operations = 0, disk = 's3_disk');
INSERT INTO t_wide_on SELECT number, toString(cityHash64(number)), number FROM numbers(10000);
INSERT INTO t_wide_on SELECT number, toString(cityHash64(number)), number FROM numbers(10000);
OPTIMIZE TABLE t_wide_on FINAL;
ALTER TABLE t_wide_on UPDATE v = v + 1 WHERE 1;

SYSTEM FLUSH LOGS part_log;

-- ClickHouse Cloud always stores the ranges that merges miss.
WITH (SELECT value FROM system.build_options WHERE name = 'CLICKHOUSE_CLOUD') = '1' AS is_cloud
SELECT
    table,
    event_type,
    sum(ProfileEvents['CachedReadBufferReadFromSourceBytes']) > 0 AS missed,
    sum(ProfileEvents['CachedReadBufferCacheWriteBytes']) > 0 AND NOT (is_cloud AND endsWith(table, '_off')) AS stored
FROM system.part_log
WHERE database = currentDatabase() AND event_type IN ('MergeParts', 'MutatePart') AND event_date >= yesterday()
GROUP BY table, event_type
ORDER BY table, event_type;

SELECT count(), sum(k), sum(v) FROM t_compact_off;
SELECT count(), sum(k), sum(v) FROM t_compact_on;
SELECT count(), sum(k), sum(v) FROM t_wide_off;
SELECT count(), sum(k), sum(v) FROM t_wide_on;

DROP TABLE t_compact_off;
DROP TABLE t_compact_on;
DROP TABLE t_wide_off;
DROP TABLE t_wide_on;
