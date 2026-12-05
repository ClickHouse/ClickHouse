-- Tags: no-parallel, no-random-settings, no-random-merge-tree-settings
-- Tag no-parallel: `SYSTEM DROP MARK CACHE` affects the whole server; there is no way to drop the marks of one table only.

-- When the columns cache serves all the granules of a Compact part, the reader must not load the marks: they are only
-- needed to create the streams to read the part.

DROP TABLE IF EXISTS t_compact_cold_marks;

CREATE TABLE t_compact_cold_marks (a UInt64, b UInt64) ENGINE = MergeTree ORDER BY tuple()
SETTINGS index_granularity = 512, min_bytes_for_wide_part = '1Gi',
    compact_parts_max_granules_to_buffer = 128, prewarm_mark_cache = 0;

INSERT INTO t_compact_cold_marks SELECT number, number FROM numbers(32768);

SET use_columns_cache = 1, enable_reads_from_columns_cache = 1, enable_writes_to_columns_cache = 1,
    use_statistics_for_sum_avg_aggregation = 0, load_marks_asynchronously = 0, max_threads = 1,
    enable_parallel_replicas = 0; -- with parallel replicas the part is read by secondary queries

SELECT sum(b) FROM t_compact_cold_marks;
SYSTEM DROP MARK CACHE;
SELECT sum(b) FROM t_compact_cold_marks SETTINGS log_comment = '05963_cold_marks';

SYSTEM FLUSH LOGS query_log;

SELECT ProfileEvents['ColumnsCacheHits'] > 0, ProfileEvents['ColumnsCacheMisses'],
    ProfileEvents['LoadedMarksFiles'], ProfileEvents['ReadBufferFromFileDescriptorReadBytes']
FROM system.query_log
WHERE event_date >= yesterday() AND type = 'QueryFinish' AND current_database = currentDatabase()
    AND log_comment = '05963_cold_marks';

DROP TABLE t_compact_cold_marks;
